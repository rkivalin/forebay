//! Requests to the upstream, and the fetches, of which those for one object are
//! shared by the requests for it.

use std::{
    collections::HashMap,
    error::Error,
    io, iter,
    pin::{Pin, pin},
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, ready},
    time::{Duration, SystemTime},
};

use http_body_util::BodyExt;
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode, Uri, Version,
    body::{Body as HttpBody, Bytes, Frame, Incoming, SizeHint},
    header::{self, HeaderName, HeaderValue},
    http::uri::{Authority, PathAndQuery, Scheme},
};
use hyper_util::{
    client::legacy::{self, Client},
    rt::{TokioExecutor, TokioTimer},
};
use tokio::{
    sync::{self, oneshot, watch},
    time::{Instant, Sleep, sleep, timeout_at},
};

use crate::{
    Clock,
    forms::Queue,
    index::{AtomicQuotaGroup, QuotaGroup},
    policy::{
        self, Asked, AskedCodings, CONDITIONS, CONNECTION_HEADERS, Coding, FetchDecision, Form,
        Key, MemoryDecision, Names, NotStoredReason, ObjectDecision, ObjectId, ObjectState,
        Revalidated, RouteTimes, Times, Variant,
    },
    room::is_no_room,
    store::{CopyError, Head, Reader, Refresh, Source, Store, Writer},
    trouble::Trouble,
    unstored::{Recalled, Unstored},
    upstream::{Connector, Listed, Upstream},
};

/// How long an upstream has to send the head of its response, from when the
/// request began or its body last moved, where the route does not say.
const HEAD_TIMEOUT: Duration = Duration::from_secs(60);

/// How long the body of a response may stand still, where the route does not
/// say.
const BODY_TIMEOUT: Duration = Duration::from_secs(60);

/// How long those who wait for a fetch wait for the head of a response before
/// they get the object that is there, where that may be served on a failure and
/// the route does not say.
const LATE_AFTER: Duration = Duration::from_secs(15);

/// The longest time that a route may give. A longer one counts as this one: a
/// deadline that is too far away cannot be told.
pub const LONGEST: Duration = Duration::from_secs(365 * 24 * 60 * 60);

/// What a route says of how long its requests may take. By default it says
/// nothing.
#[derive(Clone, Copy, Debug, Default)]
pub struct Timeouts {
    /// How long the head of a response has to arrive, from when the request
    /// began or its body last moved. It has to be longer than the
    /// [`CONNECT_TIMEOUT`](crate::upstream::CONNECT_TIMEOUT), which counts into it.
    pub head: Option<Duration>,
    /// How long the body of a response may stand still.
    pub body: Option<Duration>,
    /// How long after its start a fetch is late.
    pub late_after: Option<Duration>,
}

/// Why a response is not stored for which there is no room, as a token of
/// `Cache-Status`.
pub const NO_ROOM: &str = "no-room";

/// Where a request goes, and what its route says of the response, of how long
/// it may take and of the quota of its object.
#[derive(Clone)]
pub struct Destination {
    /// `None` where each address gets its own.
    host: Option<HeaderValue>,
    upstream: Upstream,
    times: RouteTimes,
    head_timeout: Duration,
    body_timeout: Duration,
    late_after: Duration,
    /// That of the objects that its requests use.
    pub group: QuotaGroup,
}

impl Destination {
    /// `host` is what every address of the upstream gets as `Host`, or `None`
    /// where each gets its own. It has to be visible ASCII.
    pub fn new(
        host: Option<&str>,
        upstream: Upstream,
        times: RouteTimes,
        timeouts: Timeouts,
        group: QuotaGroup,
    ) -> Self {
        let host = host.map(|host| HeaderValue::from_str(host).expect("a host is visible ASCII"));
        let or = |of_route: Option<Duration>, default| of_route.unwrap_or(default).min(LONGEST);
        Self {
            host,
            upstream,
            times,
            head_timeout: or(timeouts.head, HEAD_TIMEOUT),
            body_timeout: or(timeouts.body, BODY_TIMEOUT),
            late_after: or(timeouts.late_after, LATE_AFTER),
            group,
        }
    }
}

/// Why an upstream gave no response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoResponse {
    /// The connection did not open.
    NotOpened,
    /// The connection did not open in time.
    NotOpenedInTime,
    /// The connection broke before the whole head of a response had arrived.
    /// Those who wait for a fetch get it too when that ends without telling
    /// what it got.
    Broken,
    /// What came in place of the head cannot be read, or is too large.
    UnreadableHead,
    /// The head did not arrive in time.
    NotInTime,
    /// The upstream switched to a protocol that it was not asked for.
    SwitchedProtocol,
    /// The response has a transfer coding other than chunked.
    UnknownCoding,
    /// The client was gone before the whole body of the request had come.
    ClientLeft,
    /// The body that the client sent cannot be read.
    UnreadableBody,
    /// The client sent nothing of the body for as long as a head may take.
    ClientStoodStill,
}

impl NoResponse {
    /// Whether no connection was open, so that nothing of the request was
    /// written.
    fn is_before_the_request(self) -> bool {
        matches!(self, Self::NotOpened | Self::NotOpenedInTime)
    }
}

impl From<NoResponse> for Trouble {
    fn from(why: NoResponse) -> Self {
        match why {
            NoResponse::NotOpened => Self::NotOpened,
            NoResponse::NotOpenedInTime => Self::NotOpenedInTime,
            NoResponse::Broken => Self::Broken,
            NoResponse::UnreadableHead
            | NoResponse::SwitchedProtocol
            | NoResponse::UnknownCoding => Self::BadResponse,
            NoResponse::NotInTime => Self::HeadTimeout,
            NoResponse::ClientLeft => Self::ClientLeft,
            NoResponse::UnreadableBody => Self::ClientBadBody,
            NoResponse::ClientStoodStill => Self::ClientTimeout,
        }
    }
}

/// What an upstream gave.
pub struct Answer {
    /// It is without the headers of the connection, but for the two that a 101
    /// has, and has the time when it came as its `Date` where the upstream gave
    /// none.
    pub response: Response<UpstreamBody>,
    /// What it means to a fetch.
    pub decision: FetchDecision,
    /// What [`Names::of_vary`] gives for the headers that came.
    vary: Option<Names>,
    /// The address that gave it.
    pub from: Authority,
}

impl Answer {
    /// Why it may not be stored, as a token of `Cache-Status`. `None` when it
    /// may, and when it is a failure.
    pub fn detail(&self) -> Option<&'static str> {
        match self.decision {
            FetchDecision::NotStored(reason) => Some(reason.token()),
            FetchDecision::Stored { .. }
            | FetchDecision::Refreshed(_)
            | FetchDecision::NotRefreshed
            | FetchDecision::Failed => None,
        }
    }
}

/// A response to a fetch that is not stored.
pub struct NotStored {
    pub response: Response<UpstreamBody>,
    /// Why it is not, as a token of `Cache-Status`. `None` when it is a
    /// failure.
    pub detail: Option<&'static str>,
    /// The address that gave it.
    pub from: Authority,
}

/// An object with the form of it that a request gets.
pub struct Answering {
    pub reader: Reader,
    pub coding: Coding,
}

impl Answering {
    /// Gives `None` where no form of the object, which is the one that `id` names,
    /// answers a request with these headers. `forms` gets it then, where it lacks a
    /// form that it is to have.
    pub fn of(reader: Reader, id: &ObjectId, request: &HeaderMap, forms: &Queue) -> Option<Self> {
        let Some(coding) = policy::decide_form(request, &reader.forms()) else {
            forms.add(id, &reader);
            return None;
        };
        Some(Self { reader, coding })
    }
}

/// What a fetch gives to a request. `from` is the address that gave the
/// response of the upstream.
pub enum Fetched {
    /// The object, which may still be written.
    Stored {
        object: Answering,
        /// Why it is not in the store, or not for long, as a token of
        /// `Cache-Status`: its body is too large, or a purge cut the fetch
        /// off. `None` as long as neither is known.
        detail: Option<&'static str>,
        from: Authority,
    },
    /// The object that the store has after a 304: the one that this refreshed, or
    /// one that has come since the fetch began and may be served as it is.
    Refreshed {
        object: Answering,
        /// Whether it is the one that this refreshed.
        is_stored: bool,
        from: Authority,
    },
    /// The stale object that may be served although the fetch failed or is
    /// late.
    Stale {
        object: Answering,
        /// What the upstream gave, or `None` when it gave no response, or none
        /// yet.
        failure: Option<Failure>,
        /// Why there is no response, or none yet. `None` when there is one.
        trouble: Option<Trouble>,
    },
    /// The response, for the request that started the fetch.
    NotStored(NotStored),
    /// Nothing: there was no room to store the response, which went to the request
    /// that started the fetch.
    NoRoom,
    /// Nothing: there is an object, and no form of it answers this request.
    Unanswered,
    /// Nothing: the object that the fetch stored is a variant for other values
    /// than this request has. It is to look the key up again.
    OfOtherValues,
    /// Nothing: there is neither an object nor a response for this request.
    Nothing,
}

/// What becomes of a request that finds no object for itself.
pub enum Joined {
    /// It waits for this one.
    Waits(Waiting),
    /// It is to be passed: this is remembered of it. Where its response
    /// [says so](policy::ends_the_memory), it is to be [forgotten](Fetcher::forget).
    IsPassed(Recalled),
}

/// A response that says that the upstream failed.
#[derive(Clone)]
pub struct Failure {
    pub status: StatusCode,
    /// The address that gave it.
    pub from: Authority,
}

/// Sends requests to the upstreams, and stores what a fetch brings, unless a
/// purge comes in between. A clone shares the connections and the fetches.
#[derive(Clone)]
pub struct Fetcher {
    client: Client<Connector, RequestBody>,
    /// Opens a connection for each request, and keeps none.
    unpooled: Client<Connector, RequestBody>,
    store: Store,
    /// The length of the largest body that is stored.
    largest_body: u64,
    clock: Clock,
    forms: Queue,
    running: Arc<Running>,
}

impl Fetcher {
    /// `forms` gets the objects that need a form more.
    pub fn new(store: Store, clock: Clock, forms: Queue) -> Self {
        let connector = Connector::new();
        let client = Client::builder(TokioExecutor::new())
            .pool_timer(TokioTimer::new())
            .build(connector.clone());
        let unpooled = Client::builder(TokioExecutor::new())
            .pool_max_idle_per_host(0)
            .build(connector);
        Self {
            client,
            unpooled,
            largest_body: policy::largest_body(store.size()),
            store,
            clock,
            forms,
            running: Arc::default(),
        }
    }

    /// How many fetches run that a request may join. One that a purge cut off
    /// is not among them.
    pub fn running(&self) -> usize {
        let of_a_key = |occupant: &Occupant| match occupant {
            Occupant::Fetches(fetches) => fetches.len(),
            Occupant::Purge(_) => 0,
        };
        self.running.lock().of_keys.values().map(of_a_key).sum()
    }

    /// How many responses are remembered that were not stored.
    pub fn remembered(&self) -> usize {
        self.running.lock().unstored.count()
    }

    /// Whether a fetch runs for an object and has told of a file that it writes,
    /// which is there for a request that finds no object for itself. A fetch that
    /// waits for a head has told of none, also when it is late. This does not
    /// wait.
    pub fn has_file(&self, id: &ObjectId) -> bool {
        let running = self.running.lock();
        running.fetch_for(id).is_some_and(Fetch::has_file)
    }

    /// The list of names that a request goes by where it needs a fetch, be it one
    /// in the background. By it [`ObjectId::of_request`] gives the object to
    /// [join](Self::join) a fetch for.
    ///
    /// From the head of a response that is stored until its fetch is over, that
    /// is the list of the response, which may be empty. Where several such
    /// fetches run for the key, the one whose head came last counts. A fetch that
    /// was answered by a 304 gives no list, and neither does one that a purge has
    /// cut off. Without such a fetch it is the list of the [store](Store::names).
    ///
    /// An object that the store has by another list counts as absent for a request
    /// that has to wait for a fetch. One that may be served without waiting for a
    /// fetch is found by the list of the store, whatever this gives.
    pub fn names(&self, key: &Key) -> Names {
        self.names_in(&self.running.lock(), key)
    }

    /// The same for what runs at a moment that the one who calls this holds.
    fn names_in(&self, running: &Occupants, key: &Key) -> Names {
        let of_head = running.names_of_head(key);
        of_head.unwrap_or_else(|| self.store.names(key))
    }

    /// [Joins](Self::join) a fetch for a request that finds no object for itself.
    /// Where the response to a request with its key and its values was not stored,
    /// it is to be passed, and this gives what is remembered.
    ///
    /// It is not passed where the fetch that runs for the object
    /// [has a file](Self::has_file) for it, as it does not wait then. Once the
    /// [time is over](policy::is_asked_again), one request starts a fetch, and the
    /// others are passed until the head of that has come. This gives `None` where
    /// [`join`](Self::join) does.
    pub fn join_or_pass<B>(
        &self,
        id: &ObjectId,
        state: Option<ObjectState>,
        request: &Request<B>,
        to: &Destination,
    ) -> Option<Joined> {
        let running = self.running.lock();
        let mut again = None;
        if let Some(recalled) = running.unstored.recall(&id.key, request.headers()) {
            let is_passed = match running.fetch_for(id) {
                Some(fetch) => !fetch.has_file(),
                None => {
                    self.is_as_found(&running, id, state)
                        && (!policy::is_asked_again(recalled.since, (self.clock)())
                            || running.asks_again(&id.key, &recalled))
                }
            };
            if is_passed {
                return Some(Joined::IsPassed(recalled));
            }
            again = Some(recalled);
        }
        self.join_in(running, id, state, request, to, again)
            .map(Joined::Waits)
    }

    /// Forgets what a request was passed for.
    pub fn forget(&self, recalled: &Recalled) {
        self.running.lock().unstored.forget(recalled);
    }

    /// Joins the fetch that runs for an object, or starts one, which goes on
    /// when nobody waits for it, also when what this gives is dropped at
    /// once. Those that run for other objects of the key do not matter, and
    /// neither does what is remembered of the request.
    ///
    /// `state` is the one that the store gave for the object. When no fetch runs
    /// for it and the store has another state by now, or the request would go by
    /// another list of [names](Self::names) by now, or while a purge runs for the
    /// key, this gives `None`, and the key is to be looked up again after
    /// [`purge_is_over`](Self::purge_is_over). A fetch that starts sends a GET
    /// with what `request` has.
    ///
    /// The object counts as used if it is there, unless a purge runs.
    pub fn join<B>(
        &self,
        id: &ObjectId,
        state: Option<ObjectState>,
        request: &Request<B>,
        to: &Destination,
    ) -> Option<Waiting> {
        self.join_in(self.running.lock(), id, state, request, to, None)
    }

    /// The same for what runs at a moment that the one who calls this holds.
    /// `again` is what a fetch that starts asks again about.
    fn join_in<B>(
        &self,
        mut running: MutexGuard<'_, Occupants>,
        id: &ObjectId,
        state: Option<ObjectState>,
        request: &Request<B>,
        to: &Destination,
        again: Option<Recalled>,
    ) -> Option<Waiting> {
        if let Some(Occupant::Purge(_)) = running.of_keys.get(&id.key) {
            return None;
        }
        if let Some(Fetch { outcome, link, .. }) = running.fetch_for(id) {
            link.group.store(to.group);
            self.mark_used(id, to);
            return Some(Waiting {
                outcome: outcome.clone(),
                link: link.clone(),
                own: None,
                id: id.clone(),
                store: self.store.clone(),
                clock: self.clock.clone(),
                forms: self.forms.clone(),
            });
        }
        self.mark_used(id, to);
        if !self.is_as_found(&running, id, state) {
            return None;
        }
        let (outcome, receiver) = watch::channel(None);
        let (own, own_receiver) = oneshot::channel();
        let link = Arc::new(Link::default());
        link.group.store(to.group);
        running.add(
            &id.key,
            Fetch {
                variant: id.variant.clone(),
                has_head: false,
                again,
                outcome: receiver.clone(),
                link: link.clone(),
            },
        );
        drop(running);
        let place = Place {
            id: id.clone(),
            link: link.clone(),
            running: self.running.clone(),
        };
        let waiters = Waiters { outcome, own };
        let fetcher = self.clone();
        let (request, to) = (without_body(request), to.clone());
        tokio::spawn(async move { fetcher.fetch(place, request, &to, waiters).await });
        Some(Waiting {
            outcome: receiver,
            link,
            own: Some(own_receiver),
            id: id.clone(),
            store: self.store.clone(),
            clock: self.clock.clone(),
            forms: self.forms.clone(),
        })
    }

    /// Whether a request still goes by the names that an object has been looked up
    /// by, and the store still has this state for it.
    fn is_as_found(&self, running: &Occupants, id: &ObjectId, state: Option<ObjectState>) -> bool {
        self.names_in(running, &id.key) == *id.variant.names() && self.store.state(id) == state
    }

    fn mark_used(&self, id: &ObjectId, to: &Destination) {
        let now = (self.clock)();
        self.store.mark_used(id, now, to.group);
    }

    /// Returns when the purge that runs for `key` is over, or at once when
    /// none does.
    pub async fn purge_is_over(&self, key: &Key) {
        let over = match self.running.lock().of_keys.get(key) {
            Some(Occupant::Purge(over)) => over.clone(),
            _ => return,
        };
        self::over(over).await;
    }

    /// Removes all objects that the key has, and cuts every fetch that runs for
    /// the key off from it. When this returns, the store has no object for the
    /// key, except those of fetches that started once all were removed. Such a
    /// fetch may start, and end, before this returns. Dropped before that, this
    /// still goes on to its end. What is remembered of the key is forgotten.
    ///
    /// After an error, which is logged, an object of the key is still there.
    pub async fn purge(&self, key: &Key) -> io::Result<()> {
        let (fetcher, key) = (self.clone(), key.clone());
        let purged = tokio::spawn(async move {
            let (_place, links) = loop {
                match fetcher.running.take_for_purge(&key) {
                    Ok(taken) => break taken,
                    Err(other) => over(other).await,
                }
            };
            for link in links {
                link.changes_are_over().await;
            }
            let removed = fetcher.store.remove_all(&key).await;
            removed.inspect_err(|error| log_not_removed(&key, error))
        });
        purged
            .await
            .unwrap_or_else(|error| Err(io::Error::other(error)))
    }

    /// Does what a fetch does. `client` is the request that started it, as the
    /// client sent it.
    async fn fetch(&self, place: Place, client: Request<()>, to: &Destination, waiters: Waiters) {
        let late = Instant::now() + to.late_after;
        // The store has logged an error.
        let object = self.store.read(&place.id).await.unwrap_or_default();
        let conditions = object.as_ref().map(|object| {
            let head = object.head();
            policy::revalidation_conditions(head.status, &head.headers)
        });
        let conditions = conditions.unwrap_or_default();
        let revalidated = object
            .as_ref()
            .filter(|_| !conditions.is_empty())
            .map(|object| Revalidated {
                headers: &object.head().headers,
                names: place.id.variant.names(),
                body_length: object.body_length(),
            });
        let mut request = fetch_request(&client);
        request.headers_mut().extend(conditions);
        let sent = {
            let mut sent = pin!(self.send_repeatable(request, to, revalidated));
            match timeout_at(late, &mut sent).await {
                Ok(sent) => sent,
                Err(_) => {
                    let served = self.served_on_failure(&place.id, (self.clock)());
                    waiters.tell(Outcome::Late { served });
                    sent.await
                }
            }
        };
        let answer = match sent {
            Ok(answer) => answer,
            Err((why, asked)) => {
                place.has_failed(FailedBy::Trouble(why.into()), asked);
                let served = self.fail(&place).await;
                drop(place);
                return waiters.tell(Outcome::NoResponse { why, served });
            }
        };
        self.note(&place, &answer, client.headers());
        let mut detail = answer.detail();
        let Answer {
            response,
            decision,
            from,
            ..
        } = answer;
        if let FetchDecision::Stored {
            times,
            coding,
            names,
        } = &decision
        {
            let id = ObjectId::of_request(place.id.key.clone(), names, client.headers());
            let written = self.write_head(&id, *times, *coding, &response).await;
            if let Ok(writer) = written {
                let outcome = Outcome::Stored {
                    object: writer.source(),
                    variant: id.variant.clone(),
                    from: from.clone(),
                };
                place.writes(&id.variant, || waiters.tell(outcome));
                let body = response.into_body();
                return self
                    .write_body(place, &id, writer, body, from, waiters)
                    .await;
            }
            detail = written.err();
        }
        if let FetchDecision::Refreshed(times) = decision
            && let Some(object) = object
        {
            let headers = response.into_parts().0.headers;
            return self
                .refresh(place, object, times, &headers, from, waiters)
                .await;
        }
        if decision == FetchDecision::Failed {
            let failure = Failure {
                status: response.status(),
                from: from.clone(),
            };
            place.has_failed(FailedBy::Status(failure.status), Some(from.clone()));
            let served = self.fail(&place).await;
            drop(place);
            let response = NotStored {
                response,
                detail,
                from,
            };
            return waiters.give(response, Outcome::Failed { failure, served });
        }
        if decision == FetchDecision::NotRefreshed {
            let body = object.and_then(|object| object.body_number());
            let is_removed = self.remove_body(&place, body).await;
            drop(place);
            return waiters.tell(if is_removed {
                Outcome::NotRefreshed { from }
            } else {
                Outcome::Nothing
            });
        }
        self.remove(&place).await;
        drop(place);
        let response = NotStored {
            response,
            detail,
            from,
        };
        let outcome = if detail == Some(NO_ROOM) {
            Outcome::NoRoom
        } else {
            Outcome::NotStored
        };
        waiters.give(response, outcome);
    }

    /// Notes what the response to a fetch means to what is remembered, unless the
    /// fetch is cut off. `request` are the headers of the one that started it, as
    /// the client sent them.
    fn note(&self, place: &Place, answer: &Answer, request: &HeaderMap) {
        let decision = policy::decide_memory(&answer.decision);
        if decision == MemoryDecision::Unchanged {
            return;
        }
        let ObjectId { key, variant } = &place.id;
        let mut running = self.running.lock();
        if place.link.is_cut() {
            return;
        }
        let unstored = &mut running.unstored;
        if let Some(recalled) = unstored.recall(key, request) {
            unstored.forget(&recalled);
        }
        if decision == MemoryDecision::Remembered {
            let variant = policy::remembered_variant(answer.vary.as_ref(), variant, request);
            unstored.remember(key, &variant, (self.clock)());
        }
    }

    /// Notes that a fetch has just failed, unless it is cut off. Gives the times of
    /// the object that is there, where it may be served now.
    async fn fail(&self, place: &Place) -> Option<Times> {
        let now = (self.clock)();
        let _change = place.link.change().await?;
        self.store.mark_failed(&place.id, now, place.link.trouble());
        self.served_on_failure(&place.id, now)
    }

    /// The times of an object, if it is there and may be served as a fetch is
    /// known at `now` to have failed or to be late.
    fn served_on_failure(&self, id: &ObjectId, now: SystemTime) -> Option<Times> {
        let times = self.store.state(id)?.times;
        times.is_served_on_failure(now).then_some(times)
    }

    /// Removes the object that a fetch was started for, unless that is cut off.
    /// An error is logged.
    async fn remove(&self, place: &Place) {
        if let Some(_change) = place.link.change().await
            && let Err(error) = self.store.remove(&place.id).await
        {
            log_not_removed(&place.id.key, &error);
        }
    }

    /// Removes the object that a fetch was started for where it still has the body
    /// with this number, which the revalidation asked about. Says whether the store
    /// does not have that body any more. An error is logged.
    async fn remove_body(&self, place: &Place, body: Option<u64>) -> bool {
        let Some(_change) = place.link.change().await else {
            return false;
        };
        let removed = self.store.remove_body(&place.id, body).await;
        if let Err(error) = &removed {
            log_not_removed(&place.id.key, error);
        }
        removed.is_ok()
    }

    /// Ends the body of the object that `id` names, and puts the object into the
    /// store unless the fetch is cut off. It waits for the form that it needs
    /// then.
    async fn end(&self, place: &Place, id: &ObjectId, writer: Writer) {
        let ended = match place.link.change().await {
            Some(_change) => {
                let link = place.link.clone();
                let group = move || link.group.load();
                let object = writer.source().reader();
                let ended = writer.end((self.clock)(), group).await;
                if ended.is_ok() {
                    self.forms.add(id, &object);
                }
                ended
            }
            None => writer.end_without_storing(),
        };
        if let Err(error) = ended {
            log_not_stored(&place.id.key, &error);
        }
    }

    /// Gives the object that the store has new times and the headers of a 304 laid
    /// over those of `object`, which the revalidation asked about, unless the fetch
    /// is cut off or the store has another body by now. The object keeps the forms
    /// that it may have by these headers. Those who wait learn of it before it is
    /// copied, where it has to be, and read the file that is there.
    async fn refresh(
        &self,
        place: Place,
        object: Reader,
        times: Times,
        headers: &HeaderMap,
        from: Authority,
        waiters: Waiters,
    ) {
        let mut headers = policy::refreshed_headers(&object.head().headers, headers);
        // The response that the body came with may have had none.
        if let Some(length) = object.body_length() {
            headers.insert(header::CONTENT_LENGTH, length.into());
        }
        let head = Head {
            times,
            status: object.head().status,
            headers,
        };
        let kept = |forms: &[Form]| policy::decide_kept_forms(head.status, &head.headers, forms);
        let link = place.link.clone();
        let group = move || link.group.load();
        let Some(change) = place.link.change().await else {
            return waiters.tell(Outcome::Nothing);
        };
        let now = (self.clock)();
        let (id, store) = (&place.id, &self.store);
        let refreshed = store.refresh(id, &object, &head, kept, now, group.clone());
        let refreshed = refreshed.await.unwrap_or_else(|error| {
            log_not_stored(&id.key, &error);
            Refresh::OtherBody
        });
        drop(change);
        let tell = |object: &Reader| {
            waiters.tell(Outcome::Refreshed {
                object: object.source(),
                from: from.clone(),
            });
        };
        match refreshed {
            Refresh::Done(refreshed) => {
                tell(&refreshed);
                self.forms.add(id, &refreshed);
            }
            Refresh::NeedsCopy(refreshed) => {
                tell(&refreshed);
                // One that is purged meanwhile is gone, and the copy of it too.
                let copied = store.refresh_by_copy(id, &object, &head, kept, now, group);
                match copied.await {
                    // The store sees to an object that cannot be read.
                    Ok(()) | Err(CopyError::NotRead(_)) => {}
                    Err(CopyError::NotWritten(error)) => log_not_stored(&id.key, &error),
                }
                self.forms.add(id, &refreshed);
            }
            Refresh::OtherBody => waiters.tell(Outcome::NotRefreshed { from }),
        }
    }

    /// Starts to store a response whose body has this coding, or gives the token of
    /// `Cache-Status` for why the store does not take it.
    async fn write_head(
        &self,
        id: &ObjectId,
        times: Times,
        coding: Coding,
        response: &Response<UpstreamBody>,
    ) -> Result<Writer, &'static str> {
        let mut headers = response.headers().clone();
        // The one that came may be missing or there twice.
        headers.remove(header::CONTENT_LENGTH);
        if let Some(length) = response.body().size_hint().exact() {
            headers.insert(header::CONTENT_LENGTH, length.into());
        }
        let head = Head {
            times,
            status: response.status(),
            headers,
        };
        let written = self.store.write(id, head, coding).await;
        written.map_err(|error| {
            log_not_stored(&id.key, &error);
            if is_no_room(&error) {
                NO_ROOM
            } else {
                "store-error"
            }
        })
    }

    /// Writes the body as it arrives and puts the object, which `id` names, into
    /// the store, unless the fetch is cut off. When the body does not come to its
    /// end, the store stays as it was. When it grows too large to be stored,
    /// `waiters` learn so, and the object that the fetch was started for is
    /// removed at the end.
    async fn write_body(
        &self,
        place: Place,
        id: &ObjectId,
        mut writer: Writer,
        mut body: UpstreamBody,
        from: Authority,
        waiters: Waiters,
    ) {
        let mut length = 0;
        let mut is_too_large = false;
        while let Some(frame) = body.frame().await {
            let written = match frame.map(Frame::into_data) {
                Ok(Ok(part)) => {
                    length += part.len() as u64;
                    if !is_too_large && length > self.largest_body {
                        is_too_large = true;
                        waiters.tell(Outcome::TooLarge {
                            object: writer.source(),
                            variant: id.variant.clone(),
                            from: from.clone(),
                        });
                    }
                    writer.write(part).await
                }
                // Trailers are not stored.
                Ok(Err(_)) => Ok(()),
                Err(trouble) => {
                    // Before those who read the file learn that it has no end.
                    place.has_failed(FailedBy::Trouble(trouble), Some(from));
                    self.fail(&place).await;
                    // A request that comes now is not to join.
                    drop(place);
                    return;
                }
            };
            if let Err(error) = written {
                log_not_stored(&place.id.key, &error);
                drop(place);
                return;
            }
        }
        if !is_too_large {
            return self.end(&place, id, writer).await;
        }
        // Before the readers learn of the end: a shutdown waits for them, and
        // not for a removal that comes after it.
        self.remove(&place).await;
        if let Err(error) = writer.end_without_storing() {
            log_not_stored(&place.id.key, &error);
        }
    }

    /// The client for the first try of a request that may reach the upstream twice.
    /// A connection that carried a HEAD is not used again: a body that the upstream
    /// sends to it would be taken for the next response. Nor is one on which a
    /// WebSocket was asked for.
    fn client_for(&self, request: &Request<()>) -> &Client<Connector, RequestBody> {
        if request.method() == Method::HEAD || asks_for_websocket(request) {
            &self.unpooled
        } else {
            &self.client
        }
    }

    /// Sends a request that may reach the upstream twice to the address where it
    /// begins, and to the next one that is up as long as a connection does not
    /// open or a response says that the server is unavailable. Gives the last
    /// response that came, or why the last address gave none, with that address,
    /// when no address gave one. When none is up, that is the reason of a
    /// connection that did not open, without an address. `revalidated` is the
    /// object that the conditions of a fetch are about, if it has any.
    async fn send_repeatable(
        &self,
        request: Request<()>,
        to: &Destination,
        revalidated: Option<Revalidated<'_>>,
    ) -> Result<Answer, (NoResponse, Option<Authority>)> {
        let mut given = Err((NoResponse::NotOpened, None));
        for listed in to.upstream.for_request() {
            let answer = self.send_to_one(&request, to, listed, revalidated).await;
            let goes_on = match &answer {
                Ok(answer) => policy::is_unavailable(answer.response.status()),
                Err(why) => why.is_before_the_request(),
            };
            let answer = answer.map_err(|why| (why, Some(listed.address.authority().clone())));
            if answer.is_ok() || given.is_err() {
                given = answer;
            }
            if !goes_on {
                break;
            }
        }
        given
    }

    /// Sends a request that may reach the upstream twice to this address, and
    /// once more on a new connection when the first one breaks before the head
    /// of a response has arrived.
    async fn send_to_one(
        &self,
        request: &Request<()>,
        to: &Destination,
        listed: &Listed,
        revalidated: Option<Revalidated<'_>>,
    ) -> Result<Answer, NoResponse> {
        let client = self.client_for(request);
        let send = async |client| {
            self.send_with(client, request, &mut None, to, listed, revalidated)
                .await
        };
        match send(client).await {
            Err(NoResponse::Broken) => send(&self.unpooled).await,
            result => result,
        }
    }

    /// Sends a request of a client to its upstream, with its body if it has
    /// one, and without the headers of the connection. A GET or a HEAD without
    /// a body is sent once more, on a new connection, when the first one breaks
    /// before the head of a response has arrived, and goes on to the next
    /// address as a fetch does. Any other request is sent on a connection of its own,
    /// never on one that was kept, which the upstream may close just then. It goes
    /// on to the next address, with its body, only when that does not open.
    ///
    /// A 101 answers only a request for a WebSocket, and has the upgrade of the
    /// connection to the upstream.
    pub async fn send(
        &self,
        request: Request<Incoming>,
        to: &Destination,
    ) -> Result<Answer, NoResponse> {
        if policy::is_repeatable(request.method(), request.headers()) {
            let answer = self.send_repeatable(request.map(|_| ()), to, None).await;
            return answer.map_err(|(why, _)| why);
        }
        let (head, body) = request.into_parts();
        let request = Request::from_parts(head, ());
        let mut body = Some(body);
        let mut given = Err(NoResponse::NotOpened);
        for listed in to.upstream.for_request() {
            given = self
                .send_with(&self.unpooled, &request, &mut body, to, listed, None)
                .await;
            let goes_on = matches!(given, Err(why) if why.is_before_the_request());
            if !goes_on || body.is_none() {
                break;
            }
        }
        given
    }

    /// Sends a request to this address with this client, and has it counted there.
    /// The address learns of a connection that did not open. `body` is taken, and is
    /// there again after such a connection, whole.
    async fn send_with(
        &self,
        client: &Client<Connector, RequestBody>,
        request: &Request<()>,
        body: &mut Option<Incoming>,
        to: &Destination,
        listed: &Listed,
        revalidated: Option<Revalidated<'_>>,
    ) -> Result<Answer, NoResponse> {
        let begin = Instant::now();
        let given = self
            .send_uncounted(client, request, body, to, listed, revalidated)
            .await;
        let result = given.as_ref().map(|answer| answer.response.status());
        let result = result.map_err(|why| *why);
        listed.address.counts.count(result, begin.elapsed());
        given
    }

    /// The same, but for the count.
    async fn send_uncounted(
        &self,
        client: &Client<Connector, RequestBody>,
        request: &Request<()>,
        body: &mut Option<Incoming>,
        to: &Destination,
        Listed {
            address,
            host: own_host,
            ..
        }: &Listed,
        revalidated: Option<Revalidated<'_>>,
    ) -> Result<Answer, NoResponse> {
        let asks_for_websocket = asks_for_websocket(request);
        let mut request = request.clone();
        let host = to.host.as_ref().unwrap_or(own_host).clone();
        request.headers_mut().insert(header::HOST, host);
        *request.uri_mut() = upstream_uri(address.authority(), request.uri());
        *request.version_mut() = Version::HTTP_11;
        let is_chunked = request.headers().contains_key(header::TRANSFER_ENCODING);
        remove_connection_headers(request.headers_mut());
        if is_chunked {
            // Without it hyper sends a GET without its body.
            request.headers_mut().insert(
                header::TRANSFER_ENCODING,
                HeaderValue::from_static("chunked"),
            );
        }
        if asks_for_websocket {
            add_websocket(request.headers_mut());
        }

        let codings = policy::accepted_codings(request.headers());
        let sent = (self.clock)();
        let (progress, on_its_way) = watch::channel(Progress::new());
        let (untouched, mut given_back) = oneshot::channel();
        let request = request.map(|()| RequestBody {
            incoming: body.take(),
            progress,
            untouched: Some(untouched),
        });
        let mut response = pin!(address.connecting(client.request(request)));
        let mut response = loop {
            let deadline = on_its_way.borrow().moved + to.head_timeout;
            match timeout_at(deadline, &mut response).await {
                Ok(Ok(response)) => break response,
                Ok(Err(error)) if error.is_connect() => {
                    *body = given_back.try_recv().ok();
                    address.did_not_open(&error);
                    return Err(if is_timeout(&error) {
                        NoResponse::NotOpenedInTime
                    } else {
                        NoResponse::NotOpened
                    });
                }
                Ok(Err(error)) if is_unreadable_head(&error) => {
                    return Err(NoResponse::UnreadableHead);
                }
                Ok(Err(_)) => {
                    return Err(match on_its_way.borrow().body {
                        BodyState::Failed(why) => why,
                        BodyState::Moves | BodyState::Awaited => NoResponse::Broken,
                    });
                }
                Err(_) if on_its_way.borrow().moved + to.head_timeout > deadline => {}
                Err(_) => {
                    return Err(match on_its_way.borrow().body {
                        BodyState::Failed(why) => why,
                        BodyState::Awaited => NoResponse::ClientStoodStill,
                        BodyState::Moves => NoResponse::NotInTime,
                    });
                }
            }
        };
        let arrived = (self.clock)();
        let is_switched = response.status() == StatusCode::SWITCHING_PROTOCOLS;
        if is_switched && !(asks_for_websocket && policy::upgrades_to_websocket(response.headers()))
        {
            return Err(NoResponse::SwitchedProtocol);
        }
        if has_unknown_coding(response.headers()) {
            return Err(NoResponse::UnknownCoding);
        }
        let (status, headers) = (response.status(), response.headers());
        let asked = Asked {
            codings,
            revalidated,
        };
        let decision = policy::decide_fetch(
            sent,
            arrived,
            status,
            headers,
            asked,
            to.times,
            self.largest_body,
        );
        let vary = Names::of_vary(headers);
        *response.version_mut() = Version::HTTP_11;
        remove_connection_headers(response.headers_mut());
        if is_switched {
            add_websocket(response.headers_mut());
        }
        add_date(response.headers_mut(), arrived);
        let response = response.map(|incoming| UpstreamBody {
            incoming,
            longest_pause: to.body_timeout,
            timeout: None,
        });
        Ok(Answer {
            response,
            decision,
            vary,
            from: address.authority().clone(),
        })
    }
}

/// What runs for a key.
enum Occupant {
    /// The fetches for its objects, of which there is at least one. Those with
    /// the head of a response that is stored are in the order in which the heads
    /// came.
    Fetches(Vec<Fetch>),
    /// A purge, next to which no fetch runs. Its sender is dropped when it is
    /// over.
    Purge(watch::Receiver<()>),
}

/// A fetch that a request may join.
struct Fetch {
    /// Which object of the key it is for: the one that it was started for, and the
    /// one that it writes once it has the head of a response that is stored.
    variant: Variant,
    /// Whether it has such a head.
    has_head: bool,
    /// What was remembered of the request that started it. `None` where that was
    /// nothing, and where the request had an object.
    again: Option<Recalled>,
    outcome: watch::Receiver<Option<Outcome>>,
    link: Arc<Link>,
}

impl Fetch {
    /// Whether it has told of a file that it writes.
    fn has_file(&self) -> bool {
        matches!(
            *self.outcome.borrow(),
            Some(Outcome::Stored { .. } | Outcome::TooLarge { .. })
        )
    }
}

#[derive(Default)]
struct Occupants {
    of_keys: HashMap<Key, Occupant>,
    /// It is here so that a request that looks at it, a fetch that has a head and
    /// a purge each see it together with what runs.
    unstored: Unstored,
}

impl Occupants {
    /// The fetches that run for `key`: none while a purge does.
    fn fetches(&self, key: &Key) -> &[Fetch] {
        match self.of_keys.get(key) {
            Some(Occupant::Fetches(fetches)) => fetches,
            Some(Occupant::Purge(_)) | None => &[],
        }
    }

    /// The fetch that a request for this object joins. Where there are several,
    /// that is one whose head has come, if there is one.
    fn fetch_for(&self, id: &ObjectId) -> Option<&Fetch> {
        // A head puts its fetch at the end, and none starts for the object then.
        let mut fetches = self.fetches(&id.key).iter().rev();
        fetches.find(|fetch| fetch.variant == id.variant)
    }

    /// The names of what is written by the fetch for `key` whose head came last,
    /// or `None` where none has the head of a response that is stored.
    fn names_of_head(&self, key: &Key) -> Option<Names> {
        let mut fetches = self.fetches(key).iter().rev();
        let last = fetches.find(|fetch| fetch.has_head)?;
        Some(last.variant.names().clone())
    }

    /// Whether a fetch for `key` waits for its head that asks again about some of
    /// this.
    fn asks_again(&self, key: &Key, recalled: &Recalled) -> bool {
        self.fetches(key).iter().any(|fetch| {
            let again = fetch.again.as_ref().filter(|_| !fetch.has_head);
            again.is_some_and(|again| again.shares_one_with(recalled))
        })
    }

    /// Adds a fetch for an object of `key`, for which no purge runs.
    fn add(&mut self, key: &Key, fetch: Fetch) {
        match self.of_keys.get_mut(key) {
            Some(Occupant::Fetches(fetches)) => fetches.push(fetch),
            _ => {
                let fetches = Occupant::Fetches(vec![fetch]);
                self.of_keys.insert(key.clone(), fetches);
            }
        }
    }
}

/// What runs for the keys, and what is remembered of them.
#[derive(Default)]
struct Running(Mutex<Occupants>);

impl Running {
    fn lock(&self) -> MutexGuard<'_, Occupants> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes the place of `key` for a purge, forgets what is remembered of it, and
    /// cuts off every fetch that runs for it, whose links this gives too. When
    /// another purge has it, this gives what tells that that one is over.
    fn take_for_purge(
        self: &Arc<Self>,
        key: &Key,
    ) -> Result<(PurgePlace, Vec<Arc<Link>>), watch::Receiver<()>> {
        let mut running = self.lock();
        if let Some(Occupant::Purge(other)) = running.of_keys.get(key) {
            return Err(other.clone());
        }
        let fetches = running.fetches(key).iter();
        let links: Vec<_> = fetches.map(|fetch| fetch.link.clone()).collect();
        for link in &links {
            link.cut();
        }
        let (is_over, receiver) = watch::channel(());
        running
            .of_keys
            .insert(key.clone(), Occupant::Purge(receiver));
        running.unstored.forget_key(key);
        let place = PurgePlace {
            key: key.clone(),
            running: self.clone(),
            _is_over: is_over,
        };
        Ok((place, links))
    }
}

/// Returns when the purge that has the sender is over.
async fn over(mut purge: watch::Receiver<()>) {
    // Nothing is sent: it returns when the sender is dropped.
    let _ = purge.changed().await;
}

/// The place of a fetch among what runs. A request that comes after it is
/// dropped starts another.
struct Place {
    /// The object that the fetch was started for.
    id: ObjectId,
    link: Arc<Link>,
    running: Arc<Running>,
}

impl Place {
    /// Makes the fetch the one for this object of its key, which it writes from
    /// the head of a response on, and tells those who wait with `tell`. Both are
    /// one moment for a request that joins: it learns nothing that the fetch has
    /// told of the object that it was started for.
    fn writes(&self, variant: &Variant, tell: impl FnOnce()) {
        let mut running = self.running.lock();
        if let Some(Occupant::Fetches(fetches)) = running.of_keys.get_mut(&self.id.key)
            && let Some(at) = fetches.iter().position(|fetch| self.is_of(fetch))
        {
            let fetch = fetches.remove(at);
            fetches.push(Fetch {
                variant: variant.clone(),
                has_head: true,
                ..fetch
            });
        }
        tell();
    }

    fn is_of(&self, fetch: &Fetch) -> bool {
        Arc::ptr_eq(&fetch.link, &self.link)
    }

    /// Notes how the fetch has failed, for the log. `asked` is the address that
    /// was asked last, if one was.
    fn has_failed(&self, by: FailedBy, asked: Option<Authority>) {
        let key = self.id.key.clone();
        let _ = self.link.failed.set(FailedFetch { key, by, asked });
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut running = self.running.lock();
        // Once it is cut, it is not among them.
        if let Some(Occupant::Fetches(fetches)) = running.of_keys.get_mut(&self.id.key) {
            fetches.retain(|fetch| !self.is_of(fetch));
            if fetches.is_empty() {
                running.of_keys.remove(&self.id.key);
            }
        }
    }
}

/// The place of a purge among what runs. No fetch starts for the key until it
/// is dropped.
struct PurgePlace {
    key: Key,
    running: Arc<Running>,
    _is_over: watch::Sender<()>,
}

impl Drop for PurgePlace {
    fn drop(&mut self) {
        self.running.lock().of_keys.remove(&self.key);
    }
}

/// How a fetch failed.
#[derive(Clone, Copy, PartialEq, Eq)]
enum FailedBy {
    /// No response came, or not the whole body of one.
    Trouble(Trouble),
    /// The upstream gave a response with a status that says so.
    Status(StatusCode),
}

/// What the log says of a fetch that failed.
struct FailedFetch {
    key: Key,
    by: FailedBy,
    asked: Option<Authority>,
}

/// The fetch that a request has waited for, as the line of the request in the log
/// is to go with what the log says of the fetch.
#[derive(Clone)]
pub struct Followed(Arc<Link>);

impl Followed {
    /// Why the fetch gave no response or no whole body. `None` as long as it has
    /// not failed so.
    pub fn trouble(&self) -> Option<Trouble> {
        self.0.trouble()
    }

    /// Notes that the line of a request says this. A fetch that fails so, before
    /// this or after it, has no warning of its own then.
    pub fn is_told(&self, trouble: Option<Trouble>, status: Option<StatusCode>) {
        let trouble = trouble.map(FailedBy::Trouble);
        let told = trouble.into_iter().chain(status.map(FailedBy::Status));
        let mut known = self.0.told.lock().unwrap_or_else(PoisonError::into_inner);
        for by in told {
            if !known.contains(&by) {
                known.push(by);
            }
        }
    }
}

/// What ties a fetch to its key until a purge cuts it. The fetch has it, and so
/// does everyone who waits for it or [follows](Followed) it. Once all of them are
/// gone, a failure that no request has told is logged.
#[derive(Default)]
struct Link {
    /// Changes only under the lock of what runs, when the purge takes the place
    /// of the fetches.
    is_cut: AtomicBool,
    /// Held while the fetch changes the store.
    changing: sync::Mutex<()>,
    /// That of the route of the last request that started or joined the fetch.
    /// It is read as the object that is written goes into the index. A request
    /// sets it before it marks the object that is there, so one that joins too
    /// late for that marks the new object.
    group: AtomicQuotaGroup,
    failed: OnceLock<FailedFetch>,
    /// What the lines of requests have said, each once.
    told: Mutex<Vec<FailedBy>>,
}

impl Drop for Link {
    fn drop(&mut self) {
        let Some(FailedFetch { key, by, asked }) = self.failed.take() else {
            return;
        };
        let told = self.told.get_mut().unwrap_or_else(PoisonError::into_inner);
        if told.contains(&by) {
            return;
        }
        let (host, path) = Key::host_and_path(key.as_str()).unwrap_or_default();
        let (trouble, status) = match by {
            FailedBy::Trouble(trouble) => (Some(trouble.word()), None),
            FailedBy::Status(status) => (None, Some(status.as_u16())),
        };
        tracing::warn!(
            host,
            path,
            status,
            upstream = asked.as_ref().map(Authority::as_str),
            error = trouble,
            "a fetch failed"
        );
    }
}

impl Link {
    /// Why the fetch gave no response or no whole body.
    fn trouble(&self) -> Option<Trouble> {
        match self.failed.get()?.by {
            FailedBy::Trouble(trouble) => Some(trouble),
            FailedBy::Status(_) => None,
        }
    }

    fn is_cut(&self) -> bool {
        self.is_cut.load(Ordering::Acquire)
    }

    /// Lets no other change begin. One may still be in progress.
    fn cut(&self) {
        self.is_cut.store(true, Ordering::Release);
    }

    /// Lets the fetch change the store until what this gives is dropped, or
    /// gives `None` when it is cut off.
    async fn change(&self) -> Option<sync::MutexGuard<'_, ()>> {
        let changing = self.changing.lock().await;
        (!self.is_cut()).then_some(changing)
    }

    /// Returns, once it is cut, when the last change is over.
    async fn changes_are_over(&self) {
        drop(self.changing.lock().await);
    }
}

/// What everyone who waits for a fetch learns of it. What it tells later takes
/// the place of what it told before. `from` is the address that gave the
/// response of the upstream.
#[derive(Clone)]
enum Outcome {
    /// The object is written, or it was. It is this one of its key, which some of
    /// those who wait may not have asked for.
    Stored {
        object: Source,
        variant: Variant,
        from: Authority,
    },
    /// The same, and its body is too large to be stored.
    TooLarge {
        object: Source,
        variant: Variant,
        from: Authority,
    },
    /// A 304 has refreshed the object. This is the one that the store had then, with
    /// its new head.
    Refreshed { object: Source, from: Authority },
    /// A 304 has come for a body that the store does not have any more.
    NotRefreshed { from: Authority },
    /// The fetch is late, and still runs. `served` are the times of the object
    /// that was there when that was known, if it could be served then. It may be
    /// served from then on, and any other that the store has by its own times.
    Late { served: Option<Times> },
    /// The upstream gave a response that says that it failed. That goes to the
    /// request that started the fetch where it gets no object.
    Failed {
        failure: Failure,
        served: Option<Times>,
    },
    /// The upstream gave no response.
    NoResponse {
        why: NoResponse,
        served: Option<Times>,
    },
    /// There is no object to give. The response goes to the request that
    /// started the fetch.
    NotStored,
    /// The same, as there was no room to store the response.
    NoRoom,
    /// There is neither an object nor a response to give.
    Nothing,
}

/// The requests that wait for a fetch, as it sees them.
struct Waiters {
    outcome: watch::Sender<Option<Outcome>>,
    /// Takes a response that is not stored, for the request that started the
    /// fetch.
    own: oneshot::Sender<NotStored>,
}

impl Waiters {
    fn tell(&self, outcome: Outcome) {
        self.outcome.send_replace(Some(outcome));
    }

    /// Gives a response that is not stored to the request that started the
    /// fetch, if that one still waits, and tells everyone `outcome`.
    fn give(self, response: NotStored, outcome: Outcome) {
        let _ = self.own.send(response);
        self.outcome.send_replace(Some(outcome));
    }
}

/// A request that waits for a fetch.
pub struct Waiting {
    outcome: watch::Receiver<Option<Outcome>>,
    link: Arc<Link>,
    /// Gives a response that is not stored, to the request that started the
    /// fetch.
    own: Option<oneshot::Receiver<NotStored>>,
    /// The object that the request has joined the fetch for.
    id: ObjectId,
    store: Store,
    clock: Clock,
    forms: Queue,
}

impl Waiting {
    /// Whether another request started the fetch.
    pub fn has_joined(&self) -> bool {
        self.own.is_none()
    }

    /// What says how the fetch fails.
    pub fn followed(&self) -> Followed {
        Followed(self.link.clone())
    }

    /// Waits for what the fetch gives to the request that waits, which has these
    /// headers, as the client sent them. An object that was purged since is not
    /// given: what the upstream sent for it is, and else nothing.
    ///
    /// An object that the fetch stores is given to a request that has the values
    /// of it. Any other object is the one that all who wait have asked for. When
    /// the fetch has failed or is late, that is the one that the store has at that
    /// moment, whatever it had when the fetch began. So it is after a 304. Where the
    /// store has another body by then than the one that this was for, that is given
    /// where it may be served without a fetch, and nothing otherwise.
    ///
    /// Where no form of an object answers the request, that one is given
    /// nothing if the fetch stored or refreshed the object. After a failure and
    /// while the fetch is late the object counts as absent for it: it waits on
    /// while the fetch is late, and gets what a failure gives without an object.
    pub async fn fetched(mut self, request: &HeaderMap) -> Result<Fetched, NoResponse> {
        loop {
            let told = self.outcome.wait_for(Option::is_some).await;
            let Some(outcome) = told.ok().and_then(|outcome| outcome.clone()) else {
                return Err(NoResponse::Broken);
            };
            let is_purged = self.link.is_cut();
            let stored = |object: Source, variant: Variant, detail, from| {
                let id = ObjectId::of_request(self.id.key.clone(), variant.names(), request);
                if id.variant != variant {
                    return Fetched::OfOtherValues;
                }
                let object = Answering::of(object.reader(), &id, request, &self.forms);
                object.map_or(Fetched::Unanswered, |object| Fetched::Stored {
                    object,
                    detail,
                    from,
                })
            };
            return Ok(match outcome {
                Outcome::Stored {
                    object,
                    variant,
                    from,
                } => stored(object, variant, is_purged.then_some("purged"), from),
                Outcome::TooLarge {
                    object,
                    variant,
                    from,
                } => {
                    let detail = Some(NotStoredReason::TooLarge.token());
                    stored(object, variant, detail, from)
                }
                Outcome::Refreshed { object, from } => {
                    let reader = object.reader();
                    let is_stored = self.store.body_number(&self.id) == reader.body_number();
                    let found = if is_stored {
                        self.answered(reader, request)
                    } else {
                        self.found_without_a_fetch(request).await
                    };
                    Self::refreshed(found, is_stored, from)
                }
                Outcome::NotRefreshed { from } => {
                    Self::refreshed(self.found_without_a_fetch(request).await, false, from)
                }
                Outcome::Late { served } => match self.found_on_failure(served, request).await {
                    // What the fetch gives goes before what it brought into the
                    // store meanwhile.
                    _ if !self.is_late() => continue,
                    Found::Object(object) => Fetched::Stale {
                        object,
                        failure: None,
                        trouble: Some(Trouble::HeadTimeout),
                    },
                    Found::Unanswered | Found::Nothing => {
                        let changed = self.outcome.changed().await;
                        changed.map_err(|_| NoResponse::Broken)?;
                        continue;
                    }
                },
                Outcome::Failed { failure, served } => {
                    match (self.found_on_failure(served, request).await, self.own) {
                        (Found::Object(object), _) => Fetched::Stale {
                            object,
                            failure: Some(failure),
                            trouble: None,
                        },
                        (_, Some(own)) => Self::own_response(own).await?,
                        (Found::Unanswered, None) => Fetched::Unanswered,
                        (Found::Nothing, None) => Fetched::Nothing,
                    }
                }
                Outcome::NoResponse { why, served } => {
                    match self.found_on_failure(served, request).await {
                        Found::Object(object) => Fetched::Stale {
                            object,
                            failure: None,
                            trouble: Some(why.into()),
                        },
                        Found::Unanswered | Found::Nothing => return Err(why),
                    }
                }
                Outcome::NotStored => match self.own {
                    Some(own) => Self::own_response(own).await?,
                    None => Fetched::Nothing,
                },
                Outcome::NoRoom => match self.own {
                    Some(own) => Self::own_response(own).await?,
                    None => Fetched::NoRoom,
                },
                Outcome::Nothing => Fetched::Nothing,
            });
        }
    }

    /// Whether the fetch is late and has told of nothing else.
    fn is_late(&self) -> bool {
        matches!(*self.outcome.borrow(), Some(Outcome::Late { .. }))
    }

    /// The object that the store has now for the request, where that may be served
    /// as the fetch has failed or is late: the one with the times `served`, and one
    /// that may be served by its own.
    async fn found_on_failure(&self, served: Option<Times>, request: &HeaderMap) -> Found {
        let is_served =
            |times: Times| Some(times) == served || times.is_served_on_failure((self.clock)());
        self.found(is_served, request).await
    }

    /// The object that the store has now for the request, where one that is looked
    /// up may be served without waiting for a fetch.
    async fn found_without_a_fetch(&self, request: &HeaderMap) -> Found {
        let failed = self.store.state(&self.id).and_then(|state| state.failed);
        let is_served = |times: Times| {
            let state = ObjectState { times, failed };
            policy::decide_object(&state, (self.clock)()) != ObjectDecision::NeedsFetch
        };
        self.found(is_served, request).await
    }

    /// The object that the store has now for the request, where one with its times
    /// is served.
    async fn found(&self, is_served: impl Fn(Times) -> bool, request: &HeaderMap) -> Found {
        // The store has logged an error.
        let reader = self.store.read(&self.id).await.unwrap_or_default();
        let reader = reader.filter(|reader| is_served(reader.head().times));
        reader.map_or(Found::Nothing, |reader| self.answered(reader, request))
    }

    /// An object for the request, unless it was purged. That is looked at once the
    /// object is there: a purge cuts the fetch off before it removes the object.
    fn answered(&self, reader: Reader, request: &HeaderMap) -> Found {
        if self.link.is_cut() {
            return Found::Nothing;
        }
        Answering::of(reader, &self.id, request, &self.forms)
            .map_or(Found::Unanswered, Found::Object)
    }

    /// What a request gets after a 304 from this address. `is_stored` says whether
    /// what was found is the object that this refreshed.
    fn refreshed(found: Found, is_stored: bool, from: Authority) -> Fetched {
        match found {
            Found::Object(object) => Fetched::Refreshed {
                object,
                is_stored,
                from,
            },
            Found::Unanswered => Fetched::Unanswered,
            Found::Nothing => Fetched::Nothing,
        }
    }

    async fn own_response(own: oneshot::Receiver<NotStored>) -> Result<Fetched, NoResponse> {
        let response = own.await.map_err(|_| NoResponse::Broken)?;
        Ok(Fetched::NotStored(response))
    }
}

/// What the store has for a request that waits.
enum Found {
    Object(Answering),
    /// An object of which no form answers the request.
    Unanswered,
    /// None that may be served.
    Nothing,
}

/// How far the body of a request has come.
struct Progress {
    /// When it last moved, or when the request began.
    moved: Instant,
    body: BodyState,
}

impl Progress {
    fn new() -> Self {
        Self {
            moved: Instant::now(),
            body: BodyState::Moves,
        }
    }
}

/// What the client has to do with a body that does not move.
#[derive(Clone, Copy)]
enum BodyState {
    /// Nothing: all that was asked of it has come.
    Moves,
    /// More was asked of it.
    Awaited,
    /// It ended the body before its time.
    Failed(NoResponse),
}

/// The body of a request on its way to the upstream. It tells its progress.
/// Dropped before anything was read from it, it gives back what came from the
/// client.
struct RequestBody {
    incoming: Option<Incoming>,
    progress: watch::Sender<Progress>,
    /// `None` once something was to be read.
    untouched: Option<oneshot::Sender<Incoming>>,
}

impl Drop for RequestBody {
    fn drop(&mut self) {
        if let (Some(untouched), Some(incoming)) = (self.untouched.take(), self.incoming.take()) {
            let _ = untouched.send(incoming);
        }
    }
}

impl HttpBody for RequestBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        self.untouched = None;
        let Some(incoming) = &mut self.incoming else {
            return Poll::Ready(None);
        };
        let Poll::Ready(frame) = Pin::new(incoming).poll_frame(cx) else {
            let wait = |progress: &mut Progress| progress.body = BodyState::Awaited;
            self.progress.send_modify(wait);
            return Poll::Pending;
        };
        self.progress.send_replace(Progress {
            moved: Instant::now(),
            body: match &frame {
                Some(Err(error)) => BodyState::Failed(why_body_failed(error)),
                _ => BodyState::Moves,
            },
        });
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.incoming.as_ref().is_none_or(HttpBody::is_end_stream)
    }

    fn size_hint(&self) -> SizeHint {
        match &self.incoming {
            Some(incoming) => incoming.size_hint(),
            None => SizeHint::with_exact(0),
        }
    }
}

/// Why the body of a request came to no end.
fn why_body_failed(error: &hyper::Error) -> NoResponse {
    let source = error.source().and_then(|source| source.downcast_ref());
    match source.map(io::Error::kind) {
        Some(io::ErrorKind::InvalidData | io::ErrorKind::InvalidInput) => {
            NoResponse::UnreadableBody
        }
        _ => NoResponse::ClientLeft,
    }
}

/// The body of a response from an upstream. It fails when it stands still for
/// too long.
pub struct UpstreamBody {
    incoming: Incoming,
    /// How long it may stand still.
    longest_pause: Duration,
    /// Set while the upstream is waited for.
    timeout: Option<Pin<Box<Sleep>>>,
}

impl HttpBody for UpstreamBody {
    type Data = Bytes;
    type Error = Trouble;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        if let Poll::Ready(frame) = Pin::new(&mut self.incoming).poll_frame(cx) {
            self.timeout = None;
            return Poll::Ready(frame.map(|frame| frame.map_err(|_| Trouble::BodyBroken)));
        }
        let longest_pause = self.longest_pause;
        let timeout = self
            .timeout
            .get_or_insert_with(|| Box::pin(sleep(longest_pause)));
        ready!(timeout.as_mut().poll(cx));
        Poll::Ready(Some(Err(Trouble::BodyTimeout)))
    }

    fn is_end_stream(&self) -> bool {
        self.incoming.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.incoming.size_hint()
    }
}

/// A GET with the target and the headers of `request`.
fn without_body<B>(request: &Request<B>) -> Request<()> {
    let mut get = Request::new(());
    *get.uri_mut() = request.uri().clone();
    *get.headers_mut() = request.headers().clone();
    get
}

/// The request that a fetch sends when the one of `client` starts it. It asks for
/// the codings that this accepts.
fn fetch_request(client: &Request<()>) -> Request<()> {
    let mut fetch = client.clone();
    let headers = fetch.headers_mut();
    ask_for(headers, policy::decide_asked_codings(headers));
    for name in &CONDITIONS {
        headers.remove(name);
    }
    fetch
}

/// Has a request without a body ask for these codings, whatever it asked for
/// before. The headers of its connection are removed.
pub fn ask_for(headers: &mut HeaderMap, codings: AskedCodings) {
    // First, as `Connection` may name what is added.
    remove_connection_headers(headers);
    let codings = HeaderValue::from_static(codings.accept_encoding());
    headers.insert(header::ACCEPT_ENCODING, codings);
}

fn log_not_removed(key: &Key, error: &io::Error) {
    tracing::warn!(
        "cannot remove the object of {}: {error}",
        key.without_query()
    );
}

/// Logs why an object is not stored, unless that is for lack of room: the store has
/// one line for all of these.
fn log_not_stored(key: &Key, error: &io::Error) {
    if is_no_room(error) {
        return;
    }
    tracing::warn!(
        "cannot store the object of {}: {error}",
        key.without_query()
    );
}

fn upstream_uri(address: &Authority, uri: &Uri) -> Uri {
    let path_and_query = uri
        .path_and_query()
        .cloned()
        .unwrap_or_else(|| PathAndQuery::from_static("/"));
    Uri::builder()
        .scheme(Scheme::HTTP)
        .authority(address.clone())
        .path_and_query(path_and_query)
        .build()
        .expect("a scheme, an authority and a path make a URI")
}

fn is_timeout(error: &legacy::Error) -> bool {
    iter::successors(error.source(), |&error| error.source())
        .filter_map(|error| error.downcast_ref::<io::Error>())
        .any(|error| error.kind() == io::ErrorKind::TimedOut)
}

fn is_unreadable_head(error: &legacy::Error) -> bool {
    error
        .source()
        .and_then(|error| error.downcast_ref::<hyper::Error>())
        .is_some_and(hyper::Error::is_parse)
}

/// Whether `Transfer-Encoding` is there and says anything but a single
/// `chunked`, which is the only coding that hyper takes off a body. An empty
/// element of its list counts as a coding: hyper does not skip it.
pub fn has_unknown_coding(headers: &HeaderMap) -> bool {
    let mut codings = headers
        .get_all(header::TRANSFER_ENCODING)
        .iter()
        .flat_map(|value| value.as_bytes().split(|&b| b == b','))
        .map(<[u8]>::trim_ascii);
    match (codings.next(), codings.next()) {
        (None, _) => false,
        (Some(coding), None) => !coding.eq_ignore_ascii_case(b"chunked"),
        (Some(_), Some(_)) => true,
    }
}

/// Adds `now` as the `Date` of a response that has none.
pub fn add_date(headers: &mut HeaderMap, now: SystemTime) {
    headers.entry(header::DATE).or_insert_with(|| {
        HeaderValue::from_str(&httpdate::fmt_http_date(now)).expect("a date is visible ASCII")
    });
}

fn asks_for_websocket(request: &Request<()>) -> bool {
    policy::asks_for_websocket(request.method(), request.version(), request.headers())
}

/// Adds the headers of the connection with which a request asks for a WebSocket
/// and a 101 agrees to it.
fn add_websocket(headers: &mut HeaderMap) {
    headers.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
    headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
}

fn remove_connection_headers(headers: &mut HeaderMap) {
    let named: Vec<HeaderName> = headers
        .get_all(header::CONNECTION)
        .iter()
        .flat_map(|value| value.as_bytes().split(|&b| b == b','))
        .filter_map(|name| HeaderName::from_bytes(name.trim_ascii()).ok())
        .filter(|name| name != header::HOST)
        .collect();
    for name in named.iter().chain(&CONNECTION_HEADERS) {
        headers.remove(name);
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::{pending, ready},
        sync::atomic::AtomicUsize,
        sync::mpsc,
        time::SystemTime,
    };

    use http_body_util::Empty;
    use hyper::{server::conn::http1, service::service_fn};
    use hyper_util::rt::TokioIo;
    use tempfile::TempDir;
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream, duplex},
        net::TcpListener,
        runtime,
        task::{self, spawn_blocking, yield_now},
        time,
    };

    use crate::{
        config::Upstream,
        resolver::script::{FAILS, HANGS, Script, gives, is_about},
        store::Addition,
        upstream::Upstreams,
    };

    use super::*;

    /// The body of a request as a server gets it. Dropping the stream closes the
    /// connection.
    async fn incoming(text: &str) -> (Incoming, DuplexStream) {
        let (mut client, server) = duplex(1024);
        let (sender, mut bodies) = sync::mpsc::unbounded_channel();
        let service = service_fn(move |request: Request<Incoming>| {
            sender.send(request.into_body()).unwrap();
            pending::<io::Result<Response<Empty<Bytes>>>>()
        });
        tokio::spawn(http1::Builder::new().serve_connection(TokioIo::new(server), service));
        let length = text.len();
        let request =
            format!("POST / HTTP/1.1\r\nhost: a\r\ncontent-length: {length}\r\n\r\n{text}");
        client.write_all(request.as_bytes()).await.unwrap();
        (bodies.recv().await.unwrap(), client)
    }

    #[tokio::test]
    async fn a_body_comes_back_whole_unless_something_was_read() {
        let on_its_way = |incoming| {
            let (untouched, given_back) = oneshot::channel();
            let body = RequestBody {
                incoming: Some(incoming),
                progress: watch::channel(Progress::new()).0,
                untouched: Some(untouched),
            };
            (body, given_back)
        };
        let (body, _client) = incoming("some text").await;
        let (body, mut given_back) = on_its_way(body);
        assert!(!body.is_end_stream());
        assert_eq!(body.size_hint().exact(), Some(9));
        drop(body);
        let body = given_back.try_recv().expect("nothing was read");

        let (mut body, mut given_back) = on_its_way(body);
        let read = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(read, "some text");
        drop(body);
        assert!(given_back.try_recv().is_err(), "something was read");
    }

    /// The object without names of the key with this path.
    fn id(path: &str) -> ObjectId {
        ObjectId::without_names(Key::new("www.example.com", path))
    }

    /// The variant of the key with the path `/` for this value of `Origin`.
    fn variant(value: &'static str) -> ObjectId {
        let names = Names::of_vary(&header_map(&[("vary", "origin")])).unwrap();
        let request = header_map(&[("origin", value)]);
        ObjectId::of_request(id("/").key, &names, &request)
    }

    /// Opens a store that has room for everything.
    fn open(dir: &TempDir, now: SystemTime) -> Store {
        let coding = |_: &Head| Some(Coding::Identity);
        let opened = Store::open(
            dir.path(),
            u64::MAX,
            now,
            &[],
            |_| None,
            coding,
            |_, _| None::<()>,
        );
        opened.unwrap().0
    }

    /// A head that is a 200 with these times and no headers.
    fn head(times: Times) -> Head {
        Head {
            times,
            status: StatusCode::OK,
            headers: HeaderMap::new(),
        }
    }

    /// The times of an object that is past all of them at `now`.
    fn over_at(now: SystemTime) -> Times {
        Times {
            born: now,
            fresh: now,
            while_revalidate: now,
            if_error: now,
            keep: now,
        }
    }

    /// Those of an object that is stale at `now` and is served on a failure.
    fn served_on_failure(now: SystemTime) -> Times {
        Times {
            if_error: now + Duration::from_secs(60),
            ..over_at(now)
        }
    }

    #[tokio::test]
    async fn who_learns_after_a_purge_what_a_fetch_gave_gets_no_purged_object() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = open(&dir, now);
        let id = id("/");
        put(&store, &id, served_on_failure(now), "old").await;
        let writer = store
            .write(&id, head(over_at(now)), Coding::Identity)
            .await
            .unwrap();
        let object = writer.source();
        let refreshed = store.read(&id).await.unwrap().unwrap().source();
        let from = Authority::from_static("192.0.2.10:8080");
        let failure = Failure {
            status: StatusCode::BAD_GATEWAY,
            from: from.clone(),
        };
        for (outcome, before, after) in [
            (
                Outcome::Stored {
                    object: object.clone(),
                    variant: Variant::default(),
                    from: from.clone(),
                },
                "stored",
                "purged",
            ),
            (
                Outcome::TooLarge {
                    object: object.clone(),
                    variant: Variant::default(),
                    from: from.clone(),
                },
                "too-large",
                "too-large",
            ),
            (
                Outcome::Refreshed {
                    object: refreshed,
                    from: from.clone(),
                },
                "refreshed",
                "nothing",
            ),
            (
                Outcome::Failed {
                    failure,
                    served: None,
                },
                "stale",
                "nothing",
            ),
            (Outcome::Nothing, "nothing", "nothing"),
            (Outcome::NoRoom, "no room", "no room"),
        ] {
            for (is_cut, expected) in [(false, before), (true, after)] {
                let (_sender, receiver) = watch::channel(Some(outcome.clone()));
                let link = Arc::new(Link::default());
                if is_cut {
                    link.cut();
                }
                let waiting = waiting(&store, now, &id, receiver, link);
                let (got, named) = match waiting.fetched(&HeaderMap::new()).await {
                    Ok(Fetched::Stored { detail, from, .. }) => {
                        (detail.unwrap_or("stored"), Some(from))
                    }
                    Ok(Fetched::Refreshed { from, .. }) => ("refreshed", Some(from)),
                    Ok(Fetched::Stale { failure, .. }) => ("stale", failure.map(|by| by.from)),
                    Ok(Fetched::Nothing) => ("nothing", None),
                    Ok(Fetched::NoRoom) => ("no room", None),
                    Ok(Fetched::NotStored(_) | Fetched::Unanswered | Fetched::OfOtherValues)
                    | Err(_) => ("something else", None),
                };
                assert_eq!(got, expected, "{before}, purged: {is_cut}");
                let has_none = matches!(got, "nothing" | "no room");
                let expected = (!has_none).then_some(&from);
                assert_eq!(named.as_ref(), expected, "{before}, purged: {is_cut}");
            }
        }
    }

    /// A request that waits at `now` for a fetch of another for this object.
    fn waiting(
        store: &Store,
        now: SystemTime,
        id: &ObjectId,
        outcome: watch::Receiver<Option<Outcome>>,
        link: Arc<Link>,
    ) -> Waiting {
        Waiting {
            outcome,
            link,
            own: None,
            id: id.clone(),
            store: store.clone(),
            clock: Arc::new(move || now),
            forms: Queue::default(),
        }
    }

    /// What `fetched` gives, or `None` when it waits for more than its files.
    async fn unless_it_waits<T>(fetched: impl Future<Output = T>) -> Option<T> {
        time::pause();
        // The time that is paused moves once nothing else does.
        let given = timeout_at(Instant::now() + Duration::from_secs(1), fetched).await;
        time::resume();
        given.ok()
    }

    #[tokio::test]
    async fn who_waits_gets_an_object_only_where_a_form_of_it_answers() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = open(&dir, now);
        let id = id("/");
        let in_gzip = head(served_on_failure(now));
        let writer = store.write(&id, in_gzip, Coding::Gzip).await.unwrap();
        let object = writer.source();
        writer.end(now, QuotaGroup::default).await.unwrap();
        let from = Authority::from_static("192.0.2.10:8080");
        let failure = Failure {
            status: StatusCode::BAD_GATEWAY,
            from: from.clone(),
        };
        let stored = Outcome::Stored {
            object: object.clone(),
            variant: Variant::default(),
            from: from.clone(),
        };
        let too_large = Outcome::TooLarge {
            object: object.clone(),
            variant: Variant::default(),
            from: from.clone(),
        };
        let refreshed = Outcome::Refreshed {
            object: store.read(&id).await.unwrap().unwrap().source(),
            from,
        };
        let failed = Outcome::Failed {
            failure,
            served: None,
        };
        let not_in_time = Outcome::NoResponse {
            why: NoResponse::NotInTime,
            served: None,
        };
        for (outcome, is_cut, answered, unanswered) in [
            (stored.clone(), false, "stored", "unanswered"),
            (stored, true, "stored", "unanswered"),
            (too_large, false, "stored", "unanswered"),
            (refreshed.clone(), false, "refreshed", "unanswered"),
            (refreshed, true, "nothing", "nothing"),
            (Outcome::Late { served: None }, false, "stale", "waits"),
            (Outcome::Late { served: None }, true, "waits", "waits"),
            (failed.clone(), false, "stale", "unanswered"),
            (failed, true, "nothing", "nothing"),
            (not_in_time.clone(), false, "stale", "no response"),
            (not_in_time, true, "no response", "no response"),
        ] {
            for (accepted, expected) in [("gzip", answered), ("br", unanswered)] {
                let (_sender, receiver) = watch::channel(Some(outcome.clone()));
                let link = Arc::new(Link::default());
                if is_cut {
                    link.cut();
                }
                let request = header_map(&[("accept-encoding", accepted)]);
                let fetched = waiting(&store, now, &id, receiver, link).fetched(&request);
                let got = match unless_it_waits(fetched).await {
                    Some(fetched) => match fetched {
                        Ok(Fetched::Stored { .. }) => "stored",
                        Ok(Fetched::Refreshed { .. }) => "refreshed",
                        Ok(Fetched::Stale { .. }) => "stale",
                        Ok(Fetched::NotStored(_)) => "the response",
                        Ok(Fetched::Unanswered) => "unanswered",
                        Ok(Fetched::OfOtherValues) => "of other values",
                        Ok(Fetched::Nothing) => "nothing",
                        Ok(Fetched::NoRoom) => "no room",
                        Err(NoResponse::NotInTime) => "no response",
                        Err(_) => "another reason",
                    },
                    None => "waits",
                };
                assert_eq!(got, expected, "{answered}, {accepted}, purged: {is_cut}");
            }
        }
    }

    #[tokio::test]
    async fn who_waits_on_while_a_fetch_is_late_gets_what_it_gives_in_the_end() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = open(&dir, now);
        let id = id("/");
        let in_gzip = head(served_on_failure(now));
        let gzip = store.write(&id, in_gzip, Coding::Gzip).await;
        gzip.unwrap().end(now, QuotaGroup::default).await.unwrap();
        let identity = store.write(&id, head(over_at(now)), Coding::Identity).await;
        for is_told in [true, false] {
            let (told, receiver) = watch::channel(Some(Outcome::Late { served: None }));
            let request = HeaderMap::new();
            let mut fetched =
                pin!(waiting(&store, now, &id, receiver, Arc::default()).fetched(&request));
            assert!(
                unless_it_waits(&mut fetched).await.is_none(),
                "it still runs"
            );
            if is_told {
                told.send_replace(Some(Outcome::Stored {
                    object: identity.as_ref().unwrap().source(),
                    variant: Variant::default(),
                    from: Authority::from_static("192.0.2.10:8080"),
                }));
            }
            drop(told);
            let fetched = fetched.await;
            if is_told {
                assert!(matches!(fetched, Ok(Fetched::Stored { .. })));
            } else {
                assert!(matches!(fetched, Err(NoResponse::Broken)));
            }
        }
    }

    #[tokio::test]
    async fn who_waits_when_a_fetch_fails_or_is_late_gets_what_the_store_has_then() {
        let now = SystemTime::now();
        let later = now + Duration::from_secs(100);
        let newer = |if_error| Times {
            if_error,
            ..over_at(now + Duration::from_secs(50))
        };
        let failure = Failure {
            status: StatusCode::BAD_GATEWAY,
            from: Authority::from_static("192.0.2.10:8080"),
        };
        // What becomes of the object, whose if-error time ends before `later`,
        // once the fetch has told, and what those who read at `later` get.
        for (change, expected) in [
            ("nothing", Some("old, and longer")),
            ("a form", Some("brotli")),
            ("a new one", Some("new")),
            ("a new one that is not served", None),
            ("its removal", None),
        ] {
            for outcome in ["late", "failed", "no response"] {
                let dir = TempDir::new().unwrap();
                let store = open(&dir, now);
                let id = id("/");
                put(&store, &id, served_on_failure(now), "old, and longer").await;
                let served = Some(store.state(&id).unwrap().times);
                match change {
                    "a form" => add_brotli(&store, &id, now).await,
                    "a new one" => {
                        let times = newer(later + Duration::from_secs(1));
                        put(&store, &id, times, "new").await;
                    }
                    "a new one that is not served" => put(&store, &id, newer(later), "new").await,
                    "its removal" => store.remove(&id).await.unwrap(),
                    _ => {}
                }
                let told = match outcome {
                    "late" => Outcome::Late { served },
                    "failed" => Outcome::Failed {
                        failure: failure.clone(),
                        served,
                    },
                    _ => Outcome::NoResponse {
                        why: NoResponse::NotInTime,
                        served,
                    },
                };
                let (_sender, receiver) = watch::channel(Some(told));
                let waiting = waiting(&store, later, &id, receiver, Arc::default());
                let request = header_map(&[("accept-encoding", "br")]);
                let fetched = unless_it_waits(waiting.fetched(&request)).await;
                let name = format!("{change}, {outcome}");
                let Some(expected) = expected else {
                    let is_as_absent = match outcome {
                        "late" => fetched.is_none(),
                        "failed" => matches!(fetched, Some(Ok(Fetched::Nothing))),
                        _ => matches!(fetched, Some(Err(NoResponse::NotInTime))),
                    };
                    assert!(is_as_absent, "{name}");
                    continue;
                };
                let Some(Ok(Fetched::Stale { object, .. })) = fetched else {
                    panic!("{name}: it gets no object");
                };
                let mut reader = object.reader.of_form(object.coding).unwrap();
                let part = reader.part().await.unwrap().unwrap();
                assert_eq!(part, expected, "{name}");
            }
        }
    }

    #[tokio::test]
    async fn a_fetch_has_a_file_once_it_has_told_of_one() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = open(&dir, now);
        let fetcher = Fetcher::new(store.clone(), Arc::new(move || now), Queue::default());
        let id = id("/");
        let writer = store
            .write(&id, head(over_at(now)), Coding::Identity)
            .await
            .unwrap();
        let object = writer.source();
        let from = Authority::from_static("192.0.2.10:8080");
        assert!(!fetcher.has_file(&id), "nothing runs");

        let (told, outcome) = watch::channel(None);
        let fetch = Fetch {
            variant: id.variant.clone(),
            has_head: false,
            again: None,
            outcome,
            link: Arc::default(),
        };
        fetcher.running.lock().add(&id.key, fetch);
        assert!(!fetcher.has_file(&id), "it has no head");
        for (outcome, expected) in [
            (
                Outcome::Stored {
                    object: object.clone(),
                    variant: Variant::default(),
                    from: from.clone(),
                },
                true,
            ),
            (
                Outcome::TooLarge {
                    object: object.clone(),
                    variant: Variant::default(),
                    from: from.clone(),
                },
                true,
            ),
            (Outcome::Refreshed { object, from }, false),
            (Outcome::Late { served: None }, false),
            (Outcome::NotStored, false),
            (Outcome::Nothing, false),
            (
                Outcome::NoResponse {
                    why: NoResponse::NotInTime,
                    served: None,
                },
                false,
            ),
        ] {
            told.send_replace(Some(outcome));
            assert_eq!(fetcher.has_file(&id), expected);
        }

        let other = variant("a");
        assert_eq!(other.key, id.key);
        assert!(!fetcher.has_file(&other));
        let Ok((_place, _)) = fetcher.running.take_for_purge(&id.key) else {
            panic!("no other purge runs");
        };
        assert!(!fetcher.has_file(&id), "a purge runs");
    }

    #[tokio::test]
    async fn a_change_that_waited_until_the_fetch_was_cut_off_does_not_begin() {
        for is_cut in [false, true] {
            let link = Link::default();
            let changing = link.changing.lock().await;
            let mut change = pin!(link.change());
            tokio::select! {
                biased;
                _ = &mut change => panic!("another change is in progress"),
                () = ready(()) => {}
            }
            if is_cut {
                link.cut();
            }
            drop(changing);
            assert_eq!(change.await.is_some(), !is_cut);
        }
    }

    /// Stores an object with this body.
    async fn put(store: &Store, id: &ObjectId, times: Times, body: &'static str) {
        let mut writer = store
            .write(id, head(times), Coding::Identity)
            .await
            .unwrap();
        writer.write(body.into()).await.unwrap();
        writer.end(times.born, QuotaGroup::default).await.unwrap();
    }

    /// The body of an object.
    async fn stored(store: &Store, id: &ObjectId) -> Option<Bytes> {
        let mut reader = store.read(id).await.unwrap()?;
        reader.part().await.unwrap()
    }

    /// Has a 304 with these headers come at the time of `times` to a fetch that has
    /// read `object`. Gives what those who wait learn.
    async fn not_modified(
        fetcher: &Fetcher,
        place: Place,
        object: Reader,
        times: Times,
        headers: &HeaderMap,
    ) -> watch::Receiver<Option<Outcome>> {
        let (outcome, told) = watch::channel(None);
        let (own, _) = oneshot::channel();
        let waiters = Waiters { outcome, own };
        let from = Authority::from_static("192.0.2.10:8080");
        let refresh = fetcher.refresh(place, object, times, headers, from, waiters);
        refresh.await;
        told
    }

    #[tokio::test]
    async fn a_304_refreshes_only_the_body_that_the_fetch_asked_about() {
        let now = SystemTime::now();
        let fresh = |from: SystemTime| Times {
            fresh: from + Duration::from_secs(60),
            ..over_at(from)
        };
        let new_times = fresh(now + Duration::from_secs(1));
        // What becomes of the object while the fetch runs, the body and the times
        // that it has in the end, and the body that those who wait get. Those of a
        // purge that has not removed it yet get none.
        for refuses in [false, true] {
            for (change, stored_then, given) in [
                ("nothing", Some(("old", new_times)), Some("old")),
                ("a new one", Some(("new", fresh(now))), Some("new")),
                ("a new one that is stale", Some(("new", over_at(now))), None),
                // It is served stale until a fetch for it may start again.
                (
                    "a new one whose fetch has failed",
                    Some(("new", served_on_failure(now))),
                    Some("new"),
                ),
                ("its removal", None, None),
                ("a purge", Some(("old", over_at(now))), None),
            ] {
                let name = format!("{change}, refused: {refuses}");
                let dir = TempDir::new().unwrap();
                let store = open(&dir, now);
                store.refuse_attributes(refuses.then_some(libc::EOPNOTSUPP));
                let fetcher = Fetcher::new(store.clone(), Arc::new(move || now), Queue::default());
                let id = id("/");
                put(&store, &id, over_at(now), "old").await;
                let object = store.read(&id).await.unwrap().unwrap();
                let link = Arc::new(Link::default());
                let place = running_with(&fetcher, &id, link.clone(), QuotaGroup::default());
                match change {
                    "a new one" => put(&store, &id, fresh(now), "new").await,
                    "a new one that is stale" => put(&store, &id, over_at(now), "new").await,
                    "a new one whose fetch has failed" => {
                        put(&store, &id, served_on_failure(now), "new").await;
                        store.mark_failed(&id, now, None);
                    }
                    "its removal" => store.remove(&id).await.unwrap(),
                    "a purge" => link.cut(),
                    _ => {}
                }
                let headers = HeaderMap::new();
                let told = not_modified(&fetcher, place, object, new_times, &headers).await;
                assert_eq!(fetcher.running(), 0, "{name}");
                let times = store.state(&id).map(|state| state.times);
                assert_eq!(times, stored_then.map(|(_, times)| times), "{name}");
                let body = stored(&store, &id).await;
                assert_eq!(body, stored_then.map(|(body, _)| body.into()), "{name}");
                let waiting = waiting(&store, now, &id, told, link);
                let fetched = waiting.fetched(&HeaderMap::new()).await;
                let got = match fetched {
                    Ok(Fetched::Refreshed {
                        mut object,
                        is_stored,
                        ..
                    }) => {
                        assert_eq!(is_stored, change == "nothing", "{name}");
                        object.reader.part().await.unwrap()
                    }
                    Ok(Fetched::Nothing) => None,
                    _ => panic!("{name}: it gets something else"),
                };
                assert_eq!(got, given.map(Bytes::from), "{name}");
            }
        }
    }

    #[tokio::test]
    async fn a_purge_waits_for_the_attribute_of_a_304_and_not_for_its_copy() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = open(&dir, now);
        store.refuse_attributes(Some(libc::EOPNOTSUPP));
        let fetcher = Fetcher::new(store.clone(), Arc::new(move || now), Queue::default());
        let id = id("/");
        put(&store, &id, over_at(now), "body").await;
        let object = store.read(&id).await.unwrap().unwrap();
        let link = Arc::new(Link::default());
        let place = running_with(&fetcher, &id, link.clone(), QuotaGroup::default());
        // It is refused first, and then the copy is about to get its name.
        let (say, said) = mpsc::channel();
        store.before_change(move || say.send(link.changing.try_lock().is_err()).unwrap());
        let headers = HeaderMap::new();
        not_modified(&fetcher, place, object, over_at(now), &headers).await;
        assert_eq!(said.try_iter().collect::<Vec<_>>(), [true, false]);
    }

    #[tokio::test]
    async fn who_waits_for_a_late_fetch_gets_what_it_tells_while_the_store_is_read() {
        let now = SystemTime::now();
        let dir = TempDir::new().unwrap();
        let store = open(&dir, now);
        let id = id("/");
        put(&store, &id, served_on_failure(now), "body").await;
        let served = Some(store.state(&id).unwrap().times);
        let (tell, told) = watch::channel(Some(Outcome::Late { served }));
        store.before_opening(move || {
            tell.send_replace(Some(Outcome::Nothing));
        });
        let waiting = waiting(&store, now, &id, told, Arc::default());
        let fetched = waiting.fetched(&HeaderMap::new()).await;
        assert!(matches!(fetched, Ok(Fetched::Nothing)));
    }

    #[tokio::test]
    async fn who_waits_learns_of_a_304_that_shortens_a_time_once_that_is_synced() {
        let now = SystemTime::now();
        for is_synced in [true, false] {
            let dir = TempDir::new().unwrap();
            let store = open(&dir, now);
            let fetcher = Fetcher::new(store.clone(), Arc::new(move || now), Queue::default());
            let id = id("/");
            put(&store, &id, served_on_failure(now), "body").await;
            let object = store.read(&id).await.unwrap().unwrap();
            let place = running_with(&fetcher, &id, Arc::default(), QuotaGroup::default());
            let (outcome, told) = watch::channel(None);
            let (own, _) = oneshot::channel();
            let waiters = Waiters { outcome, own };
            let (telling, syncs) = (told.clone(), Arc::new(AtomicUsize::new(0)));
            let count = syncs.clone();
            store.before_sync(move || {
                assert!(telling.borrow().is_none(), "they learn of it before");
                count.fetch_add(1, Ordering::Relaxed);
                if is_synced {
                    Ok(())
                } else {
                    Err(io::Error::from_raw_os_error(libc::EIO))
                }
            });
            let from = Authority::from_static("192.0.2.10:8080");
            let headers = HeaderMap::new();
            let refresh = fetcher.refresh(place, object, over_at(now), &headers, from, waiters);
            refresh.await;
            assert_eq!(syncs.load(Ordering::Relaxed), 1);
            let waiting = waiting(&store, now, &id, told, Arc::default());
            let is_refreshed = match waiting.fetched(&HeaderMap::new()).await {
                Ok(Fetched::Refreshed { .. }) => true,
                Ok(Fetched::Nothing) => false,
                _ => panic!("it gets something else"),
            };
            assert_eq!(is_refreshed, is_synced);
            assert_eq!(store.state(&id).is_some(), is_synced);
        }
    }

    #[tokio::test]
    async fn who_waits_after_a_304_gets_what_the_store_has_by_then() {
        let now = SystemTime::now();
        for (change, expected) in [
            ("nothing", Some("old")),
            ("a new one", Some("new")),
            ("its removal", None),
        ] {
            let dir = TempDir::new().unwrap();
            let store = open(&dir, now);
            let fetcher = Fetcher::new(store.clone(), Arc::new(move || now), Queue::default());
            let id = id("/");
            put(&store, &id, over_at(now), "old").await;
            let object = store.read(&id).await.unwrap().unwrap();
            let place = running_with(&fetcher, &id, Arc::default(), QuotaGroup::default());
            // It is to be revalidated each time, and is given all the same.
            let headers = HeaderMap::new();
            let told = not_modified(&fetcher, place, object, over_at(now), &headers).await;
            match change {
                "a new one" => {
                    let fresh = now + Duration::from_secs(60);
                    let times = Times {
                        fresh,
                        ..over_at(now)
                    };
                    put(&store, &id, times, "new").await;
                }
                "its removal" => store.remove(&id).await.unwrap(),
                _ => {}
            }
            let waiting = waiting(&store, now, &id, told, Arc::default());
            let got = match waiting.fetched(&HeaderMap::new()).await {
                Ok(Fetched::Refreshed {
                    mut object,
                    is_stored,
                    ..
                }) => {
                    assert_eq!(is_stored, change == "nothing");
                    object.reader.part().await.unwrap()
                }
                Ok(Fetched::Nothing) => None,
                _ => panic!("{change}: it gets something else"),
            };
            assert_eq!(got, expected.map(Bytes::from), "{change}");
        }
    }

    fn header_map(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let pairs = pairs.iter().map(|&(name, value)| {
            let name = HeaderName::from_static(name);
            (name, HeaderValue::from_static(value))
        });
        pairs.collect()
    }

    /// Adds a Brotli form to an object.
    async fn add_brotli(store: &Store, id: &ObjectId, now: SystemTime) {
        let object = store.read(id).await.unwrap().unwrap();
        let body = object.body_number().unwrap();
        let mut form = store.write_form(Coding::Brotli, id, 0).await.unwrap();
        form.write("brotli".into()).await.unwrap();
        let added = store.add_form(id, body, form, now, |_| true).await;
        assert_eq!(added.unwrap(), Addition::Added);
    }

    /// Has a 304 with these headers refresh an HTML page that has two forms.
    /// Gives the object as those who wait for the fetch learn of it, and as the
    /// store has it then.
    async fn refresh_two_forms(headers: HeaderMap) -> [Reader; 2] {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = open(&dir, now);
        let fetcher = Fetcher::new(store.clone(), Arc::new(move || now), Queue::default());
        let id = id("/");
        let writer = store
            .write(&id, head_of("text/html", now), Coding::Identity)
            .await;
        let mut writer = writer.unwrap();
        writer.write("body".into()).await.unwrap();
        writer.end(now, QuotaGroup::default).await.unwrap();
        add_brotli(&store, &id, now).await;

        let object = store.read(&id).await.unwrap().unwrap();
        let body = object.body_number();
        let place = running_with(&fetcher, &id, Arc::default(), QuotaGroup::default());
        let times = over_at(now + Duration::from_secs(1));
        let mut told = not_modified(&fetcher, place, object, times, &headers).await;
        let Some(Outcome::Refreshed { object, .. }) = told.borrow_and_update().clone() else {
            panic!("the object is not refreshed");
        };
        let refreshed = store.read(&id).await.unwrap().unwrap();
        assert_eq!(refreshed.head().times, times);
        assert_eq!(refreshed.body_number(), body);
        [object.reader(), refreshed]
    }

    /// A body that is just large enough to be compressed.
    const LARGE: &[u8] = &[b'a'; 1000];

    /// The head of a page of this type.
    fn head_of(content_type: &'static str, now: SystemTime) -> Head {
        Head {
            headers: header_map(&[("content-type", content_type)]),
            ..head(over_at(now))
        }
    }

    #[tokio::test]
    async fn a_response_is_queued_once_it_is_stored_where_it_needs_a_form() {
        for (content_type, body, is_cut, is_closed, is_queued) in [
            ("text/html", LARGE, false, false, true),
            ("text/html", &LARGE[1..], false, false, false),
            ("image/png", LARGE, false, false, false),
            ("text/html", LARGE, true, false, false),
            ("text/html", LARGE, false, true, false),
        ] {
            let dir = TempDir::new().unwrap();
            let now = SystemTime::now();
            let store = open(&dir, now);
            let forms = Queue::default();
            let fetcher = Fetcher::new(store.clone(), Arc::new(move || now), forms.clone());
            let id = id("/");
            let link = Arc::new(Link::default());
            let place = running_with(&fetcher, &id, link.clone(), QuotaGroup::default());
            let writer = store
                .write(&id, head_of(content_type, now), Coding::Identity)
                .await;
            let mut writer = writer.unwrap();
            writer.write(Bytes::from_static(body)).await.unwrap();
            assert_eq!(forms.waiting(), [], "it is not stored yet");
            if is_cut {
                link.cut();
            }
            if is_closed {
                store.close().await;
            }
            fetcher.end(&place, &id, writer).await;
            let expected = if is_queued { vec![id] } else { Vec::new() };
            let length = body.len();
            assert_eq!(forms.waiting(), expected, "{content_type}, {length} bytes");
        }
    }

    #[tokio::test]
    async fn a_304_queues_the_object_where_it_needs_a_form() {
        // Whether the object has the Brotli form when the fetch opens it, and
        // whether it gets it while the fetch waits for the 304.
        let cases = [
            (false, false, ("etag", "\"b\""), true),
            (false, true, ("etag", "\"b\""), false),
            (true, false, ("etag", "\"b\""), false),
            (false, false, ("cache-control", "no-transform"), false),
            (true, false, ("cache-control", "no-transform"), false),
            (false, true, ("cache-control", "no-transform"), false),
        ];
        // And whether it is copied where it loses no form, too.
        let cases = cases.map(|case| [(case, false), (case, true)]);
        for ((is_there, comes, header, is_queued), is_copied) in cases.concat() {
            let dir = TempDir::new().unwrap();
            let now = SystemTime::now();
            let store = open(&dir, now);
            let forms = Queue::default();
            let fetcher = Fetcher::new(store.clone(), Arc::new(move || now), forms.clone());
            let id = id("/");
            let writer = store
                .write(&id, head_of("text/html", now), Coding::Identity)
                .await;
            let mut writer = writer.unwrap();
            writer.write(Bytes::from_static(LARGE)).await.unwrap();
            writer.end(now, QuotaGroup::default).await.unwrap();
            if is_there {
                add_brotli(&store, &id, now).await;
            }
            let object = store.read(&id).await.unwrap().unwrap();
            if comes {
                add_brotli(&store, &id, now).await;
            }
            store.refuse_attributes(is_copied.then_some(libc::EOPNOTSUPP));
            let place = running_with(&fetcher, &id, Arc::default(), QuotaGroup::default());
            let headers = header_map(&[header]);
            not_modified(&fetcher, place, object, over_at(now), &headers).await;
            let name = format!("{header:?}, there: {is_there}, comes: {comes}, {is_copied}");
            let object = store.read(&id).await.unwrap().unwrap();
            let is_compressed = header.0 == "etag";
            assert_eq!(
                object.forms().len() == 2,
                (is_there || comes) && is_compressed,
                "{name}"
            );
            let expected = if is_queued { vec![id] } else { Vec::new() };
            assert_eq!(forms.waiting(), expected, "{name}");
        }
    }

    #[tokio::test]
    async fn a_304_keeps_the_forms_unless_the_object_is_not_compressed_any_more() {
        for (header, is_compressed) in [
            (("cache-control", "max-age=60"), true),
            (("cache-control", "max-age=60, no-transform"), false),
            (("content-type", "image/png"), false),
        ] {
            for object in refresh_two_forms(header_map(&[header])).await {
                let length = &object.head().headers[header::CONTENT_LENGTH];
                assert_eq!(length, "4", "it is that of the first form");
                let brotli = object.of_form(Coding::Brotli);
                assert_eq!(brotli.is_some(), is_compressed, "{header:?}");
                if let Some(mut brotli) = brotli {
                    assert_eq!(brotli.part().await.unwrap().unwrap(), "brotli");
                    assert_eq!(brotli.part().await.unwrap(), None);
                }
                let mut first = object;
                assert_eq!(first.part().await.unwrap().unwrap(), "body");
                assert_eq!(first.part().await.unwrap(), None);
            }
        }
    }

    #[tokio::test]
    async fn a_refreshed_object_says_how_long_its_body_is() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = open(&dir, now);
        let fetcher = Fetcher::new(store.clone(), Arc::new(move || now), Queue::default());
        let id = id("/");
        // Its head has no length.
        put(&store, &id, over_at(now), "old").await;
        let object = store.read(&id).await.unwrap().unwrap();
        assert_eq!(object.head().headers, HeaderMap::new());
        let place = running_with(&fetcher, &id, Arc::default(), QuotaGroup::default());
        let headers = HeaderMap::new();
        not_modified(&fetcher, place, object, over_at(now), &headers).await;
        let refreshed = store.read(&id).await.unwrap().unwrap();
        assert_eq!(refreshed.head().headers[header::CONTENT_LENGTH], "3");
    }

    /// Where a request goes whose route has this group.
    fn to_with(group: QuotaGroup) -> Destination {
        let upstream = Upstream::of_addresses(vec![Authority::from_static("127.0.0.1:1")]);
        let upstreams = Upstreams::new([&upstream], &Upstreams::default());
        Destination::new(
            None,
            upstreams.of_route(0).clone(),
            RouteTimes::default(),
            Timeouts::default(),
            group,
        )
    }

    /// Answers every request on `listener` with this body and closes the connection.
    async fn answer_all(listener: TcpListener, body: &'static str) {
        loop {
            let mut stream = BufReader::new(listener.accept().await.unwrap().0);
            let mut line = String::new();
            while line != "\r\n" {
                line.clear();
                assert!(stream.read_line(&mut line).await.unwrap() > 0);
            }
            let length = body.len();
            let head = format!("connection: close\r\ncontent-length: {length}");
            let response = format!("HTTP/1.1 200 OK\r\n{head}\r\n\r\n{body}");
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    }

    /// Sends a GET to the first of these addresses that gives a response, with the
    /// names that a script has. Each of the expected ones is what the next request
    /// gets, and after how many seconds.
    async fn check_names(
        addresses: &[String],
        script: &Script,
        expected: &[(u64, Result<&'static str, NoResponse>)],
    ) {
        let addresses = addresses.iter().map(|a| a.parse().unwrap()).collect();
        let upstream = Upstream::of_addresses(addresses);
        let upstreams = Upstreams::new([&upstream], &Upstreams::with_resolver(script.resolver()));
        let to = Destination::new(
            None,
            upstreams.of_route(0).clone(),
            RouteTimes::default(),
            Timeouts::default(),
            QuotaGroup::default(),
        );
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let fetcher = Fetcher::new(open(&dir, now), Arc::new(move || now), Queue::default());
        for (at, (seconds, expected)) in expected.iter().enumerate() {
            let start = Instant::now();
            let request = Request::get("/").body(()).unwrap();
            let body = match fetcher.send_repeatable(request, &to, None).await {
                Ok(answer) => Ok(answer.response.collect().await.unwrap().to_bytes()),
                Err((why, _)) => Err(why),
            };
            assert_eq!(body, expected.map(Bytes::from), "request {at}");
            let elapsed = start.elapsed();
            assert!(is_about(elapsed, *seconds), "{elapsed:?} for request {at}");
        }
        assert!(upstreams.addresses().all(|a| a.period() == Some(1)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_goes_on_after_a_name_that_is_not_looked_up() {
        use NoResponse::{NotOpened, NotOpenedInTime};
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let second = listener.local_addr().unwrap().to_string();
        tokio::spawn(answer_all(listener, "second"));
        let names = ["a.example.com:80", "b.example.com:80"].map(str::to_owned);
        for (answer, seconds, why) in [(HANGS, 5, NotOpenedInTime), (FAILS, 0, NotOpened)] {
            let script = Script::default();
            for name in ["a.example.com", "b.example.com"] {
                script.set(name, [answer.clone()]);
            }
            check_names(&names, &script, &[(2 * seconds, Err(why))]).await;
            script.set("a.example.com", [answer.clone()]);
            let expected = [(seconds, Err(why)), (0, Err(NotOpened))];
            check_names(&names[..1], &script, &expected).await;
            script.set("a.example.com", [answer]);
            let addresses = [names[0].clone(), second.clone()];
            let expected = [(seconds, Ok("second")), (0, Ok("second"))];
            check_names(&addresses, &script, &expected).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_goes_where_the_name_is_now_or_was_last() {
        let one = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let of_one = one.local_addr().unwrap();
        let two = TcpListener::bind(("127.0.0.2", of_one.port()))
            .await
            .unwrap();
        let of_two = two.local_addr().unwrap();
        tokio::spawn(answer_all(one, "one"));
        tokio::spawn(answer_all(two, "two"));
        let script = Script::default();
        let answers = [gives(&[of_one]), FAILS, gives(&[of_two]), FAILS, HANGS];
        script.set("a.example.com", answers);
        let expected = [
            (0, Ok("one")),
            (0, Ok("one")),
            (0, Ok("two")),
            (0, Ok("two")),
            (2, Ok("two")),
            (0, Ok("two")),
        ];
        let addresses = [format!("a.example.com:{}", of_one.port())];
        check_names(&addresses, &script, &expected).await;
    }

    /// The place of a fetch that runs for an object and does nothing. A request
    /// of this group has started it.
    fn running_with(fetcher: &Fetcher, id: &ObjectId, link: Arc<Link>, group: QuotaGroup) -> Place {
        link.group.store(group);
        let fetch = Fetch {
            variant: id.variant.clone(),
            has_head: false,
            again: None,
            outcome: watch::channel(None).1,
            link: link.clone(),
        };
        fetcher.running.lock().add(&id.key, fetch);
        Place {
            id: id.clone(),
            link,
            running: fetcher.running.clone(),
        }
    }

    #[test]
    fn a_request_gives_its_group_to_the_fetch_before_it_marks_the_object() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = open(&dir, now);
        let [first, last] = ["a", "b"].map(|quota| store.group(Some(quota)));
        let link = Arc::new(Link::default());
        // The time of the use is asked for just before the mark.
        let seen = Arc::new(Mutex::new(Vec::new()));
        let clock = {
            let (link, seen) = (link.clone(), seen.clone());
            move || {
                seen.lock().unwrap().push(link.group.load());
                now
            }
        };
        let fetcher = Fetcher::new(store, Arc::new(clock), Queue::default());
        let id = id("/");
        let _place = running_with(&fetcher, &id, link, first);
        let joined = fetcher.join(&id, None, &Request::new(()), &to_with(last));
        assert!(joined.is_some_and(|waiting| waiting.has_joined()));
        assert_eq!(*seen.lock().unwrap(), [last]);
    }

    #[test]
    fn a_fetch_that_is_joined_while_its_file_is_synced_stores_the_last_group() {
        // The files have one thread.
        let runtime = runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build();
        runtime.unwrap().block_on(async {
            let dir = TempDir::new().unwrap();
            let now = SystemTime::now();
            let store = open(&dir, now);
            let [first, last] = ["a", "b"].map(|quota| store.group(Some(quota)));
            let fetcher = Fetcher::new(store.clone(), Arc::new(move || now), Queue::default());
            let id = id("/");
            let writer = store
                .write(&id, head(over_at(now)), Coding::Identity)
                .await
                .unwrap();
            let link = Arc::new(Link::default());
            let place = running_with(&fetcher, &id, link, first);
            let (release, released) = mpsc::channel::<()>();
            let busy = spawn_blocking(move || released.recv());
            let mut end = pin!(fetcher.end(&place, &id, writer));
            tokio::select! {
                biased;
                () = &mut end => panic!("the only thread is busy"),
                () = ready(()) => {}
            }
            let joined = fetcher.join(&id, None, &Request::new(()), &to_with(last));
            assert!(joined.is_some_and(|waiting| waiting.has_joined()));
            drop(release);
            end.await;
            assert!(busy.await.unwrap().is_err());
            assert_eq!(store.group_of(&id), Some(last));
        });
    }

    #[tokio::test]
    async fn no_fetch_starts_when_the_store_has_changed_since_it_was_asked() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = open(&dir, now);
        let fetcher = Fetcher::new(store.clone(), Arc::new(move || now), Queue::default());
        let id = id("/");
        let to = to_with(QuotaGroup::default());
        let join = |object| fetcher.join(&id, object, &Request::new(()), &to);

        let times = over_at(now);
        let writer = store
            .write(&id, head(times), Coding::Identity)
            .await
            .unwrap();
        writer.end(now, QuotaGroup::default).await.unwrap();
        store.mark_failed(&id, now, None);
        let object = |failed| Some(ObjectState { times, failed });
        assert!(join(None).is_none());
        assert!(join(object(None)).is_none());
        assert!(join(object(Some(now))).is_some_and(|waiting| !waiting.has_joined()));
        // One that runs is joined, whatever the store has.
        assert!(join(None).is_some_and(|waiting| waiting.has_joined()));
    }

    #[tokio::test]
    async fn no_fetch_starts_when_the_key_has_got_names_since_it_was_looked_up() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = open(&dir, now);
        let fetcher = Fetcher::new(store.clone(), Arc::new(move || now), Queue::default());
        // The request has found nothing, and a fetch stores its variant then.
        let (found, state) = (id("/"), store.state(&id("/")));
        let own = variant("a");
        put(&store, &own, over_at(now), "new").await;
        assert_eq!(store.state(&found), state, "the state alone tells nothing");
        let join = |id, state| {
            fetcher.join(
                id,
                state,
                &Request::new(()),
                &to_with(QuotaGroup::default()),
            )
        };
        assert!(join(&found, state).is_none());
        assert_eq!(fetcher.running(), 0);
        assert!(join(&own, store.state(&own)).is_some_and(|waiting| !waiting.has_joined()));
    }

    #[tokio::test]
    async fn who_is_to_be_passed_looks_the_key_up_again_where_the_store_has_changed() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = open(&dir, now);
        let fetcher = Fetcher::new(store.clone(), Arc::new(move || now), Queue::default());
        let id = id("/");
        let unstored = |id: &ObjectId| {
            let mut running = fetcher.running.lock();
            running.unstored.remember(&id.key, &id.variant, now);
        };
        unstored(&id);
        let to = to_with(QuotaGroup::default());
        let join = |state| fetcher.join_or_pass(&id, state, &Request::new(()), &to);
        assert!(matches!(join(None), Some(Joined::IsPassed(_))));
        let times = over_at(now);
        put(&store, &id, times, "new").await;
        assert!(join(None).is_none(), "the object is there by now");
        let state = store.state(&id);
        assert!(matches!(join(state), Some(Joined::IsPassed(_))));
        put(&store, &variant("a"), times, "new").await;
        assert!(join(None).is_none(), "the key has names by now");
        assert_eq!(fetcher.running(), 0);
    }

    #[tokio::test]
    async fn who_asks_again_has_others_passed_only_until_its_head_has_come() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = open(&dir, now);
        let fetcher = Fetcher::new(store, Arc::new(move || now), Queue::default());
        let (id, a, b) = (id("/"), variant("a"), variant("b"));
        let place = running_with(&fetcher, &id, Arc::default(), QuotaGroup::default());
        {
            let mut running = fetcher.running.lock();
            let since = now - Duration::from_secs(60);
            running.unstored.remember(&id.key, &id.variant, since);
            let again = running.unstored.recall(&id.key, &HeaderMap::new());
            let Some(Occupant::Fetches(fetches)) = running.of_keys.get_mut(&id.key) else {
                panic!("a fetch runs");
            };
            fetches[0].again = again;
        }
        let to = to_with(QuotaGroup::default());
        let join = |id| fetcher.join_or_pass(id, None, &Request::new(()), &to);
        assert!(matches!(join(&id), Some(Joined::IsPassed(_))));
        place.writes(&a.variant, || {});
        assert!(matches!(join(&b), Some(Joined::Waits(_))));
        assert_eq!(fetcher.running(), 2);
    }

    #[tokio::test]
    async fn a_fetch_that_ends_takes_its_own_place_away_and_no_other() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let fetcher = Fetcher::new(open(&dir, now), Arc::new(move || now), Queue::default());
        let joins = |id: &ObjectId| {
            let running = fetcher.running.lock();
            running.fetch_for(id).is_some()
        };
        let place = |id| running_with(&fetcher, id, Arc::default(), QuotaGroup::default());
        let (a, b) = (variant("a"), variant("b"));
        let of_a = [place(&a), place(&a)];
        let of_b = place(&b);
        assert_eq!(fetcher.running(), 3);
        assert!(joins(&a) && joins(&b) && !joins(&id("/")));
        let [first, second] = of_a;
        drop(first);
        assert!(joins(&a) && joins(&b), "another fetch for it runs");
        drop(second);
        assert!(!joins(&a) && joins(&b));
        drop(of_b);
        assert_eq!(fetcher.running(), 0);
        assert!(fetcher.running.lock().of_keys.is_empty());
    }

    #[test]
    fn a_purge_cuts_off_every_fetch_of_the_key_and_removes_all_that_it_has() {
        // The files have one thread, which takes what it is given in its order.
        let runtime = runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build();
        runtime.unwrap().block_on(async {
            let dir = TempDir::new().unwrap();
            let now = SystemTime::now();
            let store = open(&dir, now);
            let fetcher = Fetcher::new(store.clone(), Arc::new(move || now), Queue::default());
            let [a, b, c] = ["a", "b", "c"].map(variant);
            for id in [&a, &b] {
                put(&store, id, over_at(now), "old").await;
            }
            let links = [Arc::new(Link::default()), Arc::default()];
            let places = [(&a, &links[0]), (&b, &links[1])]
                .map(|(id, link)| running_with(&fetcher, id, link.clone(), QuotaGroup::default()));
            let mut change = Some(links[1].change().await.unwrap());

            let mut purge = pin!(fetcher.purge(&a.key));
            for _ in 0..2 {
                let has_gone_on = async {
                    task::yield_now().await;
                    spawn_blocking(|| ()).await.unwrap();
                };
                tokio::select! {
                    biased;
                    _ = &mut purge => panic!("a fetch still changes the store"),
                    () = has_gone_on => {}
                }
            }
            assert!(links.iter().all(|link| link.is_cut()));
            assert_eq!(fetcher.running(), 0);
            let state = store.state(&a);
            assert!(state.is_some());
            let to = to_with(QuotaGroup::default());
            assert!(fetcher.join(&a, state, &Request::new(()), &to).is_none());
            assert!(fetcher.join(&c, None, &Request::new(()), &to).is_none());

            drop(change.take());
            purge.await.unwrap();
            assert!(store.state(&a).is_none() && store.state(&b).is_none());
            // The key has no names any more.
            let new = fetcher.join(&id("/"), None, &Request::new(()), &to);
            assert!(new.is_some_and(|waiting| !waiting.has_joined()));
            drop(places);
            assert_eq!(fetcher.running(), 1, "it is not the place of these");
        });
    }

    #[tokio::test]
    async fn an_object_that_is_stored_goes_to_those_who_have_its_values() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = open(&dir, now);
        let ObjectId { variant, .. } = variant("a");
        // Who waits has asked for the object without names.
        let id = id("/");
        let writer = store.write(&id, head(over_at(now)), Coding::Gzip).await;
        let object = writer.unwrap().source();
        let from = Authority::from_static("192.0.2.10:8080");
        let stored = Outcome::Stored {
            object: object.clone(),
            variant: variant.clone(),
            from: from.clone(),
        };
        let too_large = Outcome::TooLarge {
            object,
            variant,
            from,
        };
        for outcome in [stored, too_large] {
            for is_cut in [false, true] {
                for (lines, expected) in [
                    (
                        &[("origin", "a"), ("accept-encoding", "gzip")][..],
                        "stored",
                    ),
                    (&[("origin", " a "), ("accept-encoding", "gzip")], "stored"),
                    (&[("origin", "a")], "unanswered"),
                    (&[("origin", "b"), ("accept-encoding", "gzip")], "of others"),
                    (&[("origin", "b")], "of others"),
                    (&[("origin", "A"), ("accept-encoding", "gzip")], "of others"),
                    (&[("origin", "")], "of others"),
                    (&[], "of others"),
                ] {
                    let (_sender, receiver) = watch::channel(Some(outcome.clone()));
                    let link = Arc::new(Link::default());
                    if is_cut {
                        link.cut();
                    }
                    let waiting = waiting(&store, now, &id, receiver, link);
                    let got = match waiting.fetched(&header_map(lines)).await {
                        Ok(Fetched::Stored { .. }) => "stored",
                        Ok(Fetched::Unanswered) => "unanswered",
                        Ok(Fetched::OfOtherValues) => "of others",
                        _ => "something else",
                    };
                    assert_eq!(got, expected, "{lines:?}, purged: {is_cut}");
                }
            }
        }
    }

    /// Stores an object that lacks its identity form, as it is until the job has
    /// made that.
    async fn put_in_gzip(store: &Store, id: &ObjectId, now: SystemTime) -> Source {
        let writer = store.write(id, head(over_at(now)), Coding::Gzip).await;
        let writer = writer.unwrap();
        let object = writer.source();
        writer.end(now, QuotaGroup::default).await.unwrap();
        object
    }

    #[tokio::test]
    async fn a_variant_that_has_no_form_for_a_request_is_queued_as_that_variant() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = open(&dir, now);
        let a = variant("a");
        let reader = put_in_gzip(&store, &a, now).await.reader();
        let forms = Queue::default();
        let request = header_map(&[("origin", "a")]);
        assert!(Answering::of(reader, &a, &request, &forms).is_none());
        assert_eq!(forms.waiting(), [a]);
    }

    #[tokio::test]
    async fn who_waits_queues_the_variant_that_was_stored_where_no_form_of_it_answers() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = open(&dir, now);
        let a = variant("a");
        let stored = Outcome::Stored {
            object: put_in_gzip(&store, &a, now).await,
            variant: a.variant.clone(),
            from: Authority::from_static("192.0.2.10:8080"),
        };
        let (_sender, receiver) = watch::channel(Some(stored));
        let forms = Queue::default();
        // It has asked for the object without names.
        let waiting = Waiting {
            forms: forms.clone(),
            ..waiting(&store, now, &id("/"), receiver, Arc::default())
        };
        let fetched = waiting.fetched(&header_map(&[("origin", "a")])).await;
        assert!(matches!(fetched, Ok(Fetched::Unanswered)));
        assert_eq!(forms.waiting(), [a]);
    }

    #[tokio::test]
    async fn the_list_of_the_head_that_came_last_counts_until_its_fetch_is_over() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = open(&dir, now);
        let fetcher = Fetcher::new(store.clone(), Arc::new(move || now), Queue::default());
        let place = |id| running_with(&fetcher, id, Arc::default(), QuotaGroup::default());
        let (old, a, b) = (id("/"), variant("a"), variant("b"));
        let of = |place: &Place| {
            let running = fetcher.running.lock();
            let fetch = running.fetch_for(&a);
            fetch.is_some_and(|fetch| place.is_of(fetch))
        };
        let (none, origin) = (Names::default(), a.variant.names().clone());
        put(&store, &old, over_at(now), "old").await;

        let [first, second, third] = [&old, &b, &b].map(place);
        assert_eq!(fetcher.names(&old.key), none, "none has a head");
        first.writes(&a.variant, || {
            let is_locked = fetcher.running.0.try_lock().is_err();
            assert!(is_locked, "a request joins before those who wait are told");
        });
        assert_eq!(fetcher.names(&old.key), origin);
        assert!(of(&first));
        second.writes(&old.variant, || {});
        assert_eq!(fetcher.names(&old.key), none);
        assert!(of(&first), "it is still the one for its object");
        third.writes(&a.variant, || {});
        assert_eq!(fetcher.names(&old.key), origin);
        drop(third);
        assert_eq!(fetcher.names(&old.key), none);
        drop(second);
        assert_eq!(fetcher.names(&old.key), origin);
        drop(first);
        assert_eq!(fetcher.names(&old.key), none, "it is that of the store");
        put(&store, &a, over_at(now), "new").await;
        assert_eq!(fetcher.names(&old.key), origin, "it is that of the store");

        // One that is cut off gives none, whenever its head comes.
        for is_cut_first in [false, true] {
            let place = place(&a);
            let write = || place.writes(&old.variant, || {});
            if !is_cut_first {
                write();
                assert_eq!(fetcher.names(&old.key), none);
            }
            let Ok((purge, _)) = fetcher.running.take_for_purge(&old.key) else {
                panic!("no other purge runs");
            };
            if is_cut_first {
                write();
            }
            assert_eq!(fetcher.names(&old.key), origin);
            drop(purge);
            assert_eq!(fetcher.names(&old.key), origin);
        }
    }

    #[tokio::test]
    async fn a_request_goes_by_the_list_of_the_store_when_a_304_comes() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = open(&dir, now);
        let fetcher = Fetcher::new(store.clone(), Arc::new(move || now), Queue::default());
        let (a, new) = (variant("a"), id("/"));
        put(&store, &a, over_at(now), "old").await;
        let object = store.read(&a).await.unwrap().unwrap();
        // The key has lost its names while the revalidation ran.
        put(&store, &new, over_at(now), "new").await;

        let link = Arc::new(Link::default());
        let place = running_with(&fetcher, &a, link.clone(), QuotaGroup::default());
        let headers = HeaderMap::new();
        // The refresh does not end before this is dropped.
        let changing = link.changing.lock().await;
        let refresh = not_modified(&fetcher, place, object, over_at(now), &headers);
        let look = async {
            yield_now().await;
            assert_eq!(fetcher.names(&a.key), Names::default(), "it brings a list");
            let to = to_with(QuotaGroup::default());
            let started = fetcher.join(&new, store.state(&new), &Request::new(()), &to);
            assert!(started.is_some_and(|waiting| !waiting.has_joined()));
            drop(changing);
        };
        tokio::join!(refresh, look);
        assert_eq!(fetcher.names(&a.key), Names::default());
        assert_eq!(stored(&store, &new).await, Some("new".into()));
    }

    #[tokio::test]
    async fn no_fetch_starts_by_a_list_that_the_request_would_not_go_by() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = open(&dir, now);
        let fetcher = Fetcher::new(store.clone(), Arc::new(move || now), Queue::default());
        let (old, a, b) = (id("/"), variant("a"), variant("b"));
        let to = to_with(QuotaGroup::default());
        let join = |id: &ObjectId| fetcher.join(id, store.state(id), &Request::new(()), &to);
        let has_started = |waiting: Option<Waiting>| waiting.map(|waiting| !waiting.has_joined());

        put(&store, &old, over_at(now), "old").await;
        assert_eq!(has_started(join(&b)), None, "the store has no names");
        let place = running_with(&fetcher, &old, Arc::default(), QuotaGroup::default());
        place.writes(&a.variant, || {});
        assert_eq!(has_started(join(&old)), None, "the head has names");
        assert_eq!(has_started(join(&a)), Some(false));
        assert_eq!(has_started(join(&b)), Some(true));
        assert_eq!(fetcher.running(), 2);
    }
}
