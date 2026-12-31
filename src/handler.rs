//! One request, from the route to the response.

use std::{
    fmt::{self, Display, Formatter},
    io,
    net::Ipv6Addr,
    pin::Pin,
    sync::{Arc, PoisonError, RwLock, RwLockReadGuard},
    task::{Context, Poll, ready},
    time::SystemTime,
};

use http_body_util::Full;
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode, Uri,
    body::{Body as HttpBody, Bytes, Frame, Incoming, SizeHint},
    header::{self, HeaderValue},
    http::uri::Authority,
    upgrade,
};
use tokio::time::Instant;
use tracing::Value;

use crate::{
    Clock, VERSION,
    config::{Route, UpstreamHost},
    fetch::{
        Answer, Answering, Destination, Fetched, Fetcher, Followed, Joined, LONGEST, NoResponse,
        NotStored, Timeouts, UpstreamBody, add_date, ask_for, has_unknown_coding,
    },
    forms::Queue,
    metrics::{CacheResult, RouteCounts, Routes, Text},
    policy::{
        self, AskedCodings, Coding, Key, LookedUpPass, Names, ObjectDecision, ObjectId,
        ObjectState, Part, PartDecision, PassReason, RequestDecision, RouteTimes, StaleReason,
        UnansweredDecision,
    },
    probe::{self, RouteProbe},
    route,
    store::{Reader, Store},
    token::Token,
    trouble::Trouble,
    unstored::Recalled,
    upstream::{RouteAddresses, Upstreams},
    websocket::WebSockets,
};

/// A response that forebay makes itself: its status and its text.
type OwnResponse = (StatusCode, &'static str);

const NO_TUNNEL: OwnResponse = (StatusCode::NOT_IMPLEMENTED, "forebay opens no tunnel\n");
const INVALID_TARGET: OwnResponse = (
    StatusCode::BAD_REQUEST,
    "the target is neither a path nor a URI\n",
);
const INVALID_TARGET_HOST: OwnResponse = (
    StatusCode::BAD_REQUEST,
    "the target does not name a host with an optional port\n",
);
const NO_HOST: OwnResponse = (StatusCode::BAD_REQUEST, "the request has no Host header\n");
const SEVERAL_HOSTS: OwnResponse = (
    StatusCode::BAD_REQUEST,
    "the request has more than one Host header\n",
);
const INVALID_HOST: OwnResponse = (
    StatusCode::BAD_REQUEST,
    "the Host header is not a host with an optional port\n",
);
const NO_ROUTE: OwnResponse = (StatusCode::NOT_FOUND, "no route takes this request\n");
const NO_PURGE: OwnResponse = (
    StatusCode::METHOD_NOT_ALLOWED,
    "forebay has no [purge] in its configuration\n",
);
const WRONG_TOKEN: OwnResponse = (
    StatusCode::FORBIDDEN,
    "the request does not have the token of a purge\n",
);
const NOT_PURGED: OwnResponse = (
    StatusCode::INTERNAL_SERVER_ERROR,
    "forebay cannot remove the object\n",
);
const UNKNOWN_CODING: OwnResponse = (
    StatusCode::NOT_IMPLEMENTED,
    "forebay knows no transfer coding but chunked\n",
);
const UNKNOWN_UPSTREAM_CODING: OwnResponse = (
    StatusCode::BAD_GATEWAY,
    "the upstream used a transfer coding other than chunked\n",
);
const SWITCHED_PROTOCOL: OwnResponse = (
    StatusCode::BAD_GATEWAY,
    "the upstream switched to another protocol\n",
);
const NO_RESPONSE: OwnResponse = (StatusCode::BAD_GATEWAY, "the upstream gave no response\n");
const NOT_IN_TIME: OwnResponse = (
    StatusCode::GATEWAY_TIMEOUT,
    "the upstream did not respond in time\n",
);

/// Why the upstream is asked, as `Cache-Status` has it, when there is an object
/// and no form of it answers the request.
const NO_FORM: &str = "vary-miss";

/// How often a request looks its key up again as the object that it has waited for
/// is for other values than it has. An origin whose `Vary` changes with every
/// response could have it do so forever.
const MAX_AGAIN: usize = 3;

/// Where the body of a response comes from.
enum Content {
    Upstream(UpstreamBody),
    UpstreamPart(UpstreamPart),
    Object(ObjectBody),
    Own(Full<Bytes>),
}

/// The body of a response. The request is logged when it is dropped.
pub struct Body {
    content: Content,
    log: LogLine,
}

/// What the configuration says of a request. By default no route takes one.
#[derive(Default)]
struct Rules {
    routes: Vec<Route>,
    upstreams: Upstreams,
    counts: Routes,
    /// Without it nothing can be purged.
    purge_token: Option<Token>,
}

impl Rules {
    /// An address, a probe or a label of a route that `known` has too goes on with
    /// what is known of it.
    fn new(routes: Vec<Route>, purge_token: Option<Token>, known: &Self) -> Self {
        let addresses = routes.iter().map(|route| RouteAddresses {
            upstream: &route.upstream,
            order: route.upstream_order,
            backup: &route.upstream_backup,
            probe: probe(route),
        });
        Self {
            upstreams: Upstreams::new(addresses, &known.upstreams),
            counts: Routes::new(routes.iter().map(route::label), &known.counts),
            routes,
            purge_token,
        }
    }

    /// Where a request for `host` and `uri` goes and what counts it, or `None` when
    /// no route takes it.
    fn destination(&self, host: &str, uri: &Uri) -> Option<(Destination, Arc<RouteCounts>)> {
        let at = route::find(&self.routes, host, uri)?;
        let route = &self.routes[at];
        let host_for_all = host_for_all(route, Some(host));
        let times = RouteTimes {
            lifetime: route.lifetime,
            stale_while_revalidate: route.stale_while_revalidate,
            stale_if_error: route.stale_if_error,
        };
        let timeouts = Timeouts {
            head: route.head_timeout,
            body: route.body_timeout,
            late_after: route.late_after,
        };
        let upstream = self.upstreams.of_route(at).clone();
        let to = Destination::new(
            host_for_all,
            upstream,
            times,
            timeouts,
            route.eviction_order,
        );
        Some((to, self.counts.counts(at).clone()))
    }

    /// Whether a request with these headers may purge.
    fn check_purge(&self, headers: &HeaderMap) -> Result<(), OwnResponse> {
        let token = self.purge_token.as_ref().ok_or(NO_PURGE)?;
        token.is_in(headers).then_some(()).ok_or(WRONG_TOKEN)
    }
}

/// What a route sends as `Host` to every address for a request with this host, or
/// `None` where each gets its own.
fn host_for_all<'a>(route: &Route, of_request: Option<&'a str>) -> Option<&'a str> {
    match route.upstream_host {
        UpstreamHost::Request => of_request,
        UpstreamHost::Address => None,
    }
}

fn probe(route: &Route) -> Option<RouteProbe<'_>> {
    let host = host_for_all(route, route.host.as_deref());
    Some(RouteProbe {
        target: route.probe.as_ref()?,
        host: host.map(|host| HeaderValue::from_str(host).expect("a host is visible ASCII")),
        interval: route.probe_interval.unwrap_or(probe::INTERVAL).min(LONGEST),
    })
}

/// Answers requests.
pub struct Handler {
    rules: RwLock<Arc<Rules>>,
    /// Counts the requests that no route takes.
    unrouted: Arc<RouteCounts>,
    store: Store,
    clock: Clock,
    forms: Queue,
    fetcher: Fetcher,
    websockets: WebSockets,
}

impl Handler {
    /// `forms` gets the objects that need a form more.
    pub fn new(
        routes: Vec<Route>,
        purge_token: Option<Token>,
        store: Store,
        clock: Clock,
        forms: Queue,
    ) -> Self {
        Self {
            rules: RwLock::new(Arc::new(Rules::new(routes, purge_token, &Rules::default()))),
            unrouted: Arc::default(),
            fetcher: Fetcher::new(store.clone(), clock.clone(), forms.clone()),
            forms,
            store,
            clock,
            websockets: WebSockets::new(),
        }
    }

    /// Answers every request that comes from here on by these routes and this
    /// token. What is in progress ends by the route that it began with, and a
    /// request that joins a fetch from before gets the response of that. An
    /// address, a probe or a route that was there before, by what the metrics call
    /// it, keeps what is known of it, and a probe that is no longer there ends.
    pub fn change(&self, routes: Vec<Route>, purge_token: Option<Token>) {
        let mut rules = self.rules.write().unwrap_or_else(PoisonError::into_inner);
        *rules = Arc::new(Rules::new(routes, purge_token, &rules));
    }

    /// The metrics, as text.
    pub fn metrics(&self) -> String {
        // A clone, so that no request waits behind a reload that waits for this.
        let rules = self.rules().clone();
        Text::default()
            .requests(&rules.counts, &self.unrouted)
            .addresses(&rules.upstreams, &rules.counts)
            .store(&self.store)
            .in_work(&self.fetcher, &self.websockets)
            .forms(&self.forms)
            .build_info(VERSION)
            .end()
    }

    fn rules(&self) -> RwLockReadGuard<'_, Arc<Rules>> {
        self.rules.read().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn running_fetches(&self) -> usize {
        self.fetcher.running()
    }

    /// Closes every connection that carries a WebSocket, and each that begins to
    /// from here on.
    pub fn close_websockets(&self) {
        self.websockets.close();
    }

    pub async fn handle(&self, request: Request<Incoming>) -> Response<Body> {
        let mut log = LogLine {
            start: Instant::now(),
            method: request.method().clone(),
            host: said_host(&request).map(str::to_owned),
            path: request.uri().path().to_owned(),
            status: None,
            cache: None,
            coding: None,
            bytes: 0,
            upstream: None,
            trouble: None,
            followed: None,
            length: None,
            has_ended: false,
            counts: self.unrouted.clone(),
        };
        let response = self
            .answer(request, &mut log)
            .await
            .unwrap_or_else(|own| own_response(own, (self.clock)()));
        log.has_head(&response);
        response.map(|content| Body { content, log })
    }

    /// The response from an object or from the upstream, or the one that
    /// forebay makes itself.
    async fn answer(
        &self,
        mut request: Request<Incoming>,
        log: &mut LogLine,
    ) -> Result<Response<Content>, OwnResponse> {
        let host = host(&request)?.to_owned();
        let is_purge = request.method().as_str() == "PURGE";
        let to = {
            let rules = self.rules();
            let (to, counts) = rules.destination(&host, request.uri()).ok_or(NO_ROUTE)?;
            log.counts = counts;
            if is_purge {
                rules.check_purge(request.headers())?;
            }
            to
        };
        if is_purge {
            return self.purge(&host, request.uri(), log).await;
        }
        let decision = policy::decide_request(
            request.method(),
            request.version(),
            &host,
            request.uri(),
            request.headers(),
        );
        let (response, member) = match decision {
            RequestDecision::Pass(reason) => {
                log.cache = Some(CacheResult::Pass);
                let client = upgrade::on(&mut request);
                let mut response = self.pass(request, &to, log).await?.response;
                if response.status() == StatusCode::SWITCHING_PROTOCOLS {
                    self.websockets.join(client, upgrade::on(&mut response));
                }
                let member = passed(reason, response.status());
                (response.map(Content::Upstream), member)
            }
            RequestDecision::LookUp(key) => self.look_up(request, &key, &to, log).await?,
        };
        Ok(with_cache_status(response, member))
    }

    /// Purges the objects that a GET for `host` and the path and the query of
    /// `uri` may be answered from.
    async fn purge(
        &self,
        host: &str,
        uri: &Uri,
        log: &mut LogLine,
    ) -> Result<Response<Content>, OwnResponse> {
        let key = Key::of_request(host, uri);
        self.fetcher.purge(&key).await.map_err(|_| NOT_PURGED)?;
        log.cache = Some(CacheResult::Purged);
        let mut response = Response::new(Content::Own(Full::default()));
        *response.status_mut() = StatusCode::NO_CONTENT;
        add_date(response.headers_mut(), (self.clock)());
        Ok(response)
    }

    /// The response from the object that the request finds under this key, from a
    /// fetch or, where that gives none, from the upstream, with forebay's member
    /// of `Cache-Status`.
    async fn look_up(
        &self,
        request: Request<Incoming>,
        key: &Key,
        to: &Destination,
        log: &mut LogLine,
    ) -> Result<(Response<Content>, Member), OwnResponse> {
        let is_head = request.method() == Method::HEAD;
        let is_far = policy::asked_part(request.method(), request.headers())
            .is_some_and(|part| !part.is_near_the_start());
        let object_by = |names: &Names| ObjectId::of_request(key.clone(), names, request.headers());
        // How often a fetch has told the request to look the key up again.
        let mut again = 0;
        let (fwd, has_joined, followed, fetched) = loop {
            // Before the store is asked: the object of a fetch that ends in
            // between is found there.
            let is_beyond_reach = is_far && {
                let id = object_by(&self.fetcher.names(key));
                !self.fetcher.has_file(&id, request.headers())
            };
            let id = object_by(&self.store.names(key));
            // In this order: a failure that the state has is not after `now`.
            let object = self.store.state(&id);
            let now = (self.clock)();
            // The object to fetch, with its state. One that the store has by
            // another list than the request goes by then counts as absent.
            let to_fetch = || match self.fetcher.names(key) {
                names if names == *id.variant.names() => (id.clone(), object),
                names => (object_by(&names), None),
            };
            let mut has_no_form = false;
            if let Some(object) = object
                && let Some((reader, decision)) =
                    self.read(&id, object, now, to.eviction_order).await
            {
                // When the store or the list has changed, a fetch or a purge has
                // just ended or a head has come, and when a purge runs, the object
                // is as good as gone.
                let start_fetch = || {
                    let (id, object) = to_fetch();
                    drop(self.fetcher.join(&id, object, &request, to));
                };
                let ttl = reader.head().times.ttl(now);
                if let Some(object) = Answering::of(reader, &id, request.headers(), &self.forms) {
                    log.cache = Some(CacheResult::Hit);
                    let mut member = Member {
                        is_hit: true,
                        ttl: Some(ttl),
                        ..Member::default()
                    };
                    if let ObjectDecision::Stale {
                        reason,
                        needs_fetch,
                    } = decision
                    {
                        log.cache = Some(CacheResult::Stale);
                        member.detail = Some(reason.token());
                        if reason == StaleReason::IfError {
                            log.trouble = self.store.trouble(&id);
                        }
                        if needs_fetch {
                            start_fetch();
                        }
                    }
                    return Ok((object_response(&request, object, now, log), member));
                }
                match policy::decide_unanswered(decision) {
                    UnansweredDecision::Pass { needs_fetch } => {
                        if needs_fetch {
                            start_fetch();
                        }
                        log.cache = Some(CacheResult::Miss);
                        return self.pass_unanswered(request, to, log).await;
                    }
                    UnansweredDecision::AsIfAbsent => has_no_form = true,
                }
            }
            log.cache = Some(CacheResult::Miss);
            let (id, object) = to_fetch();
            // An object that would be served and was not given, or has no form
            // for the request, counts as absent.
            let is_absent = object.is_none_or(|object| {
                policy::decide_object(&object, now) != ObjectDecision::NeedsFetch
            });
            let fwd = if has_no_form && object.is_some() {
                NO_FORM
            } else {
                policy::decide_miss(id.variant.names(), is_absent).token()
            };
            if is_head && is_absent {
                let response = self.pass(request, to, log).await?.response;
                let member = Member::forwarded(fwd, response.status());
                return Ok((response.map(Content::Upstream), member));
            }
            if is_absent && is_beyond_reach {
                let answer = self.pass_looked_up(request, to, log).await?;
                return Ok(from_upstream(answer.response, fwd, Some("range")));
            }
            let joined = if is_absent {
                self.fetcher.join_or_pass(&id, object, &request, to)
            } else {
                let waiting = self.fetcher.join(&id, object, &request, to);
                waiting.map(Joined::Waits)
            };
            let waiting = match joined {
                Some(Joined::Waits(waiting)) => waiting,
                Some(Joined::IsPassed(recalled)) => {
                    return self.pass_remembered(request, to, &recalled, log).await;
                }
                None => {
                    self.fetcher.purge_is_over(key).await;
                    continue;
                }
            };
            let (has_joined, followed) = (waiting.has_joined(), waiting.followed());
            match waiting.fetched(request.headers()).await {
                Ok(Fetched::OfOtherValues) if again < MAX_AGAIN => again += 1,
                fetched => break (fwd, has_joined, followed, fetched),
            }
        };

        let now = (self.clock)();
        // A request that is passed in the end does not go by what the fetch gave.
        log.followed = Some(followed);
        let fetched = fetched.map_err(|why| log.has_no_response(why))?;
        let (object, member) = match fetched {
            Fetched::Stored {
                object,
                detail,
                from,
            } => {
                if is_far_from_what_is_written(&request, &object.reader) {
                    let answer = self.pass_looked_up(request, to, log).await?;
                    return Ok(from_upstream(answer.response, "partial", None));
                }
                log.upstream = Some(from);
                let member = Member {
                    is_stored: detail.is_none(),
                    detail,
                    ..Member::stored(fwd, object.reader.head().status, has_joined)
                };
                (object, member)
            }
            Fetched::Refreshed { object, from } => {
                log.cache = Some(CacheResult::Revalidated);
                log.upstream = Some(from);
                let status = StatusCode::NOT_MODIFIED;
                (object, Member::stored(fwd, status, has_joined))
            }
            Fetched::Stale {
                object,
                failure,
                trouble,
            } => {
                log.cache = Some(CacheResult::Stale);
                log.trouble = trouble;
                let fwd_status = failure.as_ref().map(|failure| failure.status);
                log.upstream = failure.map(|failure| failure.from);
                let member = Member {
                    fwd: Some(fwd),
                    fwd_status,
                    has_joined,
                    ttl: Some(object.reader.head().times.ttl(now)),
                    detail: Some(StaleReason::IfError.token()),
                    ..Member::default()
                };
                (object, member)
            }
            Fetched::NotStored(NotStored {
                response,
                detail,
                from,
            }) => {
                let member = Member {
                    detail,
                    ..Member::forwarded(fwd, response.status())
                };
                let (status, headers) = (response.status(), response.headers());
                if policy::is_not_modified(request.headers(), status, headers) {
                    log.upstream = Some(from);
                    return Ok((not_modified_response(headers), member));
                }
                let decision = policy::decide_part_of_not_stored(
                    request.method(),
                    request.headers(),
                    status,
                    headers,
                    response.body().size_hint().exact(),
                );
                if let PartDecision::Part { part, .. } = decision
                    && !policy::is_near(part.first, 0)
                {
                    drop(response);
                    return self.pass_after_a_fetch(request, to, fwd, log).await;
                }
                log.upstream = Some(from);
                return Ok((upstream_response(response, decision, now), member));
            }
            Fetched::Unanswered => return self.pass_unanswered(request, to, log).await,
            Fetched::OfOtherValues | Fetched::Nothing => {
                return self.pass_after_a_fetch(request, to, fwd, log).await;
            }
        };
        Ok((object_response(&request, object, now, log), member))
    }

    /// Gives a reader of an object and says what the object is,
    /// or gives `None` when it cannot be read or is served only once a fetch
    /// says so. `state` is what the store said of it.
    async fn read(
        &self,
        id: &ObjectId,
        state: ObjectState,
        now: SystemTime,
        eviction_order: i32,
    ) -> Option<(Reader, ObjectDecision)> {
        if policy::decide_object(&state, now) == ObjectDecision::NeedsFetch {
            return None;
        }
        // The store has logged an error.
        let reader = self.store.read(id).await.unwrap_or_default()?;
        self.store.mark_used(id, now, eviction_order);
        // It may have been replaced since.
        let times = reader.head().times;
        let decision = policy::decide_object(&ObjectState { times, ..state }, now);
        (decision != ObjectDecision::NeedsFetch).then_some((reader, decision))
    }

    /// Passes a request that a fetch gave nothing to. `fwd` is why there was
    /// one.
    async fn pass_after_a_fetch(
        &self,
        request: Request<Incoming>,
        to: &Destination,
        fwd: &'static str,
        log: &mut LogLine,
    ) -> Result<(Response<Content>, Member), OwnResponse> {
        let answer = self.pass_looked_up(request, to, log).await?;
        let detail = answer.detail();
        Ok(from_upstream(answer.response, fwd, detail))
    }

    /// Passes a request that would get an object if a form of that answered it.
    async fn pass_unanswered(
        &self,
        request: Request<Incoming>,
        to: &Destination,
        log: &mut LogLine,
    ) -> Result<(Response<Content>, Member), OwnResponse> {
        let answer = self.pass_looked_up(request, to, log).await?;
        Ok(from_upstream(answer.response, NO_FORM, None))
    }

    /// Passes a request for what is remembered of it, and forgets that where the
    /// response shows that it does not hold any more.
    async fn pass_remembered(
        &self,
        request: Request<Incoming>,
        to: &Destination,
        recalled: &Recalled,
        log: &mut LogLine,
    ) -> Result<(Response<Content>, Member), OwnResponse> {
        log.cache = Some(CacheResult::Pass);
        let answer = self.pass_looked_up(request, to, log).await?;
        let status = answer.response.status();
        if policy::ends_the_memory(status, &answer.decision) {
            self.fetcher.forget(recalled);
        }
        let member = passed(PassReason::Remembered, status);
        Ok((answer.response.map(Content::Upstream), member))
    }

    /// Passes a request that was looked up.
    async fn pass_looked_up(
        &self,
        mut request: Request<Incoming>,
        to: &Destination,
        log: &mut LogLine,
    ) -> Result<Answer, OwnResponse> {
        let decision = policy::decide_looked_up_pass(request.method(), request.headers());
        let headers = request.headers_mut();
        match decision {
            LookedUpPass::AsItCame => {}
            LookedUpPass::PartOfIdentity => ask_for(headers, AskedCodings::default()),
            LookedUpPass::Whole => {
                headers.remove(header::RANGE);
                headers.remove(header::IF_RANGE);
            }
        }
        self.pass(request, to, log).await
    }

    /// Sends the request to the upstream and gives its response, or the
    /// one that says why there is none.
    async fn pass(
        &self,
        request: Request<Incoming>,
        to: &Destination,
        log: &mut LogLine,
    ) -> Result<Answer, OwnResponse> {
        log.followed = None;
        if has_unknown_coding(request.headers()) {
            return Err(UNKNOWN_CODING);
        }
        let answer = self.fetcher.send(request, to).await;
        let answer = answer.map_err(|why| log.has_no_response(why))?;
        log.upstream = Some(answer.from.clone());
        Ok(answer)
    }
}

/// The body of an object. It fails when it cannot be completed.
struct ObjectBody {
    /// `None` when the body has ended.
    next: Option<NextPart>,
}

/// The next part of a body, with the reader that gave it.
type NextPart = Pin<Box<dyn Future<Output = (Reader, io::Result<Option<Bytes>>)> + Send>>;

impl ObjectBody {
    fn new(reader: Reader) -> Self {
        Self {
            next: Some(Self::next_part(reader)),
        }
    }

    fn next_part(mut reader: Reader) -> NextPart {
        Box::pin(async move {
            let part = reader.part().await;
            (reader, part)
        })
    }
}

impl HttpBody for ObjectBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        let Some(next) = &mut self.next else {
            return Poll::Ready(None);
        };
        let (reader, part) = ready!(next.as_mut().poll(cx));
        self.next = None;
        Poll::Ready(match part {
            Ok(Some(part)) => {
                self.next = Some(Self::next_part(reader));
                Some(Ok(Frame::data(part)))
            }
            Ok(None) => None,
            Err(error) => Some(Err(error)),
        })
    }

    fn is_end_stream(&self) -> bool {
        self.next.is_none()
    }
}

/// A part of the body of a response from an upstream. It reads what comes before
/// the part and drops it. Once the part has ended it reads no more, which closes
/// the connection unless the rest of the body has arrived already.
struct UpstreamPart {
    /// `None` when the part has ended.
    body: Option<UpstreamBody>,
    /// How many bytes come before the part.
    before: u64,
    /// How many bytes of the part are left.
    left: u64,
}

impl UpstreamPart {
    fn new(body: UpstreamBody, part: Part) -> Self {
        Self {
            body: Some(body),
            before: part.first,
            left: part.length(),
        }
    }
}

impl HttpBody for UpstreamPart {
    type Data = Bytes;
    type Error = Trouble;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        loop {
            let Some(body) = &mut self.body else {
                return Poll::Ready(None);
            };
            let mut data = match ready!(Pin::new(body).poll_frame(cx)) {
                Some(Ok(frame)) => frame.into_data().unwrap_or_default(),
                end => return Poll::Ready(end),
            };
            let dropped = self.before.min(data.len() as u64);
            self.before -= dropped;
            data = data.split_off(dropped as usize);
            data.truncate(self.left.min(data.len() as u64) as usize);
            if data.is_empty() {
                continue;
            }
            self.left -= data.len() as u64;
            if self.left == 0 {
                self.body = None;
            }
            return Poll::Ready(Some(Ok(Frame::data(data))));
        }
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_none()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.left)
    }
}

impl HttpBody for Content {
    type Data = Bytes;
    type Error = Trouble;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        match self.get_mut() {
            Self::Upstream(body) => Pin::new(body).poll_frame(cx),
            Self::UpstreamPart(body) => Pin::new(body).poll_frame(cx),
            Self::Object(body) => Pin::new(body).poll_frame(cx).map_err(|_| Trouble::Store),
            Self::Own(body) => Pin::new(body)
                .poll_frame(cx)
                .map_err(|never| match never {}),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Self::Upstream(body) => body.is_end_stream(),
            Self::UpstreamPart(body) => body.is_end_stream(),
            Self::Object(body) => body.is_end_stream(),
            Self::Own(body) => body.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Upstream(body) => body.size_hint(),
            Self::UpstreamPart(body) => body.size_hint(),
            Self::Object(body) => body.size_hint(),
            Self::Own(body) => body.size_hint(),
        }
    }
}

impl HttpBody for Body {
    type Data = Bytes;
    type Error = Trouble;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let frame = ready!(Pin::new(&mut self.content).poll_frame(cx));
        match &frame {
            Some(Ok(frame)) => match frame.data_ref() {
                Some(data) => self.log.sends(data.len()),
                // hyper asks for nothing after the trailers.
                None => self.log.has_ended = true,
            },
            Some(Err(trouble)) => self.log.is_cut(*trouble),
            None => self.log.has_ended = true,
        }
        self.log.has_ended |= self.content.is_end_stream();
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.content.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.content.size_hint()
    }
}

/// What the log says of a request, which is counted too. The line is written when
/// this is dropped: when the response has ended, or when the client has gone away
/// before.
struct LogLine {
    start: Instant,
    method: Method,
    /// What the request said, also when it was refused for it.
    host: Option<String>,
    path: String,
    /// `None` until the response has a head, and for good where the client was
    /// gone before that.
    status: Option<StatusCode>,
    /// `None` when the cache had no part.
    cache: Option<CacheResult>,
    /// The content coding of the form of an object that was sent whole, or of
    /// which a HEAD got the headers. `None` for the identity form and for any
    /// other response.
    coding: Option<&'static str>,
    bytes: usize,
    /// The address that gave the response that the request waited for. `None`
    /// when it waited for none, or none came.
    upstream: Option<Authority>,
    /// What went wrong. That the client left before the response was over is
    /// known only at the end.
    trouble: Option<Trouble>,
    /// The fetch that gave the response, or none. `None` when the request did not
    /// wait for one, or was passed.
    followed: Option<Followed>,
    /// How many bytes the body is to have, where that is known.
    length: Option<u64>,
    /// Whether all of the body was given, or it was cut.
    has_ended: bool,
    /// Those of the route, or of no route as long as none is found.
    counts: Arc<RouteCounts>,
}

impl LogLine {
    /// Notes why the upstream gave no response, and gives the one that says so.
    fn has_no_response(&mut self, why: NoResponse) -> OwnResponse {
        self.trouble = Some(why.into());
        no_response(why)
    }

    /// Notes that the response has a head. Where the client is gone it goes
    /// nowhere, and counts as none.
    fn has_head(&mut self, response: &Response<Content>) {
        if self.trouble == Some(Trouble::ClientLeft) {
            return;
        }
        let status = response.status();
        // hyper asks for no body then.
        let has_no_body = self.method == Method::HEAD
            || status.is_informational()
            || matches!(status, StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED);
        self.length = if has_no_body {
            Some(0)
        } else {
            policy::content_length(response.headers())
        };
        self.has_ended = response.body().is_end_stream();
        self.status = Some(status);
        self.counts.count(self.cache, status, self.start.elapsed());
    }

    /// Notes that so many bytes of the body go to the client.
    fn sends(&mut self, bytes: usize) {
        self.bytes += bytes;
        self.counts.count_body(self.cache, bytes);
    }

    /// Notes that the body was cut.
    fn is_cut(&mut self, by: Trouble) {
        self.has_ended = true;
        // Whoever reads a file that is not written to its end learns no more than
        // that. A stale object, which has a reason here already, is written.
        let of_fetch = self.followed.as_ref().and_then(Followed::trouble);
        let of_fetch = of_fetch.filter(|_| by == Trouble::Store && self.trouble.is_none());
        self.trouble = Some(of_fetch.unwrap_or(by));
    }

    /// Whether the client got all that the response has, or that was cut. hyper
    /// does not ask a body for its end after as many bytes as its
    /// `Content-Length` says.
    fn is_over(&self) -> bool {
        self.has_ended
            || self
                .length
                .is_some_and(|length| self.bytes as u64 >= length)
    }
}

impl Drop for LogLine {
    fn drop(&mut self) {
        if !self.is_over() {
            self.trouble = Some(Trouble::ClientLeft);
        }
        if self.status.is_none() {
            self.counts.count_without_head(self.cache);
        }
        if let Some(followed) = &self.followed {
            followed.is_told(self.trouble, self.status);
        }
        let status = self.status.map(|status| status.as_u16());
        let status: &dyn Value = match &status {
            Some(status) => status,
            None => &"none",
        };
        tracing::info!(
            method = self.method.as_str(),
            host = self.host,
            path = self.path,
            status,
            cache = self.cache.map(CacheResult::name),
            coding = self.coding,
            bytes = self.bytes,
            time = ?self.start.elapsed(),
            upstream = self.upstream.as_ref().map(Authority::as_str),
            error = self.trouble.map(Trouble::word),
        );
    }
}

/// The host that a request is for, with its port if it has one, or the
/// response that refuses the request. The one in the target goes before the
/// header, which has to be valid all the same.
fn host<B>(request: &Request<B>) -> Result<&str, OwnResponse> {
    if request.method() == Method::CONNECT {
        return Err(NO_TUNNEL);
    }
    let uri = request.uri();
    let authority = match (uri.scheme(), uri.authority()) {
        (None, None) if uri.path().starts_with('/') => None,
        (Some(_), Some(authority)) => Some(authority),
        _ => return Err(INVALID_TARGET),
    };
    let mut hosts = request.headers().get_all(header::HOST).iter();
    let host = match (hosts.next(), hosts.next()) {
        (Some(host), None) => host.to_str().map_err(|_| INVALID_HOST)?,
        (None, _) => return Err(NO_HOST),
        (Some(_), Some(_)) => return Err(SEVERAL_HOSTS),
    };
    if !is_host_with_port(host) {
        return Err(INVALID_HOST);
    }
    match authority.map(|authority| without_user(authority.as_str())) {
        None => Ok(host),
        Some(host) if is_host_with_port(host) => Ok(host),
        Some(_) => Err(INVALID_TARGET_HOST),
    }
}

/// What a request says its host is, valid or not, for the log.
fn said_host<B>(request: &Request<B>) -> Option<&str> {
    let host = match request.uri().authority() {
        Some(authority) => authority.as_str(),
        None => request.headers().get(header::HOST)?.to_str().ok()?,
    };
    Some(without_user(host))
}

fn without_user(authority: &str) -> &str {
    authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host)
}

/// Whether `host` is a host with an optional port by RFC 9110 §7.2, less two
/// forms that its grammar allows: an empty host, and an address in brackets
/// that is not IPv6. As there, a port may be empty.
fn is_host_with_port(host: &str) -> bool {
    let (is_host, rest) = match host.strip_prefix('[').and_then(|h| h.split_once(']')) {
        Some((address, rest)) => (address.parse::<Ipv6Addr>().is_ok(), rest),
        None => {
            let (name, rest) = host.split_at(host.find(':').unwrap_or(host.len()));
            (is_registered_name(name), rest)
        }
    };
    let is_port = match rest.strip_prefix(':') {
        Some(port) => port.bytes().all(|b| b.is_ascii_digit()),
        None => rest.is_empty(),
    };
    is_host && is_port
}

/// Whether `name` is a `reg-name` by RFC 3986 §3.2.2, as an IPv4 address is
/// too, and not empty.
fn is_registered_name(name: &str) -> bool {
    let is_allowed = |b: u8| b.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=%".contains(&b);
    let is_escape =
        |after: &str| after.len() >= 2 && after.bytes().take(2).all(|b| b.is_ascii_hexdigit());
    !name.is_empty() && name.bytes().all(is_allowed) && name.split('%').skip(1).all(is_escape)
}

/// Adds forebay's member after those that `Cache-Status` already has.
fn with_cache_status(mut response: Response<Content>, member: Member) -> Response<Content> {
    let member = visible(&member.to_string());
    response.headers_mut().append(header::CACHE_STATUS, member);
    response
}

/// forebay's member of `Cache-Status`, with parameters of RFC 9211. Each is
/// there when it is set.
#[derive(Default)]
struct Member {
    is_hit: bool,
    /// Why the upstream was asked.
    fwd: Option<&'static str>,
    /// The status that the upstream gave.
    fwd_status: Option<StatusCode>,
    is_stored: bool,
    /// Whether another request started the fetch.
    has_joined: bool,
    /// For how many seconds the object is fresh.
    ttl: Option<i64>,
    /// What else there is to say.
    detail: Option<&'static str>,
}

impl Member {
    /// The member of a response that the upstream gave with `status`.
    fn forwarded(fwd: &'static str, status: StatusCode) -> Self {
        Self {
            fwd: Some(fwd),
            fwd_status: Some(status),
            ..Self::default()
        }
    }

    /// The member of an object that a fetch stored when the upstream gave
    /// `status`.
    fn stored(fwd: &'static str, status: StatusCode, has_joined: bool) -> Self {
        Self {
            is_stored: true,
            has_joined,
            ..Self::forwarded(fwd, status)
        }
    }
}

impl Display for Member {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("forebay")?;
        if self.is_hit {
            f.write_str("; hit")?;
        }
        if let Some(fwd) = self.fwd {
            write!(f, "; fwd={fwd}")?;
        }
        if let Some(status) = self.fwd_status {
            write!(f, "; fwd-status={}", status.as_u16())?;
        }
        if self.is_stored {
            f.write_str("; stored")?;
        }
        if self.has_joined {
            f.write_str("; collapsed")?;
        }
        if let Some(ttl) = self.ttl {
            write!(f, "; ttl={ttl}")?;
        }
        if let Some(detail) = self.detail {
            write!(f, "; detail={detail}")?;
        }
        Ok(())
    }
}

/// The member of the response to a request that was passed.
fn passed(reason: PassReason, status: StatusCode) -> Member {
    let detail = match reason {
        PassReason::Method => return Member::forwarded("method", status),
        PassReason::Authorization => "authorization",
        PassReason::Body => "body",
        PassReason::Connection => "connection",
        PassReason::Precondition => "precondition",
        PassReason::Remembered => "remembered",
        PassReason::WebSocket => "websocket",
    };
    Member {
        detail: Some(detail),
        ..Member::forwarded("bypass", status)
    }
}

/// A response of the upstream to a request that was looked up. `detail` is
/// why it is not stored or why the upstream was asked, if there is more to say
/// than its status and `fwd`.
fn from_upstream(
    response: Response<UpstreamBody>,
    fwd: &'static str,
    detail: Option<&'static str>,
) -> (Response<Content>, Member) {
    let member = Member {
        detail,
        ..Member::forwarded(fwd, response.status())
    };
    (response.map(Content::Upstream), member)
}

/// A response of the upstream that is not stored, with as much of its body as
/// answers the request. A 206 has no `Accept-Ranges`: that of the origin may say
/// that it gives none.
fn upstream_response(
    mut response: Response<UpstreamBody>,
    decision: PartDecision,
    now: SystemTime,
) -> Response<Content> {
    match decision {
        PartDecision::Whole => response.map(Content::Upstream),
        PartDecision::Part { part, length } => {
            set_part(&mut response, part, length);
            response.headers_mut().remove(header::ACCEPT_RANGES);
            response.map(|body| Content::UpstreamPart(UpstreamPart::new(body, part)))
        }
        PartDecision::Outside { length } => outside_response(length, now),
    }
}

/// The response that an object is at `now` to a request: the form that the
/// request gets or a part of it, or a 304 when the request has conditions that
/// match the object. hyper leaves the body out for a HEAD.
fn object_response<B>(
    request: &Request<B>,
    Answering { reader, coding }: Answering,
    now: SystemTime,
    log: &mut LogLine,
) -> Response<Content> {
    let head = reader.head();
    let forms = reader.forms();
    let is_made = forms.first().is_none_or(|sent| sent.coding != coding);
    let mut headers = policy::form_headers(head.status, &head.headers, coding, is_made);
    headers.insert(header::AGE, head.times.age(now).into());
    if policy::is_not_modified(request.headers(), head.status, &head.headers) {
        return not_modified_response(&headers);
    }
    let decision = part_of_object(request, &reader);
    if let PartDecision::Outside { length } = decision {
        return outside_response(length, now);
    }
    if let Some(length) = length_of_form(&reader, coding) {
        headers.insert(header::CONTENT_LENGTH, length.into());
    }
    let mut response = Response::new(());
    *response.status_mut() = head.status;
    *response.headers_mut() = headers;
    log.coding = coding.name();
    let mut reader = reader.of_form(coding).expect("it is one of the forms");
    if let PartDecision::Part { part, length } = decision {
        set_part(&mut response, part, length);
        reader = reader.of_part(part);
    }
    response.map(|()| Content::Object(ObjectBody::new(reader)))
}

/// The 304 in place of a 200 with these headers.
fn not_modified_response(whole: &HeaderMap) -> Response<Content> {
    let mut response = Response::new(Content::Own(Full::default()));
    *response.status_mut() = StatusCode::NOT_MODIFIED;
    *response.headers_mut() = policy::not_modified_headers(whole);
    response
}

/// The length of the form of an object with this coding, or `None` when there is
/// none or its length is not known. A response that is still written has the
/// length that its headers say.
fn length_of_form(reader: &Reader, coding: Coding) -> Option<u64> {
    let forms = reader.forms();
    let form = forms.iter().find(|form| form.coding == coding)?;
    form.length
        .or_else(|| policy::content_length(&reader.head().headers))
}

/// How much of the identity form of an object answers a request that has no
/// conditions that match it.
fn part_of_object<B>(request: &Request<B>, reader: &Reader) -> PartDecision {
    let head = reader.head();
    policy::decide_part(
        request.method(),
        request.headers(),
        head.status,
        &head.headers,
        length_of_form(reader, Coding::Identity),
    )
}

/// Whether a request is answered by a part of an object that is too far from
/// what is written of it by now.
fn is_far_from_what_is_written<B>(request: &Request<B>, reader: &Reader) -> bool {
    let head = reader.head();
    match part_of_object(request, reader) {
        PartDecision::Part { part, .. } => {
            !policy::is_not_modified(request.headers(), head.status, &head.headers)
                && !policy::is_near(part.first, reader.written())
        }
        PartDecision::Whole | PartDecision::Outside { .. } => false,
    }
}

/// Makes the 206 for a part of a body of `length` bytes of the head of a whole
/// response.
fn set_part<B>(response: &mut Response<B>, part: Part, length: u64) {
    *response.status_mut() = StatusCode::PARTIAL_CONTENT;
    let headers = response.headers_mut();
    let range = format!("bytes {}-{}/{length}", part.first, part.last);
    headers.insert(header::CONTENT_RANGE, visible(&range));
    headers.insert(header::CONTENT_LENGTH, part.length().into());
}

/// The 416 to a request for a part that a body of `length` bytes does not have.
fn outside_response(length: u64, now: SystemTime) -> Response<Content> {
    let mut response = Response::new(Content::Own(Full::default()));
    *response.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_RANGE, visible(&format!("bytes */{length}")));
    headers.insert(header::CONTENT_LENGTH, 0.into());
    add_date(headers, now);
    response
}

/// A value of a header that forebay makes itself.
fn visible(value: &str) -> HeaderValue {
    HeaderValue::from_str(value).expect("it is visible ASCII")
}

/// The response to a request that the upstream gave none to.
fn no_response(why: NoResponse) -> OwnResponse {
    match why {
        NoResponse::NotOpened
        | NoResponse::Broken
        | NoResponse::UnreadableHead
        | NoResponse::ClientLeft
        | NoResponse::UnreadableBody => NO_RESPONSE,
        NoResponse::NotOpenedInTime | NoResponse::NotInTime | NoResponse::ClientStoodStill => {
            NOT_IN_TIME
        }
        NoResponse::SwitchedProtocol => SWITCHED_PROTOCOL,
        NoResponse::UnknownCoding => UNKNOWN_UPSTREAM_CODING,
    }
}

fn own_response((status, text): OwnResponse, now: SystemTime) -> Response<Content> {
    let mut response = Response::new(Content::Own(Full::from(text)));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    add_date(response.headers_mut(), now);
    response
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use http_body_util::{BodyExt, Collected};
    use tempfile::TempDir;

    use crate::{
        policy::Times,
        store::{Addition, Head},
    };

    use super::*;

    /// The object without names of a key.
    fn id(key: &Key) -> ObjectId {
        ObjectId::without_names(key.clone())
    }

    const NOW: SystemTime = UNIX_EPOCH;

    /// The head of an object that forebay compresses, whose body has 9 bytes.
    fn head() -> Head {
        let kept = NOW + Duration::from_secs(60);
        Head {
            times: Times {
                born: NOW,
                fresh: kept,
                while_revalidate: kept,
                if_error: kept,
                keep: kept,
            },
            status: StatusCode::OK,
            headers: HeaderMap::from_iter([
                (header::CONTENT_LENGTH, 9.into()),
                (header::CONTENT_TYPE, HeaderValue::from_static("text/html")),
                (header::ETAG, HeaderValue::from_static("\"a\"")),
            ]),
        }
    }

    fn log() -> LogLine {
        LogLine {
            start: Instant::now(),
            method: Method::GET,
            host: None,
            path: "/".to_owned(),
            status: None,
            cache: None,
            coding: None,
            bytes: 0,
            upstream: None,
            trouble: None,
            followed: None,
            length: None,
            has_ended: false,
            counts: Arc::default(),
        }
    }

    #[tokio::test]
    async fn a_form_that_is_not_copied_yet_has_its_own_length() {
        let dir = TempDir::new().unwrap();
        let (store, _) = Store::open(
            dir.path(),
            u64::MAX,
            NOW,
            |_| None,
            |_| Some(Coding::Identity),
            |_, _| None::<()>,
        )
        .unwrap();
        let key = Key::new("www.example.com", "/");
        let mut writer = store
            .write(&id(&key), head(), Coding::Identity)
            .await
            .unwrap();
        writer.write("some text".into()).await.unwrap();
        writer.end(NOW, || 0).await.unwrap();
        add_form(&store, &key, Coding::Brotli, "short").await;

        // As after a 304, before the first byte is copied.
        let object = store.read(&id(&key)).await.unwrap().unwrap();
        let both = [Coding::Identity, Coding::Brotli];
        let written = store.write_again(&id(&key), head(), &object, &both).await;
        let (writer, _bodies) = written.unwrap();
        for (accepted, coding, length, etag) in [
            ("br", Some("br"), "5", "W/\"a\""),
            ("gzip", None, "9", "\"a\""),
        ] {
            let request = Request::get("/").header(header::ACCEPT_ENCODING, accepted);
            let request = request.body(()).unwrap();
            let reader = writer.source().reader();
            let forms = Queue::default();
            let answering = Answering::of(reader, &id(&key), request.headers(), &forms).unwrap();
            let response = object_response(&request, answering, NOW, &mut log());
            let headers = response.headers();
            let sent = headers.get(header::CONTENT_ENCODING);
            assert_eq!(sent.map(|coding| coding.to_str().unwrap()), coding);
            assert_eq!(headers[header::CONTENT_LENGTH], length, "{accepted}");
            assert_eq!(headers[header::ETAG], etag, "{accepted}");
        }
    }

    #[tokio::test]
    async fn a_file_that_is_not_written_to_its_end_is_an_error_of_the_store() {
        let dir = TempDir::new().unwrap();
        let coding = |_: &Head| Some(Coding::Identity);
        let opened = Store::open(
            dir.path(),
            u64::MAX,
            NOW,
            |_| None,
            coding,
            |_, _| None::<()>,
        );
        let store = opened.unwrap().0;
        let id = id(&Key::new("www.example.com", "/"));
        let writer = store.write(&id, head(), Coding::Identity).await.unwrap();
        let mut body = Body {
            content: Content::Object(ObjectBody::new(writer.source().reader())),
            log: log(),
        };
        drop(writer);
        let frame = body.frame().await.expect("the body does not end");
        assert_eq!(frame.unwrap_err(), Trouble::Store);
        assert_eq!(body.log.trouble, Some(Trouble::Store));
        assert!(body.log.is_over());
    }

    /// Adds a form with this coding and this body to the object with this key.
    async fn add_form(store: &Store, key: &Key, coding: Coding, body: &'static str) {
        let object = store.read(&id(key)).await.unwrap().unwrap();
        let mut form = store.write_form(coding).await.unwrap();
        form.write(body.into()).await.unwrap();
        let number = object.body_number().unwrap();
        let added = store.add_form(&id(key), number, form, NOW, |_| true).await;
        assert_eq!(added.unwrap(), Addition::Added);
    }

    #[tokio::test]
    async fn a_request_gets_the_smallest_form_that_answers_it_with_the_headers_of_that() {
        let dir = TempDir::new().unwrap();
        let coding = |_: &Head| Some(Coding::Gzip);
        let opened = Store::open(
            dir.path(),
            u64::MAX,
            NOW,
            |_| None,
            coding,
            |_, _| None::<()>,
        );
        let store = opened.unwrap().0;
        let key = Key::new("www.example.com", "/");
        let mut in_gzip = head();
        let gzip = HeaderValue::from_static("gzip");
        in_gzip.headers.insert(header::CONTENT_ENCODING, gzip);
        in_gzip.headers.insert(header::CONTENT_LENGTH, 7.into());
        let mut writer = store.write(&id(&key), in_gzip, Coding::Gzip).await.unwrap();
        writer.write("in gzip".into()).await.unwrap();
        writer.end(NOW, || 0).await.unwrap();
        add_form(&store, &key, Coding::Identity, "the whole text").await;
        add_form(&store, &key, Coding::Brotli, "small").await;

        let (strong, weak) = ("\"a\"", "W/\"a\"");
        let accept = |codings| (header::ACCEPT_ENCODING, codings);
        let range = |range| (header::RANGE, range);
        let whole = "the whole text";
        for (lines, status, etag, coding, content_range, body) in [
            (&[][..], 200, weak, None, None, whole),
            (
                &[accept("gzip")],
                200,
                strong,
                Some("gzip"),
                None,
                "in gzip",
            ),
            (&[accept("gzip, br")], 200, weak, Some("br"), None, "small"),
            (
                &[accept("gzip"), range("bytes=4-8")],
                206,
                weak,
                None,
                Some("bytes 4-8/14"),
                "whole",
            ),
            (
                &[range("bytes=-4")],
                206,
                weak,
                None,
                Some("bytes 10-13/14"),
                "text",
            ),
            (
                &[range("bytes=4-8"), (header::IF_RANGE, strong)],
                200,
                weak,
                None,
                None,
                whole,
            ),
            (
                &[accept("gzip"), (header::IF_NONE_MATCH, weak)],
                304,
                strong,
                None,
                None,
                "",
            ),
            (
                &[(header::IF_NONE_MATCH, strong)],
                304,
                weak,
                None,
                None,
                "",
            ),
        ] {
            let mut request = Request::new(());
            for (name, value) in lines {
                let value = HeaderValue::from_static(value);
                request.headers_mut().insert(name, value);
            }
            let reader = store.read(&id(&key)).await.unwrap().unwrap();
            let forms = Queue::default();
            let object = Answering::of(reader, &id(&key), request.headers(), &forms).unwrap();
            let response = object_response(&request, object, NOW, &mut log());
            assert_eq!(response.status(), status, "{lines:?}");
            let line = |name| {
                let line = response.headers().get(name);
                line.map(|line| line.to_str().unwrap())
            };
            assert_eq!(line(header::ETAG), Some(etag), "{lines:?}");
            assert_eq!(line(header::VARY), Some("Accept-Encoding"), "{lines:?}");
            assert_eq!(line(header::CONTENT_ENCODING), coding, "{lines:?}");
            assert_eq!(line(header::CONTENT_RANGE), content_range, "{lines:?}");
            let is_identity = status != 304 && coding.is_none();
            let ranges = is_identity.then_some("bytes");
            assert_eq!(line(header::ACCEPT_RANGES), ranges, "{lines:?}");
            let length = (status != 304).then(|| body.len().to_string());
            assert_eq!(line(header::CONTENT_LENGTH), length.as_deref(), "{lines:?}");
            let got = response.into_body().collect().await;
            let got = got.ok().map(Collected::to_bytes);
            assert_eq!(got.as_deref(), Some(body.as_bytes()), "{lines:?}");
        }
    }
}
