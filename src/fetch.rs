//! Requests to the upstream, of which one at a time fetches an object.

use std::{
    collections::HashMap,
    error::Error,
    io, iter,
    pin::{Pin, pin},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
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
    client::legacy::{self, Client, connect::HttpConnector},
    rt::{TokioExecutor, TokioTimer},
};
use tokio::{
    sync::{oneshot, watch},
    time::{Instant, Sleep, sleep, timeout_at},
};

use crate::{
    Clock,
    policy::{self, CONNECTION_HEADERS, FetchDecision, Key, ObjectState, Times},
    store::{CopyError, Head, Reader, Source, Store, Writer},
};

/// How long a connection to an upstream has to open.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long an upstream has to send the head of its response, from when the
/// body of the request last moved.
const HEAD_TIMEOUT: Duration = Duration::from_secs(60);

/// How long the body of a response may stand still.
const BODY_TIMEOUT: Duration = Duration::from_secs(60);

/// The headers of a client's request that ask for less than the response.
const CONDITIONS: [HeaderName; 6] = [
    header::IF_MATCH,
    header::IF_NONE_MATCH,
    header::IF_MODIFIED_SINCE,
    header::IF_UNMODIFIED_SINCE,
    header::IF_RANGE,
    header::RANGE,
];

/// Where a request goes.
#[derive(Clone)]
pub struct Destination {
    host: HeaderValue,
    upstream: Authority,
}

impl Destination {
    /// `host` is what the upstream gets as `Host`. It has to be visible
    /// ASCII.
    pub fn new(host: &str, upstream: Authority) -> Self {
        let host = HeaderValue::from_str(host).expect("a host is visible ASCII");
        Self { host, upstream }
    }
}

/// Why an upstream gave no response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoResponse {
    /// The connection did not open.
    NotOpened,
    /// The connection broke before the whole head of a response had arrived.
    /// Those who wait for a fetch get it too when that ends without telling
    /// what it got.
    Broken,
    /// What came in place of the head cannot be read, or is too large.
    UnreadableHead,
    /// The connection did not open in time, or the head did not arrive in
    /// time.
    Late,
    /// The upstream switched to another protocol.
    SwitchedProtocol,
    /// The response has a transfer coding other than chunked.
    UnknownCoding,
}

/// What an upstream gave.
pub struct Answer {
    /// It is without the headers of the connection, and has the time when it
    /// came as its `Date` where the upstream gave none.
    pub response: Response<UpstreamBody>,
    /// What it means to a fetch.
    pub decision: FetchDecision,
}

impl Answer {
    /// Why it may not be stored, as a token of `Cache-Status`. `None` when it
    /// may, and when it is a failure.
    pub fn detail(&self) -> Option<&'static str> {
        match self.decision {
            FetchDecision::NotStored(reason) => Some(reason.token()),
            FetchDecision::Stored(_)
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
}

/// What a fetch gives to a request.
pub enum Fetched {
    /// The object, which may still be written.
    Stored(Reader),
    /// The object that a 304 refreshed, which may still be written.
    Refreshed(Reader),
    /// The stale object that may be served although the fetch failed.
    Stale {
        object: Reader,
        /// The status that the upstream gave, or `None` when it gave no
        /// response.
        status: Option<StatusCode>,
    },
    /// The response, for the request that started the fetch.
    NotStored(NotStored),
    /// Nothing: there is neither an object nor a response for this request.
    Nothing,
}

/// Sends requests to the upstreams, and stores what a fetch brings. A clone
/// shares the connections and the fetches.
#[derive(Clone)]
pub struct Fetcher {
    client: Client<HttpConnector, RequestBody>,
    /// Opens a connection for each request, and keeps none.
    unpooled: Client<HttpConnector, RequestBody>,
    store: Store,
    clock: Clock,
    running: Arc<Running>,
}

impl Fetcher {
    pub fn new(store: Store, clock: Clock) -> Self {
        let mut connector = HttpConnector::new();
        connector.set_connect_timeout(Some(CONNECT_TIMEOUT));
        connector.set_nodelay(true);
        let client = Client::builder(TokioExecutor::new())
            .pool_timer(TokioTimer::new())
            .build(connector.clone());
        let unpooled = Client::builder(TokioExecutor::new())
            .pool_max_idle_per_host(0)
            .build(connector);
        Self {
            client,
            unpooled,
            store,
            clock,
            running: Arc::default(),
        }
    }

    /// How many fetches run, which are those that a request may join.
    pub fn running(&self) -> usize {
        self.running.lock().len()
    }

    /// Joins the fetch that runs for `key`, or starts one, which goes on
    /// when nobody waits for it, also when what this gives is dropped at
    /// once.
    ///
    /// `object` is the state that the store gave for the key. When none runs
    /// and the store has another by now, this gives `None`, and the store is
    /// to be asked again. A fetch that starts sends a GET with what `request` has.
    pub fn join<B>(
        &self,
        key: &Key,
        object: Option<ObjectState>,
        request: &Request<B>,
        to: &Destination,
    ) -> Option<Waiting> {
        let mut fetches = self.running.lock();
        if let Some(outcome) = fetches.get(key) {
            return Some(Waiting {
                outcome: outcome.clone(),
                own: None,
            });
        }
        if self.store.state(key) != object {
            return None;
        }
        let (outcome, receiver) = watch::channel(None);
        let (own, own_receiver) = oneshot::channel();
        fetches.insert(key.clone(), receiver.clone());
        drop(fetches);
        let place = Place {
            key: key.clone(),
            running: self.running.clone(),
        };
        let waiters = Waiters { outcome, own };
        let fetcher = self.clone();
        let (request, to) = (fetch_request(request), to.clone());
        tokio::spawn(async move { fetcher.fetch(place, request, &to, waiters).await });
        Some(Waiting {
            outcome: receiver,
            own: Some(own_receiver),
        })
    }

    async fn fetch(
        &self,
        place: Place,
        mut request: Request<()>,
        to: &Destination,
        waiters: Waiters,
    ) {
        let key = &place.key;
        let object = self.read(key).await;
        let conditions = object.as_ref().map(|object| {
            let head = object.head();
            policy::revalidation_conditions(head.status, &head.headers)
        });
        let conditions = conditions.unwrap_or_default();
        let revalidated = object
            .as_ref()
            .filter(|_| !conditions.is_empty())
            .map(|object| &object.head().headers);
        request.headers_mut().extend(conditions);
        let answer = match self.send_repeatable(request, to, revalidated).await {
            Ok(answer) => answer,
            Err(why) => {
                let stale = self.fail(key, object, None);
                drop(place);
                return waiters.tell(stale.unwrap_or(Outcome::NoResponse(why)));
            }
        };
        let mut detail = answer.detail();
        let Answer { response, decision } = answer;
        if let FetchDecision::Stored(times) = decision {
            if let Some(writer) = self.write_head(key, times, &response).await {
                waiters.tell(Outcome::Stored(writer.source()));
                return self.write_body(place, writer, response.into_body()).await;
            }
            detail = Some("store-error");
        }
        if let FetchDecision::Refreshed(times) = decision
            && let Some(object) = object
        {
            let headers = response.into_parts().0.headers;
            return self.refresh(place, object, times, &headers, waiters).await;
        }
        if decision == FetchDecision::Failed {
            let stale = self.fail(key, object, Some(response.status()));
            drop(place);
            return match stale {
                Some(stale) => waiters.tell(stale),
                None => waiters.give(NotStored { response, detail }),
            };
        }
        self.remove(key).await;
        drop(place);
        if decision == FetchDecision::NotRefreshed {
            return waiters.tell(Outcome::Nothing);
        }
        waiters.give(NotStored { response, detail });
    }

    /// Notes that a fetch has just failed. Gives what those who wait learn
    /// when `object`, the one that was there, may still be served. `status`
    /// is the one that the upstream gave, if it gave a response.
    fn fail(
        &self,
        key: &Key,
        object: Option<Reader>,
        status: Option<StatusCode>,
    ) -> Option<Outcome> {
        let now = (self.clock)();
        self.store.mark_failed(key, now);
        let object = object.filter(|object| object.head().times.is_served_on_failure(now))?;
        Some(Outcome::Stale {
            object: object.source(),
            status,
        })
    }

    /// Gives a reader of the object with this key, or `None` when there is
    /// none that can be read.
    async fn read(&self, key: &Key) -> Option<Reader> {
        let read = self.store.read(key, (self.clock)()).await;
        read.unwrap_or_else(|error| {
            log_not_read(key, &error);
            None
        })
    }

    async fn remove(&self, key: &Key) {
        if let Err(error) = self.store.remove(key).await {
            tracing::warn!(
                "cannot remove the object of {}: {error}",
                key.without_query()
            );
        }
    }

    /// Stores an object again with new times and with the headers of a 304
    /// laid over its own. When its body cannot be read, it is removed. When it
    /// cannot be stored for another reason, the store stays as it was.
    async fn refresh(
        &self,
        place: Place,
        mut object: Reader,
        times: Times,
        headers: &HeaderMap,
        waiters: Waiters,
    ) {
        let head = Head {
            times,
            status: object.head().status,
            headers: policy::refreshed_headers(&object.head().headers, headers),
        };
        let mut writer = match self.store.write(&place.key, head).await {
            Ok(writer) => writer,
            Err(error) => {
                log_not_stored(&place.key, &error);
                drop(place);
                return waiters.tell(Outcome::Nothing);
            }
        };
        waiters.tell(Outcome::Refreshed(writer.source()));
        loop {
            match writer.copy(&mut object).await {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    match error {
                        CopyError::NotRead(error) => {
                            log_not_read(&place.key, &error);
                            self.remove(&place.key).await;
                        }
                        CopyError::NotWritten(error) => log_not_stored(&place.key, &error),
                    }
                    // A request that comes now is not to join.
                    drop(place);
                    return;
                }
            }
        }
        if let Err(error) = writer.end((self.clock)()).await {
            log_not_stored(&place.key, &error);
        }
    }

    /// Starts to store a response, or gives `None` when the store does not
    /// take it.
    async fn write_head(
        &self,
        key: &Key,
        times: Times,
        response: &Response<UpstreamBody>,
    ) -> Option<Writer> {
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
        match self.store.write(key, head).await {
            Ok(writer) => Some(writer),
            Err(error) => {
                log_not_stored(key, &error);
                None
            }
        }
    }

    /// Writes the body as it arrives and puts the object into the store. When
    /// the body does not come to its end, the store stays as it was.
    async fn write_body(&self, place: Place, mut writer: Writer, mut body: UpstreamBody) {
        while let Some(frame) = body.frame().await {
            let written = match frame.map(Frame::into_data) {
                Ok(Ok(part)) => writer.write(part).await,
                // Trailers are not stored.
                Ok(Err(_)) => Ok(()),
                Err(_) => {
                    self.store.mark_failed(&place.key, (self.clock)());
                    // A request that comes now is not to join.
                    drop(place);
                    return;
                }
            };
            if let Err(error) = written {
                log_not_stored(&place.key, &error);
                drop(place);
                return;
            }
        }
        if let Err(error) = writer.end((self.clock)()).await {
            log_not_stored(&place.key, &error);
        }
    }

    /// The client for the first try of a request with this method. A connection
    /// that carried a HEAD is not used again: a body that the upstream sends to
    /// it would be taken for the next response.
    fn client_for(&self, method: &Method) -> &Client<HttpConnector, RequestBody> {
        if method == Method::HEAD {
            &self.unpooled
        } else {
            &self.client
        }
    }

    /// Sends a request that may reach the upstream twice, and once more on a new
    /// connection when the first one breaks before the head of a response has
    /// arrived. `revalidated` are the headers of the object that the conditions
    /// of a fetch are about, if it has any.
    async fn send_repeatable(
        &self,
        request: Request<()>,
        to: &Destination,
        revalidated: Option<&HeaderMap>,
    ) -> Result<Answer, NoResponse> {
        let client = self.client_for(request.method());
        let first = request.clone().map(|()| None);
        match self.send_with(client, first, to, revalidated).await {
            Err(NoResponse::Broken) => {
                let second = request.map(|()| None);
                self.send_with(&self.unpooled, second, to, revalidated)
                    .await
            }
            result => result,
        }
    }

    /// Sends a request of a client to its upstream, with its body if it has
    /// one, and without the headers of the connection. A GET or a HEAD without
    /// a body is sent once more, on a new connection, when the first one breaks
    /// before the head of a response has arrived.
    pub async fn send(
        &self,
        request: Request<Incoming>,
        to: &Destination,
    ) -> Result<Answer, NoResponse> {
        if policy::is_repeatable(request.method(), request.headers()) {
            return self.send_repeatable(request.map(|_| ()), to, None).await;
        }
        let client = self.client_for(request.method());
        self.send_with(client, request.map(Some), to, None).await
    }

    async fn send_with(
        &self,
        client: &Client<HttpConnector, RequestBody>,
        mut request: Request<Option<Incoming>>,
        to: &Destination,
        revalidated: Option<&HeaderMap>,
    ) -> Result<Answer, NoResponse> {
        request.headers_mut().insert(header::HOST, to.host.clone());
        *request.uri_mut() = upstream_uri(&to.upstream, request.uri());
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

        let sent = (self.clock)();
        let (moved, last_move) = watch::channel(Instant::now());
        let request = request.map(|incoming| RequestBody { incoming, moved });
        let mut response = pin!(client.request(request));
        let mut response = loop {
            let deadline = *last_move.borrow() + HEAD_TIMEOUT;
            match timeout_at(deadline, &mut response).await {
                Ok(Ok(response)) => break response,
                Ok(Err(error)) if is_connect_timeout(&error) => return Err(NoResponse::Late),
                Ok(Err(error)) if error.is_connect() => return Err(NoResponse::NotOpened),
                Ok(Err(error)) if is_unreadable_head(&error) => {
                    return Err(NoResponse::UnreadableHead);
                }
                Ok(Err(_)) => return Err(NoResponse::Broken),
                Err(_) if *last_move.borrow() + HEAD_TIMEOUT > deadline => {}
                Err(_) => return Err(NoResponse::Late),
            }
        };
        let arrived = (self.clock)();
        if response.status() == StatusCode::SWITCHING_PROTOCOLS {
            return Err(NoResponse::SwitchedProtocol);
        }
        if has_unknown_coding(response.headers()) {
            return Err(NoResponse::UnknownCoding);
        }
        let (status, headers) = (response.status(), response.headers());
        let decision = policy::decide_fetch(sent, arrived, status, headers, revalidated);
        *response.version_mut() = Version::HTTP_11;
        remove_connection_headers(response.headers_mut());
        add_date(response.headers_mut(), arrived);
        let response = response.map(|incoming| UpstreamBody {
            incoming,
            timeout: None,
        });
        Ok(Answer { response, decision })
    }
}

/// The fetches that run, each with what tells its outcome.
#[derive(Default)]
struct Running(Mutex<HashMap<Key, watch::Receiver<Option<Outcome>>>>);

impl Running {
    fn lock(&self) -> MutexGuard<'_, HashMap<Key, watch::Receiver<Option<Outcome>>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The place of a fetch among those that run. A request that comes after it
/// is dropped starts another.
struct Place {
    key: Key,
    running: Arc<Running>,
}

impl Drop for Place {
    fn drop(&mut self) {
        self.running.lock().remove(&self.key);
    }
}

/// What everyone who waits for a fetch learns of it.
#[derive(Clone)]
enum Outcome {
    /// The object is written, or it was.
    Stored(Source),
    /// The object that a 304 refreshed is written, or it was.
    Refreshed(Source),
    /// The fetch failed, and the object that was there may be served. The
    /// status is the one that the upstream gave, if it gave a response.
    Stale {
        object: Source,
        status: Option<StatusCode>,
    },
    /// There is no object to give. The response goes to the request that
    /// started the fetch.
    NotStored,
    /// There is neither an object nor a response to give.
    Nothing,
    NoResponse(NoResponse),
}

/// The requests that wait for a fetch, as it sees them.
struct Waiters {
    outcome: watch::Sender<Option<Outcome>>,
    /// Takes a response that is not stored, for the request that started the
    /// fetch.
    own: oneshot::Sender<NotStored>,
}

impl Waiters {
    fn tell(self, outcome: Outcome) {
        self.outcome.send_replace(Some(outcome));
    }

    /// Gives a response that is not stored to the request that started the
    /// fetch, if that one still waits.
    fn give(self, response: NotStored) {
        let _ = self.own.send(response);
        self.outcome.send_replace(Some(Outcome::NotStored));
    }
}

/// A request that waits for a fetch.
pub struct Waiting {
    outcome: watch::Receiver<Option<Outcome>>,
    /// Gives a response that is not stored, to the request that started the
    /// fetch.
    own: Option<oneshot::Receiver<NotStored>>,
}

impl Waiting {
    /// Whether another request started the fetch.
    pub fn has_joined(&self) -> bool {
        self.own.is_none()
    }

    /// Waits for what the fetch gives.
    pub async fn fetched(mut self) -> Result<Fetched, NoResponse> {
        let outcome = match self.outcome.wait_for(Option::is_some).await {
            Ok(outcome) => outcome.clone(),
            Err(_) => None,
        };
        match outcome {
            Some(Outcome::Stored(source)) => Ok(Fetched::Stored(source.reader())),
            Some(Outcome::Refreshed(source)) => Ok(Fetched::Refreshed(source.reader())),
            Some(Outcome::Stale { object, status }) => Ok(Fetched::Stale {
                object: object.reader(),
                status,
            }),
            Some(Outcome::Nothing) => Ok(Fetched::Nothing),
            Some(Outcome::NotStored) => match self.own {
                Some(own) => own
                    .await
                    .map(Fetched::NotStored)
                    .map_err(|_| NoResponse::Broken),
                None => Ok(Fetched::Nothing),
            },
            Some(Outcome::NoResponse(why)) => Err(why),
            None => Err(NoResponse::Broken),
        }
    }
}

/// The body of a request on its way to the upstream. It tells when it last
/// moved.
struct RequestBody {
    incoming: Option<Incoming>,
    moved: watch::Sender<Instant>,
}

impl HttpBody for RequestBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        let Some(incoming) = &mut self.incoming else {
            return Poll::Ready(None);
        };
        let frame = ready!(Pin::new(incoming).poll_frame(cx));
        self.moved.send_replace(Instant::now());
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

/// The body of a response from an upstream. It fails when it stands still for
/// too long.
pub struct UpstreamBody {
    incoming: Incoming,
    /// Set while the upstream is waited for.
    timeout: Option<Pin<Box<Sleep>>>,
}

impl HttpBody for UpstreamBody {
    type Data = Bytes;
    type Error = Box<dyn Error + Send + Sync>;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        if let Poll::Ready(frame) = Pin::new(&mut self.incoming).poll_frame(cx) {
            self.timeout = None;
            return Poll::Ready(frame.map(|frame| frame.map_err(Into::into)));
        }
        let timeout = self
            .timeout
            .get_or_insert_with(|| Box::pin(sleep(BODY_TIMEOUT)));
        ready!(timeout.as_mut().poll(cx));
        Poll::Ready(Some(Err("the body of the response stands still".into())))
    }

    fn is_end_stream(&self) -> bool {
        self.incoming.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.incoming.size_hint()
    }
}

/// The request that a fetch sends when `request` starts it.
fn fetch_request<B>(request: &Request<B>) -> Request<()> {
    let mut fetch = Request::new(());
    *fetch.uri_mut() = request.uri().clone();
    *fetch.headers_mut() = request.headers().clone();
    let headers = fetch.headers_mut();
    // First, as `Connection` may name what is added.
    remove_connection_headers(headers);
    for name in &CONDITIONS {
        headers.remove(name);
    }
    headers.insert(
        header::ACCEPT_ENCODING,
        HeaderValue::from_static("identity"),
    );
    fetch
}

fn log_not_read(key: &Key, error: &io::Error) {
    tracing::warn!("cannot read the object of {}: {error}", key.without_query());
}

fn log_not_stored(key: &Key, error: &io::Error) {
    tracing::warn!(
        "cannot store the object of {}: {error}",
        key.without_query()
    );
}

fn upstream_uri(upstream: &Authority, uri: &Uri) -> Uri {
    let path_and_query = uri
        .path_and_query()
        .cloned()
        .unwrap_or_else(|| PathAndQuery::from_static("/"));
    Uri::builder()
        .scheme(Scheme::HTTP)
        .authority(upstream.clone())
        .path_and_query(path_and_query)
        .build()
        .expect("a scheme, an authority and a path make a URI")
}

fn is_connect_timeout(error: &legacy::Error) -> bool {
    error.is_connect()
        && iter::successors(error.source(), |&error| error.source())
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
    use std::time::SystemTime;

    use tempfile::TempDir;

    use super::*;

    #[tokio::test]
    async fn no_fetch_starts_when_the_store_has_changed_since_it_was_asked() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let store = Store::open(dir.path(), u64::MAX, now).unwrap();
        let fetcher = Fetcher::new(store.clone(), Arc::new(move || now));
        let key = Key::new("www.example.com", "/");
        let to = Destination::new("www.example.com", Authority::from_static("127.0.0.1:1"));
        let join = |object| fetcher.join(&key, object, &Request::new(()), &to);

        let times = Times {
            born: now,
            fresh: now,
            while_revalidate: now,
            if_error: now,
            keep: now,
        };
        let head = Head {
            times,
            status: StatusCode::OK,
            headers: HeaderMap::new(),
        };
        let writer = store.write(&key, head).await.unwrap();
        writer.end(now).await.unwrap();
        store.mark_failed(&key, now);
        let object = |failed| Some(ObjectState { times, failed });
        assert!(join(None).is_none());
        assert!(join(object(None)).is_none());
        assert!(join(object(Some(now))).is_some_and(|waiting| !waiting.has_joined()));
        // One that runs is joined, whatever the store has.
        assert!(join(None).is_some_and(|waiting| waiting.has_joined()));
    }
}
