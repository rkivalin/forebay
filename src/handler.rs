//! One request, from the route to the response.

use std::{
    error::Error,
    io, iter,
    pin::{Pin, pin},
    task::{Context, Poll, ready},
    time::Duration,
};

use http_body_util::{Either, Full};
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
    sync::watch,
    time::{Instant, Sleep, sleep, timeout_at},
};

use crate::{config::Route, route};

/// How long a connection to an upstream has to open.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long an upstream has to send the head of its response, from when the
/// body of the request last moved.
const HEAD_TIMEOUT: Duration = Duration::from_secs(60);

/// How long the body of a response may stand still.
const BODY_TIMEOUT: Duration = Duration::from_secs(60);

/// The headers that concern one connection and not the message, next to
/// those that `Connection` names.
const CONNECTION_HEADERS: [HeaderName; 9] = [
    header::CONNECTION,
    HeaderName::from_static("keep-alive"),
    header::TE,
    header::TRAILER,
    header::TRANSFER_ENCODING,
    header::UPGRADE,
    HeaderName::from_static("proxy-connection"),
    header::PROXY_AUTHENTICATE,
    header::PROXY_AUTHORIZATION,
];

/// A response that forebay makes itself: its status and its text.
type OwnResponse = (StatusCode, &'static str);

const NO_ROUTE: OwnResponse = (StatusCode::NOT_FOUND, "no route takes this request\n");
const NO_PURGE: OwnResponse = (
    StatusCode::METHOD_NOT_ALLOWED,
    "forebay purges nothing yet\n",
);
const NO_TUNNEL: OwnResponse = (StatusCode::NOT_IMPLEMENTED, "forebay opens no tunnel\n");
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
const LATE_RESPONSE: OwnResponse = (
    StatusCode::GATEWAY_TIMEOUT,
    "the upstream did not respond in time\n",
);

/// The body of a response, from the upstream or forebay's own. The request
/// is logged when it is dropped.
pub struct Body {
    content: Either<PassedBody, Full<Bytes>>,
    log: LogLine,
}

/// Answers requests.
pub struct Handler {
    routes: Vec<Route>,
    client: Client<HttpConnector, RequestBody>,
}

impl Handler {
    pub fn new(routes: Vec<Route>) -> Self {
        let mut connector = HttpConnector::new();
        connector.set_connect_timeout(Some(CONNECT_TIMEOUT));
        connector.set_nodelay(true);
        let client = Client::builder(TokioExecutor::new())
            .pool_timer(TokioTimer::new())
            .build(connector);
        Self { routes, client }
    }

    pub async fn handle(&self, request: Request<Incoming>) -> Response<Body> {
        let host = host(&request);
        let mut log = LogLine {
            start: Instant::now(),
            method: request.method().clone(),
            host: host.clone(),
            path: request.uri().path().to_owned(),
            status: None,
            bytes: 0,
        };
        let response = match route::find(&self.routes, host.as_deref(), &log.path) {
            _ if request.method().as_str() == "PURGE" => own_response(NO_PURGE),
            _ if request.method() == Method::CONNECT => own_response(NO_TUNNEL),
            Some(route) => match self.pass(request, host, &route.upstream).await {
                Ok(response) => response.map(|incoming| {
                    Either::Left(PassedBody {
                        incoming,
                        timeout: None,
                    })
                }),
                Err(own) => own_response(own),
            },
            None => own_response(NO_ROUTE),
        };
        log.status = Some(response.status().as_u16());
        response.map(|content| Body { content, log })
    }

    /// Sends the request to the upstream and gives its response, or the
    /// one that says why there is none.
    async fn pass(
        &self,
        mut request: Request<Incoming>,
        host: Option<String>,
        upstream: &Authority,
    ) -> Result<Response<Incoming>, OwnResponse> {
        if has_unknown_coding(request.headers()) {
            return Err(UNKNOWN_CODING);
        }
        if request.uri().authority().is_some()
            && let Some(host) = host.and_then(|host| HeaderValue::try_from(host).ok())
        {
            request.headers_mut().insert(header::HOST, host);
        }
        *request.uri_mut() = upstream_uri(upstream, request.uri());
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

        let (moved, last_move) = watch::channel(Instant::now());
        let request = request.map(|incoming| RequestBody { incoming, moved });
        let mut response = pin!(self.client.request(request));
        let mut response = loop {
            let deadline = *last_move.borrow() + HEAD_TIMEOUT;
            match timeout_at(deadline, &mut response).await {
                Ok(Ok(response)) => break response,
                Ok(Err(error)) if is_connect_timeout(&error) => {
                    return Err(LATE_RESPONSE);
                }
                Ok(Err(_)) => return Err(NO_RESPONSE),
                Err(_) if *last_move.borrow() + HEAD_TIMEOUT > deadline => {}
                Err(_) => return Err(LATE_RESPONSE),
            }
        };
        if response.status() == StatusCode::SWITCHING_PROTOCOLS {
            return Err(SWITCHED_PROTOCOL);
        }
        if has_unknown_coding(response.headers()) {
            return Err(UNKNOWN_UPSTREAM_CODING);
        }
        *response.version_mut() = Version::HTTP_11;
        remove_connection_headers(response.headers_mut());
        Ok(response)
    }
}

/// The body of a request on its way to the upstream. It tells when it last
/// moved.
struct RequestBody {
    incoming: Incoming,
    moved: watch::Sender<Instant>,
}

impl HttpBody for RequestBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        let frame = ready!(Pin::new(&mut self.incoming).poll_frame(cx));
        self.moved.send_replace(Instant::now());
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.incoming.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.incoming.size_hint()
    }
}

/// The body of a response on its way to the client. It fails when it stands
/// still for `BODY_TIMEOUT`.
struct PassedBody {
    incoming: Incoming,
    /// Set while the upstream is waited for.
    timeout: Option<Pin<Box<Sleep>>>,
}

impl HttpBody for PassedBody {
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

impl HttpBody for Body {
    type Data = Bytes;
    type Error = Box<dyn Error + Send + Sync>;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let frame = ready!(Pin::new(&mut self.content).poll_frame(cx));
        if let Some(Ok(frame)) = &frame {
            self.log.bytes += frame.data_ref().map_or(0, Bytes::len);
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.content.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.content.size_hint()
    }
}

/// What the log says of a request. It is written when this is dropped: when
/// the response has ended, or when the client has gone away before.
struct LogLine {
    start: Instant,
    method: Method,
    host: Option<String>,
    path: String,
    /// `None` until the response has a head.
    status: Option<u16>,
    bytes: usize,
}

impl Drop for LogLine {
    fn drop(&mut self) {
        tracing::info!(
            method = self.method.as_str(),
            host = self.host,
            path = self.path,
            status = self.status,
            cache = "pass",
            bytes = self.bytes,
            time = ?self.start.elapsed(),
        );
    }
}

/// The host that a request is for, with its port if it has one. The one in
/// the request line goes before the header.
fn host<B>(request: &Request<B>) -> Option<String> {
    if let Some(authority) = request.uri().authority() {
        let authority = authority.as_str();
        let host = authority
            .rsplit_once('@')
            .map_or(authority, |(_, host)| host);
        return Some(host.to_owned());
    }
    let host = request.headers().get(header::HOST)?;
    host.to_str().ok().map(str::to_owned)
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

/// Whether `Transfer-Encoding` is there and says anything but a single
/// `chunked`, which is the only coding that hyper takes off a body. An empty
/// element of its list counts as a coding: hyper does not skip it.
fn has_unknown_coding(headers: &HeaderMap) -> bool {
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

fn remove_connection_headers(headers: &mut HeaderMap) {
    let named: Vec<HeaderName> = headers
        .get_all(header::CONNECTION)
        .iter()
        .flat_map(|value| value.as_bytes().split(|&b| b == b','))
        .filter_map(|name| HeaderName::from_bytes(name.trim_ascii()).ok())
        .collect();
    for name in named.iter().chain(&CONNECTION_HEADERS) {
        headers.remove(name);
    }
}

fn own_response((status, text): OwnResponse) -> Response<Either<PassedBody, Full<Bytes>>> {
    let mut response = Response::new(Either::Right(Full::from(text)));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}
