//! One request, from the route to the response.

use std::{
    error::Error,
    net::Ipv6Addr,
    pin::Pin,
    task::{Context, Poll, ready},
};

use http_body_util::{Either, Full};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Body as HttpBody, Bytes, Frame, Incoming, SizeHint},
    header::{self, HeaderValue},
};
use tokio::time::Instant;

use crate::{
    config::Route,
    fetch::{Destination, Fetcher, NoResponse, UpstreamBody, has_unknown_coding},
    route,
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
    "forebay purges nothing yet\n",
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
const LATE_RESPONSE: OwnResponse = (
    StatusCode::GATEWAY_TIMEOUT,
    "the upstream did not respond in time\n",
);

type Content = Either<UpstreamBody, Full<Bytes>>;

/// The body of a response, from the upstream or forebay's own. The request
/// is logged when it is dropped.
pub struct Body {
    content: Content,
    log: LogLine,
}

/// Answers requests.
pub struct Handler {
    routes: Vec<Route>,
    fetcher: Fetcher,
}

impl Handler {
    pub fn new(routes: Vec<Route>) -> Self {
        Self {
            routes,
            fetcher: Fetcher::new(),
        }
    }

    pub async fn handle(&self, request: Request<Incoming>) -> Response<Body> {
        let mut log = LogLine {
            start: Instant::now(),
            method: request.method().clone(),
            host: said_host(&request).map(str::to_owned),
            path: request.uri().path().to_owned(),
            status: None,
            bytes: 0,
        };
        let response = self.answer(request).await.unwrap_or_else(own_response);
        log.status = Some(response.status().as_u16());
        response.map(|content| Body { content, log })
    }

    /// The response of the upstream, or the one that forebay makes itself.
    async fn answer(&self, request: Request<Incoming>) -> Result<Response<Content>, OwnResponse> {
        let host = host(&request)?.to_owned();
        if request.method().as_str() == "PURGE" {
            return Err(NO_PURGE);
        }
        let route = route::find(&self.routes, &host, request.uri().path()).ok_or(NO_ROUTE)?;
        let to = Destination::new(&host, route.upstream.clone());
        let response = self.pass(request, &to).await?;
        Ok(response.map(Either::Left))
    }

    /// Sends the request to the upstream and gives its response, or the
    /// one that says why there is none.
    async fn pass(
        &self,
        request: Request<Incoming>,
        to: &Destination,
    ) -> Result<Response<UpstreamBody>, OwnResponse> {
        if has_unknown_coding(request.headers()) {
            return Err(UNKNOWN_CODING);
        }
        self.fetcher.send(request, to).await.map_err(no_response)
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
    /// What the request said, also when it was refused for it.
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

/// The response to a request that the upstream gave none to.
fn no_response(why: NoResponse) -> OwnResponse {
    match why {
        NoResponse::Broken => NO_RESPONSE,
        NoResponse::Late => LATE_RESPONSE,
        NoResponse::SwitchedProtocol => SWITCHED_PROTOCOL,
        NoResponse::UnknownCoding => UNKNOWN_UPSTREAM_CODING,
    }
}

fn own_response((status, text): OwnResponse) -> Response<Content> {
    let mut response = Response::new(Either::Right(Full::from(text)));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}
