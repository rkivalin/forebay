//! Requests to the upstream.

use std::{
    error::Error,
    io, iter,
    pin::{Pin, pin},
    task::{Context, Poll, ready},
    time::Duration,
};

use hyper::{
    HeaderMap, Request, Response, StatusCode, Uri, Version,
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

use crate::policy::CONNECTION_HEADERS;

/// How long a connection to an upstream has to open.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long an upstream has to send the head of its response, from when the
/// body of the request last moved.
const HEAD_TIMEOUT: Duration = Duration::from_secs(60);

/// How long the body of a response may stand still.
const BODY_TIMEOUT: Duration = Duration::from_secs(60);

/// Where a request goes.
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
    /// The connection did not open, or it broke.
    Broken,
    /// The connection did not open in time, or the head did not arrive.
    Late,
    /// The upstream switched to another protocol.
    SwitchedProtocol,
    /// The response has a transfer coding other than chunked.
    UnknownCoding,
}

/// Sends requests to the upstreams.
pub struct Fetcher {
    client: Client<HttpConnector, RequestBody>,
}

impl Fetcher {
    pub fn new() -> Self {
        let mut connector = HttpConnector::new();
        connector.set_connect_timeout(Some(CONNECT_TIMEOUT));
        connector.set_nodelay(true);
        let client = Client::builder(TokioExecutor::new())
            .pool_timer(TokioTimer::new())
            .build(connector);
        Self { client }
    }

    /// Sends a request without the headers of the connection, and gives the
    /// response without those of its own.
    pub async fn send(
        &self,
        mut request: Request<Incoming>,
        to: &Destination,
    ) -> Result<Response<UpstreamBody>, NoResponse> {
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

        let (moved, last_move) = watch::channel(Instant::now());
        let request = request.map(|incoming| RequestBody { incoming, moved });
        let mut response = pin!(self.client.request(request));
        let mut response = loop {
            let deadline = *last_move.borrow() + HEAD_TIMEOUT;
            match timeout_at(deadline, &mut response).await {
                Ok(Ok(response)) => break response,
                Ok(Err(error)) if is_connect_timeout(&error) => return Err(NoResponse::Late),
                Ok(Err(_)) => return Err(NoResponse::Broken),
                Err(_) if *last_move.borrow() + HEAD_TIMEOUT > deadline => {}
                Err(_) => return Err(NoResponse::Late),
            }
        };
        if response.status() == StatusCode::SWITCHING_PROTOCOLS {
            return Err(NoResponse::SwitchedProtocol);
        }
        if has_unknown_coding(response.headers()) {
            return Err(NoResponse::UnknownCoding);
        }
        *response.version_mut() = Version::HTTP_11;
        remove_connection_headers(response.headers_mut());
        Ok(response.map(|incoming| UpstreamBody {
            incoming,
            timeout: None,
        }))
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
