//! One request, from the route to the response.

use std::time::Duration;

use http_body_util::{Either, Full};
use hyper::{
    HeaderMap, Request, Response, StatusCode, Uri, Version,
    body::{Bytes, Incoming},
    header::{self, HeaderName, HeaderValue},
    http::uri::{Authority, PathAndQuery, Scheme},
};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::{TokioExecutor, TokioTimer},
};

use crate::{config::Route, route};

/// How long a connection to an upstream has to open.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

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

/// The body of a response: from the upstream, or forebay's own.
pub type Body = Either<Incoming, Full<Bytes>>;

/// Answers requests.
pub struct Handler {
    routes: Vec<Route>,
    client: Client<HttpConnector, Incoming>,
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
        let path = request.uri().path();
        let Some(route) = route::find(&self.routes, host.as_deref(), path) else {
            return own_response(StatusCode::NOT_FOUND);
        };
        match self.pass(request, host, &route.upstream).await {
            Ok(response) => response.map(Either::Left),
            Err(status) => own_response(status),
        }
    }

    /// Sends the request to the upstream and gives its response, or the
    /// status that says why there is none.
    async fn pass(
        &self,
        mut request: Request<Incoming>,
        host: Option<String>,
        upstream: &Authority,
    ) -> Result<Response<Incoming>, StatusCode> {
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

        let mut response = self
            .client
            .request(request)
            .await
            .map_err(|_| StatusCode::BAD_GATEWAY)?;
        *response.version_mut() = Version::HTTP_11;
        remove_connection_headers(response.headers_mut());
        Ok(response)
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

fn own_response(status: StatusCode) -> Response<Body> {
    let text = match status {
        StatusCode::NOT_FOUND => "no route takes this request\n",
        _ => "the upstream gave no response\n",
    };
    let mut response = Response::new(Either::Right(Full::from(text)));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}
