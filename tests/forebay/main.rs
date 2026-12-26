//! forebay as a whole, in the process of the test, between a scripted origin
//! and a client.

mod client;
mod host;
mod log;
mod origin;
mod pass;
mod shutdown;
mod timeouts;

use std::{convert::Infallible, net::SocketAddr};

use forebay::{
    config::Config,
    server::{self, Server},
};
use http_body_util::{BodyExt, Full, channel::Channel, combinators::BoxBody};
use hyper::{
    HeaderMap, Request,
    body::Bytes,
    header::{HOST, HeaderName},
};

/// A body that a test sends, as a client or as an origin.
type Body = BoxBody<Bytes, Infallible>;

/// Sends the parts of a body one at a time. The body ends when it is
/// dropped.
type BodySender = http_body_util::channel::Sender<Bytes, Infallible>;

fn whole(text: &'static str) -> Body {
    Full::from(text).boxed()
}

fn in_parts() -> (BodySender, Body) {
    let (sender, body) = Channel::new(1);
    (sender, body.boxed())
}

fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
    pairs
        .iter()
        .map(|(name, value)| (HeaderName::from_static(name), value.parse().unwrap()))
        .collect()
}

/// A GET for `uri` at `www.example.com`.
fn get(uri: &str) -> Request<Body> {
    Request::get(uri)
        .header(HOST, "www.example.com")
        .body(whole(""))
        .unwrap()
}

/// Starts forebay with `routes`, in TOML, on a free port of the loopback.
async fn start(routes: &str) -> Server {
    let config: Config = format!(
        r#"
        listen = "127.0.0.1:0"
        cache = {{ dir = "/nonexistent", size = "1MB" }}
        {routes}
        "#
    )
    .parse()
    .unwrap();
    log::collect();
    server::start(config).await.unwrap()
}

/// Starts forebay with one route, which takes every request to `upstream`.
async fn start_for(upstream: SocketAddr) -> Server {
    start(&format!("route = [{{ upstream = \"{upstream}\" }}]")).await
}
