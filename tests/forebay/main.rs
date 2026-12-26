//! forebay as a whole, in the process of the test, between a scripted origin
//! and a client.

mod cache_status;
mod client;
mod hit;
mod host;
mod log;
mod origin;
mod pass;
mod shutdown;
mod start;
mod timeouts;

use std::{
    convert::Infallible,
    io,
    net::SocketAddr,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use forebay::{
    config::Config,
    server::{self, Server},
};
use http_body_util::{BodyExt, Full, channel::Channel, combinators::BoxBody};
use hyper::{
    HeaderMap, Request,
    body::Bytes,
    header::{AUTHORIZATION, HOST, HeaderName},
};
use tempfile::TempDir;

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

/// A GET that is passed.
fn passed(uri: &str) -> Request<Body> {
    let mut request = get(uri);
    let authorization = "Bearer abc".parse().unwrap();
    request.headers_mut().insert(AUTHORIZATION, authorization);
    request
}

/// The time of day. It starts at Tue, 01 Dec 2026 10:00:00 GMT, and stands
/// still until the test moves it.
#[derive(Clone)]
struct TestClock(Arc<Mutex<SystemTime>>);

impl TestClock {
    fn new() -> Self {
        let start = UNIX_EPOCH + Duration::from_secs(1_796_119_200);
        Self(Arc::new(Mutex::new(start)))
    }

    fn now(&self) -> SystemTime {
        *self.0.lock().unwrap()
    }

    fn advance(&self, seconds: u64) {
        *self.0.lock().unwrap() += Duration::from_secs(seconds);
    }
}

/// A forebay with a cache directory of its own.
struct Forebay {
    server: Server,
    clock: TestClock,
    _dir: TempDir,
}

impl Forebay {
    fn address(&self) -> SocketAddr {
        self.server.address()
    }

    async fn shutdown(self) {
        self.server.shutdown().await;
    }
}

/// Starts forebay with `routes`, in TOML, on a free port of the loopback.
async fn start(routes: &str) -> Forebay {
    start_in(TempDir::new().unwrap(), TestClock::new(), routes).await
}

/// Starts forebay with one route, which takes every request to `upstream`.
async fn start_for(upstream: SocketAddr) -> Forebay {
    start(&route_to(upstream)).await
}

/// One route, which takes every request to `upstream`.
fn route_to(upstream: SocketAddr) -> String {
    format!("route = [{{ upstream = \"{upstream}\" }}]")
}

/// Starts forebay on a directory that may have objects.
async fn start_in(dir: TempDir, clock: TestClock, routes: &str) -> Forebay {
    let listen = "127.0.0.1:0".parse().unwrap();
    let server = try_start(listen, dir.path(), &clock, routes).await.unwrap();
    Forebay {
        server,
        clock,
        _dir: dir,
    }
}

async fn try_start(
    listen: SocketAddr,
    dir: &Path,
    clock: &TestClock,
    routes: &str,
) -> io::Result<Server> {
    let config: Config = format!(
        r#"
        listen = "{listen}"
        cache = {{ dir = {dir:?}, size = "1MB" }}
        {routes}
        "#
    )
    .parse()
    .unwrap();
    log::collect();
    let clock = clock.clone();
    server::start(config, Arc::new(move || clock.now())).await
}
