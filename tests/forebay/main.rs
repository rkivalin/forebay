//! forebay as a whole, in the process of the test, between a scripted origin
//! and a client.

mod cache_status;
mod client;
mod fetch;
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
    fs, io,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        mpsc::{self, RecvTimeoutError},
    },
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use forebay::{
    config::Config,
    server::{self, Server},
};
use http_body_util::{BodyExt, Full, channel::Channel, combinators::BoxBody};
use hyper::{
    HeaderMap, Method, Request, Response,
    body::{Bytes, Incoming},
    header::{AUTHORIZATION, CACHE_CONTROL, HOST, HeaderName},
};
use tempfile::TempDir;
use tokio::{net::TcpSocket, sync::oneshot, task::yield_now};

use crate::{
    client::{Client, status_and_text},
    origin::Origin,
};

/// What `future` gives. The test fails when that takes 10 seconds, also while
/// tokio's time is paused.
async fn in_time<F: Future>(future: F) -> F::Output {
    let (_waiting, waited) = mpsc::channel::<()>();
    let (late, is_late) = oneshot::channel();
    thread::spawn(move || {
        if waited.recv_timeout(Duration::from_secs(10)) == Err(RecvTimeoutError::Timeout) {
            let _ = late.send(());
        }
    });
    tokio::select! {
        output = future => output,
        Ok(()) = is_late => panic!("nothing came in time"),
    }
}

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

/// A HEAD for `uri` at `www.example.com`.
fn head(uri: &str) -> Request<Body> {
    let mut request = get(uri);
    *request.method_mut() = Method::HEAD;
    request
}

/// A response that is fresh for a minute.
fn fresh(text: &'static str) -> Response<Body> {
    Response::builder()
        .header(CACHE_CONTROL, "max-age=60")
        .body(whole(text))
        .unwrap()
}

/// The response to `request` when the origin gives `answer` to it.
async fn exchange(
    client: &mut Client,
    origin: &mut Origin,
    request: Request<Body>,
    answer: Response<Body>,
) -> Response<Incoming> {
    let answered = async { origin.request().await.answer(answer) };
    tokio::join!(client.send(request), answered).0
}

/// The member that forebay added to `Cache-Status`, or an empty text when
/// there is none.
fn cache_status<B>(response: &Response<B>) -> &str {
    let last = response
        .headers()
        .get_all("cache-status")
        .iter()
        .next_back();
    last.map_or("", |line| line.to_str().unwrap())
}

/// An upstream that refuses every connection as long as the socket is there.
fn no_upstream() -> (TcpSocket, SocketAddr) {
    // A socket that does not listen keeps its port from the other tests.
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = socket.local_addr().unwrap();
    (socket, address)
}

/// The files of the objects in the cache directory `dir`.
fn object_files(dir: &Path) -> Vec<PathBuf> {
    files(&dir.join("objects"))
        .iter()
        .flat_map(|dir| files(dir))
        .collect()
}

fn files(dir: &Path) -> Vec<PathBuf> {
    fs::read_dir(dir)
        .unwrap()
        .map(|file| file.unwrap().path())
        .collect()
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
    dir: TempDir,
}

impl Forebay {
    fn address(&self) -> SocketAddr {
        self.server.address()
    }

    async fn shutdown(self) {
        self.server.shutdown().await;
    }

    /// Stops it and starts another with the same directory and clock.
    async fn restart(self, routes: &str) -> Self {
        self.server.shutdown().await;
        start_in(self.dir, self.clock, routes).await
    }

    /// Returns when forebay has looked at every request that was sent before.
    async fn has_seen_all(&self) {
        // It takes them in their order, and answers this one by itself.
        let mut client = Client::connect(self.address()).await;
        client.send(get("*")).await;
    }

    /// Returns when no fetch writes a file. A test that may leave one ends
    /// with this: a fetch that ends later makes the directory again.
    async fn has_written_all(&self) {
        in_time(async {
            while !files(&self.dir.path().join("tmp")).is_empty() {
                yield_now().await;
            }
        })
        .await;
    }

    /// The response to a GET for `uri` once the fetch that ran for it is
    /// over.
    async fn get_after_fetch(&self, uri: &str) -> Response<Incoming> {
        let mut client = Client::connect(self.address()).await;
        in_time(async {
            loop {
                let response = client.send(get(uri)).await;
                if !cache_status(&response).ends_with("; collapsed") {
                    return response;
                }
                status_and_text(response).await;
            }
        })
        .await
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
    Forebay { server, clock, dir }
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
