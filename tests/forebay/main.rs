//! forebay as a whole, in the process of the test, between a scripted origin
//! and a client.

mod addresses;
mod backups;
mod cache_status;
mod client;
mod codings;
mod conditions;
mod connections;
mod eviction;
mod fetch;
mod forms;
mod hit;
mod host;
mod identity;
mod lifetime;
mod limit;
mod log;
mod metrics;
mod origin;
mod pass;
mod probes;
mod purge;
mod range;
mod reload;
mod revalidation;
mod room;
mod shutdown;
mod socket;
mod stale;
mod stale_of_route;
mod start;
mod timeouts;
mod timeouts_of_route;
mod turns;
mod unstored;
mod upstream_host;
mod variants;
mod websocket;

use std::{
    convert::Infallible,
    fs,
    io::{self, PipeReader, PipeWriter},
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        mpsc::{self, RecvTimeoutError},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use forebay::{
    config::Config,
    encoder,
    policy::Coding,
    server::{self, Server},
    store::{Head, Store},
};
use http_body_util::{BodyExt, Full, channel::Channel, combinators::BoxBody};
use hyper::{
    HeaderMap, Method, Request, Response,
    body::{Bytes, Incoming},
    header::{AUTHORIZATION, CACHE_CONTROL, HOST, HeaderName},
};
use tempfile::{NamedTempFile, TempDir};
use tokio::{
    net::{TcpListener, TcpSocket, TcpStream},
    process::Child,
    sync::oneshot,
    task::{JoinHandle, block_in_place, yield_now},
};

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

/// Sends each request on a connection of its own, and returns when all of
/// them wait. The first starts a fetch where one is needed.
async fn send_all(
    forebay: &Forebay,
    requests: impl IntoIterator<Item = Request<Body>>,
) -> Vec<JoinHandle<Response<Incoming>>> {
    let mut responses = Vec::new();
    for request in requests {
        let mut client = Client::connect(forebay.address()).await;
        responses.push(tokio::spawn(async move { client.send(request).await }));
        forebay.has_seen_all().await;
    }
    responses
}

/// Opens the store in `dir`, which no forebay runs on.
fn open_store(dir: &Path, size: u64, now: SystemTime) -> Store {
    let coding = |_: &Head| Some(Coding::Identity);
    let opened = Store::open(dir, size, now, &[], |_| None, coding, |_, _| None::<()>);
    opened.unwrap().0
}

/// Has `response` stored for `/`.
async fn store(forebay: &Forebay, origin: &mut Origin, response: Response<Body>) {
    let mut client = Client::connect(forebay.address()).await;
    let response = exchange(&mut client, origin, get("/"), response).await;
    status_and_text(response).await;
    let response = forebay.get_after_fetch("/").await;
    assert!(cache_status(&response).starts_with("forebay; hit"));
    status_and_text(response).await;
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

/// An upstream that refuses every connection once the listener is dropped, as long as
/// the socket is there. Another listener may take its address then.
async fn closing_upstream() -> (TcpSocket, TcpListener) {
    let socket = TcpSocket::new_v4().unwrap();
    // The system lets a listener have the port too where both sockets ask for this.
    socket.set_reuseaddr(true).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = socket.local_addr().unwrap();
    (socket, TcpListener::bind(address).await.unwrap())
}

/// An upstream that leaves every connection without an answer as long as the
/// sockets are there.
async fn silent_upstream() -> ((TcpListener, TcpStream), SocketAddr) {
    let (socket, address) = no_upstream();
    // The first connection fills the queue, and the kernel leaves the next
    // without an answer.
    let listener = socket.listen(0).unwrap();
    let first = TcpStream::connect(address).await.unwrap();
    ((listener, first), address)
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
struct TestClock {
    time: Arc<Mutex<SystemTime>>,
    hold: Arc<Mutex<Option<Hold>>>,
}

/// How a clock holds one who asks it for the time.
struct Hold {
    /// How many others get the time before.
    others: usize,
    /// Gets the directory of the thread that is held, under `/proc`.
    reached: oneshot::Sender<PathBuf>,
    released: mpsc::Receiver<()>,
}

/// One who has asked a clock for the time and does not get it before this is
/// dropped.
struct Held {
    #[expect(dead_code, reason = "its drop is what counts")]
    release: mpsc::Sender<()>,
    thread: PathBuf,
}

impl Held {
    /// Gives it the time, and returns when it has done all that it does before
    /// it waits for something else: its thread sleeps, each of many times that
    /// it is looked at.
    fn go_on(self) {
        let status = self.thread.join("status");
        drop(self);
        let sleeps = || {
            let status = fs::read_to_string(&status);
            // A thread that is gone has done everything.
            status.map_or(true, |status| status.contains("State:\tS"))
        };
        let start = Instant::now();
        while !(0..100).all(|_| sleeps()) {
            assert!(start.elapsed() < Duration::from_secs(10), "it goes on");
            thread::yield_now();
        }
    }
}

impl TestClock {
    fn new() -> Self {
        let start = UNIX_EPOCH + Duration::from_secs(1_796_119_200);
        Self {
            time: Arc::new(Mutex::new(start)),
            hold: Arc::default(),
        }
    }

    fn now(&self) -> SystemTime {
        let now = *self.time.lock().unwrap();
        let hold = {
            let mut hold = self.hold.lock().unwrap();
            match &mut *hold {
                Some(Hold { others: 0, .. }) => hold.take(),
                Some(hold) => {
                    hold.others -= 1;
                    None
                }
                None => None,
            }
        };
        if let Some(hold) = hold {
            let thread = fs::read_link("/proc/thread-self").unwrap();
            let _ = hold.reached.send(Path::new("/proc").join(thread));
            // Nothing is sent: it returns when the test drops the other end.
            let _ = block_in_place(|| hold.released.recv());
        }
        now
    }

    fn advance(&self, seconds: u64) {
        *self.time.lock().unwrap() += Duration::from_secs(seconds);
    }

    /// Holds the one who asks for the time after so many others, and gives
    /// what waits for that. The time that it gets in the end is the one at
    /// which it asked. The test needs a runtime of several threads.
    fn hold(&self, others: usize) -> impl Future<Output = Held> {
        let (reached, is_reached) = oneshot::channel();
        let (release, released) = mpsc::channel();
        *self.hold.lock().unwrap() = Some(Hold {
            others,
            reached,
            released,
        });
        async {
            let thread = in_time(is_reached).await.unwrap();
            Held { release, thread }
        }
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

    /// Has it read a file again that has `routes` and is that of the start
    /// otherwise.
    fn reload(&self, routes: &str) {
        let listen = "127.0.0.1:0".parse().unwrap();
        let config = config(listen, self.dir.path(), "20MB", routes);
        self.reload_file(&config).unwrap();
    }

    /// Has it read a file again that holds `text`.
    fn reload_file(&self, text: &str) -> io::Result<()> {
        let file = NamedTempFile::new().unwrap();
        fs::write(&file, text).unwrap();
        self.server.reload(file.path())
    }

    /// Moves the clock on until the time is over for which forebay remembers what
    /// was not stored, so that the next request starts a fetch.
    fn forget_unstored(&self) {
        self.clock.advance(60);
    }

    /// Returns when forebay has looked at every request that was sent before.
    async fn has_seen_all(&self) {
        // It takes them in their order, and answers this one by itself.
        let mut client = Client::connect(self.address()).await;
        client.send(get("*")).await;
    }

    /// Returns when no fetch runs. A test that goes on after a fetch waits for
    /// this: the body has ended for the client before the fetch is over, and a
    /// request in between joins it.
    async fn no_fetch_runs(&self) {
        in_time(async {
            while self.server.running_fetches() > 0 {
                yield_now().await;
            }
        })
        .await;
    }

    /// Returns when the store has no object. One that cannot be read is removed
    /// behind the one who learns of that.
    async fn has_no_object(&self) {
        in_time(async {
            while self.server.stored_objects() > 0 {
                yield_now().await;
            }
        })
        .await;
        assert!(object_files(self.dir.path()).is_empty());
    }

    /// The response to a GET for `uri` once no fetch runs.
    async fn get_after_fetch(&self, uri: &str) -> Response<Incoming> {
        self.no_fetch_runs().await;
        let mut client = Client::connect(self.address()).await;
        client.send(get(uri)).await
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

/// The text of a configuration.
fn config(listen: SocketAddr, dir: &Path, size: &str, routes: &str) -> String {
    format!(
        r#"
        listen = "{listen}"
        cache = {{ dir = {dir:?}, size = "{size}", min_free = "0" }}
        {routes}
        "#
    )
}

async fn try_start(
    listen: SocketAddr,
    dir: &Path,
    clock: &TestClock,
    routes: &str,
) -> io::Result<Server> {
    try_start_with_size(listen, dir, clock, "20MB", routes).await
}

async fn try_start_with_size(
    listen: SocketAddr,
    dir: &Path,
    clock: &TestClock,
    size: &str,
    routes: &str,
) -> io::Result<Server> {
    let config: Config = config(listen, dir, size, routes).parse().unwrap();
    log::collect();
    let clock = clock.clone();
    let clock = Arc::new(move || clock.now());
    server::start(config, None, clock, Arc::new(start_encoder)).await
}

/// Starts a thread that compresses, in place of a process.
pub fn start_encoder(input: PipeReader, output: PipeWriter) -> io::Result<Option<Child>> {
    thread::spawn(move || encoder::serve(input, output));
    Ok(None)
}
