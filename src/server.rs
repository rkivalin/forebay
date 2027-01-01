//! The listeners and the connections of clients.

use std::{
    convert::Infallible,
    env,
    error::Error,
    ffi::{OsStr, OsString},
    io,
    net::{self, SocketAddr},
    os::fd::{FromRawFd, OwnedFd, RawFd},
    path::Path,
    pin::pin,
    process,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use hyper::{
    Request, Response,
    body::{Body, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
    task::{JoinHandle, spawn_blocking},
    time::sleep,
};

use crate::{
    Clock,
    config::{Cache, Config, Metrics},
    encoder,
    forms::{self, Forms},
    handler::Handler,
    metrics,
    policy::Coding,
    quota,
    room::{Disk, Room, SystemDisk},
    route,
    store::{Head, Store},
    token::Token,
};

/// How long to leave the listener alone when it gives no connection, such as
/// when the process has no file descriptor left.
const ACCEPT_PAUSE: Duration = Duration::from_millis(100);

/// The descriptor of the first socket that systemd hands over.
const FIRST_SOCKET: RawFd = 3;

/// Gives the socket that systemd hands to this process, as `sd_listen_fds(3)`
/// has it, or `None` when there is none. Only the first call gives it.
///
/// More than one socket is an error. [`start`] finds out what kind it is.
pub fn socket_of_systemd() -> io::Result<Option<net::TcpListener>> {
    static IS_TAKEN: AtomicBool = AtomicBool::new(false);
    let (pid, count) = (env::var_os("LISTEN_PID"), env::var_os("LISTEN_FDS"));
    let has_socket = has_socket(process::id(), pid, count).map_err(io::Error::other)?;
    if !has_socket || IS_TAKEN.swap(true, Ordering::Relaxed) {
        return Ok(None);
    }
    // SAFETY: systemd opened this descriptor for this process, as the two
    // variables say, and nothing else here takes it: this is reached once.
    let socket = unsafe { OwnedFd::from_raw_fd(FIRST_SOCKET) };
    Ok(Some(socket.into()))
}

/// Whether the process with the number `own` is handed a socket, by what
/// `LISTEN_PID` and `LISTEN_FDS` say. An error says why it cannot be used.
fn has_socket(own: u32, pid: Option<OsString>, count: Option<OsString>) -> Result<bool, String> {
    let number = |text: &OsStr| text.to_str()?.parse::<u32>().ok();
    // Another number is there when the variables were for a parent.
    if pid.as_deref().and_then(number) != Some(own) {
        return Ok(false);
    }
    let Some(count) = count else {
        return Ok(false);
    };
    match number(&count) {
        Some(0) => Ok(false),
        Some(1) => Ok(true),
        Some(count) => Err(format!(
            "systemd hands over {count} sockets, and forebay takes one: leave one \
             `ListenStream` in the socket unit"
        )),
        None => Err(format!("`LISTEN_FDS` is {count:?}: it must be a number")),
    }
}

/// Reads the configuration file at `path` and the token of a purge if it names
/// its file. An error says why forebay cannot use them.
pub fn check(path: &Path) -> io::Result<()> {
    load(path).map(drop)
}

fn load(path: &Path) -> io::Result<(Config, Option<Token>)> {
    let config = Config::load(path).map_err(io::Error::other)?;
    let purge_token = purge_token(&config)?;
    Ok((config, purge_token))
}

fn purge_token(config: &Config) -> io::Result<Option<Token>> {
    let purge = config.purge.as_ref();
    purge
        .map(|purge| Token::load(&purge.token_file))
        .transpose()
}

/// A forebay that listens.
pub struct Server {
    of_start: OfStart,
    address: SocketAddr,
    /// `None` where the metrics are not told.
    metrics_address: Option<SocketAddr>,
    handler: Arc<Handler>,
    store: Store,
    forms: Forms,
    stop: watch::Sender<()>,
    /// One for each listener.
    tasks: Vec<JoinHandle<()>>,
}

/// What a configuration says that only a start takes over.
struct OfStart {
    listen: Option<SocketAddr>,
    cache: Cache,
    metrics: Option<Metrics>,
}

impl OfStart {
    fn new(config: &Config) -> Self {
        Self {
            listen: config.listen,
            cache: config.cache.clone(),
            metrics: config.metrics.clone(),
        }
    }
}

/// Reads the token of a purge if `config` names its file, opens the store in
/// the directory of `config`, then listens and answers requests by it, in the
/// background. It listens on the address of `config` or on `socket`, and has to
/// be given one of the two and not both. It listens for those who ask for the
/// metrics too, where `config` says so. The time of day comes from `clock`, and
/// what compresses is started by `encoder`. An error says what could not be done.
pub async fn start(
    config: Config,
    socket: Option<net::TcpListener>,
    clock: Clock,
    encoder: encoder::Start,
) -> io::Result<Server> {
    start_on_disk(config, socket, clock, encoder, Arc::new(SystemDisk)).await
}

/// The same with a disk that is not that of the system, such as one that refuses
/// what a test says.
pub async fn start_on_disk(
    config: Config,
    socket: Option<net::TcpListener>,
    clock: Clock,
    encoder: encoder::Start,
    disk: Arc<dyn Disk>,
) -> io::Result<Server> {
    let place = Place::new(config.listen, socket).map_err(io::Error::other)?;
    let purge_token = purge_token(&config)?;
    let now = clock();
    let of_start = OfStart::new(&config);
    let quotas = quota::of_routes(&config);
    let cache = config.cache;
    let room = Room::new(cache.size, cache.min_free, clock.clone(), disk);
    let routes = config.routes.clone();
    let open = move || {
        let quota_of =
            |key: &str| route::find_of_key(&routes, key).map(|at| routes[at].quota.as_deref());
        let coding = |head: &Head| Coding::of_body(&head.headers);
        let next_form = forms::next_form;
        Store::open(&cache.dir, room, now, &quotas, quota_of, coding, next_form)
    };
    let (store, without_form) = spawn_blocking(open)
        .await
        .unwrap_or_else(|error| Err(io::Error::other(error)))?;
    // First, as `place` may take a connection that would be lost with an error.
    let metrics = match &config.metrics {
        Some(metrics) => Some(listen_on(metrics.listen).await?),
        None => None,
    };
    let metrics_address = metrics.as_ref().map(TcpListener::local_addr).transpose()?;
    let (listener, first) = place.listen().await?;
    let address = listener.local_addr()?;
    let forms = Forms::start(store.clone(), clock.clone(), encoder, without_form);
    let handler = Arc::new(Handler::new(
        config.routes,
        purge_token,
        store.clone(),
        clock,
        forms.queue(),
    ));
    let (stop, stopped) = watch::channel(());
    let of_requests = handler.clone();
    let answer = move |request| {
        let handler = of_requests.clone();
        async move { Ok::<_, Infallible>(handler.handle(request).await) }
    };
    let mut tasks = vec![tokio::spawn(serve(
        listener,
        first,
        answer,
        AtStop::Finish,
        stopped.clone(),
    ))];
    if let Some(listener) = metrics {
        let handler = handler.clone();
        let answer = move |request: Request<Incoming>| {
            let response = metrics::respond(&request, || handler.metrics());
            async { Ok::<_, Infallible>(response) }
        };
        tasks.push(tokio::spawn(serve(
            listener,
            None,
            answer,
            AtStop::Close,
            stopped,
        )));
    }
    Ok(Server {
        of_start,
        address,
        metrics_address,
        handler,
        store,
        forms,
        stop,
        tasks,
    })
}

/// Where forebay listens.
enum Place {
    Address(SocketAddr),
    Socket(net::TcpListener),
}

impl Place {
    fn new(
        address: Option<SocketAddr>,
        socket: Option<net::TcpListener>,
    ) -> Result<Self, &'static str> {
        match (address, socket) {
            (Some(address), None) => Ok(Self::Address(address)),
            (None, Some(socket)) => Ok(Self::Socket(socket)),
            (Some(_), Some(_)) => Err(
                "the configuration has `listen`, and systemd hands over a socket: \
                 take `listen` out, or disable the socket unit and stop it",
            ),
            (None, None) => Err(
                "the configuration has no `listen`, and systemd hands over no socket: \
                 add `listen`, or enable the socket unit and start it",
            ),
        }
    }

    /// Listens there. Gives a connection too if one has waited on the socket.
    async fn listen(self) -> io::Result<(TcpListener, Option<TcpStream>)> {
        match self {
            Self::Address(address) => Ok((listen_on(address).await?, None)),
            Self::Socket(socket) => take(socket).map_err(|error| {
                let why = format!(
                    "cannot listen on the socket of systemd: {error}. It must be a TCP \
                     socket that listens, as `ListenStream` with an address and a port \
                     makes one"
                );
                io::Error::new(error.kind(), why)
            }),
        }
    }
}

async fn listen_on(address: SocketAddr) -> io::Result<TcpListener> {
    TcpListener::bind(address).await.map_err(|error| {
        let why = format!("cannot listen on {address}: {error}");
        io::Error::new(error.kind(), why)
    })
}

/// Makes a socket one of the runtime, and gives a connection that has waited on
/// it, if there is one. It is an error when the socket is not a TCP socket that
/// listens.
fn take(socket: net::TcpListener) -> io::Result<(TcpListener, Option<TcpStream>)> {
    socket.set_nonblocking(true)?;
    // It has none when it is not a socket of an IP address.
    socket.local_addr()?;
    // Nothing in the standard library but this tells whether it listens.
    let first = match socket.accept() {
        Ok((stream, _)) => {
            stream.set_nonblocking(true)?;
            Some(TcpStream::from_std(stream)?)
        }
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::InvalidInput | io::ErrorKind::Unsupported
            ) =>
        {
            return Err(error);
        }
        // None waits, or one was given up and is gone. Any other error comes
        // again when `serve` accepts.
        Err(_) => None,
    };
    Ok((TcpListener::from_std(socket)?, first))
}

impl Server {
    /// The address it listens on, with the port that it got where the
    /// configuration asks for port 0.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// The address where it answers those who ask for the metrics, likewise, or
    /// `None` where the configuration has no `[metrics]`.
    pub fn metrics_address(&self) -> Option<SocketAddr> {
        self.metrics_address
    }

    /// Reads the configuration file at `path` and the token of a purge again,
    /// and answers every request that comes from then on by its routes and by
    /// that token. Its quotas hold at once, for what is stored too, and nothing is
    /// removed for that. What is in progress ends by the route that it began with, and
    /// a request that joins a fetch from before gets the response of that.
    ///
    /// An error says why nothing has changed: forebay cannot use the file or
    /// the token, or the file has another `listen`, `[cache]` or `[metrics]` than
    /// that of the start.
    pub fn reload(&self, path: &Path) -> io::Result<()> {
        let (config, purge_token) = load(path)?;
        let of_start = &self.of_start;
        for (key, is_of_start) in [
            ("listen", config.listen == of_start.listen),
            ("[cache]", config.cache == of_start.cache),
            ("[metrics]", config.metrics == of_start.metrics),
        ] {
            if !is_of_start {
                return Err(io::Error::other(format!(
                    "{}: `{key}` is not that of the start, and only a restart changes it",
                    path.display()
                )));
            }
        }
        let quotas = quota::of_routes(&config);
        self.handler.change(config.routes, &quotas, purge_token);
        Ok(())
    }

    /// How many fetches run. One runs until its object is in the store, or
    /// until it is known that there will be none. A request for its object joins
    /// it until then. One that a purge cut off does not count.
    pub fn running_fetches(&self) -> usize {
        self.handler.running_fetches()
    }

    /// How many objects are in the store.
    pub fn stored_objects(&self) -> usize {
        self.store.count_and_size().0
    }

    /// Returns when no object waits for a form that forebay makes, and none gets
    /// one. An object waits for it before the fetch that brings it is over.
    pub async fn forms_are_made(&self) {
        self.forms.queue().is_done().await;
    }

    /// Stops listening, and returns when the requests in progress have
    /// finished and another forebay can start on the directory. An object whose
    /// body has ended is stored by then. A removal of objects that makes room
    /// is over too, which [`running_fetches`](Self::running_fetches) does not
    /// show. It waits for no other fetch, and one that still runs stores
    /// nothing any more. A form that is made is abandoned at once, unless its
    /// object is just stored with it. A connection that carries a WebSocket is
    /// closed at once, and so is one on the listener of the metrics.
    pub async fn shutdown(self) {
        self.forms.stop();
        self.handler.close_websockets();
        self.stop.send_replace(());
        for task in self.tasks {
            let _ = task.await;
        }
        self.store.close().await;
    }
}

/// What becomes of a connection when forebay stops.
#[derive(Clone, Copy)]
enum AtStop {
    /// The request in progress is its last.
    Finish,
    /// It is closed at once.
    Close,
}

/// Serves the connections of `listener` until it is stopped, after `first`. Each
/// request gets what `answer` gives. Returns when all of them are over.
async fn serve<A, F, B>(
    listener: TcpListener,
    first: Option<TcpStream>,
    answer: A,
    at_stop: AtStop,
    mut stopped: watch::Receiver<()>,
) where
    A: Fn(Request<Incoming>) -> F + Clone + Send + 'static,
    F: Future<Output = Result<Response<B>, Infallible>> + Send,
    B: Body<Data: Send, Error: Into<Box<dyn Error + Send + Sync>>> + Send + 'static,
{
    // Each connection has a receiver until it is over.
    let stopping = watch::Sender::new(());
    if let Some(stream) = first {
        serve_connection(stream, answer.clone(), at_stop, stopping.subscribe());
    }
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            _ = stopped.changed() => break,
        };
        match accepted {
            Ok((stream, _)) => {
                serve_connection(stream, answer.clone(), at_stop, stopping.subscribe())
            }
            Err(error) => {
                tracing::error!("cannot accept a connection: {error}");
                sleep(ACCEPT_PAUSE).await;
            }
        }
    }
    drop(listener);
    stopping.send_replace(());
    stopping.closed().await;
}

/// Serves a connection in the background until it is closed or carries a
/// WebSocket. When `stopping` changes, `at_stop` says what becomes of it.
fn serve_connection<A, F, B>(
    stream: TcpStream,
    answer: A,
    at_stop: AtStop,
    mut stopping: watch::Receiver<()>,
) where
    A: Fn(Request<Incoming>) -> F + Send + 'static,
    F: Future<Output = Result<Response<B>, Infallible>> + Send,
    B: Body<Data: Send, Error: Into<Box<dyn Error + Send + Sync>>> + Send + 'static,
{
    let _ = stream.set_nodelay(true);
    let service = service_fn(answer);
    let connection = http1::Builder::new().serve_connection(TokioIo::new(stream), service);
    tokio::spawn(async move {
        let mut connection = pin!(connection.with_upgrades());
        tokio::select! {
            _ = connection.as_mut() => {}
            _ = stopping.changed() => match at_stop {
                AtStop::Finish => {
                    connection.as_mut().graceful_shutdown();
                    let _ = connection.await;
                }
                AtStop::Close => {}
            },
        }
    });
}

#[cfg(test)]
mod tests {
    use std::{fs, future::ready, io::Write, pin::pin, time::SystemTime};

    use flate2::{Compression, write::GzEncoder};
    use hyper::{HeaderMap, StatusCode, header};
    use tempfile::TempDir;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpSocket,
    };

    use crate::{
        encoder::tests::start_thread,
        index::QuotaGroup,
        policy::{Key, ObjectId, Times},
    };

    use super::*;

    /// The object without names of a key.
    fn id(key: &Key) -> ObjectId {
        ObjectId::without_names(key.clone())
    }

    /// Starts a forebay on this directory, at this time.
    async fn start_in(dir: &TempDir, now: SystemTime) -> Server {
        start_for(dir, now, "192.0.2.10:8080").await
    }

    async fn start_for(dir: &TempDir, now: SystemTime, upstream: &str) -> Server {
        let config = format!(
            "listen = \"127.0.0.1:0\"\n\
             cache = {{ dir = {:?}, size = \"20MB\" }}\n\
             route = [{{ upstream = \"{upstream}\" }}]",
            dir.path()
        );
        let server = start(
            config.parse().unwrap(),
            None,
            Arc::new(move || now),
            Arc::new(start_thread),
        )
        .await;
        server.unwrap()
    }

    /// The times of an object that is stale at `now`.
    fn stale_at(now: SystemTime) -> Times {
        Times {
            born: now,
            fresh: now,
            while_revalidate: now,
            if_error: now,
            keep: now + Duration::from_secs(60),
        }
    }

    /// Stores an HTML page, at the time when it is born, whose body came with
    /// this coding.
    async fn put(store: &Store, key: &Key, times: Times, coding: Coding, body: &[u8]) {
        let mut headers = HeaderMap::from_iter([(
            header::CONTENT_TYPE,
            header::HeaderValue::from_static("text/html"),
        )]);
        if let Some(name) = coding.name() {
            let name = header::HeaderValue::from_static(name);
            headers.insert(header::CONTENT_ENCODING, name);
        }
        let head = Head {
            times,
            status: StatusCode::OK,
            headers,
        };
        let mut writer = store.write(&id(key), head, coding).await.unwrap();
        writer.write(body.to_vec().into()).await.unwrap();
        writer.end(times.born, QuotaGroup::default).await.unwrap();
    }

    fn gzip(body: &[u8]) -> Vec<u8> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(body).unwrap();
        encoder.finish().unwrap()
    }

    async fn codings(server: &Server, key: &Key) -> Vec<Coding> {
        let object = server.store.read(&id(key)).await.unwrap().unwrap();
        object.forms().iter().map(|form| form.coding).collect()
    }

    #[tokio::test]
    async fn a_start_keeps_a_body_with_a_coding_and_has_its_forms_made() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let key = Key::new("www.example.com", "/");
        let server = start_in(&dir, now).await;
        let body = gzip(&[b'a'; 1000]);
        put(&server.store, &key, stale_at(now), Coding::Gzip, &body).await;
        server.shutdown().await;

        let server = start_in(&dir, now).await;
        server.forms_are_made().await;
        let all = [Coding::Gzip, Coding::Identity, Coding::Brotli];
        assert_eq!(codings(&server, &key).await, all);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn a_request_that_no_form_answers_has_the_object_queued() {
        // It keeps its port and refuses every connection.
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let upstream = socket.local_addr().unwrap().to_string();
        let now = SystemTime::now();
        let later = now + Duration::from_secs(30);
        let fresh = Times {
            fresh: later,
            ..stale_at(now)
        };
        let if_error = Times {
            if_error: later,
            ..stale_at(now)
        };
        for (times, name) in [
            (fresh, "one that is passed"),
            (if_error, "one that has waited for a fetch"),
        ] {
            let dir = TempDir::new().unwrap();
            let server = start_for(&dir, now, &upstream).await;
            let key = Key::new("www.example.com", "/");
            // Nothing queues it, as if the job had failed.
            put(
                &server.store,
                &key,
                times,
                Coding::Gzip,
                &gzip(&[b'a'; 1000]),
            )
            .await;
            server.forms_are_made().await;
            assert_eq!(codings(&server, &key).await, [Coding::Gzip], "{name}");

            let mut client = TcpStream::connect(server.address()).await.unwrap();
            let request = "GET / HTTP/1.1\r\nHost: www.example.com\r\nConnection: close\r\n\r\n";
            client.write_all(request.as_bytes()).await.unwrap();
            let mut response = String::new();
            client.read_to_string(&mut response).await.unwrap();
            assert!(response.starts_with("HTTP/1.1 502 "), "{name}: {response}");
            server.forms_are_made().await;
            let all = [Coding::Gzip, Coding::Identity, Coding::Brotli];
            assert_eq!(codings(&server, &key).await, all, "{name}");
            server.shutdown().await;
        }
    }

    #[tokio::test]
    async fn an_object_that_only_the_request_could_not_open_is_served_when_the_origin_fails() {
        // It keeps its port and refuses every connection.
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let upstream = socket.local_addr().unwrap().to_string();
        let now = SystemTime::now();
        let later = now + Duration::from_secs(30);
        let times = Times {
            while_revalidate: later,
            if_error: later,
            ..stale_at(now)
        };
        let dir = TempDir::new().unwrap();
        let server = start_for(&dir, now, &upstream).await;
        let key = Key::new("www.example.com", "/");
        put(&server.store, &key, times, Coding::Identity, b"old").await;
        let shard = fs::read_dir(dir.path().join("objects")).unwrap().next();
        let file = fs::read_dir(shard.unwrap().unwrap().path()).unwrap().next();
        let file = file.unwrap().unwrap().path();
        let aside = dir.path().join("aside");
        // A directory cannot be read, and is no damaged file.
        let (from, to) = (file.clone(), aside.clone());
        server.store.before_opening(move || {
            fs::rename(&from, to).unwrap();
            fs::create_dir(from).unwrap();
        });
        server.store.before_opening(move || {
            fs::remove_dir(&file).unwrap();
            fs::rename(aside, file).unwrap();
        });

        let mut client = TcpStream::connect(server.address()).await.unwrap();
        let request = "GET / HTTP/1.1\r\nHost: www.example.com\r\nConnection: close\r\n\r\n";
        client.write_all(request.as_bytes()).await.unwrap();
        let mut response = String::new();
        client.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        assert!(response.contains("detail=stale-if-error"), "{response}");
        assert!(response.ends_with("\r\n\r\nold"), "{response}");
        assert_eq!(server.store.counts().not_read.get(), 1);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn a_shutdown_stops_the_job_of_the_forms_before_it_waits() {
        let dir = TempDir::new().unwrap();
        let now = SystemTime::now();
        let server = start_in(&dir, now).await;
        let queue = server.forms.queue();
        let key = Key::new("www.example.com", "/");
        let body = [b'a'; 1000];
        put(&server.store, &key, stale_at(now), Coding::Identity, &body).await;
        let object = server.store.read(&id(&key)).await.unwrap().unwrap();
        let add = || queue.add(&id(&key), &object);
        add();
        assert_eq!(queue.waiting().len(), 1);

        let mut shutdown = pin!(server.shutdown());
        tokio::select! {
            biased;
            () = &mut shutdown => panic!("it waits for the listener"),
            () = ready(()) => {}
        }
        add();
        assert_eq!(queue.waiting(), [], "the jobs go on");
        shutdown.await;
    }

    #[test]
    fn a_process_has_a_socket_when_both_variables_say_so() {
        let one_only = "systemd hands over 2 sockets, and forebay takes one: leave one \
                        `ListenStream` in the socket unit";
        let no_number = |text| Err(format!("`LISTEN_FDS` is {text}: it must be a number"));
        for (pid, count, expected) in [
            (Some("42"), Some("1"), Ok(true)),
            (Some("42"), Some("0"), Ok(false)),
            (Some("42"), None, Ok(false)),
            (None, Some("1"), Ok(false)),
            (None, None, Ok(false)),
            (Some("41"), Some("1"), Ok(false)),
            (Some("41"), Some("2"), Ok(false)),
            (Some("41"), Some("x"), Ok(false)),
            (Some(""), Some("1"), Ok(false)),
            (Some("42x"), Some("1"), Ok(false)),
            (Some("42"), Some("2"), Err(one_only.to_owned())),
            (Some("42"), Some(""), no_number("\"\"")),
            (Some("42"), Some("x"), no_number("\"x\"")),
            (Some("42"), Some("-1"), no_number("\"-1\"")),
        ] {
            let found = has_socket(42, pid.map(Into::into), count.map(Into::into));
            assert_eq!(found, expected, "{pid:?} {count:?}");
        }
    }
}
