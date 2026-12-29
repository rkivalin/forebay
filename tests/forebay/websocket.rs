//! A client and an origin that speak WebSocket. They are played byte for byte,
//! and what they say after the 101 is plain text: forebay does not read it.

use std::{
    fs,
    io::ErrorKind::UnexpectedEof,
    mem::ManuallyDrop,
    net::{self, SocketAddr},
    os::fd::FromRawFd,
    path::{Path, PathBuf},
    time::Duration,
};

use hyper::{Response, header::HeaderValue};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    task::yield_now,
    time::{Instant, advance, pause, resume, timeout},
};

use crate::{
    Forebay,
    addresses::start_for_all,
    cache_status,
    client::{Client, status_and_text},
    exchange,
    fetch::keep_connections,
    files, fresh, get, in_time, log, no_upstream, object_files,
    origin::Origin,
    route_to, start, start_for, store,
    timeouts::{assert_elapsed, bounded},
    whole,
};

/// The head with which a client asks for a WebSocket at `/`.
const ASKS: &str = "GET / HTTP/1.1\r\nhost: www.example.com\r\n\
    connection: upgrade\r\nupgrade: websocket\r\n\r\n";

/// The head with which an origin agrees.
const AGREES: &str = "HTTP/1.1 101 Switching Protocols\r\n\
    connection: upgrade\r\nupgrade: websocket\r\n\r\n";

/// One end of a connection: a client of forebay, or an origin that got a
/// connection from it.
pub struct Peer {
    stream: BufReader<TcpStream>,
}

impl Peer {
    fn new(stream: TcpStream) -> Self {
        Self {
            stream: BufReader::new(stream),
        }
    }

    /// A client that has sent `text`.
    async fn client(forebay: &Forebay, text: &str) -> Self {
        let stream = TcpStream::connect(forebay.address()).await.unwrap();
        let mut client = Self::new(stream);
        client.send(text).await;
        client
    }

    /// The origin's end of the next connection.
    async fn origin(listener: &TcpListener) -> Self {
        let accepted = in_time(listener.accept()).await;
        Self::new(accepted.unwrap().0)
    }

    async fn send(&mut self, text: &str) {
        self.stream.write_all(text.as_bytes()).await.unwrap();
    }

    /// The next head, with its empty line.
    async fn head(&mut self) -> String {
        let mut head = String::new();
        while !head.ends_with("\r\n\r\n") {
            let read = in_time(self.stream.read_line(&mut head)).await;
            assert_ne!(read.unwrap(), 0, "the connection closed after {head:?}");
        }
        head
    }

    /// Checks that `text` comes next.
    #[track_caller]
    fn gets(&mut self, text: &str) -> impl Future<Output = ()> {
        let mut got = vec![0; text.len()];
        let text = text.to_owned();
        async move {
            in_time(self.stream.read_exact(&mut got)).await.unwrap();
            assert_eq!(str::from_utf8(&got).unwrap(), text);
        }
    }

    /// Checks that forebay closes the connection and sends nothing more.
    pub async fn closed(mut self) {
        let mut rest = Vec::new();
        // It may also be reset, where forebay had not read everything.
        let _ = in_time(self.stream.read_to_end(&mut rest)).await;
        assert_eq!(str::from_utf8(&rest).unwrap(), "");
    }

    /// Checks that each gets what the other sends.
    async fn talks_with(&mut self, other: &mut Self) {
        self.send("ping").await;
        other.gets("ping").await;
        other.send("pong").await;
        self.gets("pong").await;
    }
}

/// The lines of a head: the first one, and the headers in the order of their
/// names.
fn sorted(head: &str) -> Vec<&str> {
    let mut lines: Vec<_> = head.trim_end().split("\r\n").collect();
    lines[1..].sort_unstable();
    lines
}

pub async fn listen() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    (listener, address)
}

/// A client and an origin that have agreed on a WebSocket.
pub async fn joined(forebay: &Forebay, listener: &TcpListener) -> (Peer, Peer) {
    let mut client = Peer::client(forebay, ASKS).await;
    let mut origin = Peer::origin(listener).await;
    origin.head().await;
    origin.send(AGREES).await;
    assert!(client.head().await.starts_with("HTTP/1.1 101 "));
    (client, origin)
}

#[tokio::test]
async fn both_sides_talk_once_the_origin_has_agreed() {
    let (listener, address) = listen().await;
    let forebay = start_for(address).await;
    let mut client = Peer::client(
        &forebay,
        "GET /a?b=c HTTP/1.1\r\nHost: www.example.com\r\n\
        Connection: keep-alive, X-Named, Upgrade\r\nKeep-Alive: timeout=5\r\nX-Named: 1\r\n\
        Upgrade: WebSocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
        Authorization: Bearer abc\r\nX-Forwarded-For: 192.0.2.1\r\n\r\n",
    )
    .await;
    let mut origin = Peer::origin(&listener).await;
    assert_eq!(
        sorted(&origin.head().await),
        [
            "GET /a?b=c HTTP/1.1",
            "authorization: Bearer abc",
            "connection: upgrade",
            "host: www.example.com",
            "sec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==",
            "upgrade: websocket",
            "x-forwarded-for: 192.0.2.1",
        ]
    );
    origin
        .send(
            "HTTP/1.1 101 Switching Protocols\r\nConnection: X-Named, Upgrade\r\nX-Named: 1\r\n\
            Upgrade: WebSocket\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\
            Set-Cookie: a=1\r\n\r\n",
        )
        .await;
    assert_eq!(
        sorted(&client.head().await),
        [
            "HTTP/1.1 101 Switching Protocols",
            "cache-status: forebay; fwd=bypass; fwd-status=101; detail=websocket",
            "connection: upgrade",
            "date: Tue, 01 Dec 2026 10:00:00 GMT",
            "sec-websocket-accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=",
            "set-cookie: a=1",
            "upgrade: websocket",
        ]
    );
    for _ in 0..3 {
        client.talks_with(&mut origin).await;
        origin.talks_with(&mut client).await;
    }
}

#[tokio::test]
async fn more_than_the_sockets_hold_goes_both_ways_at_once() {
    let (listener, address) = listen().await;
    let forebay = start_for(address).await;
    let (client, origin) = joined(&forebay, &listener).await;
    let long = |unit: &str| unit.repeat(20_000_000 / unit.len());
    let (up, down) = (long("up, "), long("down, "));
    let exchange = async |peer: Peer, sent: &str, expected: &str| {
        let (mut reader, mut writer) = peer.stream.into_inner().into_split();
        let mut got = vec![0; expected.len()];
        let (read, written) = tokio::join!(
            reader.read_exact(&mut got),
            writer.write_all(sent.as_bytes())
        );
        read.unwrap();
        written.unwrap();
        assert!(got == expected.as_bytes(), "the bytes are others");
    };
    in_time(async {
        tokio::join!(exchange(client, &up, &down), exchange(origin, &down, &up));
    })
    .await;
}

#[tokio::test]
async fn what_comes_right_behind_a_head_reaches_the_other_side() {
    let (listener, address) = listen().await;
    let forebay = start_for(address).await;
    let mut client = Peer::client(&forebay, &format!("{ASKS}early")).await;
    let mut origin = Peer::origin(&listener).await;
    assert!(origin.head().await.starts_with("GET / "));
    origin.send(&format!("{AGREES}welcome")).await;
    assert!(client.head().await.starts_with("HTTP/1.1 101 "));
    client.gets("welcome").await;
    origin.gets("early").await;
    client.talks_with(&mut origin).await;
}

/// The two of a pair that is joined, once with the client as the first and once
/// with the origin.
async fn joined_as(is_client: bool, forebay: &Forebay, listener: &TcpListener) -> (Peer, Peer) {
    let (client, origin) = joined(forebay, listener).await;
    if is_client {
        (client, origin)
    } else {
        (origin, client)
    }
}

#[tokio::test]
async fn a_side_that_closes_has_the_other_closed_behind_its_last_bytes() {
    let (listener, address) = listen().await;
    let forebay = start_for(address).await;
    for is_client in [true, false] {
        let (mut one, mut other) = joined_as(is_client, &forebay, &listener).await;
        one.send("bye").await;
        drop(one);
        other.gets("bye").await;
        other.closed().await;
    }
}

#[tokio::test]
async fn a_side_that_ends_gets_what_the_other_sends_until_that_ends_too() {
    let (listener, address) = listen().await;
    let forebay = start_for(address).await;
    let tail: String = (0..1_000_000 / 8).map(|n| format!("{n:7} ")).collect();
    for is_client in [true, false] {
        let (mut one, mut other) = joined_as(is_client, &forebay, &listener).await;
        let sent = async {
            one.send(&tail).await;
            one.stream.shutdown().await.unwrap();
        };
        // It sends all the while, also when forebay has got the end.
        let got = async {
            let mut got = Vec::new();
            let mut part = [0; 10_000];
            let mut parts = 0;
            loop {
                other.send("ping").await;
                parts += 1;
                match other.stream.read(&mut part).await {
                    Ok(0) => return (got, parts),
                    Ok(length) => got.extend_from_slice(&part[..length]),
                    Err(error) => panic!("{error} after {} bytes", got.len()),
                }
            }
        };
        let ((), (got, parts)) = in_time(async { tokio::join!(sent, got) }).await;
        assert!(got == tail.as_bytes(), "{} bytes came", got.len());
        other.send("late").await;
        one.gets(&"ping".repeat(parts)).await;
        one.gets("late").await;
        drop(other);
        one.closed().await;
    }
}

#[tokio::test]
async fn both_are_closed_as_soon_as_both_have_ended() {
    let (listener, address) = listen().await;
    let forebay = start_for(address).await;
    pause();
    for is_client in [true, false] {
        let (mut one, mut other) = joined_as(is_client, &forebay, &listener).await;
        let ends = [&one, &other].map(ForebaysEnd::of);
        one.stream.shutdown().await.unwrap();
        let end = in_time(other.stream.read_u8()).await;
        assert_eq!(end.unwrap_err().kind(), UnexpectedEof);
        other.stream.shutdown().await.unwrap();
        for end in ends {
            assert!(end.is_let_go().await, "forebay holds a side that has ended");
        }
    }
}

#[tokio::test]
async fn a_side_that_does_not_end_after_the_other_has_10_seconds() {
    let (listener, address) = listen().await;
    let forebay = start_for(address).await;
    for is_client in [true, false] {
        let (mut one, mut other) = joined_as(is_client, &forebay, &listener).await;
        pause();
        let start = Instant::now();
        one.stream.shutdown().await.unwrap();
        assert_eq!(
            in_time(other.stream.read_u8()).await.unwrap_err().kind(),
            UnexpectedEof
        );
        advance(Duration::from_secs(8)).await;
        other.send("late").await;
        one.gets("late").await;
        one.closed().await;
        assert_elapsed(start, 10);
        resume();
    }
}

/// How a side fails while the other does nothing.
#[derive(Clone, Copy, Debug)]
enum Before {
    Nothing,
    /// It has sent all that forebay takes, and the other reads nothing.
    Stalled,
    /// It has ended what it sends, and forebay has handed that on.
    Ended,
}

#[tokio::test]
async fn a_side_that_fails_has_the_other_closed_at_once() {
    let (listener, address) = listen().await;
    let forebay = start_for(address).await;
    // From here on no time passes unless everything waits.
    pause();
    for is_client in [true, false] {
        for before in [Before::Nothing, Before::Stalled, Before::Ended] {
            let (mut one, mut other) = joined_as(is_client, &forebay, &listener).await;
            match before {
                Before::Nothing => {}
                Before::Stalled => {
                    let part = [0; 100_000];
                    let mut stalls = 0;
                    while stalls < 3 {
                        let written = one.stream.get_mut().write(&part);
                        match timeout(Duration::from_secs(1), written).await {
                            Ok(written) => assert_ne!(written.unwrap(), 0),
                            Err(_) => stalls += 1,
                        }
                    }
                }
                Before::Ended => {
                    one.stream.shutdown().await.unwrap();
                    let end = in_time(other.stream.read_u8()).await;
                    assert_eq!(end.unwrap_err().kind(), UnexpectedEof);
                }
            }
            let end = ForebaysEnd::of(&other);
            // The connection is reset.
            one.stream.get_ref().set_zero_linger().unwrap();
            drop(one);
            let is_let_go = end.is_let_go().await;
            assert!(
                is_let_go,
                "{before:?}: forebay holds the other, {is_client}"
            );
        }
    }
}

/// The socket at forebay's end of a connection.
struct ForebaysEnd {
    /// What names the socket among all of the system.
    link: PathBuf,
    has_nodelay: bool,
}

impl ForebaysEnd {
    /// That of the connection of `peer`, which has to be open. forebay runs in this
    /// process.
    fn of(peer: &Peer) -> Self {
        let stream = peer.stream.get_ref();
        let own = (stream.peer_addr().unwrap(), stream.local_addr().unwrap());
        let found = files(Path::new("/proc/self/fd")).iter().find_map(|file| {
            let number = file.file_name()?.to_str()?.parse().ok()?;
            // SAFETY: it is asked for its addresses and an option, which does no
            // harm to whatever has the number by then, and never closed.
            let socket = unsafe { net::TcpStream::from_raw_fd(number) };
            let socket = ManuallyDrop::new(socket);
            let ends = (socket.local_addr().ok()?, socket.peer_addr().ok()?);
            (ends == own).then(|| Self {
                link: fs::read_link(file).unwrap(),
                has_nodelay: socket.nodelay().unwrap(),
            })
        });
        found.expect("forebay has the connection")
    }

    /// Whether forebay lets it go with no more than what it has to do now. The time
    /// has to be paused.
    async fn is_let_go(&self) -> bool {
        for _ in 0..1000 {
            let files = files(Path::new("/proc/self/fd"));
            let is_it = |file: &PathBuf| fs::read_link(file).is_ok_and(|link| link == self.link);
            if !files.iter().any(is_it) {
                return true;
            }
            yield_now().await;
        }
        false
    }
}

#[tokio::test]
async fn small_parts_do_not_wait_for_an_acknowledgment() {
    let (listener, address) = listen().await;
    let forebay = start_for(address).await;
    let (client, origin) = joined(&forebay, &listener).await;
    for (peer, name) in [(&client, "client"), (&origin, "origin")] {
        let has_nodelay = ForebaysEnd::of(peer).has_nodelay;
        assert!(has_nodelay, "that to the {name} has a delay");
    }
}

#[tokio::test]
async fn an_origin_that_does_not_agree_gives_the_response_of_a_pass() {
    let (listener, address) = listen().await;
    let forebay = start_for(address).await;
    let mut client = Peer::client(&forebay, "").await;
    for status in ["200 OK", "403 Forbidden", "503 Service Unavailable"] {
        client.send(ASKS).await;
        let mut origin = Peer::origin(&listener).await;
        origin.head().await;
        origin
            .send(&format!(
                "HTTP/1.1 {status}\r\ncache-control: max-age=60\r\nconnection: upgrade\r\n\
                upgrade: websocket\r\ncontent-length: 4\r\n\r\ntext"
            ))
            .await;
        let code = &status[..3];
        assert_eq!(
            sorted(&client.head().await),
            [
                &format!("HTTP/1.1 {status}")[..],
                "cache-control: max-age=60",
                &format!("cache-status: forebay; fwd=bypass; fwd-status={code}; detail=websocket"),
                "content-length: 4",
                "date: Tue, 01 Dec 2026 10:00:00 GMT",
            ]
        );
        client.gets("text").await;
        // The next request comes on another connection.
        origin.closed().await;
    }
    assert_eq!(forebay.server.running_fetches(), 0);
    assert!(object_files(forebay.dir.path()).is_empty());
}

#[tokio::test]
async fn an_origin_that_does_not_answer_has_the_time_of_a_head() {
    let (listener, address) = listen().await;
    let route = format!("route = [{{ upstream = \"{address}\", head_timeout = \"20s\" }}]");
    let forebay = start(&route).await;
    let mut client = Peer::client(&forebay, ASKS).await;
    let mut origin = Peer::origin(&listener).await;
    origin.head().await;
    pause();
    let start = Instant::now();
    let head = bounded(client.head()).await;
    assert_elapsed(start, 20);
    assert!(head.starts_with("HTTP/1.1 504 "), "{head}");
}

#[tokio::test]
async fn a_switch_to_another_protocol_is_a_502() {
    let (listener, address) = listen().await;
    let forebay = start_for(address).await;
    for (asked, given) in [("websocket", "x"), ("x", "websocket"), ("x", "x")] {
        let text = ASKS.replace("websocket", asked);
        let mut client = Peer::client(&forebay, &text).await;
        let mut origin = Peer::origin(&listener).await;
        assert_eq!(origin.head().await.contains("upgrade"), asked != "x");
        origin.send(&AGREES.replace("websocket", given)).await;
        let head = client.head().await;
        assert!(head.starts_with("HTTP/1.1 502 "), "{asked} {given}: {head}");
        client
            .gets("the upstream switched to another protocol\n")
            .await;
        origin.closed().await;
    }
}

#[tokio::test]
async fn a_request_goes_on_to_an_address_that_can_answer() {
    let (_socket, refused) = no_upstream();
    let (unavailable, first) = listen().await;
    let (listener, second) = listen().await;
    let forebay = start_for_all(&[refused, first, second]).await;
    let mut client = Peer::client(&forebay, ASKS).await;
    let mut origin = Peer::origin(&unavailable).await;
    origin.head().await;
    origin
        .send("HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\n\r\n")
        .await;
    let mut origin = Peer::origin(&listener).await;
    assert!(origin.head().await.contains("\r\nupgrade: websocket\r\n"));
    // It breaks off, and is asked once more.
    drop(origin);
    let mut origin = Peer::origin(&listener).await;
    assert!(origin.head().await.contains("\r\nupgrade: websocket\r\n"));
    origin.send(AGREES).await;
    assert!(client.head().await.starts_with("HTTP/1.1 101 "));
    client.talks_with(&mut origin).await;
}

#[tokio::test]
async fn a_stop_does_not_wait_for_it() {
    let (listener, address) = listen().await;
    let forebay = start_for(address).await;
    let (client, origin) = joined(&forebay, &listener).await;
    in_time(forebay.shutdown()).await;
    client.closed().await;
    origin.closed().await;
}

/// Checks a stop that waits for a request, with a WebSocket that begins
/// meanwhile, and with one that was open before where `has_open` says so.
async fn check_stop_during_a_request(has_open: bool) {
    let (listener, address) = listen().await;
    let forebay = start_for(address).await;
    let mut open = Vec::new();
    if has_open {
        open.extend(<[Peer; 2]>::from(joined(&forebay, &listener).await));
    }
    let mut client = Peer::client(&forebay, ASKS).await;
    let mut origin = Peer::origin(&listener).await;
    origin.head().await;
    let mut other_client = Peer::client(&forebay, ASKS).await;
    let mut other_origin = Peer::origin(&listener).await;
    other_origin.head().await;

    let address = forebay.address();
    let stopping = tokio::spawn(forebay.shutdown());
    in_time(async {
        while TcpStream::connect(address).await.is_ok() {
            yield_now().await;
        }
    })
    .await;
    for peer in open {
        peer.closed().await;
    }
    // One that begins during the stop.
    origin.send(AGREES).await;
    let head = client.head().await;
    assert!(head.starts_with("HTTP/1.1 101 "), "{head}");
    client.closed().await;
    origin.closed().await;
    assert!(!stopping.is_finished(), "a request is in progress");
    other_origin
        .send("HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\n\r\n")
        .await;
    let head = other_client.head().await;
    assert!(head.starts_with("HTTP/1.1 403 "), "{head}");
    in_time(stopping).await.unwrap();
}

#[tokio::test]
async fn a_stop_closes_it_at_once_while_a_request_is_in_progress() {
    check_stop_during_a_request(true).await;
}

#[tokio::test]
async fn a_stop_closes_the_first_one_that_begins_during_it() {
    check_stop_during_a_request(false).await;
}

#[tokio::test]
async fn a_reload_leaves_it_alone() {
    let (listener, address) = listen().await;
    let forebay = start_for(address).await;
    let (mut client, mut origin) = joined(&forebay, &listener).await;
    let mut other = Origin::start().await;
    forebay.reload(&route_to(other.address()));
    store(&forebay, &mut other, fresh("new")).await;
    client.talks_with(&mut origin).await;
}

#[tokio::test]
async fn a_request_for_a_stored_url_is_not_looked_up() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    store(&forebay, &mut origin, fresh("stored")).await;
    let mut client = Client::connect(forebay.address()).await;
    let mut request = get("/");
    for (name, value) in [("connection", "upgrade"), ("upgrade", "websocket")] {
        let value = HeaderValue::from_static(value);
        request.headers_mut().insert(name, value);
    }
    let response = exchange(&mut client, &mut origin, request, fresh("other")).await;
    let expected = "forebay; fwd=bypass; fwd-status=200; detail=websocket";
    assert_eq!(cache_status(&response), expected);
    assert_eq!(status_and_text(response).await.1, "other");

    // Without the protocol, or in HTTP/1.0, the same request is one like any other.
    let http_1_0 = ASKS.replace("HTTP/1.1", "HTTP/1.0");
    for text in [&ASKS.replace("websocket", "h2c"), &http_1_0] {
        let mut client = Peer::client(&forebay, text).await;
        let head = client.head().await;
        assert!(head.contains("cache-status: forebay; hit; ttl=60\r\n"));
        client.gets("stored").await;
    }
    origin.got_nothing();
}

#[tokio::test]
async fn a_request_for_a_websocket_shares_its_connection_with_no_other() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let kept = keep_connections(&forebay, &mut origin, 2).await;
    let mut client = Peer::client(&forebay, ASKS).await;
    let exchange = origin.request().await;
    let peer = exchange.peer;
    assert!(!kept.contains(&peer), "it came on one that was kept");
    exchange.answer(Response::new(whole("")));
    assert!(client.head().await.starts_with("HTTP/1.1 200 "));
    forebay.has_seen_all().await;
    let next = keep_connections(&forebay, &mut origin, 1).await[0];
    assert!(kept.contains(&next), "the next takes one that was kept");
}

#[tokio::test]
async fn it_may_stand_still_for_as_long_as_it_wants() {
    let (listener, address) = listen().await;
    let route = format!(
        "route = [{{ upstream = \"{address}\", head_timeout = \"6s\", body_timeout = \"1s\" }}]"
    );
    let forebay = start(&route).await;
    let (mut client, mut origin) = joined(&forebay, &listener).await;
    client.talks_with(&mut origin).await;
    pause();
    for _ in 0..3 {
        advance(Duration::from_secs(24 * 60 * 60)).await;
        forebay.clock.advance(24 * 60 * 60);
        client.talks_with(&mut origin).await;
        origin.talks_with(&mut client).await;
    }
    resume();
}

#[tokio::test]
async fn the_system_asks_after_a_minute_whether_a_side_is_there() {
    let (listener, address) = listen().await;
    let forebay = start_for(address).await;
    let (client, origin) = joined(&forebay, &listener).await;
    for peer in [&client, &origin] {
        let stream = peer.stream.get_ref();
        let own = (stream.peer_addr().unwrap(), stream.local_addr().unwrap());
        // Until the system has the acknowledgment of the last bytes, the timer is
        // the one that sends them again.
        let left = in_time(async {
            loop {
                if let Some((2, left)) = timer(own) {
                    return left;
                }
                yield_now().await;
            }
        })
        .await;
        assert!((55..=60).contains(&left), "{left} s are left");
    }
}

/// The kind of the timer that runs for the socket with this address and this
/// peer, by the numbers of `proc_pid_net(5)`, and the seconds that it has left.
fn timer((address, peer): (SocketAddr, SocketAddr)) -> Option<(u8, u64)> {
    let port = |address: SocketAddr| format!(":{:04X}", address.port());
    let table = fs::read_to_string("/proc/self/net/tcp").unwrap();
    let mut lines = table.lines().map(|line| line.split_whitespace());
    lines.find_map(|mut fields| {
        let is_of =
            |field: Option<&str>, address| field.is_some_and(|f| f.ends_with(&port(address)));
        if !(is_of(fields.nth(1), address) && is_of(fields.next(), peer)) {
            return None;
        }
        let (kind, left) = fields.nth(2)?.split_once(':')?;
        let left = u64::from_str_radix(left, 16).unwrap();
        // They are counted in hundredths.
        Some((kind.parse().unwrap(), left.div_ceil(100)))
    })
}

#[tokio::test]
async fn it_has_one_line_in_the_log_when_it_begins() {
    let (listener, address) = listen().await;
    let forebay = start_for(address).await;
    let mut client = Peer::client(&forebay, ASKS).await;
    let mut origin = Peer::origin(&listener).await;
    origin.head().await;
    assert_eq!(log::lines().len(), 0);
    origin.send(AGREES).await;
    client.head().await;
    let begun = log::lines();
    let expected =
        r#"method="GET" host="www.example.com" path="/" status=101 cache="pass" bytes=0 time="#;
    assert_eq!(begun.len(), 1, "{begun:#?}");
    assert!(begun[0].contains(expected), "{}", begun[0]);
    assert!(begun[0].ends_with(&format!("upstream=\"{address}\"")));
    client.talks_with(&mut origin).await;
    drop(client);
    origin.closed().await;
    forebay.shutdown().await;
    assert_eq!(log::lines(), begun);
}
