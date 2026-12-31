//! forebay on a socket that it is handed.

use std::{
    fs::File,
    io,
    net::{TcpListener, UdpSocket},
    os::{
        fd::{AsFd, OwnedFd},
        unix::net::UnixListener,
    },
    path::Path,
    sync::Arc,
};

use forebay::server::{self, Server};
use hyper::Response;
use tempfile::TempDir;
use tokio::{
    net::{TcpSocket, TcpStream},
    task::yield_now,
};

use crate::{
    TestClock, cache_status,
    client::{Client, part, status_and_text},
    fresh, get, in_time, log,
    origin::Origin,
    passed, route_to, start_encoder,
};

/// Starts forebay on the directory `dir` and on `socket`, with `keys` before its
/// table for the cache.
pub async fn try_start_on(
    socket: Option<TcpListener>,
    dir: &Path,
    keys: &str,
    routes: &str,
) -> io::Result<Server> {
    let config = format!("{keys}\ncache = {{ dir = {dir:?}, size = \"20MB\" }}\n{routes}");
    log::collect();
    let clock = TestClock::new();
    server::start(
        config.parse().unwrap(),
        socket,
        Arc::new(move || clock.now()),
        Arc::new(start_encoder),
    )
    .await
}

#[tokio::test]
async fn a_connection_that_comes_between_two_forebays_waits_on_the_socket() {
    let mut origin = Origin::start().await;
    let routes = route_to(origin.address());
    let dir = TempDir::new().unwrap();
    // The test has it as systemd does: open all the time.
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    let start = || async {
        let socket = Some(socket.try_clone().unwrap());
        try_start_on(socket, dir.path(), "", &routes).await.unwrap()
    };

    // It comes before the first of them.
    let mut early = Client::connect(address).await;
    let forebay = start().await;
    assert_eq!(forebay.address(), address);
    let (response, ()) = tokio::join!(early.send(get("/")), async {
        origin.request().await.answer(fresh("stored"));
    });
    assert_eq!(status_and_text(response).await.1, "stored");

    let mut client = Client::connect(address).await;
    let (mut slow, mut body) = tokio::join!(client.send(passed("/slow")), async {
        origin.request().await.answer_in_parts(Response::new(()))
    });
    body.send_data("first ".into()).await.unwrap();
    assert_eq!(part(&mut slow).await, "first ");
    let stopping = tokio::spawn(forebay.shutdown());
    // It closes this once it takes no other.
    early.closed().await;

    let mut waiting = Vec::new();
    for _ in 0..3 {
        let mut client = in_time(Client::connect(address)).await;
        waiting.push(tokio::spawn(async move { client.send(get("/")).await }));
        yield_now().await;
    }
    body.send_data("second".into()).await.unwrap();
    drop(body);
    assert_eq!(status_and_text(slow).await.1, "second");
    in_time(stopping).await.unwrap();
    // The socket is open while no forebay runs.
    let mut last = in_time(Client::connect(address)).await;
    assert!(!waiting.iter().any(|response| response.is_finished()));

    let forebay = start().await;
    for response in waiting {
        let response = response.await.unwrap();
        assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
        assert_eq!(status_and_text(response).await.1, "stored");
    }
    let response = last.send(get("/")).await;
    assert_eq!(status_and_text(response).await.1, "stored");
    in_time(forebay.shutdown()).await;
    origin.got_nothing();
}

#[tokio::test]
async fn a_start_on_a_socket_does_not_need_a_connection_that_waits() {
    let mut origin = Origin::start().await;
    let dir = TempDir::new().unwrap();
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    let routes = route_to(origin.address());
    let started = try_start_on(Some(socket), dir.path(), "", &routes).await;
    let _forebay = started.expect("forebay starts");
    let mut client = Client::connect(address).await;
    let (response, ()) = tokio::join!(client.send(get("/")), async {
        origin.request().await.answer(fresh("some text"));
    });
    assert_eq!(status_and_text(response).await.1, "some text");
}

#[tokio::test]
async fn forebay_listens_on_an_address_or_on_a_socket() {
    let dir = TempDir::new().unwrap();
    let cache = dir.path().join("cache");
    let routes = r#"route = [{ upstream = "192.0.2.10:8080" }]"#;
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    for (keys, socket, expected) in [
        (
            r#"listen = "127.0.0.1:0""#,
            Some(socket),
            "the configuration has `listen`, and systemd hands over a socket: \
             take `listen` out, or disable the socket unit and stop it",
        ),
        (
            "",
            None,
            "the configuration has no `listen`, and systemd hands over no socket: \
             add `listen`, or enable the socket unit and start it",
        ),
    ] {
        let started = try_start_on(socket, &cache, keys, routes).await;
        let error = started.err().expect("the start fails").to_string();
        assert_eq!(error, expected);
        assert!(!cache.exists(), "the start changes nothing");
    }
}

#[tokio::test]
async fn a_socket_that_is_not_a_tcp_socket_that_listens_is_an_error_of_the_start() {
    let dir = TempDir::new().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let connected = TcpStream::connect(listener.local_addr().unwrap());
    let connected = connected.await.unwrap();
    let bound = TcpSocket::new_v4().unwrap();
    bound.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let sockets: [(&str, OwnedFd); 5] = [
        ("connected", connected.into_std().unwrap().into()),
        ("bound", bound.as_fd().try_clone_to_owned().unwrap()),
        ("udp", UdpSocket::bind("127.0.0.1:0").unwrap().into()),
        (
            "unix",
            UnixListener::bind(dir.path().join("socket"))
                .unwrap()
                .into(),
        ),
        ("file", File::open("/dev/null").unwrap().into()),
    ];
    let routes = r#"route = [{ upstream = "192.0.2.10:8080" }]"#;
    for (kind, socket) in sockets {
        let cache = dir.path().join(kind).join("cache");
        let started = try_start_on(Some(socket.into()), &cache, "", routes).await;
        let error = started.err().expect(kind).to_string();
        let begins = error.starts_with("cannot listen on the socket of systemd: ");
        assert!(begins, "{kind}: {error}");
        let ends = error.ends_with(
            ". It must be a TCP socket that listens, as `ListenStream` with an address \
             and a port makes one",
        );
        assert!(ends, "{kind}: {error}");
    }
}
