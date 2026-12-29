//! An upstream of more than one address.

use std::{net::SocketAddr, time::Duration};

use http_body_util::{BodyExt, Full};
use hyper::{
    Method, Request, Response, StatusCode,
    body::Incoming,
    header::{CACHE_CONTROL, CONTENT_LENGTH, ETAG, IF_NONE_MATCH, TRANSFER_ENCODING},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpSocket, TcpStream},
    task::{JoinHandle, yield_now},
    time::{Instant, advance, pause, resume, sleep},
};

use crate::{
    Body, BodySender, Forebay, cache_status,
    client::{Client, status_and_text},
    fresh, get, in_time, log, no_upstream, object_files,
    origin::{Exchange, Origin},
    passed, silent_upstream, start, start_for, store,
    timeouts::{assert_elapsed, bounded},
    whole,
};

/// One route, which takes every request to an upstream with these addresses.
pub fn route_to_all(addresses: &[SocketAddr]) -> String {
    let addresses: Vec<_> = addresses.iter().map(SocketAddr::to_string).collect();
    format!("route = [{{ upstream = {addresses:?} }}]")
}

pub async fn start_for_all(addresses: &[SocketAddr]) -> Forebay {
    start(&route_to_all(addresses)).await
}

/// Sends a request on a connection of its own, and goes on at once.
pub fn send(forebay: &Forebay, request: Request<Body>) -> JoinHandle<Response<Incoming>> {
    let address = forebay.address();
    tokio::spawn(async move { Client::connect(address).await.send(request).await })
}

/// A response that would be stored if its status allowed it.
pub fn failure(status: u16, text: &'static str) -> Response<Body> {
    let mut response = fresh(text);
    *response.status_mut() = StatusCode::from_u16(status).unwrap();
    response
}

/// Answers with the head of a `failure`, and gives what sends the body.
fn answer_without_body(exchange: Exchange, status: u16) -> BodySender {
    exchange.answer_in_parts(failure(status, "").map(|_| ()))
}

/// The object that `store_stale` stores, with 10 seconds of if-error time.
fn object() -> Response<Body> {
    Response::builder()
        .header(CACHE_CONTROL, "max-age=60, stale-if-error=10")
        .header(ETAG, "\"a\"")
        .body(whole("old"))
        .unwrap()
}

/// Stores an object for `/` that has just become stale.
async fn store_stale(forebay: &Forebay, first: &mut Origin) {
    store(forebay, first, object()).await;
    forebay.clock.advance(60);
}

/// A GET that starts a fetch, and a GET and a HEAD that are passed. None has a
/// body.
pub fn repeatable() -> [Request<Body>; 3] {
    let mut head = passed("/");
    *head.method_mut() = Method::HEAD;
    [get("/"), passed("/"), head]
}

/// Requests that are sent on only when a connection does not open.
pub fn single() -> [Request<Body>; 3] {
    let with_method = |method, text: &'static str| {
        let mut request = get("/");
        *request.method_mut() = method;
        *request.body_mut() = whole(text);
        let length = text.len().into();
        request.headers_mut().insert(CONTENT_LENGTH, length);
        request
    };
    [
        with_method(Method::POST, "some text"),
        with_method(Method::POST, ""),
        with_method(Method::GET, "some text"),
    ]
}

/// One request of each kind.
pub fn every_kind() -> impl Iterator<Item = Request<Body>> {
    repeatable().into_iter().chain(single())
}

/// Checks the status of a response and its body, which a HEAD does not get.
pub async fn check(response: Response<Incoming>, method: &Method, status: u16, text: &str) {
    let text = if method == Method::HEAD { "" } else { text };
    let expected = (StatusCode::from_u16(status).unwrap(), text.to_owned());
    assert_eq!(status_and_text(response).await, expected, "{method}");
}

#[tokio::test]
async fn a_request_goes_on_when_the_connection_does_not_open() {
    for request in every_kind() {
        let (_socket, refused) = no_upstream();
        let mut second = Origin::start().await;
        let mut third = Origin::start().await;
        let forebay = start_for_all(&[refused, second.address(), third.address()]).await;
        let method = request.method().clone();
        let response = send(&forebay, request);
        let exchange = second.request().await;
        assert_eq!(exchange.request.method, method);
        exchange.answer(fresh("second"));
        check(response.await.unwrap(), &method, 200, "second").await;
        third.got_nothing();
    }
}

#[tokio::test]
async fn a_body_reaches_the_next_address_whole() {
    let text: String = (0..200_000).map(|number| format!("{number}\n")).collect();
    let (socket, refused) = no_upstream();
    let (_silent, silent) = silent_upstream().await;
    for (address, has_length) in [
        (refused, true),
        (refused, false),
        (silent, true),
        (silent, false),
    ] {
        let mut second = Origin::start().await;
        let forebay = start_for_all(&[address, second.address()]).await;
        let mut request = get("/a");
        *request.method_mut() = Method::PUT;
        if has_length {
            let length = text.len().into();
            request.headers_mut().insert(CONTENT_LENGTH, length);
        } else {
            let chunked = "chunked".parse().unwrap();
            request.headers_mut().insert(TRANSFER_ENCODING, chunked);
        }
        *request.body_mut() = Full::from(text.clone()).boxed();
        pause();
        let response = send(&forebay, request);
        let mut exchange = second.request().await;
        resume();
        assert_eq!(exchange.request.method, Method::PUT);
        assert_eq!(exchange.request.uri, "/a");
        let length = exchange.request.headers.get(CONTENT_LENGTH);
        assert_eq!(length.is_some(), has_length);
        assert!(exchange.rest().await == text, "{address} {has_length}");
        exchange.answer(fresh("second"));
        check(response.await.unwrap(), &Method::PUT, 200, "second").await;
        second.got_nothing();
    }
    open(socket).got_nothing();
}

/// Sends the head of a POST whose client waits for a `100 Continue` before it
/// sends the 9 bytes of the body.
async fn send_head_alone(forebay: &Forebay) -> BufReader<TcpStream> {
    let mut stream = TcpStream::connect(forebay.address()).await.unwrap();
    let head = "POST / HTTP/1.1\r\nhost: www.example.com\r\ncontent-length: 9\r\n\
                expect: 100-continue\r\n\r\n";
    stream.write_all(head.as_bytes()).await.unwrap();
    BufReader::new(stream)
}

async fn line(stream: &mut BufReader<TcpStream>) -> String {
    let mut line = String::new();
    bounded(stream.read_line(&mut line)).await.unwrap();
    line
}

#[tokio::test]
async fn a_client_is_asked_for_its_body_once_a_connection_is_open() {
    let (_first, first) = silent_upstream().await;
    let (_second, second) = silent_upstream().await;
    let mut third = Origin::start().await;
    pause();
    let forebay = start_for_all(&[first, second]).await;
    let mut client = send_head_alone(&forebay).await;
    assert_eq!(line(&mut client).await, "HTTP/1.1 504 Gateway Timeout\r\n");

    let forebay = start_for_all(&[first, third.address()]).await;
    let start = Instant::now();
    let mut client = send_head_alone(&forebay).await;
    assert_eq!(line(&mut client).await, "HTTP/1.1 100 Continue\r\n");
    assert_elapsed(start, 5);
    resume();
    assert_eq!(line(&mut client).await, "\r\n");
    client.write_all(b"some text").await.unwrap();
    let mut exchange = third.request().await;
    assert_eq!(exchange.rest().await, "some text");
    exchange.answer(fresh("third"));
    assert_eq!(line(&mut client).await, "HTTP/1.1 200 OK\r\n");
}

#[tokio::test]
async fn a_response_of_the_second_address_is_stored() {
    for status in [None, Some(502), Some(503), Some(504)] {
        let (socket, refused) = no_upstream();
        let mut first = Origin::start().await;
        let mut second = Origin::start().await;
        let address = status.map_or(refused, |_| first.address());
        let forebay = start_for_all(&[address, second.address()]).await;
        let response = send(&forebay, get("/"));
        let mut body = None;
        if let Some(status) = status {
            // Nothing waits for its body, which does not come.
            body = Some(answer_without_body(first.request().await, status));
        }
        second.request().await.answer(fresh("second"));
        let response = response.await.unwrap();
        let stored = "forebay; fwd=uri-miss; fwd-status=200; stored";
        assert_eq!(cache_status(&response), stored);
        check(response, &Method::GET, 200, "second").await;

        let response = forebay.get_after_fetch("/").await;
        assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
        check(response, &Method::GET, 200, "second").await;
        first.got_nothing();
        second.got_nothing();
        drop((socket, body));
    }
}

#[tokio::test]
async fn each_address_is_asked_once_in_the_order_of_the_list() {
    for request in repeatable() {
        let mut origins = [
            Origin::start().await,
            Origin::start().await,
            Origin::start().await,
        ];
        let addresses = origins.each_ref().map(Origin::address);
        let forebay = start_for_all(&addresses).await;
        let method = request.method().clone();
        let response = send(&forebay, request);
        for (at, text) in ["first", "second", "third"].into_iter().enumerate() {
            let exchange = origins[at].request().await;
            assert_eq!(exchange.request.method, method);
            for origin in &mut origins {
                origin.got_nothing();
            }
            exchange.answer(failure(503, text));
        }
        check(response.await.unwrap(), &method, 503, "third").await;
        for origin in &mut origins {
            origin.got_nothing();
        }
    }
}

#[tokio::test]
async fn the_connection_of_each_address_has_5_seconds_to_open() {
    pause();
    for request in every_kind() {
        let (_first, first) = silent_upstream().await;
        let (_second, second) = silent_upstream().await;
        let forebay = start_for_all(&[first, second]).await;
        let mut client = Client::connect(forebay.address()).await;
        let start = Instant::now();
        let response = bounded(client.send(request)).await;
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
        assert_elapsed(start, 10);
    }
}

#[tokio::test]
async fn without_a_response_the_failure_of_the_last_address_counts() {
    let (_socket, refused) = no_upstream();
    let (_silent, silent) = silent_upstream().await;
    pause();
    for (addresses, status) in [
        ([silent, refused], StatusCode::BAD_GATEWAY),
        ([refused, silent], StatusCode::GATEWAY_TIMEOUT),
    ] {
        for request in every_kind() {
            let forebay = start_for_all(&addresses).await;
            let mut client = Client::connect(forebay.address()).await;
            let response = bounded(client.send(request)).await;
            assert_eq!(response.status(), status);
            assert_eq!(cache_status(&response), "");
        }
    }
}

/// What the second address does after the first gave a 503.
#[derive(Clone, Copy, Debug)]
enum Second {
    Refuses,
    Drops,
    SendsNoHead,
}

#[tokio::test]
async fn a_503_is_the_response_when_no_later_address_gives_one() {
    for what in [Second::Refuses, Second::Drops, Second::SendsNoHead] {
        for request in repeatable() {
            let (_socket, refused) = no_upstream();
            let mut first = Origin::start().await;
            let mut second = Origin::start().await;
            let address = match what {
                Second::Refuses => refused,
                Second::Drops | Second::SendsNoHead => second.address(),
            };
            let forebay = start_for_all(&[first.address(), address]).await;
            let method = request.method().clone();
            let response = send(&forebay, request);
            let exchange = first.request().await;
            if method == Method::HEAD {
                exchange.answer(failure(503, "first"));
            } else {
                // Its body comes only now that it is known to be needed.
                let mut body = answer_without_body(exchange, 503);
                tokio::spawn(async move { body.send_data("first".into()).await });
            }
            let mut held = None;
            match what {
                Second::Refuses => {}
                Second::Drops => {
                    drop(second.request().await);
                    drop(second.request().await);
                }
                Second::SendsNoHead => {
                    held = Some(second.request().await);
                    pause();
                }
            }
            let response = bounded(response).await.unwrap();
            check(response, &method, 503, "first").await;
            if held.is_some() {
                resume();
            }
            first.got_nothing();
            second.got_nothing();
        }
    }
}

#[tokio::test]
async fn a_503_of_every_address_is_one_failure() {
    let mut first = Origin::start().await;
    let mut second = Origin::start().await;
    let forebay = start_for_all(&[first.address(), second.address()]).await;
    store_stale(&forebay, &mut first).await;

    let response = send(&forebay, get("/"));
    first.request().await.answer(failure(503, "first"));
    second.request().await.answer(failure(502, "second"));
    let response = response.await.unwrap();
    let stale = "forebay; fwd=stale; fwd-status=502; ttl=0; detail=stale-if-error";
    assert_eq!(cache_status(&response), stale);
    check(response, &Method::GET, 200, "old").await;

    // Past its if-error time.
    forebay.clock.advance(10);
    let response = send(&forebay, get("/"));
    first.request().await.answer(failure(502, "first"));
    second.request().await.answer(failure(503, "second"));
    let response = response.await.unwrap();
    let forwarded = "forebay; fwd=stale; fwd-status=503";
    assert_eq!(cache_status(&response), forwarded);
    check(response, &Method::GET, 503, "second").await;
    forebay.no_fetch_runs().await;
    assert_eq!(object_files(forebay.dir.path()).len(), 1);
}

#[tokio::test]
async fn a_revalidation_goes_on_with_its_conditions() {
    let mut first = Origin::start().await;
    let mut second = Origin::start().await;
    let forebay = start_for_all(&[first.address(), second.address()]).await;
    store_stale(&forebay, &mut first).await;

    let response = send(&forebay, get("/"));
    for (origin, answer) in [
        (&mut first, failure(503, "first")),
        (&mut second, failure(304, "")),
    ] {
        let exchange = origin.request().await;
        assert_eq!(exchange.request.headers[IF_NONE_MATCH], "\"a\"");
        exchange.answer(answer);
    }
    let response = response.await.unwrap();
    let refreshed = "forebay; fwd=stale; fwd-status=304; stored";
    assert_eq!(cache_status(&response), refreshed);
    check(response, &Method::GET, 200, "old").await;
    let response = forebay.get_after_fetch("/").await;
    assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
}

#[tokio::test]
async fn no_other_failure_sends_a_request_on() {
    for request in repeatable() {
        let mut first = Origin::start().await;
        let mut second = Origin::start().await;
        let forebay = start_for_all(&[first.address(), second.address()]).await;
        let method = request.method().clone();
        let response = send(&forebay, request);
        first.request().await.answer(failure(500, "first"));
        check(response.await.unwrap(), &method, 500, "first").await;
        second.got_nothing();
    }
    for request in repeatable() {
        let mut first = Origin::start().await;
        let mut second = Origin::start().await;
        let forebay = start_for_all(&[first.address(), second.address()]).await;
        let response = send(&forebay, request);
        drop(first.request().await);
        drop(first.request().await);
        assert_eq!(response.await.unwrap().status(), StatusCode::BAD_GATEWAY);
        second.got_nothing();
    }
    for request in repeatable() {
        let mut first = Origin::start().await;
        let mut second = Origin::start().await;
        let forebay = start_for_all(&[first.address(), second.address()]).await;
        let response = send(&forebay, request);
        let exchange = first.request().await;
        pause();
        let response = bounded(response).await.unwrap();
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
        resume();
        drop(exchange);
        second.got_nothing();
    }
}

#[tokio::test]
async fn a_pass_that_is_not_repeatable_goes_no_further_than_a_connection() {
    let mut first = Origin::start().await;
    let mut second = Origin::start().await;
    let forebay = start_for_all(&[first.address(), second.address()]).await;
    for status in [500, 502, 503, 504] {
        for request in single() {
            let method = request.method().clone();
            let response = send(&forebay, request);
            first.request().await.answer(failure(status, "first"));
            check(response.await.unwrap(), &method, status, "first").await;
        }
    }
    for request in single() {
        let response = send(&forebay, request);
        drop(first.request().await);
        assert_eq!(response.await.unwrap().status(), StatusCode::BAD_GATEWAY);
    }
    first.got_nothing();
    second.got_nothing();
}

/// Has an address whose connections were refused open them.
pub fn open(socket: TcpSocket) -> Origin {
    Origin::start_on(socket.listen(16).unwrap())
}

/// Returns when forebay has put `address` back, which opens connections.
pub async fn is_back(address: SocketAddr) {
    pause();
    advance(Duration::from_secs(2)).await;
    resume();
    let expected = format!("{address} is back");
    in_time(async {
        while !log::lines().iter().any(|line| line.ends_with(&expected)) {
            yield_now().await;
        }
    })
    .await;
}

/// Checks that `origin` gets a request of each kind, and no other does.
pub async fn check_goes_to(forebay: &Forebay, origin: &mut Origin, others: &mut [&mut Origin]) {
    for request in every_kind() {
        let method = request.method().clone();
        let response = send(forebay, request);
        // It has no lifetime, so it is not stored.
        origin.request().await.answer(Response::new(whole("here")));
        check(response.await.unwrap(), &method, 200, "here").await;
        forebay.no_fetch_runs().await;
        for other in &mut *others {
            other.got_nothing();
        }
    }
}

/// Checks that a request of each kind gets the 502 of a connection that did
/// not open, and takes no time.
pub async fn check_is_answered_at_once(forebay: &Forebay) {
    pause();
    let start = Instant::now();
    for request in every_kind() {
        let method = request.method().clone();
        let response = send(forebay, request).await.unwrap();
        assert_eq!(cache_status(&response), "");
        check(response, &method, 502, "the upstream gave no response\n").await;
    }
    assert!(start.elapsed() < Duration::from_secs(1));
    resume();
}

#[tokio::test]
async fn an_address_is_down_until_a_connection_opens() {
    for request in every_kind() {
        let (socket, refused) = no_upstream();
        let mut second = Origin::start().await;
        let forebay = start_for_all(&[refused, second.address()]).await;
        let response = send(&forebay, request);
        second
            .request()
            .await
            .answer(Response::new(whole("second")));
        response.await.unwrap();

        let mut first = open(socket);
        check_goes_to(&forebay, &mut second, &mut [&mut first]).await;
        is_back(refused).await;
        check_goes_to(&forebay, &mut first, &mut [&mut second]).await;
    }
}

#[tokio::test]
async fn a_connection_that_is_not_open_in_5_seconds_takes_an_address_down() {
    let (_silent, silent) = silent_upstream().await;
    let mut second = Origin::start().await;
    let forebay = start_for_all(&[silent, second.address()]).await;
    pause();
    for seconds in [5, 0] {
        let start = Instant::now();
        let response = send(&forebay, passed("/"));
        let exchange = bounded(second.request()).await;
        let elapsed = start.elapsed().as_secs();
        assert_eq!(elapsed, seconds);
        exchange.answer(fresh("second"));
        response.await.unwrap();
    }
}

/// Returns when `listener` has got a connection, and checks that the other end
/// closes it with nothing sent.
async fn accept_closed(listener: &TcpListener) {
    let (mut stream, _) = bounded(listener.accept()).await.unwrap();
    let read = stream.read(&mut [0]).await.unwrap();
    assert_eq!(read, 0, "forebay sent something");
}

#[tokio::test]
async fn forebay_tries_2_seconds_after_each_connection_that_failed() {
    pause();
    // The first try opens a connection, then the second, then the third.
    for (refusing, opened) in [(0, 2), (3, 4), (5, 6)] {
        let (socket, refused) = no_upstream();
        let forebay = start_for_all(&[refused]).await;
        let start = Instant::now();
        send(&forebay, passed("/")).await.unwrap();
        sleep(Duration::from_secs(refusing)).await;
        let listener = socket.listen(16).unwrap();
        accept_closed(&listener).await;
        let elapsed = start.elapsed();
        let opened = Duration::from_secs(opened);
        let expected = opened..opened + Duration::from_millis(100);
        assert!(expected.contains(&elapsed), "{elapsed:?}, not {opened:?}");
        // It is up, and nothing more is tried.
        tokio::select! {
            _ = listener.accept() => panic!("forebay opened another connection"),
            () = sleep(Duration::from_secs(60)) => {}
        }
    }
}

#[tokio::test]
async fn a_connection_that_forebay_cannot_make_takes_no_address_down() {
    // The system refuses to connect to a link-local address without a zone, and
    // sends nothing.
    let unusable = "[fe80::1]:80".parse().unwrap();
    let mut second = Origin::start().await;
    let forebay = start_for_all(&[unusable, second.address()]).await;
    check_goes_to(&forebay, &mut second, &mut []).await;
    let lines = log::lines();
    let is_down = |line: &String| line.contains(" is down: ");
    assert!(!lines.iter().any(is_down), "{lines:#?}");
}

#[tokio::test]
async fn a_try_has_5_seconds_too() {
    let ((listener, _first), silent) = silent_upstream().await;
    let forebay = start_for_all(&[silent]).await;
    pause();
    let start = Instant::now();
    let response = bounded(send(&forebay, passed("/"))).await.unwrap();
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    // The first try is in progress and stays without an answer.
    sleep(Duration::from_secs(3)).await;
    assert_eq!(start.elapsed().as_secs(), 8);
    listener.accept().await.unwrap();
    accept_closed(&listener).await;
    assert_eq!(start.elapsed().as_secs(), 5 + 2 + 5 + 2);
}

#[tokio::test]
async fn a_request_is_answered_at_once_when_every_address_is_down() {
    for count in [1, 2] {
        let refused: Vec<_> = (0..count).map(|_| no_upstream()).collect();
        let addresses: Vec<_> = refused.iter().map(|(_, address)| *address).collect();
        let forebay = start_for_all(&addresses).await;
        let response = send(&forebay, get("/")).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        let mut origins: Vec<_> = refused
            .into_iter()
            .map(|(socket, _)| open(socket))
            .collect();
        check_is_answered_at_once(&forebay).await;
        for origin in &mut origins {
            origin.got_nothing();
        }
        for &address in &addresses {
            is_back(address).await;
        }
        check_goes_to(&forebay, &mut origins[0], &mut []).await;
    }
}

#[tokio::test]
async fn a_stale_object_is_served_while_every_address_is_down() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    store_stale(&forebay, &mut origin).await;
    let (first, second) = (no_upstream(), no_upstream());
    let forebay = forebay.restart(&route_to_all(&[first.1, second.1])).await;
    // The first finds them down, and the second once a fetch may run again.
    for ttl in [0, -9] {
        let response = send(&forebay, get("/")).await.unwrap();
        let stale = match ttl {
            0 => "forebay; fwd=stale; ttl=0; detail=stale-if-error",
            _ => "forebay; hit; ttl=-9; detail=stale-if-error",
        };
        assert_eq!(cache_status(&response), stale);
        check(response, &Method::GET, 200, "old").await;
        forebay.clock.advance(9);
    }
    // Past its if-error time.
    let response = send(&forebay, get("/")).await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
}

#[tokio::test]
async fn a_fetch_is_late_15_seconds_after_its_start_whatever_it_did_since() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    store_stale(&forebay, &mut origin).await;
    let (_silent, silent) = silent_upstream().await;
    let routes = route_to_all(&[silent, origin.address()]);
    let forebay = forebay.restart(&routes).await;

    pause();
    let start = Instant::now();
    let waiting = send(&forebay, get("/"));
    let first = origin.request().await;
    assert_elapsed(start, 5);
    advance(Duration::from_secs(5)).await;
    drop(first);
    let second = origin.request().await;
    let response = waiting.await.unwrap();
    let late = "forebay; fwd=stale; ttl=0; detail=stale-if-error";
    assert_eq!(cache_status(&response), late);
    check(response, &Method::GET, 200, "old").await;
    assert_elapsed(start, 15);
    resume();
    second.answer(fresh("new"));
    let response = forebay.get_after_fetch("/").await;
    assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
    check(response, &Method::GET, 200, "new").await;
}

#[tokio::test]
async fn an_address_that_opens_connections_is_not_down() {
    for what in ["503", "drops", "sends no head"] {
        let mut first = Origin::start().await;
        let mut second = Origin::start().await;
        let forebay = start_for_all(&[first.address(), second.address()]).await;
        let response = send(&forebay, get("/"));
        let exchange = first.request().await;
        match what {
            "503" => {
                exchange.answer(failure(503, "first"));
                second
                    .request()
                    .await
                    .answer(Response::new(whole("second")));
                response.await.unwrap();
            }
            "drops" => {
                drop(exchange);
                drop(first.request().await);
                response.await.unwrap();
            }
            _ => {
                pause();
                bounded(response).await.unwrap();
                resume();
            }
        }
        check_goes_to(&forebay, &mut first, &mut [&mut second]).await;
    }
}

#[tokio::test]
async fn an_address_is_the_same_one_in_every_route() {
    let (socket, shared) = no_upstream();
    let mut second = Origin::start().await;
    let mut third = Origin::start().await;
    let forebay = start(&format!(
        r#"
        [[route]]
        path = "/pub/"
        upstream = ["{}", "{shared}"]
        [[route]]
        upstream = ["{shared}", "{}"]
        "#,
        second.address(),
        third.address(),
    ))
    .await;
    // While a request waits for the first address of one route, another finds
    // the shared one down.
    let waiting = send(&forebay, passed("/pub/"));
    let exchange = second.request().await;
    let response = send(&forebay, passed("/"));
    third.request().await.answer(fresh("third"));
    check(response.await.unwrap(), &Method::GET, 200, "third").await;
    let mut first = open(socket);
    exchange.answer(failure(503, "second"));
    check(waiting.await.unwrap(), &Method::GET, 503, "second").await;
    first.got_nothing();

    is_back(shared).await;
    let waiting = send(&forebay, passed("/pub/"));
    second.request().await.answer(failure(503, "second"));
    first.request().await.answer(fresh("first"));
    check(waiting.await.unwrap(), &Method::GET, 200, "first").await;
}

#[tokio::test]
async fn a_shutdown_does_not_wait_for_an_address_that_is_down() {
    let (_socket, refused) = no_upstream();
    let forebay = start_for_all(&[refused]).await;
    send(&forebay, passed("/")).await.unwrap();
    pause();
    let start = Instant::now();
    in_time(forebay.shutdown()).await;
    assert!(start.elapsed() < Duration::from_secs(1));
}
