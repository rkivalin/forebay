//! An upstream of more than one address.

use std::net::SocketAddr;

use hyper::{
    Method, Request, Response, StatusCode,
    body::Incoming,
    header::{CACHE_CONTROL, CONTENT_LENGTH, ETAG, IF_NONE_MATCH},
};
use tokio::{
    task::JoinHandle,
    time::{Instant, pause, resume},
};

use crate::{
    Body, BodySender, Forebay, cache_status,
    client::{Client, status_and_text},
    fresh, get, no_upstream, object_files,
    origin::{Exchange, Origin},
    passed, silent_upstream, start, store,
    timeouts::{assert_elapsed, bounded},
    whole,
};

/// One route, which takes every request to an upstream with these addresses.
fn route_to_all(addresses: &[SocketAddr]) -> String {
    let addresses: Vec<_> = addresses.iter().map(SocketAddr::to_string).collect();
    format!("route = [{{ upstream = {addresses:?} }}]")
}

async fn start_for_all(addresses: &[SocketAddr]) -> Forebay {
    start(&route_to_all(addresses)).await
}

/// Sends a request on a connection of its own, and goes on at once.
fn send(forebay: &Forebay, request: Request<Body>) -> JoinHandle<Response<Incoming>> {
    let address = forebay.address();
    tokio::spawn(async move { Client::connect(address).await.send(request).await })
}

/// A response that would be stored if its status allowed it.
fn failure(status: u16, text: &'static str) -> Response<Body> {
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
fn repeatable() -> [Request<Body>; 3] {
    let mut head = passed("/");
    *head.method_mut() = Method::HEAD;
    [get("/"), passed("/"), head]
}

/// Requests that go to one address only.
fn single() -> [Request<Body>; 3] {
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

/// Checks the status of a response and its body, which a HEAD does not get.
async fn check(response: Response<Incoming>, method: &Method, status: u16, text: &str) {
    let text = if method == Method::HEAD { "" } else { text };
    let expected = (StatusCode::from_u16(status).unwrap(), text.to_owned());
    assert_eq!(status_and_text(response).await, expected, "{method}");
}

#[tokio::test]
async fn a_request_goes_on_when_the_connection_does_not_open() {
    for request in repeatable() {
        let (_socket, refused) = no_upstream();
        let mut second = Origin::start().await;
        let mut third = Origin::start().await;
        let forebay = start_for_all(&[refused, second.address(), third.address()]).await;
        let method = request.method().clone();
        let response = send(&forebay, request);
        second.request().await.answer(fresh("second"));
        check(response.await.unwrap(), &method, 200, "second").await;
        third.got_nothing();
    }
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
    for request in repeatable() {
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
        for request in repeatable() {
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
    IsLate,
}

#[tokio::test]
async fn a_503_is_the_response_when_no_later_address_gives_one() {
    for what in [Second::Refuses, Second::Drops, Second::IsLate] {
        for request in repeatable() {
            let (_socket, refused) = no_upstream();
            let mut first = Origin::start().await;
            let mut second = Origin::start().await;
            let address = match what {
                Second::Refuses => refused,
                Second::Drops | Second::IsLate => second.address(),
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
                Second::IsLate => {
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
async fn a_pass_that_is_not_repeatable_goes_to_one_address() {
    for request in single() {
        let mut first = Origin::start().await;
        let mut second = Origin::start().await;
        let forebay = start_for_all(&[first.address(), second.address()]).await;
        let method = request.method().clone();
        let response = send(&forebay, request);
        first.request().await.answer(failure(503, "first"));
        check(response.await.unwrap(), &method, 503, "first").await;
        second.got_nothing();
    }
    for request in single() {
        let (_socket, refused) = no_upstream();
        let mut second = Origin::start().await;
        let forebay = start_for_all(&[refused, second.address()]).await;
        let response = send(&forebay, request).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        second.got_nothing();
    }
}
