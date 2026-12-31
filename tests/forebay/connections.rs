//! Which requests share a connection to an upstream, and which have their own.

use std::{fs, net::SocketAddr};

use hyper::{
    Method, Request, Response, StatusCode,
    header::{CONNECTION, CONTENT_LENGTH, TRANSFER_ENCODING},
};

use crate::{
    Body, Forebay,
    addresses::single,
    cache_status,
    client::{Client, status_and_text},
    fetch::{keep_connections, start_with_stale},
    get, head, object_files,
    origin::{Origin, RawOrigin},
    passed, send_all, start_for, whole,
};

/// A HEAD for each reason that it is passed at once.
fn heads() -> [Request<Body>; 4] {
    let mut authorized = passed("/");
    *authorized.method_mut() = Method::HEAD;
    let mut with_body = head("/");
    *with_body.body_mut() = whole("some text");
    with_body
        .headers_mut()
        .insert(CONTENT_LENGTH, "9".parse().unwrap());
    let mut named = head("/");
    named
        .headers_mut()
        .insert(CONNECTION, "x-named".parse().unwrap());
    named.headers_mut().insert("x-named", "1".parse().unwrap());
    [head("/"), authorized, with_body, named]
}

/// Requests that may not reach the upstream twice.
fn not_repeatable() -> impl Iterator<Item = Request<Body>> {
    let mut delete = get("/");
    *delete.method_mut() = Method::DELETE;
    let mut chunked = get("/");
    *chunked.body_mut() = whole("some text");
    chunked
        .headers_mut()
        .insert(TRANSFER_ENCODING, "chunked".parse().unwrap());
    single().into_iter().chain([delete, chunked])
}

/// Checks that a request that came from `peer` took none of the connections
/// `kept`, and that the next request takes one of them, or a new one when
/// there is none.
async fn check_apart(
    forebay: &Forebay,
    origin: &mut Origin,
    peer: SocketAddr,
    kept: &[SocketAddr],
) {
    assert!(
        !kept.contains(&peer),
        "the request came on a connection that was kept"
    );
    let next = keep_connections(forebay, origin, 1).await[0];
    assert_ne!(next, peer, "the next request came on the same connection");
    assert_eq!(
        kept.contains(&next),
        !kept.is_empty(),
        "the next request takes one that was kept"
    );
}

#[tokio::test]
async fn a_head_shares_its_connection_with_no_other_request() {
    for count in [0, 2] {
        for request in heads() {
            let mut origin = Origin::start().await;
            let forebay = start_for(origin.address()).await;
            let kept = keep_connections(&forebay, &mut origin, count).await;
            let what = format!("{:?}", request.headers());
            let mut client = Client::connect(forebay.address()).await;
            let (response, peer) = tokio::join!(client.send(request), async {
                let exchange = origin.request().await;
                assert_eq!(exchange.request.method, Method::HEAD);
                let peer = exchange.peer;
                exchange.answer(Response::new(whole("")));
                peer
            });
            assert_eq!(response.status(), StatusCode::OK, "{what}");
            forebay.has_seen_all().await;
            check_apart(&forebay, &mut origin, peer, &kept).await;
        }
    }
}

#[tokio::test]
async fn a_request_that_is_not_repeatable_shares_its_connection_with_no_other() {
    for count in [0, 2] {
        for request in not_repeatable() {
            let mut origin = Origin::start().await;
            let forebay = start_for(origin.address()).await;
            let kept = keep_connections(&forebay, &mut origin, count).await;
            let method = request.method().clone();
            let mut client = Client::connect(forebay.address()).await;
            let (response, peer) = tokio::join!(client.send(request), async {
                let mut exchange = origin.request().await;
                assert_eq!(exchange.request.method, method);
                exchange.rest().await;
                let peer = exchange.peer;
                exchange.answer(Response::new(whole("")));
                peer
            });
            assert_eq!(response.status(), StatusCode::OK, "{method}");
            status_and_text(response).await;
            forebay.has_seen_all().await;
            check_apart(&forebay, &mut origin, peer, &kept).await;
        }
    }
}

#[tokio::test]
async fn a_request_that_is_not_repeatable_meets_no_kept_connection_that_closes() {
    for request in not_repeatable() {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        let kept = keep_connections(&forebay, &mut origin, 1).await;
        let what = format!("{} {:?}", request.method(), request.headers());
        let mut client = Client::connect(forebay.address()).await;
        let (response, ()) = tokio::join!(client.send(request), async {
            let exchange = origin.request().await;
            if !kept.contains(&exchange.peer) {
                exchange.answer(Response::new(whole("done")));
            }
        });
        assert_eq!(
            status_and_text(response).await,
            (StatusCode::OK, "done".to_owned()),
            "{what}"
        );
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_head_that_waited_shares_its_connection_with_no_other_request() {
    let mut origin = Origin::start().await;
    let forebay = start_with_stale(&mut origin).await;
    origin.break_connections();
    forebay.has_seen_all().await;
    let kept = keep_connections(&forebay, &mut origin, 2).await;
    let mut waiting = send_all(&forebay, [get("/"), head("/")]).await;
    let fetch = origin.request().await;
    assert_eq!(fetch.request.method, Method::GET);
    assert!(kept.contains(&fetch.peer), "a fetch takes one that is kept");
    fetch.answer(Response::new(whole("not stored")));
    let own = origin.request().await;
    assert_eq!(own.request.method, Method::HEAD);
    let peer = own.peer;
    own.answer(Response::new(whole("")));
    for response in waiting.drain(..) {
        assert_eq!(response.await.unwrap().status(), StatusCode::OK);
    }
    forebay.has_seen_all().await;
    check_apart(&forebay, &mut origin, peer, &kept).await;
}

#[tokio::test]
async fn the_connection_of_a_head_closes_after_the_response() {
    const ANSWER: &str = "HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\n";
    let mut origin = RawOrigin::start().await;
    let forebay = start_for(origin.address()).await;
    for request in heads() {
        let mut client = Client::connect(forebay.address()).await;
        let (response, exchange) = tokio::join!(client.send(request), async {
            let exchange = origin.request().await;
            exchange.send(ANSWER).await;
            exchange
        });
        assert_eq!(response.headers()[CONTENT_LENGTH], "5");
        exchange.closed().await;
    }

    let mut client = Client::connect(forebay.address()).await;
    let (response, second) = tokio::join!(client.send(head("/")), async {
        origin.request().await.close().await;
        let second = origin.request().await;
        assert_eq!(second.line, "HEAD / HTTP/1.1");
        second.send(ANSWER).await;
        second
    });
    assert_eq!(response.headers()[CONTENT_LENGTH], "5");
    second.closed().await;
}

/// Checks that the requests after a HEAD get their own responses, and that
/// only those are stored, when the origin sends `body` to the HEAD: with the
/// head of its response, or when it has got the next request.
async fn check_body_to_a_head(body: &str, is_late: bool) {
    for (requests, fetched) in [([get, passed], "/a"), ([passed, get], "/b")] {
        let mut origin = RawOrigin::start().await;
        let forebay = start_for(origin.address()).await;
        let mut client = Client::connect(forebay.address()).await;
        let length = body.len();
        let (response, first) = tokio::join!(client.send(head("/")), async {
            let first = origin.request().await;
            let with_it = if is_late { "" } else { body };
            let answer = format!(
                "HTTP/1.1 200 OK\r\ncache-control: max-age=60\r\n\
                content-length: {length}\r\n\r\n{with_it}"
            );
            first.send(&answer).await;
            first
        });
        assert_eq!(response.headers()[CONTENT_LENGTH], length.to_string());
        assert_eq!(
            status_and_text(response).await,
            (StatusCode::OK, String::new())
        );
        forebay.has_seen_all().await;

        for (request, uri) in requests.into_iter().zip(["/a", "/b"]) {
            let (response, ()) = tokio::join!(client.send(request(uri)), async {
                let exchange = origin.request().await;
                assert_eq!(exchange.line, format!("GET {uri} HTTP/1.1"));
                if is_late && uri == "/a" {
                    first.send(body).await;
                }
                let answer = format!(
                    "HTTP/1.1 200 OK\r\ncache-control: max-age=60\r\n\
                    content-length: 2\r\n\r\n{uri}"
                );
                exchange.send(&answer).await;
            });
            assert_eq!(
                status_and_text(response).await,
                (StatusCode::OK, uri.to_owned()),
                "the response to {uri} after {body:?}"
            );
            forebay.no_fetch_runs().await;
            forebay.has_seen_all().await;
        }

        let response = forebay.get_after_fetch(fetched).await;
        assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
        assert_eq!(status_and_text(response).await.1, fetched);
        let objects = object_files(forebay.dir.path());
        assert_eq!(objects.len(), 1);
        assert!(fs::read(&objects[0]).unwrap().ends_with(fetched.as_bytes()));
    }
}

#[tokio::test]
async fn a_body_that_comes_with_the_head_for_a_head_reaches_no_other_request() {
    check_body_to_a_head("hello", false).await;
}

#[tokio::test]
async fn a_late_body_to_a_head_breaks_no_other_request() {
    check_body_to_a_head("hello", true).await;
}

#[tokio::test]
async fn a_late_body_to_a_head_is_no_response_to_another_request() {
    let body = "HTTP/1.1 200 OK\r\ncache-control: max-age=60\r\ncontent-length: 4\r\n\r\nlate";
    check_body_to_a_head(body, true).await;
}
