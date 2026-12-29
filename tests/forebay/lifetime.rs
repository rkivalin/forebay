//! A route with a lifetime for the responses that give none.

use hyper::{
    Response, StatusCode,
    body::Incoming,
    header::{CACHE_CONTROL, ETAG, EXPIRES, IF_NONE_MATCH},
};

use crate::{
    Body, Forebay, cache_status,
    client::{Client, status_and_text},
    exchange, get, object_files,
    origin::Origin,
    start, whole,
};

/// Starts forebay with one route, which takes every request to `origin` and has
/// this `lifetime`.
async fn start_with(origin: &Origin, lifetime: &str) -> Forebay {
    start_with_keys(origin, &format!(r#", lifetime = "{lifetime}""#)).await
}

/// Starts forebay with one route, which takes every request to `origin` and has
/// `keys` after its upstream.
pub async fn start_with_keys(origin: &Origin, keys: &str) -> Forebay {
    let upstream = origin.address();
    start(&format!(r#"route = [{{ upstream = "{upstream}"{keys} }}]"#)).await
}

/// A response with this status and a validator that does not say how long it is
/// fresh.
pub fn silent(status: StatusCode, text: &'static str) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(ETAG, "\"a\"")
        .body(whole(text))
        .unwrap()
}

/// Checks a response that has the object with the text `one`.
async fn check_object(response: Response<Incoming>, member: &str) {
    assert_eq!(cache_status(&response), member);
    assert!(!response.headers().contains_key(CACHE_CONTROL));
    assert!(!response.headers().contains_key(EXPIRES));
    let expected = (StatusCode::OK, "one".to_owned());
    assert_eq!(status_and_text(response).await, expected);
}

#[tokio::test]
async fn an_object_is_fresh_for_the_lifetime_of_the_route_after_each_answer() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&origin, "15m").await;
    let mut client = Client::connect(forebay.address()).await;
    let answer = silent(StatusCode::OK, "one");
    let response = exchange(&mut client, &mut origin, get("/"), answer).await;
    check_object(response, "forebay; fwd=uri-miss; fwd-status=200; stored").await;
    let response = forebay.get_after_fetch("/").await;
    check_object(response, "forebay; hit; ttl=900").await;

    for _ in 0..2 {
        forebay.clock.advance(899);
        let response = forebay.get_after_fetch("/").await;
        check_object(response, "forebay; hit; ttl=1").await;
        origin.got_nothing();

        forebay.clock.advance(1);
        let (response, ()) = tokio::join!(client.send(get("/")), async {
            let exchange = origin.request().await;
            assert_eq!(exchange.request.headers[IF_NONE_MATCH], "\"a\"");
            exchange.answer(silent(StatusCode::NOT_MODIFIED, ""));
        });
        check_object(response, "forebay; fwd=stale; fwd-status=304; stored").await;
        let response = forebay.get_after_fetch("/").await;
        check_object(response, "forebay; hit; ttl=900").await;
    }
}

#[tokio::test]
async fn with_a_lifetime_of_zero_every_request_asks_the_origin() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&origin, "0s").await;
    let mut client = Client::connect(forebay.address()).await;
    let answer = silent(StatusCode::OK, "one");
    let response = exchange(&mut client, &mut origin, get("/"), answer).await;
    check_object(response, "forebay; fwd=uri-miss; fwd-status=200; stored").await;
    for _ in 0..3 {
        forebay.no_fetch_runs().await;
        let (response, ()) = tokio::join!(client.send(get("/")), async {
            let exchange = origin.request().await;
            assert_eq!(exchange.request.headers[IF_NONE_MATCH], "\"a\"");
            exchange.answer(silent(StatusCode::NOT_MODIFIED, ""));
        });
        check_object(response, "forebay; fwd=stale; fwd-status=304; stored").await;
    }
}

#[tokio::test]
async fn a_404_and_a_route_without_a_lifetime_store_nothing() {
    for (keys, status) in [
        ("", StatusCode::OK),
        (r#", lifetime = "1d""#, StatusCode::NOT_FOUND),
    ] {
        let mut origin = Origin::start().await;
        let forebay = start_with_keys(&origin, keys).await;
        let mut client = Client::connect(forebay.address()).await;
        for _ in 0..2 {
            forebay.no_fetch_runs().await;
            let answer = silent(status, "one");
            let response = exchange(&mut client, &mut origin, get("/"), answer).await;
            let code = status.as_u16();
            let member = format!("forebay; fwd=uri-miss; fwd-status={code}; detail=no-lifetime");
            assert_eq!(cache_status(&response), member);
            let expected = (status, "one".to_owned());
            assert_eq!(status_and_text(response).await, expected);
            forebay.forget_unstored();
        }
        assert!(object_files(forebay.dir.path()).is_empty(), "{status}");
    }
}

#[tokio::test]
async fn a_file_and_the_rest_of_a_host_have_a_lifetime_each() {
    let mut origin = Origin::start().await;
    let upstream = origin.address();
    let forebay = start(&format!(
        r#"route = [
            {{ suffix = [".zip", ".zip.sig"], upstream = "{upstream}", lifetime = "365d" }},
            {{ upstream = "{upstream}", lifetime = "0s" }},
        ]"#
    ))
    .await;
    let mut client = Client::connect(forebay.address()).await;
    for uri in ["/a.zip", "/a.zip.sig", "/a.db"] {
        let answer = silent(StatusCode::OK, "one");
        let response = exchange(&mut client, &mut origin, get(uri), answer).await;
        check_object(response, "forebay; fwd=uri-miss; fwd-status=200; stored").await;
    }
    forebay.no_fetch_runs().await;
    let answer = silent(StatusCode::NOT_MODIFIED, "");
    let response = exchange(&mut client, &mut origin, get("/a.db"), answer).await;
    check_object(response, "forebay; fwd=stale; fwd-status=304; stored").await;

    forebay.clock.advance(364 * 24 * 60 * 60);
    for uri in ["/a.zip", "/a.zip.sig"] {
        let response = forebay.get_after_fetch(uri).await;
        check_object(response, "forebay; hit; ttl=86400").await;
    }
    origin.got_nothing();
}
