//! A route with times to serve stale for the responses that give none.

use hyper::{
    Response, StatusCode,
    body::Incoming,
    header::{ETAG, IF_NONE_MATCH},
};

use crate::{
    Forebay, cache_status,
    client::{Client, status_and_text},
    exchange, get,
    lifetime::{silent, start_with_keys},
    object_files,
    origin::Origin,
    send_all,
    stale::{become_late, check_old, fail, response},
    start,
    timeouts::move_time,
};

/// Starts forebay with one route, which has `keys` after its upstream, and
/// with an object for `/` that is stored now, has a validator and the text
/// `old`, and has nothing else from the origin.
async fn start_with(origin: &mut Origin, keys: &str) -> Forebay {
    let forebay = start_with_keys(origin, keys).await;
    let mut client = Client::connect(forebay.address()).await;
    let answer = silent(StatusCode::OK, "old");
    let response = exchange(&mut client, origin, get("/"), answer).await;
    let member = "forebay; fwd=uri-miss; fwd-status=200; stored";
    assert_eq!(cache_status(&response), member);
    check_headers(&response);
    status_and_text(response).await;
    forebay.no_fetch_runs().await;
    forebay
}

/// Checks that a response with a validator has the headers of the origin and
/// of forebay, and none that says what the route has.
#[track_caller]
fn check_headers(response: &Response<Incoming>) {
    let headers = response.headers().keys();
    let mut names: Vec<_> = headers.map(|name| name.as_str()).collect();
    names.sort_unstable();
    let expected = [
        "accept-ranges",
        "age",
        "cache-status",
        "content-length",
        "date",
        "etag",
    ];
    assert_eq!(names, expected);
}

/// Checks that a GET for `/` gets the old object with this member of
/// `Cache-Status`, as the origin gave it.
async fn check_old_as_it_came(forebay: &Forebay, member: &str) {
    let mut client = Client::connect(forebay.address()).await;
    let response = client.send(get("/")).await;
    assert_eq!(cache_status(&response), member);
    check_headers(&response);
    assert_eq!(response.headers()[ETAG], "\"a\"");
    assert_eq!(status_and_text(response).await.1, "old");
}

/// Checks that a GET for `/` waits for its fetch, also when that is late, and
/// gets the 503 with which it fails.
async fn check_waits(forebay: &Forebay, origin: &mut Origin) {
    let mut waiting = send_all(forebay, [get("/")]).await;
    let exchange = origin.request().await;
    assert_eq!(exchange.request.headers[IF_NONE_MATCH], "\"a\"");
    move_time(15).await;
    forebay.has_seen_all().await;
    fail(forebay, origin, exchange, true).await;
    let (status, text) = status_and_text(waiting.remove(0).await.unwrap()).await;
    assert_eq!(
        (status, &text[..]),
        (StatusCode::SERVICE_UNAVAILABLE, "down")
    );
}

#[tokio::test]
async fn an_object_is_served_on_a_failure_and_when_a_fetch_is_late_by_the_time_of_the_route() {
    let mut origin = Origin::start().await;
    let keys = r#", lifetime = "0s", stale_if_error = "30s""#;
    let forebay = start_with(&mut origin, keys).await;
    let if_error = |ttl| format!("forebay; hit; ttl={ttl}; detail=stale-if-error");

    forebay.clock.advance(9);
    let mut waiting = send_all(&forebay, [get("/")]).await;
    let exchange = origin.request().await;
    fail(&forebay, &mut origin, exchange, true).await;
    let response = waiting.remove(0).await.unwrap();
    let member = "forebay; fwd=stale; fwd-status=503; ttl=-9; detail=stale-if-error";
    assert_eq!(cache_status(&response), member);
    assert_eq!(status_and_text(response).await.1, "old");
    check_old_as_it_came(&forebay, &if_error(-9)).await;

    forebay.clock.advance(11);
    let exchange = become_late(&forebay, &mut origin).await;
    let late = "forebay; fwd=stale; collapsed; ttl=-20; detail=stale-if-error";
    check_old_as_it_came(&forebay, late).await;
    fail(&forebay, &mut origin, exchange, true).await;

    forebay.clock.advance(9);
    check_old_as_it_came(&forebay, &if_error(-29)).await;
    origin.got_nothing();
    forebay.clock.advance(1);
    check_waits(&forebay, &mut origin).await;
}

#[tokio::test]
async fn an_object_is_served_at_once_while_a_fetch_runs_by_the_time_of_the_route() {
    let mut origin = Origin::start().await;
    let keys = r#", lifetime = "0s", stale_while_revalidate = "30s""#;
    let forebay = start_with(&mut origin, keys).await;
    let stale = |ttl| format!("forebay; hit; ttl={ttl}; detail=stale-while-revalidate");
    check_old_as_it_came(&forebay, &stale(0)).await;
    let exchange = origin.request().await;
    assert_eq!(exchange.request.headers[IF_NONE_MATCH], "\"a\"");
    forebay.clock.advance(29);
    check_old_as_it_came(&forebay, &stale(-29)).await;
    origin.got_nothing();

    fail(&forebay, &mut origin, exchange, true).await;
    forebay.clock.advance(1);
    check_waits(&forebay, &mut origin).await;
}

#[tokio::test]
async fn an_object_that_a_304_refreshed_has_the_times_of_the_route_again() {
    let mut origin = Origin::start().await;
    let keys = r#", lifetime = "0s", stale_while_revalidate = "10s", stale_if_error = "30s""#;
    let forebay = start_with(&mut origin, keys).await;
    for _ in 0..2 {
        forebay.clock.advance(100);
        let mut client = Client::connect(forebay.address()).await;
        let answer = silent(StatusCode::NOT_MODIFIED, "");
        let response = exchange(&mut client, &mut origin, get("/"), answer).await;
        let member = "forebay; fwd=stale; fwd-status=304; stored";
        assert_eq!(cache_status(&response), member);
        status_and_text(response).await;
        forebay.no_fetch_runs().await;

        forebay.clock.advance(9);
        let stale = "forebay; hit; ttl=-9; detail=stale-while-revalidate";
        check_old_as_it_came(&forebay, stale).await;
        let exchange = origin.request().await;
        fail(&forebay, &mut origin, exchange, true).await;
        forebay.clock.advance(9);
        let if_error = "forebay; hit; ttl=-18; detail=stale-if-error";
        check_old_as_it_came(&forebay, if_error).await;

        forebay.clock.advance(12);
        check_waits(&forebay, &mut origin).await;
    }
}

#[tokio::test]
async fn a_response_with_times_of_its_own_or_that_forbids_it_gets_none_from_the_route() {
    for cache_control in [
        "max-age=60, stale-while-revalidate=0, stale-if-error=0",
        "max-age=60, stale-while-revalidate=5, stale-if-error=5",
        "max-age=60, must-revalidate",
        "max-age=60, proxy-revalidate",
        "s-maxage=60",
        "no-cache",
    ] {
        let mut origin = Origin::start().await;
        let keys = r#", stale_while_revalidate = "1h", stale_if_error = "1h""#;
        let forebay = start_with_keys(&origin, keys).await;
        let mut client = Client::connect(forebay.address()).await;
        let answer = response(200, cache_control, "old");
        let response = exchange(&mut client, &mut origin, get("/"), answer).await;
        assert_eq!(response.headers()["cache-control"], cache_control);
        status_and_text(response).await;
        forebay.no_fetch_runs().await;
        assert_eq!(object_files(forebay.dir.path()).len(), 1, "{cache_control}");
        if cache_control.contains("=5") {
            forebay.clock.advance(64);
            let stale = "forebay; hit; ttl=-4; detail=stale-while-revalidate";
            check_old(&forebay, stale).await;
            let exchange = origin.request().await;
            fail(&forebay, &mut origin, exchange, true).await;
            forebay.clock.advance(1);
        } else {
            forebay.clock.advance(60);
        }
        check_waits(&forebay, &mut origin).await;
    }
}

#[tokio::test]
async fn each_route_of_a_host_has_its_own_times_to_serve_stale() {
    let mut origin = Origin::start().await;
    let upstream = origin.address();
    let route = |keys| format!(r#"upstream = "{upstream}", lifetime = "0s"{keys}"#);
    let short = route(r#", stale_while_revalidate = "10s", stale_if_error = "30s""#);
    let long = route(r#", stale_while_revalidate = "30s", stale_if_error = "60s""#);
    let forebay = start(&format!(
        r#"route = [
            {{ suffix = ".none", {} }},
            {{ suffix = ".short", {short} }},
            {{ {long} }},
        ]"#,
        route("")
    ))
    .await;
    let mut client = Client::connect(forebay.address()).await;
    for uri in ["/a.none", "/a.short", "/a.long"] {
        let answer = silent(StatusCode::OK, "old");
        let response = exchange(&mut client, &mut origin, get(uri), answer).await;
        status_and_text(response).await;
    }
    forebay.no_fetch_runs().await;

    let at_once = "detail=stale-while-revalidate";
    let on_failure = "detail=stale-if-error";
    let not_stale = "fwd-status=503";
    for (moved, age, expected) in [
        (5, 5, [not_stale, at_once, at_once]),
        (15, 20, [not_stale, on_failure, at_once]),
        (30, 50, [not_stale, not_stale, on_failure]),
    ] {
        forebay.clock.advance(moved);
        for (uri, end) in ["/a.none", "/a.short", "/a.long"].into_iter().zip(expected) {
            let mut waiting = send_all(&forebay, [get(uri)]).await;
            let exchange = origin.request().await;
            fail(&forebay, &mut origin, exchange, true).await;
            let response = waiting.remove(0).await.unwrap();
            let member = cache_status(&response).to_owned();
            let context = format!("{uri} after {age} s: {member}");
            assert!(member.ends_with(end), "{context}, not {end}");
            let expected = if end == not_stale { "down" } else { "old" };
            assert_eq!(status_and_text(response).await.1, expected, "{context}");
        }
    }
}
