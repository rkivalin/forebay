use hyper::{HeaderMap, Method, Request, Response, StatusCode, body::Incoming, header::HeaderName};

use crate::{
    Body, Forebay, cache_status,
    client::{Client, part, status_and_text},
    fresh, get, headers, log,
    origin::Origin,
    send_all, start_for, store, whole,
};

const DATE: &str = "Tue, 01 Dec 2026 09:59:59 GMT";
const MODIFIED: &str = "Mon, 30 Nov 2026 10:00:00 GMT";
const EARLIER: &str = "Mon, 30 Nov 2026 09:59:59 GMT";

/// The headers of a 200 with everything that a 304 has, and more.
fn object_headers() -> HeaderMap {
    headers(&[
        ("date", DATE),
        (
            "cache-control",
            "max-age=61, stale-while-revalidate=30, stale-if-error=60",
        ),
        ("cache-control", "public"),
        ("cache-status", "Other; hit"),
        ("content-location", "/a.txt"),
        ("content-type", "text/plain"),
        ("etag", "\"a\""),
        ("expires", "Tue, 01 Dec 2026 11:00:00 GMT"),
        ("last-modified", MODIFIED),
        ("vary", "accept-encoding"),
        ("x-a", "1"),
    ])
}

fn object() -> Response<Body> {
    let mut response = Response::new(whole("some text"));
    *response.headers_mut() = object_headers();
    response
}

fn with(mut request: Request<Body>, method: Method, condition: (&str, &str)) -> Request<Body> {
    *request.method_mut() = method;
    let name = HeaderName::try_from(condition.0).unwrap();
    let value = condition.1.parse().unwrap();
    request.headers_mut().insert(name, value);
    request
}

async fn send(forebay: &Forebay, method: Method, condition: (&str, &str)) -> Response<Incoming> {
    let mut client = Client::connect(forebay.address()).await;
    client.send(with(get("/"), method, condition)).await
}

const MATCHING: (&str, &str) = ("if-none-match", "\"b\", W/\"a\"");

/// Checks that `response` is the 304 for the object with this age and member
/// of `Cache-Status`.
async fn check_not_modified(response: Response<Incoming>, age: &'static str, member: &str) {
    let mut expected = object_headers();
    expected.remove("content-type");
    expected.remove("x-a");
    expected.insert("age", age.parse().unwrap());
    expected.append("cache-status", member.parse().unwrap());
    assert_eq!(*response.headers(), expected);
    let expected = (StatusCode::NOT_MODIFIED, String::new());
    assert_eq!(status_and_text(response).await, expected);
}

#[tokio::test]
async fn a_hit_is_a_304_when_the_conditions_match_and_whole_when_not() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    store(&forebay, &mut origin, object()).await;
    for (condition, is_not_modified) in [
        (("if-none-match", "\"a\""), true),
        (MATCHING, true),
        (("if-none-match", "*"), true),
        (("if-none-match", "\"b\""), false),
        (("if-modified-since", MODIFIED), true),
        (("if-modified-since", EARLIER), false),
        (("if-modified-since", "yesterday"), false),
        (("if-match", "\"b\""), false),
        (("if-unmodified-since", EARLIER), false),
        (("if-range", "\"a\""), false),
        (("range", "bytes=0-1"), false),
    ] {
        for method in [Method::GET, Method::HEAD] {
            let response = send(&forebay, method.clone(), condition).await;
            let member = "forebay; hit; ttl=60";
            if is_not_modified {
                check_not_modified(response, "1", member).await;
                continue;
            }
            assert_eq!(cache_status(&response), member);
            assert_eq!(response.headers()["content-length"], "9");
            let is_get = method == Method::GET;
            let text = if is_get { "some text" } else { "" };
            let expected = (StatusCode::OK, text.to_owned());
            assert_eq!(status_and_text(response).await, expected, "{condition:?}");
        }
    }

    // The first is looked at alone.
    let mut request = with(get("/"), Method::GET, ("if-none-match", "\"b\""));
    request = with(request, Method::GET, ("if-modified-since", MODIFIED));
    let mut client = Client::connect(forebay.address()).await;
    assert_eq!(client.send(request).await.status(), StatusCode::OK);
    origin.got_nothing();
}

#[tokio::test]
async fn the_connection_goes_on_after_a_304() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    store(&forebay, &mut origin, object()).await;
    let mut client = Client::connect(forebay.address()).await;
    for _ in 0..2 {
        let request = with(get("/"), Method::GET, MATCHING);
        let response = client.send(request).await;
        check_not_modified(response, "1", "forebay; hit; ttl=60").await;
        let response = client.send(get("/")).await;
        assert_eq!(status_and_text(response).await.1, "some text");
    }
}

#[tokio::test]
async fn a_stale_object_is_a_304_too() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    store(&forebay, &mut origin, object()).await;
    forebay.clock.advance(70);
    let methods = [Method::GET, Method::HEAD];
    for method in methods.clone() {
        let response = send(&forebay, method, MATCHING).await;
        let member = "forebay; hit; ttl=-10; detail=stale-while-revalidate";
        check_not_modified(response, "71", member).await;
    }
    let exchange = origin.request().await;
    forebay.clock.advance(20);
    let requests = methods
        .clone()
        .map(|method| with(get("/"), method, MATCHING));
    let waiting = send_all(&forebay, requests).await;
    let mut failure = Response::new(whole(""));
    *failure.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
    exchange.answer(failure);
    for response in waiting {
        let member =
            "forebay; fwd=stale; fwd-status=503; collapsed; ttl=-30; detail=stale-if-error";
        check_not_modified(response.await.unwrap(), "91", member).await;
    }
    for method in methods {
        let response = send(&forebay, method, MATCHING).await;
        let member = "forebay; hit; ttl=-30; detail=stale-if-error";
        check_not_modified(response, "91", member).await;
    }
    origin.got_nothing();
}

#[tokio::test]
async fn an_object_that_is_still_written_is_a_304() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut whole = send_all(&forebay, [get("/")]).await;
    let requests = [Method::GET, Method::GET].map(|method| with(get("/"), method, MATCHING));
    let waiting = send_all(&forebay, requests).await;
    let head = object().map(|_| ());
    let mut body = origin.request().await.answer_in_parts(head);
    let member = "forebay; fwd=uri-miss; fwd-status=200; stored; collapsed";
    for response in waiting {
        check_not_modified(response.await.unwrap(), "1", member).await;
    }
    let response = send(&forebay, Method::GET, MATCHING).await;
    check_not_modified(response, "1", member).await;

    let mut whole = whole.remove(0).await.unwrap();
    assert_eq!(whole.status(), StatusCode::OK);
    body.send_data("some text".into()).await.unwrap();
    assert_eq!(part(&mut whole).await, "some text");
    drop(body);
    assert_eq!(status_and_text(whole).await.1, "");
}

#[tokio::test]
async fn an_object_that_a_fetch_brought_or_refreshed_is_a_304() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let methods = [Method::GET, Method::HEAD];
    let requests = || {
        methods
            .clone()
            .map(|method| with(get("/"), method, MATCHING))
    };
    store(&forebay, &mut origin, fresh("old")).await;
    forebay.clock.advance(60);
    let logged = log::lines().len();
    let waiting = send_all(&forebay, requests()).await;
    let exchange = origin.request().await;
    assert!(!exchange.request.headers.contains_key("if-none-match"));
    exchange.answer(object());
    for (response, joined) in waiting.into_iter().zip(["", "; collapsed"]) {
        let member = format!("forebay; fwd=stale; fwd-status=200; stored{joined}");
        check_not_modified(response.await.unwrap(), "61", &member).await;
    }

    forebay.no_fetch_runs().await;
    forebay.clock.advance(200);
    let waiting = send_all(&forebay, requests()).await;
    let mut answer = Response::new(whole(""));
    *answer.status_mut() = StatusCode::NOT_MODIFIED;
    let date = headers(&[("date", DATE), ("age", "0")]);
    answer.headers_mut().extend(date);
    origin.request().await.answer(answer);
    for (response, joined) in waiting.into_iter().zip(["", "; collapsed"]) {
        let member = format!("forebay; fwd=stale; fwd-status=304; stored{joined}");
        check_not_modified(response.await.unwrap(), "261", &member).await;
    }
    forebay.shutdown().await;
    let lines = log::lines().split_off(logged);
    for (cache, method) in [
        ("miss", "GET"),
        ("miss", "HEAD"),
        ("revalidated", "GET"),
        ("revalidated", "HEAD"),
    ] {
        let expected = format!(
            r#"method="{method}" host="www.example.com" path="/" status=304 cache="{cache}" bytes=0 "#
        );
        let found = lines.iter().any(|line| line.contains(&expected));
        assert!(found, "{expected} is not in {lines:#?}");
    }
}

#[tokio::test]
async fn an_object_that_is_not_a_200_answers_no_condition() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut missing = object();
    *missing.status_mut() = StatusCode::NOT_FOUND;
    store(&forebay, &mut origin, missing).await;
    for condition in [
        ("if-none-match", "\"a\""),
        ("if-none-match", "*"),
        ("if-modified-since", MODIFIED),
    ] {
        let response = send(&forebay, Method::GET, condition).await;
        assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
        let expected = (StatusCode::NOT_FOUND, "some text".to_owned());
        assert_eq!(status_and_text(response).await, expected);
    }
}
