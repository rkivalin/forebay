use hyper::{HeaderMap, Method, Request, Response, StatusCode, body::Incoming, header::HeaderName};

use crate::{
    Body, Forebay, cache_status,
    client::{Client, part, status_and_text},
    fresh, get, headers, log, object_files,
    origin::{Exchange, Origin, RawOrigin},
    passed, send_all, start_for, store, whole,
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

/// The headers of a 200 that says nothing of how long it is fresh, with those
/// that a 304 in its place has, and more.
fn not_stored_headers() -> HeaderMap {
    headers(&[
        ("accept-ranges", "none"),
        ("age", "5"),
        ("cache-control", "public"),
        ("cache-status", "Other; fwd=miss"),
        ("content-location", "/a.txt"),
        ("content-type", "text/plain"),
        ("date", DATE),
        ("etag", "\"a\""),
        ("last-modified", MODIFIED),
        ("vary", "accept-encoding"),
        ("x-a", "1"),
    ])
}

/// The headers of the 304 in place of a 200 with `whole`, which is not stored,
/// with this member of `Cache-Status`.
fn not_modified_headers(whole: &HeaderMap, member: &str) -> HeaderMap {
    let mut expected = whole.clone();
    for name in ["accept-ranges", "content-encoding", "content-type", "x-a"] {
        expected.remove(name);
    }
    expected.append("cache-status", member.parse().unwrap());
    expected
}

fn response(status: StatusCode, headers: HeaderMap) -> Response<Body> {
    let mut response = Response::new(whole("some text"));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

/// A GET for `/` with these headers.
fn with_all(lines: &[(&'static str, &'static str)]) -> Request<Body> {
    let mut request = get("/");
    request.headers_mut().extend(headers(lines));
    request
}

/// The next request that the origin gets, which is that of a fetch without
/// conditions.
async fn unconditional(origin: &mut Origin) -> Exchange {
    let exchange = origin.request().await;
    assert_eq!(exchange.request.method, Method::GET);
    for name in ["if-none-match", "if-modified-since", "range"] {
        let headers = &exchange.request.headers;
        assert!(!headers.contains_key(name), "{headers:?}");
    }
    exchange
}

/// The response to `request` when it starts a fetch that the origin gives
/// `answer` to.
async fn fetched(
    client: &mut Client,
    origin: &mut Origin,
    request: Request<Body>,
    answer: Response<Body>,
) -> Response<Incoming> {
    let answered = async { unconditional(origin).await.answer(answer) };
    tokio::join!(client.send(request), answered).0
}

/// Checks that `response` is a 304 with these headers and no others.
async fn check_304(response: Response<Incoming>, expected: &HeaderMap, about: &str) {
    assert_eq!(response.headers(), expected, "{about}");
    let expected = (StatusCode::NOT_MODIFIED, String::new());
    assert_eq!(status_and_text(response).await, expected, "{about}");
}

const NO_LIFETIME: &str = "forebay; fwd=uri-miss; fwd-status=200; detail=no-lifetime";
const LATER: &str = "Mon, 30 Nov 2026 10:00:01 GMT";

#[tokio::test]
async fn a_response_that_is_not_stored_is_a_304_when_the_conditions_match_and_whole_when_not() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let logged = log::lines().len();
    let (strong, weak) = ("\"a\"", "W/\"a\"");
    let none_match = |tags| ("if-none-match", tags);
    let since = |date| ("if-modified-since", date);
    for (etag, conditions, is_not_modified) in [
        (strong, &[none_match(strong)][..], true),
        (strong, &[none_match(weak)], true),
        (weak, &[none_match(strong)], true),
        (weak, &[none_match(weak)], true),
        (strong, &[none_match("\"b\", W/\"a\", \"c\"")], true),
        (strong, &[none_match("*")], true),
        (strong, &[none_match("\"b\"")], false),
        (strong, &[none_match("\"b\", W/\"c\"")], false),
        (strong, &[since(MODIFIED)], true),
        (strong, &[since(LATER)], true),
        (strong, &[since(EARLIER)], false),
        (strong, &[none_match("\"b\""), since(LATER)], false),
        (strong, &[none_match(strong), since(EARLIER)], true),
        (strong, &[("if-match", "\"b\"")], false),
        (strong, &[("if-unmodified-since", EARLIER)], false),
        (strong, &[], false),
    ] {
        forebay.forget_unstored();
        let mut lines = not_stored_headers();
        lines.insert("etag", etag.parse().unwrap());
        let answer = response(StatusCode::OK, lines.clone());
        let request = with_all(conditions);
        let response = fetched(&mut client, &mut origin, request, answer).await;
        let about = format!("{etag} {conditions:?}");
        if is_not_modified {
            check_304(response, &not_modified_headers(&lines, NO_LIFETIME), &about).await;
            continue;
        }
        lines.append("cache-status", NO_LIFETIME.parse().unwrap());
        lines.insert("content-length", "9".parse().unwrap());
        assert_eq!(*response.headers(), lines, "{about}");
        let expected = (StatusCode::OK, "some text".to_owned());
        assert_eq!(status_and_text(response).await, expected, "{about}");
    }
    origin.got_nothing();
    assert!(object_files(forebay.dir.path()).is_empty());

    forebay.shutdown().await;
    let lines = log::lines().split_off(logged);
    let of_304 = r#"path="/" status=304 cache="miss" bytes=0 "#;
    let of_upstream = format!(r#" upstream="{}""#, origin.address());
    let is_304 = |line: &&String| line.contains(of_304) && line.contains(&of_upstream);
    assert_eq!(lines.iter().filter(is_304).count(), 9, "{lines:#?}");
}

#[tokio::test]
async fn a_response_that_is_not_stored_for_any_reason_is_a_304() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let expires = ("expires", "Tue, 01 Dec 2026 11:00:00 GMT");
    let cookies = [("set-cookie", "a=1; Path=/"), ("set-cookie", "b=2")];
    for (cache_control, more, detail) in [
        ("public", &[][..], "no-lifetime"),
        ("no-store", &[expires], "no-store"),
        ("private, max-age=60", &[], "private"),
        ("max-age=60", &cookies, "set-cookie"),
        ("no-store", &cookies, "no-store"),
        ("max-age=60", &[("vary", "*")], "vary"),
        (
            "max-age=60",
            &[("content-encoding", "br")],
            "content-encoding",
        ),
    ] {
        forebay.forget_unstored();
        let mut lines = not_stored_headers();
        lines.insert("cache-control", cache_control.parse().unwrap());
        for (name, value) in headers(more).iter() {
            lines.append(name, value.clone());
        }
        let answer = response(StatusCode::OK, lines.clone());
        let request = with(get("/"), Method::GET, MATCHING);
        let response = fetched(&mut client, &mut origin, request, answer).await;
        let member = format!("forebay; fwd=uri-miss; fwd-status=200; detail={detail}");
        let expected = not_modified_headers(&lines, &member);
        check_304(response, &expected, &format!("{cache_control} {more:?}")).await;
    }
    origin.got_nothing();
}

#[tokio::test]
async fn a_response_that_is_not_stored_and_not_a_200_answers_no_condition() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let of = |status, detail| (StatusCode::from_u16(status).unwrap(), detail);
    for (status, detail) in [
        of(404, "; detail=no-lifetime"),
        of(403, "; detail=status"),
        of(503, ""),
    ] {
        for condition in [
            MATCHING,
            ("if-none-match", "*"),
            ("if-modified-since", MODIFIED),
        ] {
            forebay.forget_unstored();
            let answer = response(status, not_stored_headers());
            let request = with(get("/"), Method::GET, condition);
            let response = fetched(&mut client, &mut origin, request, answer).await;
            let member = format!(
                "forebay; fwd=uri-miss; fwd-status={}{detail}",
                status.as_u16()
            );
            assert_eq!(cache_status(&response), member);
            let expected = (status, "some text".to_owned());
            assert_eq!(status_and_text(response).await, expected, "{condition:?}");
        }
    }
    origin.got_nothing();
}

#[tokio::test]
async fn a_response_that_is_not_stored_is_a_304_whatever_part_is_asked_for() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let mut lines = not_stored_headers();
    lines.insert("content-length", "9000000".parse().unwrap());
    for range in [
        "bytes=0-3",
        "bytes=8000001-",
        "bytes=-4",
        "bytes=9000000-",
        "bytes=0-1,3-4",
    ] {
        forebay.forget_unstored();
        // Without the object a part that is far in would be passed.
        store(&forebay, &mut origin, fresh("old")).await;
        forebay.clock.advance(60);
        let request = with_all(&[MATCHING, ("range", range)]);
        let (response, body) = tokio::join!(client.send(request), async {
            let mut head = Response::new(());
            *head.headers_mut() = lines.clone();
            unconditional(&mut origin).await.answer_in_parts(head)
        });
        let member = "forebay; fwd=stale; fwd-status=200; detail=no-lifetime";
        let mut expected = not_modified_headers(&lines, member);
        expected.remove("content-length");
        check_304(response, &expected, range).await;
        drop(body);
        forebay.no_fetch_runs().await;
        origin.got_nothing();
        assert!(object_files(forebay.dir.path()).is_empty());
    }
}

#[tokio::test]
async fn a_head_that_started_a_fetch_gets_the_304_of_a_response_that_is_not_stored() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    store(&forebay, &mut origin, fresh("old")).await;
    forebay.clock.advance(60);
    let mut client = Client::connect(forebay.address()).await;
    let request = with(get("/"), Method::HEAD, MATCHING);
    let answer = response(StatusCode::OK, not_stored_headers());
    let response = fetched(&mut client, &mut origin, request, answer).await;
    let member = "forebay; fwd=stale; fwd-status=200; detail=no-lifetime";
    let expected = not_modified_headers(&not_stored_headers(), member);
    check_304(response, &expected, "HEAD").await;
}

#[tokio::test]
async fn a_304_of_a_response_with_a_coding_that_is_not_stored_has_its_tag() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let mut lines = not_stored_headers();
    lines.insert("content-encoding", "gzip".parse().unwrap());
    lines.insert("etag", "W/\"a\"".parse().unwrap());
    let request = with_all(&[("accept-encoding", "gzip"), ("if-none-match", "W/\"a\"")]);
    let (response, ()) = tokio::join!(client.send(request), async {
        let exchange = unconditional(&mut origin).await;
        assert_eq!(exchange.request.headers["accept-encoding"], "gzip");
        exchange.answer(response(StatusCode::OK, lines.clone()));
    });
    assert_eq!(response.headers()["etag"], "W/\"a\"");
    check_304(response, &not_modified_headers(&lines, NO_LIFETIME), "gzip").await;
}

#[tokio::test]
async fn a_request_that_waited_for_a_response_that_is_not_stored_has_the_origin_judge_it() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let requests = [(); 2].map(|()| with(get("/"), Method::GET, MATCHING));
    let mut waiting = send_all(&forebay, requests).await;
    let answer = response(StatusCode::OK, not_stored_headers());
    unconditional(&mut origin).await.answer(answer);
    let pass = origin.request().await;
    assert_eq!(pass.request.headers[MATCHING.0], MATCHING.1);
    let lines = headers(&[("date", DATE), ("etag", "\"a\""), ("x-a", "2")]);
    let mut answer = Response::new(whole(""));
    *answer.status_mut() = StatusCode::NOT_MODIFIED;
    *answer.headers_mut() = lines.clone();
    pass.answer(answer);

    let first = waiting.remove(0).await.unwrap();
    let expected = not_modified_headers(&not_stored_headers(), NO_LIFETIME);
    check_304(first, &expected, "the first").await;
    let mut expected = lines;
    let member = "forebay; fwd=uri-miss; fwd-status=304; detail=status";
    expected.insert("cache-status", member.parse().unwrap());
    check_304(waiting.remove(0).await.unwrap(), &expected, "the second").await;
    origin.got_nothing();
}

#[tokio::test]
async fn a_pass_leaves_the_conditions_to_the_origin() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let far = ("range", "bytes=8000001-");
    let bypass = "forebay; fwd=bypass; fwd-status=200; detail=authorization";
    let absent = "forebay; fwd=uri-miss; fwd-status=200";
    let range = "forebay; fwd=uri-miss; fwd-status=200; detail=range";
    for (mut request, method, more, member) in [
        (passed("/"), Method::GET, &[][..], bypass),
        (get("/"), Method::HEAD, &[], absent),
        (get("/"), Method::GET, &[far], range),
    ] {
        request.headers_mut().extend(headers(more));
        let request = with(request, method.clone(), MATCHING);
        let answer = response(StatusCode::OK, not_stored_headers());
        let (response, ()) = tokio::join!(client.send(request), async {
            let exchange = origin.request().await;
            assert_eq!(exchange.request.headers[MATCHING.0], MATCHING.1);
            exchange.answer(answer);
        });
        assert_eq!(cache_status(&response), member);
        let is_get = method == Method::GET;
        let text = if is_get { "some text" } else { "" };
        let expected = (StatusCode::OK, text.to_owned());
        assert_eq!(status_and_text(response).await, expected, "{member}");
    }
    origin.got_nothing();
}

#[tokio::test]
async fn a_body_that_a_304_leaves_out_reaches_no_other_request() {
    const HEAD: &str = "HTTP/1.1 200 OK\r\netag: \"a\"\r\ncontent-length: 45\r\n\r\n";
    // It would do as a response of its own.
    const BODY: &str = "HTTP/1.1 200 OK\r\ncontent-length: 7\r\n\r\ndropped";
    assert_eq!(BODY.len(), 45);
    for sent_with_head in [0, 10, BODY.len()] {
        let mut origin = RawOrigin::start().await;
        let forebay = start_for(origin.address()).await;
        let mut client = Client::connect(forebay.address()).await;
        let (with_head, rest) = BODY.split_at(sent_with_head);
        // The response is there although the body is not.
        let (response, first) =
            tokio::join!(client.send(with(get("/"), Method::GET, MATCHING)), async {
                let first = origin.request().await;
                first.send(&format!("{HEAD}{with_head}")).await;
                first
            });
        let about = format!("{sent_with_head} bytes came with the head");
        let expected = (StatusCode::NOT_MODIFIED, String::new());
        assert_eq!(status_and_text(response).await, expected, "{about}");
        let (response, ()) = tokio::join!(client.send(get("/a")), async {
            let second = origin.request().await;
            assert_eq!(second.line, "GET /a HTTP/1.1");
            first.send(rest).await;
            second
                .send("HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\nnext")
                .await;
        });
        let expected = (StatusCode::OK, "next".to_owned());
        assert_eq!(status_and_text(response).await, expected, "{about}");
        if !rest.is_empty() {
            first.closed().await;
        }
    }
}
