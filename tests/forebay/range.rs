use std::{fs::File, path::Path, sync::LazyLock};

use http_body_util::{BodyExt, Full};
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode, Uri,
    body::{Bytes, Incoming},
};
use tempfile::TempDir;

use crate::{
    Body, Forebay, TestClock, cache_status,
    client::{self, Client, part, status_and_text},
    exchange, fresh, get, head, headers, in_parts, log, object_files,
    origin::{Exchange, Origin, RawOrigin},
    route_to, send_all, start_for, store,
    timeouts::move_time,
    try_start_with_size, whole,
};

type Lines = [(&'static str, &'static str)];

const MISS: &str = "forebay; fwd=uri-miss; fwd-status=200; stored";
const DATE: &str = "Tue, 01 Dec 2026 09:59:59 GMT";
const MODIFIED: &str = "Tue, 01 Dec 2026 09:59:58 GMT";

/// A body in which a part begins later than a client waits for it, whose bytes
/// tell where they are. It is a text.
static LARGE: LazyLock<Bytes> =
    LazyLock::new(|| (0..LARGE_LENGTH).map(|at| b' ' + (at % 89) as u8).collect());

const LARGE_LENGTH: usize = 9_000_000;

/// The position of the last byte that a client waits for where nothing is
/// written.
const LAST_NEAR: usize = 8_000_000;

/// A GET for `/` with these headers.
fn with(lines: &Lines) -> Request<Body> {
    let mut request = get("/");
    request.headers_mut().extend(headers(lines));
    request
}

/// A GET for `/` with this `Range`, which a client sends that would take an
/// encoding.
fn ranged(range: &str) -> Request<Body> {
    let mut request = with(&[("accept-encoding", "gzip"), ("accept-encoding", "br")]);
    request
        .headers_mut()
        .insert("range", range.parse().unwrap());
    request
}

/// The same from a client that accepts no coding.
fn ranged_without_coding(range: &str) -> Request<Body> {
    let mut request = ranged(range);
    request.headers_mut().remove("accept-encoding");
    request
}

/// The `Range` from `first` to `last`.
fn range(first: usize, last: usize) -> String {
    format!("bytes={first}-{last}")
}

/// A response with these headers.
fn response(status: StatusCode, lines: &Lines, body: Body) -> Response<Body> {
    let mut response = Response::new(body);
    *response.status_mut() = status;
    response.headers_mut().extend(headers(lines));
    response
}

/// `LARGE` as the body of a response with these headers.
fn large(lines: &Lines) -> Response<Body> {
    let body = Full::from(LARGE.clone()).boxed();
    response(StatusCode::OK, lines, body)
}

/// The head of a response with the length of `LARGE` that is fresh for a
/// minute.
fn large_head() -> Response<()> {
    let lines = [
        ("cache-control", "max-age=60"),
        ("content-length", "9000000"),
        ("etag", "\"a\""),
    ];
    response(StatusCode::OK, &lines, whole("")).map(|_| ())
}

/// Starts forebay with room for objects with the body `LARGE`.
async fn start_large(origin: &Origin) -> Forebay {
    let listen = "127.0.0.1:0".parse().unwrap();
    let (dir, clock) = (TempDir::new().unwrap(), TestClock::new());
    let routes = route_to(origin.address());
    let started = try_start_with_size(listen, dir.path(), &clock, "200MB", &routes).await;
    let server = started.unwrap();
    Forebay { server, clock, dir }
}

async fn send(forebay: &Forebay, request: Request<Body>) -> Response<Incoming> {
    Client::connect(forebay.address()).await.send(request).await
}

/// Checks that `response` is the 206 with this part of `LARGE`.
async fn check_part_of_large(response: Response<Incoming>, first: usize, last: usize) {
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    let content_range = format!("bytes {first}-{last}/{LARGE_LENGTH}");
    assert_eq!(response.headers()["content-range"], content_range);
    let length = last + 1 - first;
    assert_eq!(response.headers()["content-length"], length.to_string());
    let body = client::body(response).await.unwrap();
    assert_eq!(body.len(), length);
    assert!(
        body == LARGE[first..=last],
        "{first}-{last} is another part"
    );
}

/// Has the next request that the origin gets be the pass of one of `ranged`
/// with this `Range`, and answers it with a 206 whose text is `passed`.
async fn answer_pass(origin: &mut Origin, range: &str) {
    let exchange = origin.request().await;
    let mut expected = headers(&[("host", "www.example.com"), ("accept-encoding", "identity")]);
    expected.insert("range", range.parse().unwrap());
    assert_eq!(exchange.request.headers, expected);
    let lines = [
        ("cache-control", "max-age=60"),
        ("content-range", "bytes 0-5/100"),
    ];
    let status = StatusCode::PARTIAL_CONTENT;
    exchange.answer(response(status, &lines, whole("passed")));
}

/// Checks that `response` is the one of `answer_pass`, with this member of
/// `Cache-Status`.
async fn check_pass(response: Response<Incoming>, member: &str) {
    assert_eq!(cache_status(&response), member);
    let headers = response.headers();
    assert_eq!(headers["content-range"], "bytes 0-5/100");
    assert!(!headers.contains_key("age"));
    assert!(!headers.contains_key("accept-ranges"));
    let expected = (StatusCode::PARTIAL_CONTENT, "passed".to_owned());
    assert_eq!(status_and_text(response).await, expected);
}

/// The request that the origin gets for a fetch, which asks for no part.
async fn fetch(origin: &mut Origin) -> Exchange {
    let exchange = origin.request().await;
    let headers = &exchange.request.headers;
    assert!(!headers.contains_key("range"));
    assert!(!headers.contains_key("if-range"));
    assert_eq!(headers["accept-encoding"], "identity");
    exchange
}

/// The lines of the log since it had `count` that are about a request.
fn requests_logged_after(count: usize) -> Vec<String> {
    let lines = log::lines().split_off(count);
    let is_request = |line: &String| line.contains("method=");
    lines.into_iter().filter(is_request).collect()
}

/// The headers of an object whose body is `some text`.
const OBJECT: &Lines = &[
    ("accept-ranges", "none"),
    ("cache-control", "max-age=60"),
    ("date", DATE),
    ("etag", "\"a\""),
    ("last-modified", MODIFIED),
    ("x-a", "1"),
    ("x-a", "2"),
];

/// What forebay lays over the headers of `OBJECT` 5 seconds after it was
/// stored.
fn sent_of_object(more: &Lines) -> HeaderMap {
    let mut expected = headers(OBJECT);
    expected.extend(headers(&[
        ("age", "6"),
        ("cache-status", "forebay; hit; ttl=54"),
    ]));
    for (name, value) in more {
        expected.insert(*name, value.parse().unwrap());
    }
    expected
}

#[tokio::test]
async fn an_object_answers_with_the_part_that_a_range_asks_for() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let object = response(StatusCode::OK, OBJECT, whole("some text"));
    store(&forebay, &mut origin, object).await;
    forebay.clock.advance(5);
    let logged = log::lines().len();
    let mut client = Client::connect(forebay.address()).await;
    let parts = [
        ("bytes=0-3", "bytes 0-3/9", "4", "some"),
        ("bytes=5-7", "bytes 5-7/9", "3", "tex"),
        ("bytes=8-8", "bytes 8-8/9", "1", "t"),
        ("bytes=5-100", "bytes 5-8/9", "4", "text"),
        ("bytes=5-", "bytes 5-8/9", "4", "text"),
        ("bytes=0-", "bytes 0-8/9", "9", "some text"),
        ("bytes=-2", "bytes 7-8/9", "2", "xt"),
        ("bytes=-100", "bytes 0-8/9", "9", "some text"),
        ("BYTES=0-0", "bytes 0-0/9", "1", "s"),
    ];
    for (range, content_range, length, text) in parts {
        let response = client.send(ranged(range)).await;
        let expected = sent_of_object(&[
            ("accept-ranges", "bytes"),
            ("content-range", content_range),
            ("content-length", length),
        ]);
        assert_eq!(*response.headers(), expected, "{range}");
        let expected = (StatusCode::PARTIAL_CONTENT, text.to_owned());
        assert_eq!(status_and_text(response).await, expected, "{range}");
    }
    let outside = [
        "bytes=9-",
        "bytes=9-20",
        "bytes=-0",
        "bytes=99999999999999999999-",
    ];
    for range in outside {
        let response = client.send(ranged(range)).await;
        let expected = headers(&[
            ("content-range", "bytes */9"),
            ("content-length", "0"),
            ("date", "Tue, 01 Dec 2026 10:00:05 GMT"),
            ("cache-status", "forebay; hit; ttl=54"),
        ]);
        assert_eq!(*response.headers(), expected, "{range}");
        let expected = (StatusCode::RANGE_NOT_SATISFIABLE, String::new());
        assert_eq!(status_and_text(response).await, expected, "{range}");
    }
    origin.got_nothing();

    forebay.shutdown().await;
    let lines = requests_logged_after(logged);
    assert_eq!(lines.len(), parts.len() + outside.len());
    let expected = parts
        .iter()
        .map(|(.., length, _)| format!(r#"status=206 cache="hit" bytes={length} "#))
        .chain(outside.map(|_| r#"status=416 cache="hit" bytes=0 "#.to_owned()));
    for (line, expected) in lines.iter().zip(expected) {
        assert!(line.contains(&expected), "{expected} is not in {line}");
    }
}

#[tokio::test]
async fn an_object_answers_with_the_whole_where_no_one_part_is_asked_for() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let object = response(StatusCode::OK, OBJECT, whole("some text"));
    store(&forebay, &mut origin, object).await;
    forebay.clock.advance(5);
    let mut client = Client::connect(forebay.address()).await;
    let mut twice = ranged("bytes=0-3");
    let again = "bytes=0-3".parse().unwrap();
    twice.headers_mut().append("range", again);
    let mut head_with_a_range = ranged("bytes=0-3");
    *head_with_a_range.method_mut() = Method::HEAD;
    let mut head_outside = ranged("bytes=9-");
    *head_outside.method_mut() = Method::HEAD;
    for request in [
        get("/"),
        ranged("bytes=0-1,3-4"),
        ranged("lines=0-3"),
        ranged("bytes=3-0"),
        twice,
        head("/"),
        head_with_a_range,
        head_outside,
    ] {
        let about = format!("{} {:?}", request.method(), request.headers());
        let text = if request.method() == Method::GET {
            "some text"
        } else {
            ""
        };
        let response = client.send(request).await;
        let expected = sent_of_object(&[("accept-ranges", "bytes"), ("content-length", "9")]);
        assert_eq!(*response.headers(), expected, "{about}");
        let expected = (StatusCode::OK, text.to_owned());
        assert_eq!(status_and_text(response).await, expected, "{about}");
    }

    // A 304 goes before a 206 and a 416, and says nothing of ranges.
    for range in ["bytes=0-3", "bytes=9-"] {
        for condition in [("if-none-match", "\"a\""), ("if-modified-since", MODIFIED)] {
            let mut request = ranged(range);
            request.headers_mut().extend(headers(&[condition]));
            let response = client.send(request).await;
            assert!(!response.headers().contains_key("accept-ranges"));
            assert!(!response.headers().contains_key("content-range"));
            let expected = (StatusCode::NOT_MODIFIED, String::new());
            assert_eq!(status_and_text(response).await, expected, "{range}");
        }
    }
    origin.got_nothing();
}

#[tokio::test]
async fn an_empty_body_and_one_of_another_status_are_whole() {
    for (status, text, accepted) in [
        (StatusCode::OK, "", Some("bytes")),
        (StatusCode::NOT_FOUND, "some text", None),
        (StatusCode::PERMANENT_REDIRECT, "", None),
    ] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        store(&forebay, &mut origin, response(status, OBJECT, whole(text))).await;
        for range in ["bytes=0-3", "bytes=100-", "bytes=-0", "bytes=-4"] {
            let response = send(&forebay, ranged(range)).await;
            let accept_ranges = response.headers().get("accept-ranges");
            let accept_ranges = accept_ranges.map(|value| value.to_str().unwrap());
            assert_eq!(accept_ranges, accepted, "{status} {range}");
            assert!(!response.headers().contains_key("content-range"));
            assert_eq!(cache_status(&response), "forebay; hit; ttl=59");
            let expected = (status, text.to_owned());
            assert_eq!(status_and_text(response).await, expected, "{range}");
        }
        origin.got_nothing();
    }
}

#[tokio::test]
async fn an_if_range_that_is_not_the_validator_of_the_object_gets_the_whole() {
    let etag = ("etag", "\"a\"");
    let max_age = ("cache-control", "max-age=60");
    let modified = ("last-modified", MODIFIED);
    let html = ("content-type", "text/html");
    for (object, if_range, is_part) in [
        (&[max_age, etag][..], "\"a\"", true),
        (&[max_age, etag], "\"b\"", false),
        (&[max_age, etag], "W/\"a\"", false),
        (&[max_age, ("etag", "W/\"a\"")], "W/\"a\"", false),
        (&[max_age, ("etag", "W/\"a\"")], "\"a\"", false),
        (&[max_age], "\"a\"", false),
        (&[max_age, modified, ("date", DATE)], MODIFIED, true),
        (&[max_age, modified, ("date", MODIFIED)], MODIFIED, false),
        (&[max_age, modified, ("date", DATE)], DATE, false),
        // One that forebay compresses is no other.
        (&[max_age, html, modified, ("date", DATE)], MODIFIED, true),
        (&[max_age, html, etag], "\"a\"", true),
        (&[max_age, etag, ("date", DATE)], MODIFIED, false),
    ] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        let answer = response(StatusCode::OK, object, whole("some text"));
        store(&forebay, &mut origin, answer).await;
        for (range, status, text) in [
            ("bytes=0-3", StatusCode::PARTIAL_CONTENT, "some"),
            ("bytes=9-", StatusCode::RANGE_NOT_SATISFIABLE, ""),
        ] {
            let mut request = ranged_without_coding(range);
            let if_range = if_range.parse().unwrap();
            request.headers_mut().insert("if-range", if_range);
            let response = send(&forebay, request).await;
            let (status, text) = if is_part {
                (status, text)
            } else {
                (StatusCode::OK, "some text")
            };
            let expected = (status, text.to_owned());
            assert_eq!(status_and_text(response).await, expected, "{object:?}");
        }
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_date_in_an_if_range_holds_only_for_a_client_that_accepts_no_coding() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let object = [
        ("cache-control", "max-age=3600"),
        ("content-type", "image/png"),
        ("date", DATE),
        ("etag", "\"a\""),
        ("last-modified", MODIFIED),
    ];
    let answer = response(StatusCode::OK, &object, whole("some text"));
    store(&forebay, &mut origin, answer).await;
    let not_stored = || response(StatusCode::OK, NOT_STORED, whole("some text"));
    for (accepted, date_holds) in [
        ("identity", true),
        ("identity;q=1, *;q=0", true),
        ("gzip;q=0", true),
        ("gzip", false),
        ("zstd", false),
        ("*", false),
    ] {
        for (if_range, holds) in [("\"a\"", true), (MODIFIED, date_holds)] {
            let request = |path| {
                let mut request = ranged("bytes=0-3");
                *request.uri_mut() = Uri::from_static(path);
                let more = [("accept-encoding", accepted), ("if-range", if_range)];
                request.headers_mut().extend(headers(&more));
                request
            };
            let expected = if holds {
                (StatusCode::PARTIAL_CONTENT, "some".to_owned())
            } else {
                (StatusCode::OK, "some text".to_owned())
            };
            let hit = send(&forebay, request("/")).await;
            let about = format!("{accepted} {if_range}");
            assert_eq!(status_and_text(hit).await, expected, "{about}");
            let mut client = Client::connect(forebay.address()).await;
            let request = request("/other");
            let missed = exchange(&mut client, &mut origin, request, not_stored()).await;
            assert_eq!(status_and_text(missed).await, expected, "{about}");
            forebay.forget_unstored();
        }
    }
    origin.got_nothing();
}

#[tokio::test]
async fn a_part_of_an_object_is_read_from_its_file_however_far_it_is() {
    let mut origin = Origin::start().await;
    let forebay = start_large(&origin).await;
    let times = "max-age=60, stale-while-revalidate=60, stale-if-error=600";
    let lines = [("cache-control", times), ("etag", "\"a\"")];
    store(&forebay, &mut origin, large(&lines)).await;
    let (far, end) = (LAST_NEAR + 1, LARGE_LENGTH - 1);
    let requests = [
        (range(far, far + 100_000), far, far + 100_000),
        ("bytes=-5".to_owned(), end - 4, end),
        (range(1, end - 1), 1, end - 1),
    ];
    for (range, first, last) in &requests {
        let response = send(&forebay, ranged(range)).await;
        assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
        check_part_of_large(response, *first, *last).await;
    }
    origin.got_nothing();

    // A stale one that a fetch in the background is for.
    forebay.clock.advance(60);
    for (range, first, last) in &requests {
        let response = send(&forebay, ranged(range)).await;
        let member = "forebay; hit; ttl=0; detail=stale-while-revalidate";
        assert_eq!(cache_status(&response), member);
        check_part_of_large(response, *first, *last).await;
    }
    let background = fetch(&mut origin).await;

    // One that is served because that fetch fails.
    forebay.clock.advance(60);
    let waiting = send_all(&forebay, requests.iter().map(|(range, ..)| ranged(range))).await;
    let failure = StatusCode::SERVICE_UNAVAILABLE;
    background.answer(response(failure, &[], whole("")));
    for (response, (_, first, last)) in waiting.into_iter().zip(&requests) {
        let response = response.await.unwrap();
        let member =
            "forebay; fwd=stale; fwd-status=503; collapsed; ttl=-60; detail=stale-if-error";
        assert_eq!(cache_status(&response), member);
        check_part_of_large(response, *first, *last).await;
    }
    origin.got_nothing();

    // One that is served because a fetch is late, also to those who come then.
    forebay.clock.advance(10);
    let mut waiting = send_all(&forebay, [get("/")]).await;
    let late = fetch(&mut origin).await;
    let ranged = || requests.iter().map(|(range, ..)| ranged(range));
    waiting.extend(send_all(&forebay, ranged()).await);
    move_time(15).await;
    status_and_text(waiting.remove(0).await.unwrap()).await;
    waiting.extend(send_all(&forebay, ranged()).await);
    for (response, (_, first, last)) in waiting.into_iter().zip(requests.iter().cycle()) {
        let response = response.await.unwrap();
        let member = "forebay; fwd=stale; collapsed; ttl=-70; detail=stale-if-error";
        assert_eq!(cache_status(&response), member);
        check_part_of_large(response, *first, *last).await;
    }
    origin.got_nothing();
    drop(late);
}

/// Cuts the last bytes off a file.
fn cut(file: &Path) {
    let file = File::options().write(true).open(file).unwrap();
    file.set_len(file.metadata().unwrap().len() - 10).unwrap();
}

#[tokio::test]
async fn a_hit_whose_body_cannot_be_read_breaks_and_the_next_request_fetches() {
    let mut origin = Origin::start().await;
    let forebay = start_large(&origin).await;
    let lines = [("cache-control", "max-age=60")];
    let uri = "/damaged-body?secret";
    for range in [None, Some(range(10, LARGE_LENGTH - 1))] {
        let mut client = Client::connect(forebay.address()).await;
        let stored = exchange(&mut client, &mut origin, get(uri), large(&lines)).await;
        assert_eq!(stored.headers()["cache-status"], MISS);
        assert!(client::body(stored).await.unwrap() == *LARGE);
        forebay.no_fetch_runs().await;

        let mut request = get(uri);
        if let Some(range) = &range {
            let range = range.parse().unwrap();
            request.headers_mut().insert("range", range);
        }
        // Forebay cannot send the end before the client takes what comes first.
        let response = send(&forebay, request).await;
        assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
        cut(&object_files(forebay.dir.path())[0]);
        assert!(client::body(response).await.is_err());
        forebay.has_no_object().await;
        let logged = log::lines().pop().unwrap();
        assert!(logged.contains(r#" cache="hit" "#), "{logged}");
        assert!(logged.ends_with(r#" error="store""#), "{logged}");
    }
    let mut client = Client::connect(forebay.address()).await;
    let whole = exchange(&mut client, &mut origin, get(uri), fresh("new")).await;
    assert_eq!(cache_status(&whole), MISS);
    assert_eq!(status_and_text(whole).await.1, "new");

    let lines = log::lines_with("the object of www.example.com/damaged-body");
    let expected = "WARN forebay::store: cannot read the object of www.example.com/damaged-body: ";
    assert_eq!(lines.len(), 2, "{lines:#?}");
    assert!(
        lines.iter().all(|line| line.contains(expected)),
        "{lines:#?}"
    );
}

#[tokio::test]
async fn a_stale_object_whose_body_cannot_be_read_says_that_and_not_why_it_is_stale() {
    let mut origin = Origin::start().await;
    let forebay = start_large(&origin).await;
    let lines = [("cache-control", "max-age=60, stale-if-error=600")];
    let uri = "/stale-and-damaged";
    let mut client = Client::connect(forebay.address()).await;
    let stored = exchange(&mut client, &mut origin, get(uri), large(&lines)).await;
    assert!(client::body(stored).await.unwrap() == *LARGE);
    forebay.no_fetch_runs().await;
    forebay.clock.advance(60);
    let mut waiting = send_all(&forebay, [get(uri)]).await;
    drop(origin.request().await);
    drop(origin.request().await);
    let response = waiting.remove(0).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    cut(&object_files(forebay.dir.path())[0]);
    assert!(client::body(response).await.is_err());
    forebay.has_no_object().await;
    let lines = log::lines();
    let [.., line, warning] = &lines[..] else {
        panic!("{lines:#?}");
    };
    assert!(line.contains(r#" cache="stale" "#), "{line}");
    assert!(line.ends_with(r#" error="store""#), "{line}");
    // No line of a request says it.
    assert!(warning.contains("a fetch failed"), "{warning}");
    assert!(warning.ends_with(r#" error="broken""#), "{warning}");
}

#[tokio::test]
async fn a_far_part_of_a_damaged_file_is_passed_and_the_object_is_removed() {
    let mut origin = Origin::start().await;
    let forebay = start_large(&origin).await;
    store(
        &forebay,
        &mut origin,
        large(&[("cache-control", "max-age=60")]),
    )
    .await;
    cut(&object_files(forebay.dir.path())[0]);
    let far = range(LAST_NEAR + 1, LARGE_LENGTH - 1);
    let (response, ()) = tokio::join!(send(&forebay, ranged(&far)), answer_pass(&mut origin, &far));
    check_pass(
        response,
        "forebay; fwd=uri-miss; fwd-status=206; detail=range",
    )
    .await;
    assert!(object_files(forebay.dir.path()).is_empty());
}

#[tokio::test]
async fn a_304_gives_a_part_of_the_object_however_far_it_is() {
    for has_length in [true, false] {
        let mut origin = Origin::start().await;
        let forebay = start_large(&origin).await;
        let lines = [("cache-control", "max-age=60"), ("etag", "\"a\"")];
        let mut object = large(&lines);
        if !has_length {
            let (mut sender, parts) = in_parts();
            tokio::spawn(async move { sender.send_data(LARGE.clone()).await });
            *object.body_mut() = parts;
        }
        store(&forebay, &mut origin, object).await;
        forebay.clock.advance(60);
        let logged = log::lines().len();
        let end = LARGE_LENGTH - 1;
        let requests = [
            ("bytes=-5".to_owned(), end - 4, end),
            (range(LAST_NEAR + 1, end), LAST_NEAR + 1, end),
            (range(0, 99), 0, 99),
        ];
        let waiting = send_all(&forebay, requests.iter().map(|(range, ..)| ranged(range))).await;
        let exchange = fetch(&mut origin).await;
        assert_eq!(exchange.request.headers["if-none-match"], "\"a\"");
        exchange.answer(response(StatusCode::NOT_MODIFIED, &[], whole("")));
        let joined = ["", "; collapsed", "; collapsed"];
        for ((response, (_, first, last)), joined) in waiting.into_iter().zip(&requests).zip(joined)
        {
            let response = response.await.unwrap();
            let member = format!("forebay; fwd=stale; fwd-status=304; stored{joined}");
            assert_eq!(cache_status(&response), member);
            assert_eq!(response.headers()["age"], "0");
            assert_eq!(response.headers()["accept-ranges"], "bytes");
            check_part_of_large(response, *first, *last).await;
        }
        origin.got_nothing();
        forebay.shutdown().await;
        let lines = requests_logged_after(logged);
        let is_part = |line: &&String| line.contains(r#"status=206 cache="revalidated""#);
        assert_eq!(lines.iter().filter(is_part).count(), 3, "{lines:#?}");
    }
}

#[tokio::test]
async fn a_far_part_of_a_new_response_to_a_revalidation_is_passed() {
    let mut origin = Origin::start().await;
    let forebay = start_large(&origin).await;
    store(&forebay, &mut origin, fresh("old")).await;
    forebay.clock.advance(60);
    let far = range(LAST_NEAR + 1, LAST_NEAR + 5);
    // The first starts the fetch, whatever part it asks for.
    let ranges = [&far, "bytes=-5", "bytes=2-6"];
    let mut waiting = send_all(&forebay, ranges.map(ranged)).await;
    let near = waiting.pop().unwrap();
    let mut body = fetch(&mut origin).await.answer_in_parts(large_head());
    let member = "forebay; fwd=partial; fwd-status=206";
    // The two reach the origin in any order.
    let mut passes = [origin.request().await, origin.request().await];
    passes.sort_by_key(|pass| pass.request.headers["range"] == "bytes=-5");
    for (pass, range) in passes.into_iter().zip(ranges) {
        assert_eq!(pass.request.headers["range"], range);
        assert_eq!(pass.request.headers["accept-encoding"], "identity");
        let lines = [("content-range", "bytes 0-5/100")];
        let status = StatusCode::PARTIAL_CONTENT;
        pass.answer(response(status, &lines, whole("passed")));
    }
    for response in waiting {
        check_pass(response.await.unwrap(), member).await;
    }
    body.send_data(LARGE.clone()).await.unwrap();
    drop(body);
    let near = near.await.unwrap();
    let member = "forebay; fwd=stale; fwd-status=200; stored; collapsed";
    assert_eq!(cache_status(&near), member);
    check_part_of_large(near, 2, 6).await;
    let response = forebay.get_after_fetch("/").await;
    assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
    assert!(client::body(response).await.unwrap() == *LARGE);
    origin.got_nothing();
}

#[tokio::test]
async fn a_part_near_to_what_is_written_waits_and_one_that_is_far_is_passed() {
    let mut origin = Origin::start().await;
    let forebay = start_large(&origin).await;
    let mut first = send_all(&forebay, [get("/")]).await;
    let mut body = fetch(&mut origin).await.answer_in_parts(large_head());
    let mut first = first.remove(0).await.unwrap();
    assert_eq!(first.headers()["accept-ranges"], "bytes");
    body.send_data(LARGE.slice(..1000)).await.unwrap();
    let mut left = 1000;
    while left > 0 {
        left -= part(&mut first).await.len();
    }

    // 1000 bytes are written now.
    let logged = log::lines().len();
    let (near, far) = (LAST_NEAR + 1000, LAST_NEAR + 1001);
    for range in [range(far, far + 4), "bytes=-5".to_owned()] {
        let request = send(&forebay, ranged(&range));
        let (response, ()) = tokio::join!(request, answer_pass(&mut origin, &range));
        check_pass(response, "forebay; fwd=partial; fwd-status=206").await;
    }
    forebay.has_seen_all().await;
    let lines = requests_logged_after(logged);
    for line in &lines[..2] {
        assert!(line.contains(r#"status=206 cache="miss" bytes=6 "#));
    }
    // A client that has the object needs no part of it.
    let mut request = ranged(&range(far, far + 4));
    let condition = headers(&[("if-none-match", "\"a\"")]);
    request.headers_mut().extend(condition);
    let response = send(&forebay, request).await;
    assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
    // One that is outside of the body is no part.
    let response = send(&forebay, ranged("bytes=9000000-")).await;
    assert_eq!(response.headers()["content-range"], "bytes */9000000");
    let member = "forebay; fwd=uri-miss; fwd-status=200; stored; collapsed";
    assert_eq!(cache_status(&response), member);
    assert_eq!(response.status(), StatusCode::RANGE_NOT_SATISFIABLE);

    let mut there = send(&forebay, ranged("bytes=990-1009")).await;
    assert_eq!(cache_status(&there), member);
    assert_eq!(part(&mut there).await, LARGE[990..1000]);
    let there_too = send(&forebay, ranged("bytes=10-19")).await;
    check_part_of_large(there_too, 10, 19).await;
    let waits = send(&forebay, ranged(&range(near, near + 4))).await;
    assert_eq!(cache_status(&waits), member);
    origin.got_nothing();

    body.send_data(LARGE.slice(1000..)).await.unwrap();
    drop(body);
    check_part_of_large(waits, near, near + 4).await;
    assert_eq!(client::body(there).await.unwrap(), LARGE[1000..1010]);
    assert!(client::body(first).await.unwrap() == LARGE[1000..]);
    let response = forebay.get_after_fetch("/").await;
    assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
    client::body(response).await.unwrap();
    origin.got_nothing();
}

#[tokio::test]
async fn a_part_of_a_body_that_breaks_off_breaks_off_too() {
    let mut origin = Origin::start().await;
    let forebay = start_large(&origin).await;
    let ranges = ["bytes=0-9", "bytes=5-14", "bytes=100-109"];
    let waiting = send_all(&forebay, ranges.map(ranged)).await;
    let mut body = fetch(&mut origin).await.answer_in_parts(large_head());
    body.send_data(LARGE.slice(..10)).await.unwrap();
    let mut responses = Vec::new();
    for response in waiting {
        responses.push(response.await.unwrap());
    }
    // It has all that it asked for.
    check_part_of_large(responses.remove(0), 0, 9).await;
    assert_eq!(part(&mut responses[0]).await, LARGE[5..10]);
    origin.break_connections();
    for response in responses {
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert!(client::body(response).await.is_err());
    }
    forebay.no_fetch_runs().await;
    assert!(object_files(forebay.dir.path()).is_empty());
}

#[tokio::test]
async fn a_part_near_the_start_of_an_absent_object_is_one_fetch_of_the_whole() {
    let mut origin = Origin::start().await;
    let forebay = start_large(&origin).await;
    let logged = log::lines().len();
    let ranges = [
        (range(LAST_NEAR, LAST_NEAR + 4), LAST_NEAR, LAST_NEAR + 4),
        ("bytes=0-".to_owned(), 0, LARGE_LENGTH - 1),
        ("bytes=5-9".to_owned(), 5, 9),
    ];
    let waiting = send_all(&forebay, ranges.iter().map(|(range, ..)| ranged(range))).await;
    let exchange = fetch(&mut origin).await;
    origin.got_nothing();
    exchange.answer(large(&[("cache-control", "max-age=60")]));
    let joined = ["", "; collapsed", "; collapsed"];
    for ((response, (_, first, last)), joined) in waiting.into_iter().zip(&ranges).zip(joined) {
        let response = response.await.unwrap();
        let member = format!("forebay; fwd=uri-miss; fwd-status=200; stored{joined}");
        assert_eq!(cache_status(&response), member);
        assert_eq!(response.headers()["age"], "0");
        assert_eq!(response.headers()["accept-ranges"], "bytes");
        check_part_of_large(response, *first, *last).await;
    }
    let response = forebay.get_after_fetch("/").await;
    assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
    assert!(client::body(response).await.unwrap() == *LARGE);
    origin.got_nothing();
    forebay.shutdown().await;
    let lines = requests_logged_after(logged);
    let is_part = |line: &&String| line.contains(r#"status=206 cache="miss" bytes=5 "#);
    assert_eq!(lines.iter().filter(is_part).count(), 2, "{lines:#?}");
}

#[tokio::test]
async fn a_part_that_is_far_in_an_absent_object_is_passed_and_nothing_is_stored() {
    let mut origin = Origin::start().await;
    let forebay = start_large(&origin).await;
    let member = "forebay; fwd=uri-miss; fwd-status=206; detail=range";
    let far = [
        &range(LAST_NEAR + 1, LAST_NEAR + 5),
        "bytes=8000001-",
        "bytes=-5",
    ];
    let logged = log::lines().len();
    for range in far {
        let request = send(&forebay, ranged(range));
        let (response, ()) = tokio::join!(request, answer_pass(&mut origin, range));
        check_pass(response, member).await;
        assert_eq!(forebay.server.running_fetches(), 0);
        origin.got_nothing();
    }
    forebay.has_seen_all().await;
    let lines = requests_logged_after(logged);
    let is_miss = |line: &&String| line.contains(r#"status=206 cache="miss" bytes=6 "#);
    assert_eq!(lines.iter().filter(is_miss).count(), 3, "{lines:#?}");
    assert!(object_files(forebay.dir.path()).is_empty());

    // A fetch that waits for a head has nothing to give either.
    let mut waiting = send_all(&forebay, [get("/")]).await;
    let exchange = fetch(&mut origin).await;
    for range in far {
        let request = send(&forebay, ranged(range));
        let (response, ()) = tokio::join!(request, answer_pass(&mut origin, range));
        check_pass(response, member).await;
    }
    exchange.answer(fresh("some text"));
    let response = waiting.remove(0).await.unwrap();
    assert_eq!(status_and_text(response).await.1, "some text");
}

#[tokio::test]
async fn a_pass_with_a_range_asks_for_no_encoding_whatever_its_connection_names() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    // It names a header that only the pass has.
    let request = with(&[
        ("range", "bytes=-5"),
        ("if-range", "\"a\""),
        ("connection", "accept-encoding"),
    ]);
    let (response, ()) = tokio::join!(send(&forebay, request), async {
        let exchange = origin.request().await;
        let expected = headers(&[
            ("host", "www.example.com"),
            ("range", "bytes=-5"),
            ("if-range", "\"a\""),
            ("accept-encoding", "identity"),
        ]);
        assert_eq!(exchange.request.headers, expected);
        exchange.answer(fresh("passed"));
    });
    let member = "forebay; fwd=uri-miss; fwd-status=200; detail=range";
    assert_eq!(cache_status(&response), member);
    assert_eq!(status_and_text(response).await.1, "passed");
}

#[tokio::test]
async fn a_pass_goes_without_its_range_where_only_a_strong_tag_would_tell_the_forms_apart() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let accepted = ("accept-encoding", "gzip");
    let range = ("range", "bytes=-5");
    for (if_range, is_whole) in [
        (MODIFIED, true),
        // A date that forebay cannot read.
        ("Tue, 1 Dec 2026 09:59:58 GMT", true),
        ("W/\"a\"", true),
        ("\"a\"", false),
    ] {
        let more = [("if-range", if_range), ("if-none-match", "\"b\"")];
        let request = with(&[&[accepted, range], &more[..]].concat());
        let (response, ()) = tokio::join!(send(&forebay, request), async {
            let exchange = origin.request().await;
            let mut expected = headers(&[("host", "www.example.com"), more[1]]);
            expected.extend(headers(&if is_whole {
                vec![accepted]
            } else {
                vec![("accept-encoding", "identity"), range, more[0]]
            }));
            assert_eq!(exchange.request.headers, expected);
            exchange.answer(fresh("passed"));
        });
        let member = "forebay; fwd=uri-miss; fwd-status=200; detail=range";
        assert_eq!(cache_status(&response), member);
        assert_eq!(status_and_text(response).await.1, "passed");
    }
}

#[tokio::test]
async fn a_part_of_a_body_whose_length_is_not_known_yet_is_the_whole() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let requests = || ["bytes=0-3", "bytes=100-"].map(ranged);
    let waiting = send_all(&forebay, requests()).await;
    let (mut body, parts) = in_parts();
    let max_age = [("cache-control", "max-age=60")];
    let answer = response(StatusCode::OK, &max_age, parts);
    fetch(&mut origin).await.answer(answer);
    body.send_data("some ".into()).await.unwrap();
    let mut responses = Vec::new();
    for response in waiting {
        responses.push(response.await.unwrap());
    }
    // Now that a file is written, one that is far joins the fetch too.
    for range in ["bytes=8000001-", "bytes=-1"] {
        responses.push(send(&forebay, ranged(range)).await);
    }
    for response in &mut responses {
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["accept-ranges"], "bytes");
        assert!(!response.headers().contains_key("content-length"));
        assert_eq!(part(response).await, "some ");
    }
    body.send_data("text".into()).await.unwrap();
    drop(body);
    for response in responses {
        assert_eq!(status_and_text(response).await.1, "text");
    }
    // It is known at the end.
    forebay.no_fetch_runs().await;
    for (request, status) in requests().into_iter().zip([206, 416]) {
        assert_eq!(send(&forebay, request).await.status(), status);
    }
    origin.got_nothing();
}

#[tokio::test]
async fn a_request_that_waited_for_nothing_asks_the_origin_for_its_range() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    // The second has no single part and asks for ranges all the same.
    let ranges = ["bytes=5-6", "bytes=0-1,3-4"];
    let requests = [get("/")].into_iter().chain(ranges.map(ranged));
    let mut waiting = send_all(&forebay, requests).await;
    let answer = Response::new(whole("first"));
    fetch(&mut origin).await.answer(answer);
    let first = waiting.remove(0).await.unwrap();
    assert_eq!(status_and_text(first).await.1, "first");
    let mut asked = Vec::new();
    for _ in ranges {
        let pass = origin.request().await;
        assert_eq!(pass.request.headers["accept-encoding"], "identity");
        asked.push(pass.request.headers["range"].clone());
        let lines = [("content-range", "bytes 0-5/100")];
        let status = StatusCode::PARTIAL_CONTENT;
        pass.answer(response(status, &lines, whole("passed")));
    }
    asked.sort();
    assert_eq!(asked, ["bytes=0-1,3-4", "bytes=5-6"]);
    for response in waiting {
        let member = "forebay; fwd=uri-miss; fwd-status=206; detail=status";
        check_pass(response.await.unwrap(), member).await;
    }
    origin.got_nothing();
}

/// The headers of a response that is not stored.
const NOT_STORED: &Lines = &[
    ("accept-ranges", "none"),
    ("cache-control", "no-store"),
    ("content-type", "image/png"),
    ("date", DATE),
    ("etag", "\"a\""),
    ("last-modified", MODIFIED),
    ("x-a", "1"),
    ("x-a", "2"),
];

const NOT_STORED_MEMBER: &str = "forebay; fwd=uri-miss; fwd-status=200; detail=no-store";

#[tokio::test]
async fn a_response_that_is_not_stored_gives_the_part_to_the_request_that_started_the_fetch() {
    let mut origin = Origin::start().await;
    let logged = log::lines().len();
    let parts = [
        ("bytes=0-3", "bytes 0-3/9", "4", "some"),
        ("bytes=5-100", "bytes 5-8/9", "4", "text"),
        ("bytes=6-6", "bytes 6-6/9", "1", "e"),
        ("bytes=0-", "bytes 0-8/9", "9", "some text"),
    ];
    for (range, content_range, length, text) in parts {
        let forebay = start_for(origin.address()).await;
        // The second waits for the fetch of the first.
        let mut waiting = send_all(&forebay, [ranged(range), ranged("bytes=5-6")]).await;
        let exchange = fetch(&mut origin).await;
        exchange.answer(response(StatusCode::OK, NOT_STORED, whole("some text")));
        answer_pass(&mut origin, "bytes=5-6").await;
        let first = waiting.remove(0).await.unwrap();
        let mut expected = headers(NOT_STORED);
        expected.remove("accept-ranges");
        expected.extend(headers(&[
            ("content-range", content_range),
            ("content-length", length),
            ("cache-status", NOT_STORED_MEMBER),
        ]));
        assert_eq!(*first.headers(), expected, "{range}");
        let expected = (StatusCode::PARTIAL_CONTENT, text.to_owned());
        assert_eq!(status_and_text(first).await, expected, "{range}");
        let member = "forebay; fwd=uri-miss; fwd-status=206; detail=status";
        check_pass(waiting.remove(0).await.unwrap(), member).await;
        forebay.shutdown().await;
    }
    let forebay = start_for(origin.address()).await;
    for (range, date) in [
        ("bytes=9-", "Tue, 01 Dec 2026 10:00:00 GMT"),
        ("bytes=100-200", "Tue, 01 Dec 2026 10:01:00 GMT"),
    ] {
        let answer = response(StatusCode::OK, NOT_STORED, whole("some text"));
        let mut client = Client::connect(forebay.address()).await;
        let response = exchange(&mut client, &mut origin, ranged(range), answer).await;
        let expected = headers(&[
            ("content-range", "bytes */9"),
            ("content-length", "0"),
            ("date", date),
            ("cache-status", NOT_STORED_MEMBER),
        ]);
        assert_eq!(*response.headers(), expected, "{range}");
        let expected = (StatusCode::RANGE_NOT_SATISFIABLE, String::new());
        assert_eq!(status_and_text(response).await, expected, "{range}");
        forebay.forget_unstored();
    }
    origin.got_nothing();
    assert!(object_files(forebay.dir.path()).is_empty());

    forebay.shutdown().await;
    let lines = requests_logged_after(logged);
    let expected = parts
        .map(|(.., length, _)| format!(r#"status=206 cache="miss" bytes={length} "#))
        .into_iter()
        .chain([r#"status=416 cache="miss" bytes=0 "#.to_owned()]);
    for expected in expected {
        let found = lines.iter().any(|line| line.contains(&expected));
        assert!(found, "{expected} is not in {lines:#?}");
    }
}

#[tokio::test]
async fn a_response_that_is_not_stored_goes_as_it_comes_where_no_part_of_it_is_asked_for() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let (ok, missing) = (StatusCode::OK, StatusCode::NOT_FOUND);
    let failed = StatusCode::SERVICE_UNAVAILABLE;
    let none = ("x-a", "1");
    for (range, more, status, text, has_length) in [
        ("bytes=0-3", none, ok, "some text", false),
        ("bytes=9-", none, ok, "some text", false),
        ("bytes=0-3", none, ok, "", true),
        ("bytes=0-3", none, missing, "some text", true),
        ("bytes=9-", none, failed, "some text", true),
        ("bytes=0-1,3-4", none, ok, "some text", true),
        ("bytes=0-3", ("if-range", "\"b\""), ok, "some text", true),
        ("bytes=9-", ("if-range", "\"b\""), ok, "some text", true),
        ("bytes=0-3", ("if-range", DATE), ok, "some text", true),
    ] {
        let mut request = ranged_without_coding(range);
        request.headers_mut().extend(headers(&[more]));
        let mut client = Client::connect(forebay.address()).await;
        let (response, ()) = tokio::join!(client.send(request), async {
            let exchange = fetch(&mut origin).await;
            if has_length {
                return exchange.answer(response(status, NOT_STORED, whole(text)));
            }
            let head = response(status, NOT_STORED, whole("")).map(|_| ());
            let mut body = exchange.answer_in_parts(head);
            body.send_data(text.into()).await.unwrap();
        });
        let about = format!("{range} {more:?} {status} {text}");
        assert_eq!(response.headers()["accept-ranges"], "none", "{about}");
        assert!(!response.headers().contains_key("content-range"), "{about}");
        let expected = (status, text.to_owned());
        assert_eq!(status_and_text(response).await, expected, "{about}");
        forebay.forget_unstored();
    }

    // An `If-Range` that holds, and a condition that does not match.
    for more in [
        ("if-range", "\"a\""),
        ("if-range", MODIFIED),
        ("if-none-match", "\"b\""),
    ] {
        let mut request = ranged_without_coding("bytes=0-3");
        request.headers_mut().extend(headers(&[more]));
        let mut client = Client::connect(forebay.address()).await;
        let answer = response(ok, NOT_STORED, whole("some text"));
        let response = exchange(&mut client, &mut origin, request, answer).await;
        let expected = (StatusCode::PARTIAL_CONTENT, "some".to_owned());
        assert_eq!(status_and_text(response).await, expected, "{more:?}");
        forebay.forget_unstored();
    }

    // The client counts its bytes in another form.
    for range in ["bytes=0-3", "bytes=9-"] {
        let mut answer = response(ok, NOT_STORED, whole("some text"));
        let encoded = headers(&[("content-encoding", "gzip")]);
        answer.headers_mut().extend(encoded);
        let mut client = Client::connect(forebay.address()).await;
        let response = exchange(&mut client, &mut origin, ranged(range), answer).await;
        assert_eq!(response.headers()["accept-ranges"], "none", "{range}");
        assert_eq!(response.headers()["content-encoding"], "gzip", "{range}");
        let expected = (ok, "some text".to_owned());
        assert_eq!(status_and_text(response).await, expected, "{range}");
        forebay.forget_unstored();
    }
    origin.got_nothing();
}

#[tokio::test]
async fn forebay_drops_no_more_than_8_mb_of_a_response_before_a_part() {
    let mut origin = Origin::start().await;
    let forebay = start_large(&origin).await;
    let no_store = [("cache-control", "no-store")];
    let near = range(LAST_NEAR, LAST_NEAR + 100_000);
    let mut client = Client::connect(forebay.address()).await;
    let part = exchange(&mut client, &mut origin, ranged(&near), large(&no_store)).await;
    assert_eq!(cache_status(&part), NOT_STORED_MEMBER);
    check_part_of_large(part, LAST_NEAR, LAST_NEAR + 100_000).await;

    // Where an object is stale, one that may be far starts a fetch too.
    forebay.forget_unstored();
    store(&forebay, &mut origin, fresh("some text")).await;
    forebay.clock.advance(60);
    let answer = response(StatusCode::OK, &no_store, whole("some text"));
    let response = exchange(&mut client, &mut origin, ranged("bytes=-4"), answer).await;
    let member = "forebay; fwd=stale; fwd-status=200; detail=no-store";
    assert_eq!(cache_status(&response), member);
    let expected = (StatusCode::PARTIAL_CONTENT, "text".to_owned());
    assert_eq!(status_and_text(response).await, expected);

    for far in [&range(LAST_NEAR + 1, LAST_NEAR + 5), "bytes=-5"] {
        forebay.forget_unstored();
        store(&forebay, &mut origin, fresh("some text")).await;
        forebay.clock.advance(60);
        let logged = log::lines().len();
        let mut waiting = send_all(&forebay, [ranged(far)]).await;
        fetch(&mut origin).await.answer(large(&no_store));
        answer_pass(&mut origin, far).await;
        let response = waiting.remove(0).await.unwrap();
        let member = "forebay; fwd=stale; fwd-status=206; detail=status";
        check_pass(response, member).await;
        origin.got_nothing();
        assert!(object_files(forebay.dir.path()).is_empty());
        forebay.has_seen_all().await;
        let lines = requests_logged_after(logged);
        let is_miss = |line: &String| line.contains(r#"status=206 cache="miss" bytes=6 "#);
        assert!(lines.iter().any(is_miss), "{lines:#?}");
    }
}

#[tokio::test]
async fn the_connection_to_the_origin_is_closed_where_the_rest_of_a_body_is_not_read() {
    let mut origin = RawOrigin::start().await;
    let forebay = start_for(origin.address()).await;
    let head = "HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\n";
    let mut client = Client::connect(forebay.address()).await;
    let (response, exchange) = tokio::join!(client.send(ranged("bytes=5-7")), async {
        let exchange = origin.request().await;
        exchange.send(head).await;
        exchange
    });
    // The head is there before the part is.
    assert_eq!(response.headers()["content-range"], "bytes 5-7/100");
    exchange.send("som").await;
    exchange.send("e te").await;
    exchange.send("xt and more").await;
    let expected = (StatusCode::PARTIAL_CONTENT, "tex".to_owned());
    assert_eq!(status_and_text(response).await, expected);
    exchange.closed().await;

    forebay.forget_unstored();
    let (response, exchange) = tokio::join!(client.send(ranged("bytes=100-")), async {
        let exchange = origin.request().await;
        exchange.send(head).await;
        exchange
    });
    assert_eq!(response.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    status_and_text(response).await;
    exchange.closed().await;

    forebay.forget_unstored();
    let (response, ()) = tokio::join!(client.send(ranged("bytes=5-7")), async {
        let exchange = origin.request().await;
        exchange.send(head).await;
        exchange.send("some").await;
        exchange.close().await;
    });
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    assert!(client::body(response).await.is_err());
}

#[tokio::test]
async fn a_part_with_a_precondition_is_passed_as_it_came_whatever_is_stored() {
    for is_stored in [false, true] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        if is_stored {
            store(&forebay, &mut origin, fresh("some text")).await;
        }
        for precondition in [
            ("if-match", "\"a\""),
            ("if-unmodified-since", "Tue, 01 Dec 2026 10:00:00 GMT"),
        ] {
            let logged = log::lines().len();
            let lines = [
                ("range", "bytes=0-4"),
                precondition,
                ("if-range", "\"a\""),
                ("if-none-match", "\"b\""),
                ("accept-encoding", "gzip"),
                ("cookie", "a=1"),
            ];
            let request = with(&lines);
            let sent = request.headers().clone();
            let mut client = Client::connect(forebay.address()).await;
            let (response, ()) = tokio::join!(client.send(request), async {
                let exchange = origin.request().await;
                assert_eq!(exchange.request.headers, sent);
                exchange.answer(fresh("passed"));
            });
            let expected = "forebay; fwd=bypass; fwd-status=200; detail=precondition";
            assert_eq!(cache_status(&response), expected);
            assert_eq!(status_and_text(response).await.1, "passed");
            forebay.has_seen_all().await;
            let logged = requests_logged_after(logged);
            assert!(logged[0].contains(r#"cache="pass" bytes=6 "#), "{logged:?}");
        }
        let objects = object_files(forebay.dir.path()).len();
        assert_eq!(objects, usize::from(is_stored));
        let mut client = Client::connect(forebay.address()).await;
        let response = if is_stored {
            client.send(get("/")).await
        } else {
            exchange(&mut client, &mut origin, get("/"), fresh("some text")).await
        };
        assert_eq!(status_and_text(response).await.1, "some text");
        origin.got_nothing();
    }
}
