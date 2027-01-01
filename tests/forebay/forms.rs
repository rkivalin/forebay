use std::{fs, io::Read, os::unix::fs::MetadataExt, sync::LazyLock, time::Duration};

use brotli::Decompressor;
use forebay::{
    index::QuotaGroup,
    policy::{Coding, Key, ObjectId, Times},
    store::Head,
};
use http_body_util::{BodyExt, Full};
use hyper::{HeaderMap, Method, Request, Response, StatusCode, body::Incoming};
use tempfile::TempDir;

use crate::{
    Body, Forebay, TestClock, cache_status,
    client::{Client, body, status_and_text},
    exchange, get, headers, in_time, log, no_upstream, object_files, open_store,
    origin::Origin,
    passed, route_to, send_all, start_for, start_in, store, whole,
};

/// The headers of a request or of a response, each with its name.
type Lines = [(&'static str, &'static str)];

/// A text that forebay compresses.
pub static TEXT: LazyLock<String> = LazyLock::new(|| "some text\n".repeat(200));

/// Another of the same length.
static NEW_TEXT: LazyLock<String> = LazyLock::new(|| "new texts\n".repeat(200));

const MODIFIED: &str = "Mon, 30 Nov 2026 10:00:00 GMT";

/// The headers of a response that brings a text, but for the `Content-Length`.
const HEADERS: &Lines = &[
    (
        "cache-control",
        "max-age=60, stale-while-revalidate=30, stale-if-error=90",
    ),
    ("content-digest", "sha-256=:YQ==:"),
    ("content-md5", "YQ=="),
    ("content-type", "text/html; charset=utf-8"),
    ("date", "Tue, 01 Dec 2026 10:00:00 GMT"),
    ("digest", "sha-256=YQ=="),
    ("etag", "\"a\""),
    ("last-modified", MODIFIED),
    ("repr-digest", "sha-256=:YQ==:"),
    ("x-a", "1"),
];

/// The names of those that are of the bytes that the origin sent.
const DIGESTS: [&str; 4] = ["content-digest", "content-md5", "digest", "repr-digest"];

const HIT: &str = "forebay; hit; ttl=60";

const ACCEPTED: (&str, &str) = ("accept-encoding", "br");

/// A 200 with these headers and this text.
fn response(lines: &Lines, text: &'static str) -> Response<Body> {
    let mut response = Response::new(whole(text));
    response.headers_mut().extend(headers(lines));
    response
}

fn not_modified(lines: &Lines) -> Response<Body> {
    let mut response = response(lines, "");
    *response.status_mut() = StatusCode::NOT_MODIFIED;
    response
}

/// A request for `/` with these headers.
fn request(method: Method, lines: &Lines) -> Request<Body> {
    let mut request = get("/");
    *request.method_mut() = method;
    request.headers_mut().extend(headers(lines));
    request
}

async fn send(forebay: &Forebay, method: Method, lines: &Lines) -> Response<Incoming> {
    let mut client = Client::connect(forebay.address()).await;
    client.send(request(method, lines)).await
}

/// Starts forebay with an object for `/`, the text with these headers, which
/// has its Brotli form.
async fn start_with(origin: &mut Origin, lines: &Lines) -> Forebay {
    let forebay = start_for(origin.address()).await;
    store(&forebay, origin, response(lines, &TEXT)).await;
    in_time(forebay.server.forms_are_made()).await;
    assert_eq!(count_forms(&forebay), 2);
    forebay
}

/// The file of the one object of `forebay`.
pub fn object(forebay: &Forebay) -> Vec<u8> {
    let files = object_files(forebay.dir.path());
    assert_eq!(files.len(), 1);
    fs::read(&files[0]).unwrap()
}

/// How many forms the one object of `forebay` has, by the header of its file.
fn count_forms(forebay: &Forebay) -> u8 {
    object(forebay)[16]
}

/// The length of the second form of the one object of `forebay`, by the header
/// of its file.
fn brotli_length(forebay: &Forebay) -> u64 {
    u64::from_le_bytes(object(forebay)[27..35].try_into().unwrap())
}

/// These headers with an `Age`, a `Cache-Status`, a `Content-Length` and, unless
/// they have a `Vary`, that of an object that forebay compresses.
fn sent(mut lines: HeaderMap, age: u64, member: &str, length: u64) -> HeaderMap {
    lines.insert("age", age.into());
    lines.insert("cache-status", member.parse().unwrap());
    lines.insert("content-length", length.into());
    lines
        .entry("vary")
        .or_insert("Accept-Encoding".parse().unwrap());
    lines
}

/// The headers of the identity form of the text, whose response had `lines`.
fn of_identity(lines: &Lines, age: u64, member: &str) -> HeaderMap {
    let mut expected = sent(headers(lines), age, member, 2000);
    expected.insert("accept-ranges", "bytes".parse().unwrap());
    expected
}

/// The headers of the Brotli form of the one object of `forebay`, whose
/// response had `lines` and the `ETag` `"a"`.
fn of_brotli(forebay: &Forebay, lines: &Lines, age: u64, member: &str) -> HeaderMap {
    let mut expected = sent(headers(lines), age, member, brotli_length(forebay));
    for name in DIGESTS {
        expected.remove(name);
    }
    expected.extend(headers(&[("content-encoding", "br"), ("etag", "W/\"a\"")]));
    expected
}

/// The text of a 200 in the coding that it says it has.
pub async fn text(response: Response<Incoming>) -> String {
    assert_eq!(response.status(), StatusCode::OK);
    let is_brotli = match response.headers().get("content-encoding") {
        Some(coding) => {
            assert_eq!(coding, "br");
            true
        }
        None => false,
    };
    let length = response.headers()["content-length"].clone();
    let body = body(response).await.unwrap();
    assert_eq!(length, body.len().to_string());
    if !is_brotli {
        return String::from_utf8(body.to_vec()).unwrap();
    }
    let mut text = String::new();
    let mut decoder = Decompressor::new(&body[..], 4096);
    decoder.read_to_string(&mut text).unwrap();
    text
}

/// Checks that a GET and a HEAD for `/` with this `Accept-Encoding` get the text
/// with these headers.
async fn check_sent(forebay: &Forebay, encoding: Option<&'static str>, expected: &HeaderMap) {
    let line = encoding.map(|encoding| ("accept-encoding", encoding));
    let lines = line.as_slice();
    let get = send(forebay, Method::GET, lines).await;
    assert_eq!(get.headers(), expected, "{encoding:?}");
    assert_eq!(text(get).await, *TEXT, "{encoding:?}");
    let head = send(forebay, Method::HEAD, lines).await;
    assert_eq!(head.headers(), expected, "{encoding:?}");
    let expected = (StatusCode::OK, String::new());
    assert_eq!(status_and_text(head).await, expected, "{encoding:?}");
}

/// Checks that the object, whose response had the `HEADERS`, is fresh and is
/// sent in the Brotli form to a client that accepts it and in the identity form
/// to one that does not.
async fn check_both_forms(forebay: &Forebay) {
    let expected = of_brotli(forebay, HEADERS, 0, HIT);
    check_sent(forebay, Some("br"), &expected).await;
    check_sent(forebay, None, &of_identity(HEADERS, 0, HIT)).await;
}

#[tokio::test]
async fn a_client_gets_the_brotli_form_when_it_is_made_and_the_client_accepts_it() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut lines = HEADERS.to_vec();
    lines.push(("accept-ranges", "none"));
    let mut client = Client::connect(forebay.address()).await;
    let missed = exchange(
        &mut client,
        &mut origin,
        request(Method::GET, &[ACCEPTED]),
        response(&lines, &TEXT),
    )
    .await;
    let member = "forebay; fwd=uri-miss; fwd-status=200; stored";
    assert_eq!(*missed.headers(), of_identity(HEADERS, 0, member));
    assert_eq!(text(missed).await, *TEXT);

    forebay.no_fetch_runs().await;
    in_time(forebay.server.forms_are_made()).await;
    let expected = of_brotli(&forebay, HEADERS, 0, HIT);
    for encoding in ["br", "gzip, br;q=0.1", "*"] {
        check_sent(&forebay, Some(encoding), &expected).await;
    }
    let expected = of_identity(HEADERS, 0, HIT);
    for encoding in [None, Some("gzip"), Some("br;q=0"), Some("identity;q=0")] {
        check_sent(&forebay, encoding, &expected).await;
    }
    origin.got_nothing();
}

#[tokio::test]
async fn an_origin_that_names_accept_encoding_in_its_vary_has_it_there_once() {
    for vary in ["Accept-Encoding", "accept-encoding"] {
        let mut origin = Origin::start().await;
        let mut lines = HEADERS.to_vec();
        lines.push(("vary", vary));
        let forebay = start_with(&mut origin, &lines).await;
        let expected = of_brotli(&forebay, &lines, 0, HIT);
        assert_eq!(expected["vary"], vary);
        check_sent(&forebay, Some("br"), &expected).await;
        check_sent(&forebay, None, &of_identity(&lines, 0, HIT)).await;
    }
}

#[tokio::test]
async fn a_304_has_the_etag_of_the_form_that_the_client_would_get() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, HEADERS).await;
    for condition in [
        ("if-none-match", "\"a\""),
        ("if-none-match", "W/\"a\""),
        ("if-modified-since", MODIFIED),
    ] {
        for (lines, etag) in [
            (&[condition, ACCEPTED][..], "W/\"a\""),
            (&[condition, ("accept-encoding", "gzip")], "\"a\""),
            (&[condition], "\"a\""),
        ] {
            for method in [Method::GET, Method::HEAD] {
                let response = send(&forebay, method, lines).await;
                let expected = headers(&[
                    HEADERS[0],
                    ("age", "0"),
                    ("cache-status", HIT),
                    ("date", "Tue, 01 Dec 2026 10:00:00 GMT"),
                    ("etag", etag),
                    ("last-modified", MODIFIED),
                    ("vary", "Accept-Encoding"),
                ]);
                assert_eq!(*response.headers(), expected, "{lines:?}");
                let expected = (StatusCode::NOT_MODIFIED, String::new());
                assert_eq!(status_and_text(response).await, expected);
            }
        }
    }
    origin.got_nothing();
}

#[tokio::test]
async fn a_request_with_a_range_gets_the_identity_form() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, HEADERS).await;
    let range = ("range", "bytes=5-13");
    let whole = of_identity(HEADERS, 0, HIT);
    for lines in [
        &[ACCEPTED, range][..],
        &[ACCEPTED, range, ("if-range", "\"a\"")],
    ] {
        let response = send(&forebay, Method::GET, lines).await;
        let mut expected = whole.clone();
        expected.extend(headers(&[
            ("content-length", "9"),
            ("content-range", "bytes 5-13/2000"),
        ]));
        assert_eq!(*response.headers(), expected, "{lines:?}");
        let expected = (StatusCode::PARTIAL_CONTENT, "text\nsome".to_owned());
        assert_eq!(status_and_text(response).await, expected, "{lines:?}");
    }
    for lines in [
        &[ACCEPTED, range, ("if-range", "W/\"a\"")][..],
        &[ACCEPTED, range, ("if-range", MODIFIED)],
        &[ACCEPTED, ("range", "bytes=0-1,3-4")],
    ] {
        let response = send(&forebay, Method::GET, lines).await;
        assert_eq!(*response.headers(), whole, "{lines:?}");
        assert_eq!(text(response).await, *TEXT, "{lines:?}");
    }
    let response = send(&forebay, Method::HEAD, &[ACCEPTED, range]).await;
    assert_eq!(*response.headers(), whole);
    let expected = (StatusCode::OK, String::new());
    assert_eq!(status_and_text(response).await, expected);
    for tag in ["\"a\"", "W/\"a\""] {
        let lines = &[ACCEPTED, range, ("if-none-match", tag)];
        let response = send(&forebay, Method::GET, lines).await;
        assert_eq!(response.headers()["etag"], "\"a\"", "{tag}");
        assert_eq!(response.headers()["vary"], "Accept-Encoding", "{tag}");
        let expected = (StatusCode::NOT_MODIFIED, String::new());
        assert_eq!(status_and_text(response).await, expected, "{tag}");
    }
    let response = send(&forebay, Method::GET, &[ACCEPTED, ("range", "bytes=2000-")]).await;
    let expected = headers(&[
        ("cache-status", HIT),
        ("content-length", "0"),
        ("content-range", "bytes */2000"),
        ("date", "Tue, 01 Dec 2026 10:00:00 GMT"),
    ]);
    assert_eq!(*response.headers(), expected);
    assert_eq!(response.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    origin.got_nothing();
}

#[tokio::test]
async fn a_form_that_is_not_smaller_is_never_sent() {
    // The bytes of a linear congruential generator, which do not compress.
    let bytes: Vec<u8> = (0..2000)
        .scan(1_u32, |state, _| {
            *state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            Some((*state >> 24) as u8)
        })
        .collect();
    let lines = &[
        ("cache-control", "max-age=60"),
        ("content-type", "text/plain"),
        ("date", "Tue, 01 Dec 2026 10:00:00 GMT"),
        ("etag", "\"a\""),
    ];
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let answer = response(lines, "").map(|_| Full::from(bytes.clone()).boxed());
    let mut client = Client::connect(forebay.address()).await;
    let missed = exchange(&mut client, &mut origin, get("/"), answer).await;
    assert_eq!(body(missed).await.unwrap(), bytes);
    forebay.no_fetch_runs().await;
    in_time(forebay.server.forms_are_made()).await;
    assert_eq!(count_forms(&forebay), 2);
    assert!(brotli_length(&forebay) >= 2000);

    let response = send(&forebay, Method::GET, &[ACCEPTED]).await;
    assert_eq!(*response.headers(), of_identity(lines, 0, HIT));
    assert_eq!(body(response).await.unwrap(), bytes);
    origin.got_nothing();
}

#[tokio::test]
async fn an_object_that_forebay_does_not_compress_is_sent_as_it_came() {
    let png = ("content-type", "image/png");
    let html = ("content-type", "text/html");
    let max_age = ("cache-control", "max-age=60");
    let no_transform = ("cache-control", "max-age=60, no-transform");
    let vary = ("vary", "accept-encoding");
    for lines in [
        &[png, max_age][..],
        &[png, max_age, vary],
        &[html, no_transform],
        &[html, no_transform, vary],
    ] {
        let mut lines = lines.to_vec();
        lines.extend([
            ("content-md5", "YQ=="),
            ("date", "Tue, 01 Dec 2026 10:00:00 GMT"),
            ("etag", "\"a\""),
        ]);
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        store(&forebay, &mut origin, response(&lines, &TEXT)).await;
        in_time(forebay.server.forms_are_made()).await;
        assert_eq!(count_forms(&forebay), 1, "{lines:?}");
        let mut expected = of_identity(&lines, 0, HIT);
        if !lines.contains(&vary) {
            expected.remove("vary");
        }
        check_sent(&forebay, Some("br"), &expected).await;
        origin.got_nothing();
    }
}

#[tokio::test]
async fn an_object_that_a_304_refreshed_keeps_its_brotli_form() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, HEADERS).await;
    forebay.clock.advance(100);
    let requests = [
        request(Method::GET, &[ACCEPTED]),
        request(Method::HEAD, &[ACCEPTED]),
        request(Method::GET, &[]),
    ];
    let waiting = send_all(&forebay, requests).await;
    let exchange = origin.request().await;
    assert_eq!(exchange.request.headers["if-none-match"], "\"a\"");
    let new = [
        ("cache-control", "max-age=60"),
        ("date", "Tue, 01 Dec 2026 10:01:40 GMT"),
        ("x-a", "2"),
    ];
    exchange.answer(not_modified(&new));
    let mut lines = HEADERS.to_vec();
    for line in new {
        lines.retain(|(name, _)| *name != line.0);
        lines.push(line);
    }
    let joined = "forebay; fwd=stale; fwd-status=304; stored; collapsed";
    let started = "forebay; fwd=stale; fwd-status=304; stored";
    let expected = [
        (of_brotli(&forebay, &lines, 0, started), TEXT.as_str()),
        (of_brotli(&forebay, &lines, 0, joined), ""),
        (of_identity(&lines, 0, joined), TEXT.as_str()),
    ];
    for (response, (expected, expected_text)) in waiting.into_iter().zip(expected) {
        let response = response.await.unwrap();
        assert_eq!(*response.headers(), expected);
        if expected_text.is_empty() {
            assert_eq!(status_and_text(response).await.1, "");
        } else {
            assert_eq!(text(response).await, expected_text);
        }
    }

    forebay.no_fetch_runs().await;
    let expected = of_brotli(&forebay, &lines, 0, HIT);
    check_sent(&forebay, Some("br"), &expected).await;
    check_sent(&forebay, None, &of_identity(&lines, 0, HIT)).await;
    origin.got_nothing();
}

#[tokio::test]
async fn a_new_response_is_sent_as_it_comes_and_then_in_a_brotli_form_of_its_own() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, HEADERS).await;
    forebay.clock.advance(100);
    let mut waiting = send_all(&forebay, [request(Method::GET, &[ACCEPTED])]).await;
    let lines = &[
        ("cache-control", "max-age=60"),
        ("content-type", "text/html"),
        ("etag", "\"b\""),
    ];
    let exchange = origin.request().await;
    exchange.answer(response(lines, &NEW_TEXT));
    let new = waiting.remove(0).await.unwrap();
    assert!(!new.headers().contains_key("content-encoding"));
    assert_eq!(new.headers()["etag"], "\"b\"");
    assert_eq!(new.headers()["vary"], "Accept-Encoding");
    assert_eq!(text(new).await, *NEW_TEXT);

    forebay.no_fetch_runs().await;
    in_time(forebay.server.forms_are_made()).await;
    let new = send(&forebay, Method::GET, &[ACCEPTED]).await;
    assert_eq!(new.headers()["content-encoding"], "br");
    assert_eq!(new.headers()["etag"], "W/\"b\"");
    assert_eq!(cache_status(&new), HIT);
    assert_eq!(text(new).await, *NEW_TEXT);
    origin.got_nothing();
}

#[tokio::test]
async fn a_stale_object_is_sent_in_the_brotli_form_too() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, HEADERS).await;
    forebay.clock.advance(70);
    let member = "forebay; hit; ttl=-10; detail=stale-while-revalidate";
    let expected = of_brotli(&forebay, HEADERS, 70, member);
    check_sent(&forebay, Some("br"), &expected).await;

    // The fetch that these requests started fails while another waits for it.
    let exchange = origin.request().await;
    forebay.clock.advance(30);
    let mut waiting = send_all(&forebay, [request(Method::GET, &[ACCEPTED])]).await;
    let mut failure = response(&[], "down");
    *failure.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
    exchange.answer(failure);
    let failed = waiting.remove(0).await.unwrap();
    let member = "forebay; fwd=stale; fwd-status=503; collapsed; ttl=-40; detail=stale-if-error";
    let expected = of_brotli(&forebay, HEADERS, 100, member);
    assert_eq!(*failed.headers(), expected);
    assert_eq!(text(failed).await, *TEXT);

    forebay.no_fetch_runs().await;
    let member = "forebay; hit; ttl=-40; detail=stale-if-error";
    let expected = of_brotli(&forebay, HEADERS, 100, member);
    check_sent(&forebay, Some("br"), &expected).await;
    origin.got_nothing();
}

#[tokio::test]
async fn an_object_that_got_a_form_has_it_after_a_restart() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, HEADERS).await;
    check_both_forms(&forebay).await;
    let file = |forebay: &Forebay| {
        let files = object_files(forebay.dir.path());
        assert_eq!(files.len(), 1);
        fs::metadata(&files[0]).unwrap().ino()
    };
    let before = file(&forebay);

    let forebay = forebay.restart(&route_to(origin.address())).await;
    in_time(forebay.server.forms_are_made()).await;
    assert_eq!(file(&forebay), before, "the object is written again");
    check_both_forms(&forebay).await;
    origin.got_nothing();
}

#[tokio::test]
async fn an_object_that_a_start_finds_without_a_form_gets_it() {
    let (dir, clock) = (TempDir::new().unwrap(), TestClock::new());
    let now = clock.now();
    let store = open_store(dir.path(), u64::MAX, now);
    let later = now + Duration::from_secs(60);
    let mut lines = headers(HEADERS);
    lines.extend(headers(&[("content-length", "2000")]));
    let head = Head {
        times: Times {
            born: now,
            fresh: later,
            while_revalidate: later,
            if_error: later,
            keep: later,
        },
        status: StatusCode::OK,
        headers: lines,
    };
    let id = ObjectId::without_names(Key::new("www.example.com", "/"));
    let mut writer = store.write(&id, head, Coding::Identity).await.unwrap();
    writer.write(TEXT.as_str().into()).await.unwrap();
    writer.end(now, QuotaGroup::default).await.unwrap();
    store.close().await;

    let (_socket, upstream) = no_upstream();
    let forebay = start_in(dir, clock, &route_to(upstream)).await;
    in_time(forebay.server.forms_are_made()).await;
    assert_eq!(count_forms(&forebay), 2);
    check_both_forms(&forebay).await;
}

#[tokio::test]
async fn a_line_of_the_log_names_the_coding_of_the_form_that_was_sent() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, HEADERS).await;
    forebay.has_seen_all().await;
    let logged = log::lines().len();
    for (method, lines) in [
        (Method::GET, &[ACCEPTED][..]),
        (Method::HEAD, &[ACCEPTED]),
        (Method::GET, &[]),
        (Method::GET, &[ACCEPTED, ("range", "bytes=0-8")]),
        (Method::GET, &[ACCEPTED, ("if-none-match", "\"a\"")]),
    ] {
        body(send(&forebay, method, lines).await).await.unwrap();
    }
    let mut client = Client::connect(forebay.address()).await;
    let answer = response(&[("content-encoding", "br")], "some text");
    let response = exchange(&mut client, &mut origin, passed("/"), answer).await;
    status_and_text(response).await;
    let length = brotli_length(&forebay);
    forebay.shutdown().await;

    let lines = log::lines().split_off(logged);
    let expected = [
        format!(r#"method="GET" status=200 cache="hit" coding="br" bytes={length} "#),
        r#"method="HEAD" status=200 cache="hit" coding="br" bytes=0 "#.to_owned(),
        r#"method="GET" status=200 cache="hit" bytes=2000 "#.to_owned(),
        r#"method="GET" status=206 cache="hit" bytes=9 "#.to_owned(),
        r#"method="GET" status=304 cache="hit" bytes=0 "#.to_owned(),
        r#"method="GET" status=200 cache="pass" bytes=9 "#.to_owned(),
    ];
    let lines: Vec<_> = lines
        .iter()
        .filter(|line| line.contains("method="))
        .map(|line| line.replace(r#"host="www.example.com" path="/" "#, ""))
        .collect();
    assert_eq!(lines.len(), expected.len(), "{lines:#?}");
    for (line, expected) in lines.iter().zip(expected) {
        assert!(line.contains(&expected), "{expected} is not in {line}");
    }
}
