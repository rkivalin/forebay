//! Responses that the origin sends with a content coding. No body here is of
//! the coding that it says it has, so that forebay makes no identity form of it:
//! `identity.rs` has those that are.

use std::panic::Location;

use hyper::{HeaderMap, Method, Request, Response, StatusCode, body::Incoming, http::request};
use tokio::task::JoinHandle;

use crate::{
    Body, Forebay, cache_status,
    client::{Client, part, status_and_text},
    exchange, fresh, get, headers, log, no_upstream, object_files,
    origin::{Exchange, Origin},
    route_to, send_all, start, start_for,
    timeouts::move_time,
    whole,
};

/// The headers of a request or of a response, each with its name.
pub type Lines = [(&'static str, &'static str)];

pub const MODIFIED: &str = "Mon, 30 Nov 2026 10:00:00 GMT";

/// The headers of a response with gzip but for the `Content-Length`.
const IN_GZIP: &Lines = &[
    ("cache-control", "max-age=60"),
    ("content-encoding", "gzip"),
    ("content-type", "text/html"),
    ("date", "Tue, 01 Dec 2026 10:00:00 GMT"),
    ("etag", "\"a\""),
    ("last-modified", MODIFIED),
    ("repr-digest", "sha-256=:YQ==:"),
];

pub const GZIP: (&str, &str) = ("accept-encoding", "gzip");
pub const BROTLI: (&str, &str) = ("accept-encoding", "br");

pub const HIT: &str = "forebay; hit; ttl=60";
pub const PASSED: &str = "forebay; fwd=vary-miss; fwd-status=200";

/// `lines` with these in place of those of the same name.
pub fn with(lines: &Lines, others: &Lines) -> Vec<(&'static str, &'static str)> {
    let is_kept = |line: &&(&str, &str)| others.iter().all(|other| other.0 != line.0);
    let kept = lines.iter().filter(is_kept);
    kept.chain(others).copied().collect()
}

fn response(status: u16, lines: &Lines, text: &'static str) -> Response<Body> {
    let mut response = Response::new(whole(text));
    *response.status_mut() = StatusCode::from_u16(status).unwrap();
    response.headers_mut().extend(headers(lines));
    response
}

/// A request for `/` with these headers.
pub fn request(method: Method, lines: &Lines) -> Request<Body> {
    let mut request = get("/");
    *request.method_mut() = method;
    request.headers_mut().extend(headers(lines));
    request
}

pub fn asks(lines: &Lines) -> Request<Body> {
    request(Method::GET, lines)
}

pub async fn send(forebay: &Forebay, request: Request<Body>) -> Response<Incoming> {
    Client::connect(forebay.address()).await.send(request).await
}

/// Has the object for `/` be the text `old`, with these headers, that a client
/// has asked for that accepts gzip.
async fn store(forebay: &Forebay, origin: &mut Origin, lines: &Lines) {
    let mut client = Client::connect(forebay.address()).await;
    let answer = response(200, lines, "old");
    let stored = exchange(&mut client, origin, asks(&[GZIP]), answer).await;
    assert!(cache_status(&stored).ends_with("; stored"));
    status_and_text(stored).await;
    forebay.no_fetch_runs().await;
}

/// Starts forebay with such an object.
async fn start_with(origin: &mut Origin, lines: &Lines) -> Forebay {
    let forebay = start_for(origin.address()).await;
    store(&forebay, origin, lines).await;
    forebay
}

/// Checks that `response` has the text and this member of `Cache-Status`.
#[track_caller]
fn check(response: Response<Incoming>, member: &str, text: &str) -> impl Future<Output = ()> {
    assert_eq!(cache_status(&response), member);
    let caller = Location::caller();
    async move {
        let got = status_and_text(response).await.1;
        assert_eq!(got, text, "for {caller}");
    }
}

/// Checks that a client that accepts gzip gets the old object from the store.
async fn check_stays(forebay: &Forebay, member: &str) {
    let hit = send(forebay, asks(&[GZIP])).await;
    assert_eq!(hit.headers()["content-encoding"], "gzip");
    check(hit, member, "old").await;
    assert_eq!(object_files(forebay.dir.path()).len(), 1);
}

/// Has the next request that the origin gets be a pass with these headers of
/// the client, and gives it.
pub async fn pass(origin: &mut Origin, lines: &Lines) -> Exchange {
    let exchange = origin.request().await;
    let mut expected = headers(&[("host", "www.example.com")]);
    expected.extend(headers(lines));
    assert_eq!(exchange.request.headers, expected);
    exchange
}

pub fn is_revalidation(request: &request::Parts) -> bool {
    request.headers.get("if-none-match") == Some(&"\"a\"".parse().unwrap())
}

#[tokio::test]
async fn a_fetch_asks_for_the_codings_that_its_client_accepts() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let cases: &[(&Lines, &str)] = &[
        (&[], "identity"),
        (&[GZIP], "gzip"),
        (&[BROTLI], "br"),
        (&[("accept-encoding", "gzip, br")], "br, gzip"),
        (&[BROTLI, GZIP], "br, gzip"),
        (&[("accept-encoding", "*")], "br, gzip"),
        (&[("accept-encoding", "br;q=0, gzip")], "gzip"),
        (&[("accept-encoding", "zstd")], "identity"),
        (&[GZIP, ("range", "bytes=0-1")], "identity"),
    ];
    for &(lines, expected) in cases {
        let mut client = Client::connect(forebay.address()).await;
        let (response, ()) = tokio::join!(client.send(asks(lines)), async {
            let fetch = origin.request().await;
            let asked = fetch.request.headers.get_all("accept-encoding");
            assert_eq!(asked.iter().collect::<Vec<_>>(), [expected], "{lines:?}");
            assert!(!fetch.request.headers.contains_key("range"));
            fetch.answer(response(200, &[], "some text"));
        });
        status_and_text(response).await;
        forebay.no_fetch_runs().await;
        forebay.forget_unstored();
    }
}

#[tokio::test]
async fn a_revalidation_asks_for_the_codings_of_the_client_that_starts_it() {
    for (lines, expected) in [(&[BROTLI][..], "br"), (&[], "identity"), (&[GZIP], "gzip")] {
        let mut origin = Origin::start().await;
        let forebay = start_with(&mut origin, IN_GZIP).await;
        forebay.clock.advance(60);
        let _waiting = send_all(&forebay, [asks(lines)]).await;
        let fetch = origin.request().await;
        assert!(is_revalidation(&fetch.request));
        assert_eq!(fetch.request.headers["accept-encoding"], expected);
    }
}

#[tokio::test]
async fn a_response_with_a_coding_is_stored_as_it_came_and_sent_so() {
    for (accepted, coding) in [(GZIP, "gzip"), (BROTLI, "br"), (GZIP, "GZIP")] {
        for vary in [&[][..], &[("vary", "accept-encoding")]] {
            let mut origin = Origin::start().await;
            let forebay = start_for(origin.address()).await;
            let others = [
                ("content-encoding", coding),
                ("content-length", "9"),
                // It is of a type that forebay does not compress.
                ("content-type", "image/x-icon"),
            ];
            let lines = with(IN_GZIP, &[&others, vary].concat());
            let expected = |member: &str| {
                let mut expected = headers(&lines);
                expected.insert("age", "0".parse().unwrap());
                expected.insert("cache-status", member.parse().unwrap());
                if vary.is_empty() {
                    expected.insert("vary", "Accept-Encoding".parse().unwrap());
                }
                expected
            };

            let mut waiting = send_all(&forebay, [asks(&[accepted])]).await;
            let mut head = Response::new(());
            head.headers_mut().extend(headers(&lines));
            head.headers_mut()
                .extend(headers(&[("accept-ranges", "bytes")]));
            let mut body = origin.request().await.answer_in_parts(head);
            body.send_data("some ".into()).await.unwrap();
            let mut first = waiting.remove(0).await.unwrap();
            let stored = "forebay; fwd=uri-miss; fwd-status=200; stored";
            assert_eq!(*first.headers(), expected(stored));
            assert_eq!(part(&mut first).await, "some ");
            let second = send(&forebay, asks(&[accepted])).await;
            let joined = "forebay; fwd=uri-miss; fwd-status=200; stored; collapsed";
            assert_eq!(*second.headers(), expected(joined));
            body.send_data("text".into()).await.unwrap();
            drop(body);
            assert_eq!(status_and_text(first).await.1, "text");
            assert_eq!(status_and_text(second).await.1, "some text");

            forebay.no_fetch_runs().await;
            for (method, text) in [(Method::GET, "some text"), (Method::HEAD, "")] {
                let hit = send(&forebay, request(method, &[accepted])).await;
                assert_eq!(*hit.headers(), expected(HIT));
                let expected = (StatusCode::OK, text.to_owned());
                assert_eq!(status_and_text(hit).await, expected);
            }
            for condition in [
                ("if-none-match", "W/\"a\""),
                ("if-modified-since", MODIFIED),
            ] {
                let hit = send(&forebay, asks(&[accepted, condition])).await;
                assert_eq!(hit.status(), StatusCode::NOT_MODIFIED);
                assert_eq!(hit.headers()["etag"], "\"a\"");
                assert_eq!(hit.headers()["vary"], expected(HIT)["vary"]);
            }
            origin.got_nothing();
        }
    }
}

#[tokio::test]
async fn a_client_that_no_form_answers_is_passed_as_it_came_and_nothing_is_stored() {
    let mut origin = Origin::start().await;
    // It may never have another form.
    let no_transform = ("cache-control", "max-age=60, no-transform");
    let forebay = start_with(&mut origin, &with(IN_GZIP, &[no_transform])).await;
    forebay.has_seen_all().await;
    let logged = log::lines().len();
    let cases: [&Lines; 7] = [
        &[],
        &[("accept-encoding", "identity"), ("cookie", "a=1")],
        &[BROTLI],
        &[("accept-encoding", "gzip;q=0, *")],
        &[("if-none-match", "\"a\"")],
        &[BROTLI, ("if-modified-since", MODIFIED)],
        &[],
    ];
    for lines in cases {
        for (method, text) in [(Method::GET, "new"), (Method::HEAD, "")] {
            let mut client = Client::connect(forebay.address()).await;
            let request = request(method.clone(), lines);
            let (response, ()) = tokio::join!(client.send(request), async {
                let exchange = pass(&mut origin, lines).await;
                assert_eq!(exchange.request.method, method);
                let max_age = [("cache-control", "max-age=60"), ("etag", "\"b\"")];
                exchange.answer(response(200, &max_age, "new"));
            });
            assert_eq!(response.headers()["etag"], "\"b\"");
            assert!(!response.headers().contains_key("age"));
            assert!(!response.headers().contains_key("vary"));
            check(response, PASSED, text).await;
        }
    }
    let mut client = Client::connect(forebay.address()).await;
    let matches = asks(&[("if-none-match", "\"a\"")]);
    let answer = response(304, &[("etag", "\"c\"")], "");
    let passed = exchange(&mut client, &mut origin, matches, answer).await;
    assert_eq!(passed.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(passed.headers()["etag"], "\"c\"");
    check(passed, "forebay; fwd=vary-miss; fwd-status=304", "").await;
    forebay.has_seen_all().await;
    let lines = log::lines().split_off(logged);
    let lines: Vec<_> = lines
        .iter()
        .filter(|line| line.contains("path=\"/\""))
        .collect();
    assert_eq!(lines.len(), 15, "{lines:#?}");
    for line in lines {
        assert!(line.contains(" cache=\"miss\" bytes="), "{line}");
        let upstream = format!("upstream=\"{}\"", origin.address());
        assert!(line.contains(&upstream), "{line}");
    }
    check_stays(&forebay, HIT).await;
    origin.got_nothing();
}

#[tokio::test]
async fn a_client_that_the_form_of_a_running_fetch_does_not_answer_is_passed() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let range = ("range", "bytes=0-1");
    let requests = [asks(&[GZIP]), asks(&[BROTLI]), asks(&[GZIP, range])];
    let mut waiting = send_all(&forebay, requests).await;
    let mut head = Response::new(());
    head.headers_mut().extend(headers(IN_GZIP));
    let mut body = origin.request().await.answer_in_parts(head);
    // The others have waited for its head.
    let mut codings = Vec::new();
    for _ in 0..2 {
        let exchange = origin.request().await;
        codings.push(exchange.request.headers["accept-encoding"].clone());
        exchange.answer(response(200, &[("cache-control", "max-age=60")], "new"));
    }
    codings.sort();
    assert_eq!(codings, ["br", "identity"]);
    for _ in 0..2 {
        let passed = waiting.pop().unwrap().await.unwrap();
        check(passed, PASSED, "new").await;
    }
    // This one comes while the file is written.
    let mut client = Client::connect(forebay.address()).await;
    let answer = response(200, &[], "new");
    let passed = exchange(&mut client, &mut origin, asks(&[]), answer).await;
    check(passed, PASSED, "new").await;

    body.send_data("old".into()).await.unwrap();
    drop(body);
    let first = waiting.remove(0).await.unwrap();
    let stored = "forebay; fwd=uri-miss; fwd-status=200; stored";
    check(first, stored, "old").await;
    forebay.no_fetch_runs().await;
    check_stays(&forebay, HIT).await;
    origin.got_nothing();
}

#[tokio::test]
async fn a_client_that_no_form_of_a_stale_object_answers_is_passed_and_starts_the_revalidation() {
    let mut origin = Origin::start().await;
    let times = ("cache-control", "max-age=60, stale-while-revalidate=30");
    let forebay = start_with(&mut origin, &with(IN_GZIP, &[times])).await;
    forebay.clock.advance(70);
    let mut waiting = send_all(&forebay, [asks(&[BROTLI])]).await;
    // They reach the origin in any order.
    let mut exchanges = [origin.request().await, origin.request().await];
    exchanges.sort_by_key(|exchange| !is_revalidation(&exchange.request));
    let [revalidation, pass] = exchanges;
    assert!(is_revalidation(&revalidation.request));
    assert_eq!(revalidation.request.headers["accept-encoding"], "br");
    let expected = headers(&[("host", "www.example.com"), BROTLI]);
    assert_eq!(pass.request.headers, expected);
    pass.answer(response(200, &[times], "new"));
    check(waiting.remove(0).await.unwrap(), PASSED, "new").await;

    // The next one is passed too, and the fetch that runs is enough.
    let mut client = Client::connect(forebay.address()).await;
    let answer = response(200, &[], "new");
    let passed = exchange(&mut client, &mut origin, asks(&[]), answer).await;
    check(passed, PASSED, "new").await;
    origin.got_nothing();
    let stale = "forebay; hit; ttl=-10; detail=stale-while-revalidate";
    check_stays(&forebay, stale).await;
    revalidation.answer(response(304, &[], ""));
    forebay.no_fetch_runs().await;
    check_stays(&forebay, HIT).await;
    origin.got_nothing();
}

#[tokio::test]
async fn a_coding_that_the_fetch_did_not_ask_for_goes_to_its_client_as_it_came() {
    let coding = |coding| ("content-encoding", coding);
    let range = ("range", "bytes=0-1");
    for (lines, codings) in [
        (&[][..], &[coding("gzip")][..]),
        (&[GZIP, range], &[coding("gzip")]),
        (&[GZIP], &[coding("br")]),
        (&[GZIP], &[coding("x-gzip")]),
        (&[GZIP], &[coding("deflate")]),
        (&[GZIP], &[coding("gzip, br")]),
        (&[GZIP], &[coding("gzip"), coding("gzip")]),
    ] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        let codings = [codings, &[("content-length", "9")]].concat();
        let sent = with(IN_GZIP, &codings);
        let mut client = Client::connect(forebay.address()).await;
        let answer = response(200, &sent, "some text");
        let got = exchange(&mut client, &mut origin, asks(lines), answer).await;
        let member = "forebay; fwd=uri-miss; fwd-status=200; detail=content-encoding";
        let mut expected = headers(&sent);
        expected.insert("cache-status", member.parse().unwrap());
        assert_eq!(*got.headers(), expected, "{lines:?}");
        let expected = (StatusCode::OK, "some text".to_owned());
        assert_eq!(status_and_text(got).await, expected, "{lines:?}");
        forebay.no_fetch_runs().await;
        assert!(object_files(forebay.dir.path()).is_empty(), "{codings:?}");
    }
}

#[tokio::test]
async fn a_response_says_the_same_of_itself_to_the_fetch_and_to_a_pass() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    for (coding, detail) in [("gzip", "no-lifetime"), ("br", "content-encoding")] {
        let range = ("range", "bytes=0-1");
        let requests = [
            asks(&[GZIP]),
            asks(&[GZIP]),
            // It is passed with its codings and gets the whole.
            request(Method::HEAD, &[GZIP, range]),
        ];
        forebay.forget_unstored();
        // An object that is stale has the HEAD wait too.
        crate::store(&forebay, &mut origin, fresh("stale")).await;
        forebay.clock.advance(60);
        let waiting = send_all(&forebay, requests).await;
        for _ in 0..3 {
            let answer = response(200, &[("content-encoding", coding)], "some text");
            origin.request().await.answer(answer);
        }
        for got in waiting {
            let member = format!("forebay; fwd=stale; fwd-status=200; detail={detail}");
            assert_eq!(cache_status(&got.await.unwrap()), member);
        }
    }
}

#[tokio::test]
async fn a_304_with_the_tag_of_another_strength_keeps_the_form_and_its_headers() {
    for (own, other) in [("W/\"a\"", "\"a\""), ("\"a\"", "W/\"a\"")] {
        for started_by in [GZIP, BROTLI] {
            let mut origin = Origin::start().await;
            let forebay = start_with(&mut origin, &with(IN_GZIP, &[("etag", own)])).await;
            forebay.clock.advance(60);
            let mut waiting = send_all(&forebay, [asks(&[started_by]), asks(&[GZIP])]).await;
            let fetch = origin.request().await;
            assert_eq!(fetch.request.headers["if-none-match"], own);
            let new = [
                ("content-encoding", "br"),
                ("content-md5", "Yg=="),
                ("date", "Tue, 01 Dec 2026 10:01:00 GMT"),
                ("etag", other),
                ("repr-digest", "sha-256=:Yg==:"),
                ("x-a", "1"),
            ];
            fetch.answer(response(304, &new, ""));
            if started_by == BROTLI {
                let answer = response(200, &[], "new");
                pass(&mut origin, &[BROTLI]).await.answer(answer);
            }
            let joined = waiting.pop().unwrap().await.unwrap();
            let expected = |member: &str| -> HeaderMap {
                headers(&with(
                    IN_GZIP,
                    &[
                        ("date", "Tue, 01 Dec 2026 10:01:00 GMT"),
                        ("etag", own),
                        ("x-a", "1"),
                        ("age", "0"),
                        ("content-length", "3"),
                        ("vary", "Accept-Encoding"),
                        ("cache-status", member.to_owned().leak()),
                    ],
                ))
            };
            let member = "forebay; fwd=stale; fwd-status=304; stored; collapsed";
            assert_eq!(*joined.headers(), expected(member), "{own}");
            assert_eq!(status_and_text(joined).await.1, "old");
            let started = waiting.pop().unwrap().await.unwrap();
            if started_by == GZIP {
                let member = "forebay; fwd=stale; fwd-status=304; stored";
                check(started, member, "old").await;
            } else {
                check(started, PASSED, "new").await;
            }
            forebay.no_fetch_runs().await;
            let hit = send(&forebay, asks(&[GZIP])).await;
            assert_eq!(*hit.headers(), expected(HIT), "{own}");
            assert_eq!(status_and_text(hit).await.1, "old");
            origin.got_nothing();
        }
    }
}

#[tokio::test]
async fn a_304_with_another_tag_removes_an_object_with_a_coding_and_everyone_passes() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, IN_GZIP).await;
    forebay.clock.advance(60);
    let waiting = send_all(&forebay, [asks(&[GZIP]), asks(&[])]).await;
    let answer = response(304, &[("etag", "\"b\"")], "");
    origin.request().await.answer(answer);
    for _ in 0..2 {
        let pass = origin.request().await;
        assert!(!is_revalidation(&pass.request));
        pass.answer(response(200, &[("cache-control", "max-age=60")], "new"));
    }
    for response in waiting {
        let member = "forebay; fwd=stale; fwd-status=200";
        check(response.await.unwrap(), member, "new").await;
    }
    assert!(object_files(forebay.dir.path()).is_empty());
}

#[tokio::test]
async fn a_response_with_another_coding_to_a_revalidation_replaces_the_object() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, IN_GZIP).await;
    forebay.clock.advance(60);
    let requests = [
        request(Method::HEAD, &[BROTLI]),
        request(Method::HEAD, &[GZIP]),
        asks(&[BROTLI]),
    ];
    let mut waiting = send_all(&forebay, requests).await;
    let others = [
        ("content-encoding", "br"),
        ("date", "Tue, 01 Dec 2026 10:01:00 GMT"),
        ("etag", "\"a-br\""),
    ];
    let answer = response(200, &with(IN_GZIP, &others), "new");
    origin.request().await.answer(answer);
    let exchange = pass(&mut origin, &[GZIP]).await;
    assert_eq!(exchange.request.method, Method::HEAD);
    exchange.answer(response(200, &[], ""));
    let member = "forebay; fwd=stale; fwd-status=200; stored";
    let joined = format!("{member}; collapsed");
    for (member, text) in [(&joined[..], "new"), (PASSED, ""), (member, "")] {
        check(waiting.pop().unwrap().await.unwrap(), member, text).await;
    }
    forebay.no_fetch_runs().await;
    let hit = send(&forebay, asks(&[BROTLI])).await;
    assert_eq!(hit.headers()["content-encoding"], "br");
    assert_eq!(hit.headers()["etag"], "\"a-br\"");
    check(hit, HIT, "new").await;
    assert_eq!(object_files(forebay.dir.path()).len(), 1);
    origin.got_nothing();
}

/// The times of an object that may be served when a fetch fails.
const IF_ERROR: (&str, &str) = ("cache-control", "max-age=60, stale-if-error=300");

/// Starts forebay with one object, which is stale and may be served when a
/// fetch fails, and with a route that has these keys too.
async fn start_with_stale(origin: &mut Origin, keys: &str) -> Forebay {
    let route = format!("route = [{{ upstream = \"{}\"{keys} }}]", origin.address());
    let forebay = start(&route).await;
    store(&forebay, origin, &with(IN_GZIP, &[IF_ERROR])).await;
    forebay.clock.advance(60);
    forebay
}

/// Requests of which the object of `start_with_stale` answers the ones and not
/// the others, once with one of these as the first and once with one of those.
/// Each is there with whether it is answered.
fn answered_and_not() -> [Vec<(Request<Body>, bool)>; 2] {
    let answered = || (asks(&[GZIP]), true);
    let unanswered = || (asks(&[]), false);
    [
        vec![answered(), unanswered(), answered()],
        vec![unanswered(), answered(), unanswered()],
    ]
}

#[tokio::test]
async fn a_503_goes_to_the_client_that_started_the_fetch_if_no_form_answers_it() {
    for requests in answered_and_not() {
        let mut origin = Origin::start().await;
        let forebay = start_with_stale(&mut origin, "").await;
        let (requests, answered): (Vec<_>, Vec<_>) = requests.into_iter().unzip();
        let waiting = send_all(&forebay, requests).await;
        let fetch = origin.request().await;
        assert!(is_revalidation(&fetch.request));
        fetch.answer(response(503, &[], "down"));
        // The one who did not start it and whom none answers.
        let answer = response(200, &[], "new");
        pass(&mut origin, &[]).await.answer(answer);
        for (at, (response, is_answered)) in waiting.into_iter().zip(answered).enumerate() {
            let response = response.await.unwrap();
            let joined = if at == 0 { "" } else { "; collapsed" };
            let status = response.status();
            if is_answered {
                let member = format!(
                    "forebay; fwd=stale; fwd-status=503{joined}; ttl=0; detail=stale-if-error"
                );
                check(response, &member, "old").await;
                assert_eq!(status, 200);
            } else if at == 0 {
                check(response, "forebay; fwd=stale; fwd-status=503", "down").await;
                assert_eq!(status, 503);
            } else {
                check(response, PASSED, "new").await;
                assert_eq!(status, 200);
            }
        }
        origin.got_nothing();
        assert_eq!(object_files(forebay.dir.path()).len(), 1);
    }
}

/// Checks that those who are answered get the old object, and the others a
/// response of forebay with this status.
async fn check_without_response(
    waiting: Vec<JoinHandle<Response<Incoming>>>,
    answered: Vec<bool>,
    status: u16,
) {
    for (at, (response, is_answered)) in waiting.into_iter().zip(answered).enumerate() {
        let response = response.await.unwrap();
        if is_answered {
            let joined = if at == 0 { "" } else { "; collapsed" };
            let member = format!("forebay; fwd=stale{joined}; ttl=0; detail=stale-if-error");
            check(response, &member, "old").await;
        } else {
            assert_eq!(response.status(), status);
            assert_eq!(cache_status(&response), "");
        }
    }
}

#[tokio::test]
async fn a_client_that_no_form_answers_learns_that_no_response_came() {
    for requests in answered_and_not() {
        let mut origin = Origin::start().await;
        let forebay = start_with_stale(&mut origin, "").await;
        let (requests, answered): (Vec<_>, Vec<_>) = requests.into_iter().unzip();
        let waiting = send_all(&forebay, requests).await;
        // It is sent once more.
        drop(origin.request().await);
        drop(origin.request().await);
        check_without_response(waiting, answered, 502).await;
        origin.got_nothing();
    }
    for requests in answered_and_not() {
        let mut origin = Origin::start().await;
        let forebay = start_with_stale(&mut origin, ", head_timeout = \"6s\"").await;
        let (requests, answered): (Vec<_>, Vec<_>) = requests.into_iter().unzip();
        let waiting = send_all(&forebay, requests).await;
        let _fetch = origin.request().await;
        move_time(6).await;
        check_without_response(waiting, answered, 504).await;
    }
    for (request, _) in answered_and_not().map(|mut requests| requests.remove(0)) {
        let mut origin = Origin::start().await;
        let forebay = start_with_stale(&mut origin, "").await;
        let (_socket, upstream) = no_upstream();
        forebay.reload(&route_to(upstream));
        let is_answered = request.headers().contains_key("accept-encoding");
        let response = send(&forebay, request).await;
        assert_eq!(response.status(), if is_answered { 200 } else { 502 });
    }
}

#[tokio::test]
async fn a_client_that_no_form_answers_waits_on_while_the_fetch_is_late() {
    for has_response in [true, false] {
        for requests in answered_and_not() {
            let mut origin = Origin::start().await;
            let forebay = start_with_stale(&mut origin, "").await;
            let (requests, answered): (Vec<_>, Vec<_>) = requests.into_iter().unzip();
            let waiting = send_all(&forebay, requests).await;
            let fetch = origin.request().await;
            move_time(15).await;
            let mut late = Vec::new();
            for (at, (response, is_answered)) in waiting.into_iter().zip(answered).enumerate() {
                let joined = if at == 0 { "" } else { "; collapsed" };
                if is_answered {
                    let member =
                        format!("forebay; fwd=stale{joined}; ttl=0; detail=stale-if-error");
                    check(response.await.unwrap(), &member, "old").await;
                } else {
                    late.push((response, joined));
                }
            }
            // One that comes now waits too.
            let mut more = send_all(&forebay, [asks(&[])]).await;
            late.push((more.remove(0), "; collapsed"));
            assert!(late.iter().all(|(response, _)| !response.is_finished()));
            origin.got_nothing();
            if has_response {
                let max_age = [("cache-control", "max-age=60")];
                fetch.answer(response(200, &max_age, "new"));
            } else {
                move_time(45).await;
            }
            for (response, joined) in late {
                let response = response.await.unwrap();
                if has_response {
                    let member = format!("forebay; fwd=stale; fwd-status=200; stored{joined}");
                    check(response, &member, "new").await;
                } else {
                    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
                }
            }
            origin.got_nothing();
        }
    }
}

#[tokio::test]
async fn a_failure_holds_back_no_fetch_for_a_client_that_no_form_answers() {
    for times in [
        "max-age=60, stale-if-error=300",
        "max-age=60, stale-if-error=300, stale-while-revalidate=300",
    ] {
        let mut origin = Origin::start().await;
        let forebay = start_with(&mut origin, &with(IN_GZIP, &[("cache-control", times)])).await;
        forebay.clock.advance(60);
        let mut waiting = send_all(&forebay, [asks(&[GZIP])]).await;
        origin.request().await.answer(response(503, &[], "down"));
        status_and_text(waiting.remove(0).await.unwrap()).await;
        forebay.no_fetch_runs().await;
        forebay.clock.advance(9);

        let hit = send(&forebay, asks(&[GZIP])).await;
        assert!(cache_status(&hit).starts_with("forebay; hit; ttl=-9; "));
        status_and_text(hit).await;
        origin.got_nothing();
        // As without an object, a HEAD and a part that begins late are passed.
        let range = ("range", "bytes=-1");
        for (request, detail) in [
            (request(Method::HEAD, &[]), ""),
            (asks(&[range]), "; detail=range"),
        ] {
            let mut client = Client::connect(forebay.address()).await;
            let answer = response(200, &[], "");
            let passed = exchange(&mut client, &mut origin, request, answer).await;
            assert_eq!(cache_status(&passed), format!("{PASSED}{detail}"));
            assert_eq!(forebay.server.running_fetches(), 0);
        }
        // Each reads the object before it starts the fetch or joins it.
        let mut waiting = send_all(&forebay, [asks(&[])]).await;
        let fetch = origin.request().await;
        assert!(is_revalidation(&fetch.request));
        waiting.extend(send_all(&forebay, [asks(&[BROTLI])]).await);
        // While it runs and is late, there is no file for the part either.
        move_time(15).await;
        forebay.has_seen_all().await;
        let mut client = Client::connect(forebay.address()).await;
        let answer = response(200, &[], "");
        let passed = exchange(&mut client, &mut origin, asks(&[range]), answer).await;
        assert_eq!(cache_status(&passed), format!("{PASSED}; detail=range"));

        let mut head = Response::new(());
        let max_age = headers(&[("cache-control", "max-age=60")]);
        head.headers_mut().extend(max_age);
        let mut body = fetch.answer_in_parts(head);
        // The fetch runs until the second has joined it.
        let first = waiting.remove(0).await.unwrap();
        let second = waiting.remove(0).await.unwrap();
        body.send_data("new".into()).await.unwrap();
        drop(body);
        check(first, &format!("{PASSED}; stored"), "new").await;
        check(second, &format!("{PASSED}; stored; collapsed"), "new").await;
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_part_is_asked_for_in_the_identity_form_where_the_object_has_none() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, IN_GZIP).await;
    let identity = ("accept-encoding", "identity");
    let near = ("range", "bytes=0-1");
    let far = ("range", "bytes=-1");
    let tag = ("if-range", "\"a\"");
    let date = ("if-range", MODIFIED);
    // A date that forebay cannot read.
    let unreadable = ("if-range", "Mon, 30 Nov 2026 10:00:00 UTC");
    let cases: &[(&Lines, &Lines)] = &[
        (&[near], &[identity, near]),
        (&[GZIP, near], &[identity, near]),
        (&[GZIP, far], &[identity, far]),
        (&[GZIP, near, tag], &[identity, near, tag]),
        (&[near, date], &[identity, near, date]),
        (&[GZIP, near, date], &[GZIP]),
        (&[GZIP, near, unreadable], &[GZIP]),
    ];
    for &(lines, expected) in cases {
        let mut client = Client::connect(forebay.address()).await;
        let is_whole = expected == [GZIP];
        let (got, ()) = tokio::join!(client.send(asks(lines)), async {
            let pass = pass(&mut origin, expected).await;
            pass.answer(if is_whole {
                response(200, IN_GZIP, "whole")
            } else {
                response(206, &[("content-range", "bytes 0-1/9")], "so")
            });
        });
        if is_whole {
            assert_eq!(got.status(), 200);
            assert_eq!(got.headers()["content-encoding"], "gzip");
            check(got, PASSED, "whole").await;
        } else {
            assert_eq!(got.status(), 206);
            assert_eq!(got.headers()["content-range"], "bytes 0-1/9");
            let member = "forebay; fwd=vary-miss; fwd-status=206";
            check(got, member, "so").await;
        }
    }
    check_stays(&forebay, HIT).await;
    origin.got_nothing();
}

#[tokio::test]
async fn a_response_with_a_coding_is_there_after_a_restart() {
    for (accepted, coding) in [(GZIP, "gzip"), (BROTLI, "br")] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        let mut client = Client::connect(forebay.address()).await;
        let lines = with(IN_GZIP, &[("content-encoding", coding)]);
        let answer = response(200, &lines, "old");
        let stored = exchange(&mut client, &mut origin, asks(&[accepted]), answer).await;
        status_and_text(stored).await;
        forebay.no_fetch_runs().await;
        let (_socket, upstream) = no_upstream();
        let forebay = forebay.restart(&route_to(upstream)).await;
        forebay.clock.advance(50);
        let hit = send(&forebay, asks(&[accepted])).await;
        assert_eq!(hit.headers()["content-encoding"], coding);
        assert_eq!(hit.headers()["etag"], "\"a\"");
        assert_eq!(hit.headers()["age"], "50");
        check(hit, "forebay; hit; ttl=10", "old").await;
        origin.got_nothing();
    }
}
