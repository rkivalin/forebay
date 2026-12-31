//! The forms that forebay makes of a body that came with a content coding.

use std::io::Write;

use flate2::{Compression, write::GzEncoder};
use http_body_util::{BodyExt, Full};
use hyper::{HeaderMap, Method, Response, StatusCode, body::Incoming};

use crate::{
    Body, Forebay, cache_status,
    client::{Client, body, status_and_text},
    codings::{BROTLI, GZIP, HIT, Lines, MODIFIED, PASSED, asks, pass, request, send, with},
    exchange,
    forms::{TEXT, object, text},
    fresh, headers, in_time, log,
    origin::Origin,
    send_all, start_for,
};

const GZIP_AND_BROTLI: (&str, &str) = ("accept-encoding", "gzip, br");

/// The headers of a response but for the `Content-Encoding` and the
/// `Content-Length`.
const HEADERS: &Lines = &[
    ("cache-control", "max-age=60"),
    ("content-type", "text/html"),
    ("date", "Tue, 01 Dec 2026 10:00:00 GMT"),
    ("etag", "\"a\""),
    ("last-modified", MODIFIED),
    ("repr-digest", "sha-256=:YQ==:"),
];

/// The codings of the forms of an object, as its file has them.
const IDENTITY: u8 = 0;
const IN_GZIP: u8 = 1;
const IN_BROTLI: u8 = 2;

pub fn gzip(body: &str) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(body.as_bytes()).unwrap();
    encoder.finish().unwrap()
}

fn brotli(body: &str) -> Vec<u8> {
    let mut encoder = brotli::CompressorWriter::new(Vec::new(), 4096, 5, 22);
    encoder.write_all(body.as_bytes()).unwrap();
    encoder.into_inner()
}

pub fn response(status: u16, lines: &Lines, body: &[u8]) -> Response<Body> {
    let mut response = Response::new(Full::from(body.to_vec()).boxed());
    *response.status_mut() = StatusCode::from_u16(status).unwrap();
    response.headers_mut().extend(headers(lines));
    response
}

/// Starts forebay with an object for `/` that has this body, which came with
/// the coding of these headers, and with the forms that forebay makes of it.
async fn start_with(origin: &mut Origin, lines: &Lines, coded: &[u8]) -> Forebay {
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let answer = response(200, lines, coded);
    let stored = exchange(&mut client, origin, asks(&[GZIP_AND_BROTLI]), answer).await;
    assert!(cache_status(&stored).ends_with("; stored"));
    assert_eq!(body(stored).await.unwrap(), coded);
    forebay.no_fetch_runs().await;
    in_time(forebay.server.forms_are_made()).await;
    forebay
}

/// Starts forebay with the text, which came with gzip, in its three forms.
async fn start_with_three(origin: &mut Origin, etag: &'static str) -> Forebay {
    let lines = with(HEADERS, &[("content-encoding", "gzip"), ("etag", etag)]);
    let forebay = start_with(origin, &lines, &gzip(&TEXT)).await;
    assert_eq!(forms(&forebay), [IN_GZIP, IDENTITY, IN_BROTLI]);
    forebay
}

/// The codings of the forms of the one object of `forebay`, by the header of
/// its file.
fn forms(forebay: &Forebay) -> Vec<u8> {
    let file = object(forebay);
    let count = usize::from(file[16]);
    file[17..]
        .chunks(9)
        .map(|form| form[0])
        .take(count)
        .collect()
}

/// The headers of a hit on the origin's form.
fn of_origin(coding: &'static str, length: usize) -> HeaderMap {
    let mut expected = headers(HEADERS);
    expected.extend(headers(&[
        ("age", "0"),
        ("cache-status", HIT),
        ("content-encoding", coding),
        ("vary", "Accept-Encoding"),
    ]));
    expected.insert("content-length", length.into());
    expected
}

/// The headers of a hit on the identity form that forebay made of the text.
fn of_identity() -> HeaderMap {
    let mut expected = of_origin("", 2000);
    expected.remove("content-encoding");
    expected.remove("repr-digest");
    expected.extend(headers(&[("accept-ranges", "bytes"), ("etag", "W/\"a\"")]));
    expected
}

/// The headers of a hit on the Brotli form that forebay made of the text.
fn of_brotli(length: usize) -> HeaderMap {
    let mut expected = of_origin("br", length);
    expected.remove("repr-digest");
    expected.insert("etag", "W/\"a\"".parse().unwrap());
    expected
}

/// Has a client with these headers be passed.
async fn check_passed(forebay: &Forebay, origin: &mut Origin, lines: &Lines) {
    let mut client = Client::connect(forebay.address()).await;
    let (passed, ()) = tokio::join!(client.send(asks(lines)), async {
        pass(origin, lines).await.answer(fresh("new"));
    });
    assert_eq!(cache_status(&passed), PASSED, "{lines:?}");
    assert_eq!(status_and_text(passed).await.1, "new", "{lines:?}");
}

async fn check_head(forebay: &Forebay, lines: &Lines, expected: &HeaderMap) {
    let head = send(forebay, request(Method::HEAD, lines)).await;
    assert_eq!(head.headers(), expected, "{lines:?}");
    let expected = (StatusCode::OK, String::new());
    assert_eq!(status_and_text(head).await, expected, "{lines:?}");
}

/// Checks that `response` has these bytes with gzip.
async fn check_gzip(response: Response<Incoming>, member: &str, coded: &[u8]) {
    assert_eq!(cache_status(&response), member);
    assert_eq!(response.headers()["content-encoding"], "gzip");
    assert_eq!(body(response).await.unwrap(), coded);
}

#[tokio::test]
async fn a_client_that_the_origins_form_does_not_answer_gets_one_that_is_made() {
    let (gz, br) = (gzip(&TEXT), brotli(&TEXT));
    for (accepted, coding, coded, all) in [
        (GZIP, "gzip", &gz, &[IN_GZIP, IDENTITY, IN_BROTLI][..]),
        // A client that accepts gzip gets the identity form too.
        (BROTLI, "br", &br, &[IN_BROTLI, IDENTITY]),
    ] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        let mut waiting = send_all(&forebay, [asks(&[accepted])]).await;
        let mut head = Response::new(());
        let lines = with(HEADERS, &[("content-encoding", coding)]);
        head.headers_mut().extend(headers(&lines));
        let mut parts = origin.request().await.answer_in_parts(head);
        let (start, end) = coded.split_at(10);
        parts.send_data(start.to_vec().into()).await.unwrap();
        // The job has nothing to make a form of before the body ends.
        let first = waiting.remove(0).await.unwrap();
        let others = [&[][..], if accepted == GZIP { &[BROTLI] } else { &[GZIP] }];
        for lines in others {
            check_passed(&forebay, &mut origin, lines).await;
        }
        parts.send_data(end.to_vec().into()).await.unwrap();
        drop(parts);
        assert_eq!(body(first).await.unwrap(), *coded);

        forebay.no_fetch_runs().await;
        in_time(forebay.server.forms_are_made()).await;
        assert_eq!(forms(&forebay), all);
        for lines in others {
            let hit = send(&forebay, asks(lines)).await;
            if lines == [BROTLI] {
                assert_eq!(hit.headers()["content-encoding"], "br");
            } else {
                assert_eq!(*hit.headers(), of_identity(), "{coding}, {lines:?}");
            }
            assert_eq!(text(hit).await, *TEXT, "{coding}, {lines:?}");
        }
        let hit = send(&forebay, asks(&[accepted])).await;
        assert_eq!(*hit.headers(), of_origin(coding, coded.len()));
        assert_eq!(body(hit).await.unwrap(), *coded);
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_client_gets_the_smallest_of_three_forms_that_it_accepts() {
    let mut origin = Origin::start().await;
    let forebay = start_with_three(&mut origin, "\"a\"").await;
    let gz = gzip(&TEXT);
    let hit = send(&forebay, asks(&[BROTLI])).await;
    let br = body(hit).await.unwrap();
    assert!(br.len() < gz.len(), "{} and {}", br.len(), gz.len());
    for (lines, expected) in [
        (&[GZIP_AND_BROTLI][..], of_brotli(br.len())),
        (&[BROTLI], of_brotli(br.len())),
        (&[GZIP], of_origin("gzip", gz.len())),
        (&[], of_identity()),
        (&[("accept-encoding", "gzip;q=0")], of_identity()),
    ] {
        let hit = send(&forebay, asks(lines)).await;
        assert_eq!(*hit.headers(), expected, "{lines:?}");
        if lines == [GZIP] {
            assert_eq!(body(hit).await.unwrap(), gz);
        } else {
            assert_eq!(text(hit).await, *TEXT, "{lines:?}");
        }
        check_head(&forebay, lines, &expected).await;

        let mut not_modified = expected;
        for name in [
            "accept-ranges",
            "content-encoding",
            "content-length",
            "content-type",
            "repr-digest",
        ] {
            not_modified.remove(name);
        }
        for condition in [
            ("if-none-match", "\"a\""),
            ("if-none-match", "W/\"a\""),
            ("if-modified-since", MODIFIED),
        ] {
            let lines = [lines, &[condition]].concat();
            let hit = send(&forebay, asks(&lines)).await;
            assert_eq!(*hit.headers(), not_modified, "{lines:?}");
            let expected = (StatusCode::NOT_MODIFIED, String::new());
            assert_eq!(status_and_text(hit).await, expected, "{lines:?}");
        }
    }
    origin.got_nothing();
}

#[tokio::test]
async fn a_part_is_one_of_the_identity_form_that_is_made_and_no_if_range_holds() {
    let mut origin = Origin::start().await;
    let forebay = start_with_three(&mut origin, "\"a\"").await;
    let range = ("range", "bytes=5-13");
    for accepted in [&[][..], &[GZIP], &[GZIP_AND_BROTLI]] {
        let ask = |others: &Lines| send(&forebay, asks(&[accepted, others].concat()));
        let part = ask(&[range]).await;
        let mut expected = of_identity();
        expected.extend(headers(&[
            ("content-length", "9"),
            ("content-range", "bytes 5-13/2000"),
        ]));
        assert_eq!(*part.headers(), expected, "{accepted:?}");
        let expected = (StatusCode::PARTIAL_CONTENT, "text\nsome".to_owned());
        assert_eq!(status_and_text(part).await, expected, "{accepted:?}");

        for condition in ["\"a\"", "W/\"a\"", MODIFIED] {
            let whole = ask(&[range, ("if-range", condition)]).await;
            assert_eq!(*whole.headers(), of_identity(), "{accepted:?}, {condition}");
            assert_eq!(text(whole).await, *TEXT, "{accepted:?}, {condition}");
        }
        let beyond = ask(&[("range", "bytes=2000-")]).await;
        assert_eq!(beyond.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(beyond.headers()["content-range"], "bytes */2000");
    }
    origin.got_nothing();
}

#[tokio::test]
async fn a_body_that_is_not_in_its_coding_is_tried_once_and_stays_as_it_came() {
    let gz = gzip(&TEXT);
    for (coded, why) in [
        (TEXT.as_bytes().to_vec(), "invalid gzip header"),
        (gz[..gz.len() - 1].to_vec(), "unexpected end of file"),
        ([&gz[..], b"more than that"].concat(), "invalid gzip header"),
    ] {
        let mut origin = Origin::start().await;
        let logged = log::lines().len();
        let lines = with(HEADERS, &[("content-encoding", "gzip")]);
        let forebay = start_with(&mut origin, &lines, &coded).await;
        for _ in 0..2 {
            check_passed(&forebay, &mut origin, &[]).await;
            in_time(forebay.server.forms_are_made()).await;
        }
        let lines = log::lines().split_off(logged);
        let tries: Vec<_> = lines
            .iter()
            .filter(|line| line.contains("cannot make"))
            .collect();
        assert_eq!(tries.len(), 1, "{tries:#?}");
        let expected = format!(
            "cannot make the identity form of www.example.com/: \
             its gzip body cannot be decoded: {why}"
        );
        assert!(tries[0].ends_with(&expected), "{tries:?}");
        assert_eq!(forms(&forebay), [IN_GZIP]);
        check_gzip(send(&forebay, asks(&[GZIP])).await, HIT, &coded).await;
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_body_with_no_transform_gets_no_form() {
    let mut origin = Origin::start().await;
    let no_transform = ("cache-control", "max-age=60, no-transform");
    let lines = with(HEADERS, &[no_transform, ("content-encoding", "gzip")]);
    let gz = gzip(&TEXT);
    let forebay = start_with(&mut origin, &lines, &gz).await;
    for lines in [&[][..], &[BROTLI], &[]] {
        check_passed(&forebay, &mut origin, lines).await;
        in_time(forebay.server.forms_are_made()).await;
        assert_eq!(forms(&forebay), [IN_GZIP]);
    }
    check_gzip(send(&forebay, asks(&[GZIP])).await, HIT, &gz).await;
    origin.got_nothing();
}

#[tokio::test]
async fn a_304_with_the_tag_of_another_strength_keeps_the_three_forms() {
    for (own, other) in [("W/\"a\"", "\"a\""), ("\"a\"", "W/\"a\"")] {
        let mut origin = Origin::start().await;
        let forebay = start_with_three(&mut origin, own).await;
        let gz = gzip(&TEXT);
        forebay.clock.advance(60);
        let requests = [asks(&[]), asks(&[BROTLI]), asks(&[GZIP])];
        let mut waiting = send_all(&forebay, requests).await;
        let fetch = origin.request().await;
        assert_eq!(fetch.request.headers["if-none-match"], own);
        let new = [("date", "Tue, 01 Dec 2026 10:01:00 GMT"), ("etag", other)];
        fetch.answer(response(304, &new, b""));
        let member = "forebay; fwd=stale; fwd-status=304; stored";
        let joined = format!("{member}; collapsed");
        let last = waiting.pop().unwrap().await.unwrap();
        assert_eq!(last.headers()["etag"], own);
        check_gzip(last, &joined, &gz).await;
        for (response, (member, coding)) in waiting
            .into_iter()
            .zip([(member, None), (&joined[..], Some("br"))])
        {
            let response = response.await.unwrap();
            assert_eq!(cache_status(&response), member);
            let got = response.headers().get("content-encoding");
            assert_eq!(got.map(|got| got.to_str().unwrap()), coding);
            assert_eq!(response.headers()["etag"], "W/\"a\"");
            assert_eq!(text(response).await, *TEXT);
        }

        forebay.no_fetch_runs().await;
        assert_eq!(forms(&forebay), [IN_GZIP, IDENTITY, IN_BROTLI]);
        for lines in [&[][..], &[BROTLI]] {
            let hit = send(&forebay, asks(lines)).await;
            assert_eq!(cache_status(&hit), HIT);
            assert_eq!(text(hit).await, *TEXT);
        }
        check_gzip(send(&forebay, asks(&[GZIP])).await, HIT, &gz).await;
        origin.got_nothing();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_form_that_is_made_while_a_fetch_runs_answers_who_waits_for_it() {
    let lines = [
        ("cache-control", "max-age=60, stale-if-error=300"),
        ("content-encoding", "gzip"),
    ];
    for (status, member) in [
        (304, "forebay; fwd=stale; fwd-status=304; stored; collapsed"),
        (
            503,
            "forebay; fwd=stale; fwd-status=503; collapsed; ttl=0; detail=stale-if-error",
        ),
    ] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        let mut waiting = send_all(&forebay, [asks(&[GZIP])]).await;
        let mut head = Response::new(());
        head.headers_mut().extend(headers(&with(HEADERS, &lines)));
        let mut parts = origin.request().await.answer_in_parts(head);
        parts.send_data(gzip(&TEXT).into()).await.unwrap();
        let first = waiting.pop().unwrap().await.unwrap();
        // The fetch asks for the time when it stores the object, and the next to
        // ask is the job that has made the identity form and is to add it.
        let held = forebay.clock.hold(1);
        drop(parts);
        body(first).await.unwrap();
        let held = held.await;
        forebay.no_fetch_runs().await;
        assert_eq!(forms(&forebay), [IN_GZIP]);

        forebay.clock.advance(60);
        let mut waiting = send_all(&forebay, [asks(&[GZIP])]).await;
        let fetch = origin.request().await;
        assert_eq!(fetch.request.headers["if-none-match"], "\"a\"");
        for lines in [&[][..], &[BROTLI]] {
            // It asks for the time when it has looked for the object, and then
            // joins the fetch.
            let held_request = forebay.clock.hold(0);
            let mut client = Client::connect(forebay.address()).await;
            let request = asks(lines);
            waiting.push(tokio::spawn(async move { client.send(request).await }));
            held_request.await.go_on();
        }
        origin.got_nothing();
        drop(held);
        in_time(forebay.server.forms_are_made()).await;
        let all = [IN_GZIP, IDENTITY, IN_BROTLI];
        assert_eq!(forms(&forebay), all, "{status}");
        fetch.answer(response(status, &[], b""));
        for coding in [Some("br"), None] {
            let response = waiting.pop().unwrap().await.unwrap();
            assert_eq!(cache_status(&response), member, "{status}");
            let got = response.headers().get("content-encoding");
            assert_eq!(got.map(|got| got.to_str().unwrap()), coding, "{status}");
            assert_eq!(text(response).await, *TEXT, "{status}");
        }
        waiting.pop().unwrap().await.unwrap();
        assert_eq!(forms(&forebay), all, "{status}");
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_304_with_no_transform_leaves_the_origins_form_alone() {
    let mut origin = Origin::start().await;
    let forebay = start_with_three(&mut origin, "\"a\"").await;
    let gz = gzip(&TEXT);
    forebay.clock.advance(60);
    let mut waiting = send_all(&forebay, [asks(&[GZIP]), asks(&[])]).await;
    let new = [
        ("cache-control", "max-age=60, no-transform"),
        ("date", "Tue, 01 Dec 2026 10:01:00 GMT"),
    ];
    origin.request().await.answer(response(304, &new, b""));
    pass(&mut origin, &[]).await.answer(fresh("new"));
    let passed = waiting.pop().unwrap().await.unwrap();
    assert_eq!(cache_status(&passed), PASSED);
    assert_eq!(status_and_text(passed).await.1, "new");
    let member = "forebay; fwd=stale; fwd-status=304; stored";
    check_gzip(waiting.pop().unwrap().await.unwrap(), member, &gz).await;

    forebay.no_fetch_runs().await;
    for lines in [&[][..], &[BROTLI]] {
        in_time(forebay.server.forms_are_made()).await;
        assert_eq!(forms(&forebay), [IN_GZIP]);
        check_passed(&forebay, &mut origin, lines).await;
    }
    check_gzip(send(&forebay, asks(&[GZIP])).await, HIT, &gz).await;
    origin.got_nothing();
}
