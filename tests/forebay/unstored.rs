//! What forebay remembers of the responses that were not stored: the requests
//! that are passed for it, and what ends it.

use std::{fs, panic::Location};

use hyper::{Method, Response, StatusCode, body::Incoming};
use tokio::task::JoinHandle;

use crate::{
    Body, Forebay, cache_status,
    client::{Client, part, status_and_text},
    codings::{Lines, asks, request, send},
    exchange, headers, log, object_files,
    origin::{Exchange, Origin},
    purge::{send_purge, with_token},
    route_to, send_all, start, start_for,
    timeouts::move_time,
    whole,
};

const NO_STORE: (&str, &str) = ("cache-control", "no-store");
const FRESH: (&str, &str) = ("cache-control", "max-age=30");
const BY_COOKIE: (&str, &str) = ("vary", "Cookie");

const A: (&str, &str) = ("cookie", "a");
const B: (&str, &str) = ("cookie", "b");

const REMEMBERED: &str = "forebay; fwd=bypass; fwd-status=200; detail=remembered";
const NOT_STORED: &str = "forebay; fwd=uri-miss; fwd-status=200; detail=no-store";
const STORED: &str = "forebay; fwd=uri-miss; fwd-status=200; stored";

fn response(status: u16, lines: &Lines, text: &'static str) -> Response<Body> {
    let mut response = Response::new(whole(text));
    *response.status_mut() = StatusCode::from_u16(status).unwrap();
    response.headers_mut().extend(headers(lines));
    response
}

/// Checks that a response has this member of `Cache-Status` and this text.
#[track_caller]
fn check(response: Response<Incoming>, member: &str, text: &str) -> impl Future<Output = ()> {
    let caller = Location::caller();
    assert_eq!(cache_status(&response), member);
    async move {
        let got = status_and_text(response).await.1;
        assert_eq!(got, text, "for {caller}");
    }
}

/// Whether the origin got this from a fetch, which says which codings it asks
/// for. No client here does.
fn is_of_a_fetch(exchange: &Exchange) -> bool {
    exchange.request.headers.contains_key("accept-encoding")
}

type Waiting = JoinHandle<Response<Incoming>>;

/// Has a request with these headers start a fetch, and gives both.
#[track_caller]
fn start_fetch(
    forebay: &Forebay,
    origin: &mut Origin,
    asked: &Lines,
) -> impl Future<Output = (Waiting, Exchange)> {
    let caller = Location::caller();
    async move {
        let waiting = send_all(forebay, [asks(asked)]).await.remove(0);
        let exchange = origin.request().await;
        assert!(is_of_a_fetch(&exchange), "it is passed at {caller}");
        (waiting, exchange)
    }
}

/// Has a request with these headers start a fetch that gets this 200, and
/// checks what `Cache-Status` says.
#[track_caller]
fn fetch(
    forebay: &Forebay,
    origin: &mut Origin,
    asked: &Lines,
    lines: &Lines,
    member: &str,
) -> impl Future<Output = ()> {
    let caller = Location::caller();
    async move {
        let (waiting, exchange) = start_fetch(forebay, origin, asked).await;
        exchange.answer(response(200, lines, "fetched"));
        let got = waiting.await.unwrap();
        assert_eq!(cache_status(&got), member, "for {caller}");
        assert_eq!(status_and_text(got).await.1, "fetched", "for {caller}");
        forebay.no_fetch_runs().await;
    }
}

/// Checks that a request with these headers is passed at once for what is
/// remembered, whatever runs. It gets a 200 that is not stored.
#[track_caller]
fn check_passed(forebay: &Forebay, origin: &mut Origin, asked: &Lines) -> impl Future<Output = ()> {
    let caller = Location::caller();
    async move {
        let waiting = send_all(forebay, [asks(asked)]).await.remove(0);
        let exchange = origin.request().await;
        assert!(!is_of_a_fetch(&exchange), "it starts a fetch at {caller}");
        exchange.answer(response(200, &[NO_STORE], "passed"));
        let got = waiting.await.unwrap();
        assert_eq!(cache_status(&got), REMEMBERED, "for {caller}");
        assert_eq!(status_and_text(got).await.1, "passed", "for {caller}");
    }
}

/// Checks that nothing is remembered of a request with these headers: one starts
/// a fetch, which another waits for, and both get what that stores.
#[track_caller]
fn check_forgotten(
    forebay: &Forebay,
    origin: &mut Origin,
    asked: &Lines,
    lines: &Lines,
) -> impl Future<Output = ()> {
    let caller = Location::caller();
    async move {
        let waiting = send_all(forebay, [asks(asked), asks(asked)]).await;
        let exchange = origin.request().await;
        assert!(is_of_a_fetch(&exchange), "it is passed at {caller}");
        origin.got_nothing();
        exchange.answer(response(200, lines, "new"));
        for got in waiting {
            let got = got.await.unwrap();
            let member = cache_status(&got);
            assert!(member.contains("; stored"), "{member} for {caller}");
            assert_eq!(status_and_text(got).await.1, "new", "for {caller}");
        }
        forebay.no_fetch_runs().await;
    }
}

#[tokio::test]
async fn once_a_response_is_not_stored_nobody_waits_for_that_of_another() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let waiting = send_all(&forebay, [asks(&[]), asks(&[A]), asks(&[])]).await;
    let first = origin.request().await;
    assert!(is_of_a_fetch(&first));
    origin.got_nothing();
    first.answer(response(200, &[NO_STORE], "own"));
    for _ in 0..2 {
        let pass = origin.request().await;
        assert!(!is_of_a_fetch(&pass));
        pass.answer(response(200, &[NO_STORE], "own"));
    }
    for got in waiting {
        check(got.await.unwrap(), NOT_STORED, "own").await;
    }

    let waiting = send_all(&forebay, [asks(&[]), asks(&[A]), asks(&[])]).await;
    // All three are there before one is answered.
    let mut passes = Vec::new();
    for _ in 0..3 {
        passes.push(origin.request().await);
    }
    assert_eq!(forebay.server.running_fetches(), 0);
    let logged = log::lines().len();
    for pass in passes {
        assert!(!is_of_a_fetch(&pass));
        pass.answer(response(200, &[NO_STORE], "own"));
    }
    for got in waiting {
        check(got.await.unwrap(), REMEMBERED, "own").await;
    }
    forebay.has_seen_all().await;
    let lines = log::lines().split_off(logged);
    let of_pass = r#"path="/" status=200 cache="pass" bytes=3 "#;
    let upstream = format!(r#" upstream="{}""#, origin.address());
    let is_pass = |line: &&String| line.contains(of_pass) && line.contains(&upstream);
    assert_eq!(lines.iter().filter(is_pass).count(), 3, "{lines:#?}");
    assert!(object_files(forebay.dir.path()).is_empty());
}

#[tokio::test]
async fn a_reader_whose_page_is_not_stored_keeps_no_other_from_one_that_is() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let page = [FRESH, BY_COOKIE];
    let own = [("cache-control", "private"), BY_COOKIE];
    fetch(&forebay, &mut origin, &[], &page, STORED).await;
    let member = "forebay; fwd=vary-miss; fwd-status=200; detail=private";
    fetch(&forebay, &mut origin, &[A], &own, member).await;
    check_passed(&forebay, &mut origin, &[A]).await;
    let hit = send(&forebay, asks(&[])).await;
    check(hit, "forebay; hit; ttl=30", "fetched").await;

    let files = object_files(forebay.dir.path());
    assert_eq!(files.len(), 1);
    fs::remove_file(&files[0]).unwrap();
    check_forgotten(&forebay, &mut origin, &[], &page).await;
    let hit = send(&forebay, asks(&[])).await;
    check(hit, "forebay; hit; ttl=30", "new").await;
    // The other reader is a reader of their own, too.
    check_passed(&forebay, &mut origin, &[A]).await;
    fetch(&forebay, &mut origin, &[B], &own, member).await;
    check_passed(&forebay, &mut origin, &[B]).await;
    origin.got_nothing();
}

#[tokio::test]
async fn a_response_without_names_is_remembered_by_those_of_the_object_of_its_fetch() {
    for vary in [
        &[][..],
        &[("vary", "Accept-Encoding, Host")],
        &[("vary", "*")],
        &[("vary", "Cookie, Range")],
    ] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        fetch(&forebay, &mut origin, &[], &[FRESH, BY_COOKIE], STORED).await;
        let lines = [&[NO_STORE], vary].concat();
        let member = "forebay; fwd=vary-miss; fwd-status=200; detail=no-store";
        fetch(&forebay, &mut origin, &[A], &lines, member).await;
        check_passed(&forebay, &mut origin, &[A]).await;
        let others = [FRESH, BY_COOKIE];
        check_forgotten(&forebay, &mut origin, &[B], &others).await;
    }
}

#[tokio::test]
async fn the_names_of_a_response_count_by_the_headers_that_came() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let lines = [NO_STORE, BY_COOKIE, ("connection", "vary")];
    fetch(&forebay, &mut origin, &[A], &lines, NOT_STORED).await;
    check_passed(&forebay, &mut origin, &[A]).await;
    check_forgotten(&forebay, &mut origin, &[B], &[FRESH]).await;
}

#[tokio::test]
async fn a_200_that_could_have_been_stored_has_the_next_request_start_a_fetch() {
    for (status, lines, is_forgotten) in [
        (200, &[FRESH][..], true),
        (200, &[FRESH, BY_COOKIE], true),
        (200, &[NO_STORE], false),
        (200, &[], false),
        (404, &[FRESH], false),
        (304, &[FRESH], false),
        (503, &[FRESH], false),
    ] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        fetch(&forebay, &mut origin, &[A], &[NO_STORE], NOT_STORED).await;
        // It has no cookie, and the response of the one who has one named none.
        let mut client = Client::connect(forebay.address()).await;
        let answer = response(status, lines, "");
        let got = exchange(&mut client, &mut origin, asks(&[]), answer).await;
        let member = format!("forebay; fwd=bypass; fwd-status={status}; detail=remembered");
        check(got, &member, "").await;
        assert!(object_files(forebay.dir.path()).is_empty());
        if is_forgotten {
            check_forgotten(&forebay, &mut origin, &[], &[FRESH]).await;
        } else {
            check_passed(&forebay, &mut origin, &[]).await;
        }
    }
}

#[tokio::test]
async fn a_200_that_could_have_been_stored_has_nothing_forgotten_of_other_values() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    for value in [A, B] {
        let lines = [NO_STORE, BY_COOKIE];
        fetch(&forebay, &mut origin, &[value], &lines, NOT_STORED).await;
    }
    let mut client = Client::connect(forebay.address()).await;
    let answer = response(200, &[FRESH], "own");
    let got = exchange(&mut client, &mut origin, asks(&[A]), answer).await;
    check(got, REMEMBERED, "own").await;
    check_passed(&forebay, &mut origin, &[B]).await;
    check_forgotten(&forebay, &mut origin, &[A], &[FRESH]).await;
}

#[tokio::test]
async fn a_response_that_removes_a_stale_object_is_remembered() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    fetch(&forebay, &mut origin, &[], &[FRESH], STORED).await;
    forebay.clock.advance(30);
    let member = "forebay; fwd=stale; fwd-status=200; detail=no-store";
    fetch(&forebay, &mut origin, &[], &[NO_STORE], member).await;
    assert!(object_files(forebay.dir.path()).is_empty());
    check_passed(&forebay, &mut origin, &[]).await;
}

#[tokio::test]
async fn a_part_is_asked_for_in_the_identity_form_by_a_request_that_is_passed() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    fetch(&forebay, &mut origin, &[], &[NO_STORE], NOT_STORED).await;
    let range = ("range", "bytes=0-1");
    let asked = [range, ("accept-encoding", "gzip")];
    let waiting = send_all(&forebay, [asks(&asked)]).await.remove(0);
    let pass = origin.request().await;
    let expected = [
        ("host", "www.example.com"),
        range,
        ("accept-encoding", "identity"),
    ];
    assert_eq!(pass.request.headers, headers(&expected));
    pass.answer(response(206, &[], "ow"));
    let member = "forebay; fwd=bypass; fwd-status=206; detail=remembered";
    check(waiting.await.unwrap(), member, "ow").await;
}

#[tokio::test]
async fn after_60_seconds_one_request_asks_again_and_the_others_are_passed_meanwhile() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    fetch(&forebay, &mut origin, &[], &[NO_STORE], NOT_STORED).await;
    for _ in 0..2 {
        forebay.clock.advance(59);
        check_passed(&forebay, &mut origin, &[]).await;
        forebay.clock.advance(1);
        let (waiting, exchange) = start_fetch(&forebay, &mut origin, &[]).await;
        for _ in 0..2 {
            check_passed(&forebay, &mut origin, &[]).await;
        }
        exchange.answer(response(200, &[NO_STORE], "own"));
        check(waiting.await.unwrap(), NOT_STORED, "own").await;
        check_passed(&forebay, &mut origin, &[]).await;
    }

    forebay.clock.advance(60);
    let (waiting, exchange) = start_fetch(&forebay, &mut origin, &[]).await;
    check_passed(&forebay, &mut origin, &[]).await;
    let mut head = Response::new(());
    head.headers_mut().extend(headers(&[FRESH]));
    let mut body = exchange.answer_in_parts(head);
    body.send_data("new ".into()).await.unwrap();
    let mut first = waiting.await.unwrap();
    assert_eq!(cache_status(&first), STORED);
    assert_eq!(part(&mut first).await, "new ");
    // From the head on they find it.
    let second = send(&forebay, asks(&[])).await;
    body.send_data("text".into()).await.unwrap();
    drop(body);
    assert_eq!(status_and_text(first).await.1, "text");
    check(second, &format!("{STORED}; collapsed"), "new text").await;
    let hit = forebay.get_after_fetch("/").await;
    check(hit, "forebay; hit; ttl=30", "new text").await;
    forebay.clock.advance(30);
    check_forgotten(&forebay, &mut origin, &[], &[FRESH]).await;
    origin.got_nothing();
}

#[tokio::test]
async fn the_response_that_is_asked_for_again_is_remembered_by_its_own_names() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    fetch(&forebay, &mut origin, &[], &[NO_STORE], NOT_STORED).await;
    check_passed(&forebay, &mut origin, &[B]).await;
    forebay.clock.advance(60);
    let lines = [NO_STORE, BY_COOKIE];
    fetch(&forebay, &mut origin, &[A], &lines, NOT_STORED).await;
    check_passed(&forebay, &mut origin, &[A]).await;
    check_forgotten(&forebay, &mut origin, &[B], &[FRESH, BY_COOKIE]).await;
}

#[tokio::test]
async fn who_asks_again_has_the_others_passed_also_where_their_objects_are_others() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let lines = [NO_STORE, BY_COOKIE];
    fetch(&forebay, &mut origin, &[A], &lines, NOT_STORED).await;
    // The key has variants by another name than what is remembered.
    let lines = [("cache-control", "max-age=600"), ("vary", "Origin")];
    fetch(&forebay, &mut origin, &[], &lines, STORED).await;
    forebay.clock.advance(60);
    let of = |value| [A, ("origin", value)];
    let (_waiting, _exchange) = start_fetch(&forebay, &mut origin, &of("o")).await;
    check_passed(&forebay, &mut origin, &of("p")).await;
    // Of this one nothing is remembered.
    start_fetch(&forebay, &mut origin, &[B, ("origin", "p")]).await;
}

#[tokio::test]
async fn a_request_does_not_wait_for_the_fetch_of_one_of_whom_nothing_is_remembered() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let lines = [NO_STORE, BY_COOKIE];
    fetch(&forebay, &mut origin, &[A], &lines, NOT_STORED).await;
    let (waiting, exchange) = start_fetch(&forebay, &mut origin, &[B]).await;
    check_passed(&forebay, &mut origin, &[A]).await;
    forebay.clock.advance(60);
    check_passed(&forebay, &mut origin, &[A]).await;
    exchange.answer(response(200, &lines, "own"));
    check(waiting.await.unwrap(), NOT_STORED, "own").await;
    // Only now does it ask for itself.
    start_fetch(&forebay, &mut origin, &[A]).await;
}

#[tokio::test]
async fn a_fetch_that_fails_leaves_what_is_remembered_and_the_next_asks_again() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    fetch(&forebay, &mut origin, &[], &[NO_STORE], NOT_STORED).await;
    forebay.clock.advance(60);
    for has_response in [true, false] {
        let (waiting, exchange) = start_fetch(&forebay, &mut origin, &[]).await;
        check_passed(&forebay, &mut origin, &[]).await;
        let status = if has_response {
            exchange.answer(response(503, &[], "down"));
            StatusCode::SERVICE_UNAVAILABLE
        } else {
            drop(exchange);
            drop(origin.request().await);
            StatusCode::BAD_GATEWAY
        };
        assert_eq!(waiting.await.unwrap().status(), status);
        forebay.no_fetch_runs().await;
    }
    let (_waiting, _exchange) = start_fetch(&forebay, &mut origin, &[]).await;
    check_passed(&forebay, &mut origin, &[]).await;
}

#[tokio::test]
async fn a_fetch_that_fails_is_not_remembered() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let (waiting, exchange) = start_fetch(&forebay, &mut origin, &[]).await;
    exchange.answer(response(503, &[NO_STORE], "down"));
    assert_eq!(waiting.await.unwrap().status(), 503);
    check_forgotten(&forebay, &mut origin, &[], &[FRESH]).await;
}

/// Starts forebay with a response for the reader `A` that is remembered, and
/// after it an object without names with these headers, which is for everyone.
async fn start_with_object(origin: &mut Origin, cache_control: &'static str) -> Forebay {
    let forebay = start_for(origin.address()).await;
    let lines = [NO_STORE, BY_COOKIE];
    fetch(&forebay, origin, &[A], &lines, NOT_STORED).await;
    let lines = [("cache-control", cache_control), ("etag", "\"a\"")];
    fetch(&forebay, origin, &[], &lines, STORED).await;
    forebay
}

/// Has two requests of the reader `A` wait for the fetch that the first starts
/// for the stale object, whatever is remembered, and gives them and the fetch.
async fn revalidate(forebay: &Forebay, origin: &mut Origin) -> (Vec<Waiting>, Exchange) {
    let waiting = send_all(forebay, [asks(&[A]), asks(&[A])]).await;
    let exchange = origin.request().await;
    assert!(is_of_a_fetch(&exchange), "it is passed");
    assert_eq!(exchange.request.headers["if-none-match"], "\"a\"");
    origin.got_nothing();
    (waiting, exchange)
}

#[tokio::test]
async fn a_304_that_refreshes_the_object_ends_what_is_remembered_and_another_does_not() {
    for is_refreshed in [true, false] {
        let mut origin = Origin::start().await;
        let forebay = start_with_object(&mut origin, "max-age=60").await;
        forebay.clock.advance(60);
        let (waiting, exchange) = revalidate(&forebay, &mut origin).await;
        if is_refreshed {
            exchange.answer(response(304, &[], ""));
            let member = "forebay; fwd=stale; fwd-status=304; stored";
            for (got, joined) in waiting.into_iter().zip(["", "; collapsed"]) {
                check(got.await.unwrap(), &format!("{member}{joined}"), "fetched").await;
            }
            forebay.no_fetch_runs().await;
            // Without the object it would be passed.
            fs::remove_file(&object_files(forebay.dir.path())[0]).unwrap();
            check_forgotten(&forebay, &mut origin, &[A], &[FRESH]).await;
            continue;
        }
        exchange.answer(response(304, &[NO_STORE], ""));
        for _ in 0..2 {
            let pass = origin.request().await;
            assert!(!is_of_a_fetch(&pass));
            pass.answer(response(200, &[NO_STORE], "own"));
        }
        let member = "forebay; fwd=stale; fwd-status=200; detail=no-store";
        for got in waiting {
            check(got.await.unwrap(), member, "own").await;
        }
        assert!(object_files(forebay.dir.path()).is_empty());
        let (_waiting, _exchange) = start_fetch(&forebay, &mut origin, &[A]).await;
        check_passed(&forebay, &mut origin, &[A]).await;
    }
}

#[tokio::test]
async fn an_object_that_is_served_without_waiting_is_served_all_the_same() {
    let mut origin = Origin::start().await;
    let times = "max-age=20, stale-while-revalidate=10";
    let forebay = start_with_object(&mut origin, times).await;
    let hit = send(&forebay, asks(&[A])).await;
    check(hit, "forebay; hit; ttl=20", "fetched").await;
    forebay.clock.advance(20);
    let hit = send(&forebay, asks(&[A])).await;
    let member = "forebay; hit; ttl=0; detail=stale-while-revalidate";
    check(hit, member, "fetched").await;
    let background = origin.request().await;
    assert!(is_of_a_fetch(&background));
    assert_eq!(background.request.headers["if-none-match"], "\"a\"");
}

#[tokio::test]
async fn an_object_that_cannot_be_read_is_none() {
    let mut origin = Origin::start().await;
    let forebay = start_with_object(&mut origin, "max-age=30").await;
    fs::write(&object_files(forebay.dir.path())[0], "").unwrap();
    check_passed(&forebay, &mut origin, &[A]).await;
}

#[tokio::test]
async fn a_reader_who_has_a_stale_object_keeps_it_where_the_origin_fails() {
    for status in [Some(503), None] {
        let mut origin = Origin::start().await;
        let forebay = start_with_object(&mut origin, "max-age=30, stale-if-error=60").await;
        forebay.clock.advance(30);
        let (waiting, exchange) = revalidate(&forebay, &mut origin).await;
        let mut fwd_status = "";
        if let Some(status) = status {
            exchange.answer(response(status, &[], "down"));
            fwd_status = "; fwd-status=503";
        } else {
            drop(exchange);
            drop(origin.request().await);
        }
        for (got, joined) in waiting.into_iter().zip(["", "; collapsed"]) {
            let member =
                format!("forebay; fwd=stale{fwd_status}{joined}; ttl=0; detail=stale-if-error");
            check(got.await.unwrap(), &member, "fetched").await;
        }
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_reader_who_has_a_stale_object_gets_it_from_a_late_fetch() {
    let mut origin = Origin::start().await;
    let forebay = start_with_object(&mut origin, "max-age=30, stale-if-error=60").await;
    forebay.clock.advance(30);
    let (mut waiting, _exchange) = revalidate(&forebay, &mut origin).await;
    move_time(15).await;
    waiting.extend(send_all(&forebay, [asks(&[A])]).await);
    for (got, joined) in waiting.into_iter().zip(["", "; collapsed", "; collapsed"]) {
        let member = format!("forebay; fwd=stale{joined}; ttl=0; detail=stale-if-error");
        check(got.await.unwrap(), &member, "fetched").await;
    }
    origin.got_nothing();
}

#[tokio::test]
async fn a_reader_who_has_a_stale_object_shares_the_fetch_where_the_origin_is_well() {
    let mut origin = Origin::start().await;
    let forebay = start_with_object(&mut origin, "max-age=30").await;
    forebay.clock.advance(30);
    let (waiting, exchange) = revalidate(&forebay, &mut origin).await;
    exchange.answer(response(200, &[FRESH], "new"));
    let member = "forebay; fwd=stale; fwd-status=200; stored";
    for (got, joined) in waiting.into_iter().zip(["", "; collapsed"]) {
        check(got.await.unwrap(), &format!("{member}{joined}"), "new").await;
    }
    origin.got_nothing();
}

#[tokio::test]
async fn a_request_waits_for_no_head_of_another_and_reads_the_file_that_is_there_then() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let lines = [NO_STORE, BY_COOKIE];
    fetch(&forebay, &mut origin, &[A], &lines, NOT_STORED).await;
    let (waiting, exchange) = start_fetch(&forebay, &mut origin, &[]).await;
    check_passed(&forebay, &mut origin, &[A]).await;
    let mut head = Response::new(());
    head.headers_mut().extend(headers(&[FRESH]));
    let mut body = exchange.answer_in_parts(head);
    body.send_data("new ".into()).await.unwrap();
    let mut first = waiting.await.unwrap();
    assert_eq!(part(&mut first).await, "new ");
    let joined = send(&forebay, asks(&[A])).await;
    drop(body);
    check(joined, &format!("{STORED}; collapsed"), "new ").await;
    origin.got_nothing();
}

#[tokio::test]
async fn a_request_that_would_start_no_fetch_is_passed_as_ever() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    fetch(&forebay, &mut origin, &[], &[NO_STORE], NOT_STORED).await;
    for (method, lines, detail) in [
        (Method::HEAD, &[][..], ""),
        (Method::GET, &[("range", "bytes=-5")], "; detail=range"),
    ] {
        let mut client = Client::connect(forebay.address()).await;
        let answer = response(200, &[FRESH], "");
        let got = exchange(&mut client, &mut origin, request(method, lines), answer).await;
        let member = format!("forebay; fwd=uri-miss; fwd-status=200{detail}");
        check(got, &member, "").await;
    }
    check_passed(&forebay, &mut origin, &[]).await;
}

/// Starts forebay with a token.
async fn start_with_token(origin: &Origin) -> Forebay {
    let (_file, config) = with_token("made-up", &route_to(origin.address()));
    start(&config).await
}

#[tokio::test]
async fn a_purge_forgets_what_is_remembered_of_the_key() {
    let mut origin = Origin::start().await;
    let forebay = start_with_token(&origin).await;
    let lines = [NO_STORE, BY_COOKIE];
    for value in [A, B] {
        fetch(&forebay, &mut origin, &[value], &lines, NOT_STORED).await;
    }
    send_purge(&forebay, "/other").await;
    check_passed(&forebay, &mut origin, &[A]).await;
    send_purge(&forebay, "/").await;
    for value in [A, B] {
        let (waiting, exchange) = start_fetch(&forebay, &mut origin, &[value]).await;
        // It is cut off, and has nothing remembered.
        send_purge(&forebay, "/").await;
        exchange.answer(response(200, &lines, "own"));
        check(waiting.await.unwrap(), NOT_STORED, "own").await;
        check_forgotten(&forebay, &mut origin, &[value], &[FRESH]).await;
        send_purge(&forebay, "/").await;
    }
}

#[tokio::test]
async fn a_fetch_that_a_purge_has_cut_off_has_nothing_forgotten() {
    let mut origin = Origin::start().await;
    let forebay = start_with_token(&origin).await;
    let (waiting, exchange) = start_fetch(&forebay, &mut origin, &[]).await;
    send_purge(&forebay, "/").await;
    fetch(&forebay, &mut origin, &[], &[NO_STORE], NOT_STORED).await;
    exchange.answer(response(200, &[FRESH], "own"));
    let member = "forebay; fwd=uri-miss; fwd-status=200; detail=purged";
    check(waiting.await.unwrap(), member, "own").await;
    check_passed(&forebay, &mut origin, &[]).await;
}

#[tokio::test]
async fn a_reload_keeps_what_is_remembered_and_a_restart_does_not() {
    let mut origin = Origin::start().await;
    let routes = route_to(origin.address());
    let forebay = start(&routes).await;
    fetch(&forebay, &mut origin, &[], &[NO_STORE], NOT_STORED).await;
    forebay.reload(&routes);
    check_passed(&forebay, &mut origin, &[]).await;
    let forebay = forebay.restart(&routes).await;
    check_forgotten(&forebay, &mut origin, &[], &[FRESH]).await;
}
