//! Responses whose `Vary` names a header of the request, each of which is for
//! the requests with the same value.

use std::{fs, io::Read, panic::Location, time::Duration};

use brotli::Decompressor;
use forebay::{
    index::QuotaGroup,
    policy::{Coding, Key, Names, ObjectId, Times},
    store::Head,
};
use http_body_util::{BodyExt, Full};
use hyper::{Method, Response, StatusCode, body::Incoming};
use tokio::task::JoinHandle;

use crate::{
    Body, BodySender, Forebay, cache_status,
    client::{Client, body, part, status_and_text},
    codings::{BROTLI, GZIP, Lines, asks, request, send},
    exchange, files, headers,
    identity::gzip,
    in_time, no_upstream, object_files, open_store,
    origin::{Exchange, Origin},
    purge::{send_purge, with_token},
    route_to, send_all, start, start_for,
    timeouts::move_time,
};

const FRESH: (&str, &str) = ("cache-control", "max-age=60");
const BY_ORIGIN: (&str, &str) = ("vary", "Origin");

const A: (&str, &str) = ("origin", "https://a.example");
const B: (&str, &str) = ("origin", "https://b.example");
const C: (&str, &str) = ("origin", "https://c.example");

const HIT: &str = "forebay; hit; ttl=60";
const FIRST: &str = "forebay; fwd=uri-miss; fwd-status=200; stored";
const STORED: &str = "forebay; fwd=vary-miss; fwd-status=200; stored";

fn response(status: u16, lines: &Lines, text: &str) -> Response<Body> {
    let mut response = Response::new(Full::from(text.to_owned()).boxed());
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

/// Checks what a request with these headers gets once no fetch runs, when the
/// origin gets nothing.
#[track_caller]
fn check_hit(
    forebay: &Forebay,
    lines: &Lines,
    member: &str,
    text: &str,
) -> impl Future<Output = ()> {
    let caller = Location::caller();
    async move {
        forebay.no_fetch_runs().await;
        let response = send(forebay, asks(lines)).await;
        assert_eq!(cache_status(&response), member, "for {caller}");
        let got = status_and_text(response).await.1;
        assert_eq!(got, text, "for {caller}");
    }
}

/// The response to a request with the headers `asked` when the origin gives this
/// 200 to it, which has all of its body then.
async fn ask(
    forebay: &Forebay,
    origin: &mut Origin,
    asked: &Lines,
    lines: &Lines,
    text: &str,
) -> Response<Incoming> {
    forebay.no_fetch_runs().await;
    let mut client = Client::connect(forebay.address()).await;
    exchange(&mut client, origin, asks(asked), response(200, lines, text)).await
}

/// The same, and checks that the client gets this text with this member of
/// `Cache-Status`.
async fn fetch(
    forebay: &Forebay,
    origin: &mut Origin,
    asked: &Lines,
    lines: &Lines,
    member: &str,
    text: &str,
) {
    let response = ask(forebay, origin, asked, lines, text).await;
    check(response, member, text).await;
    forebay.no_fetch_runs().await;
}

/// Starts forebay with a variant for each of these values, whose texts are
/// theirs. The responses have these headers.
async fn start_with(origin: &mut Origin, lines: &Lines, values: &Lines) -> Forebay {
    let forebay = start_for(origin.address()).await;
    store_all(&forebay, origin, lines, values).await;
    forebay
}

async fn store_all(forebay: &Forebay, origin: &mut Origin, lines: &Lines, values: &Lines) {
    for (at, &value) in values.iter().enumerate() {
        let member = if at == 0 { FIRST } else { STORED };
        fetch(forebay, origin, &[value], lines, member, value.1).await;
    }
    assert_eq!(count(forebay), values.len());
}

/// How many objects there are.
fn count(forebay: &Forebay) -> usize {
    object_files(forebay.dir.path()).len()
}

/// The value of `Origin` of a request that the origin got.
fn origin_of(exchange: &Exchange) -> &str {
    let value = exchange.request.headers.get("origin");
    value.map_or("", |value| value.to_str().unwrap())
}

fn is_conditional(exchange: &Exchange) -> bool {
    exchange.request.headers.contains_key("if-none-match")
}

/// The next request that the origin gets, which has to be a fetch for this
/// value. A fetch says which codings it asks for, and no client here does.
async fn next_fetch(origin: &mut Origin, value: (&str, &str)) -> Exchange {
    let exchange = origin.request().await;
    assert!(exchange.request.headers.contains_key("accept-encoding"));
    assert_eq!(origin_of(&exchange), value.1);
    exchange
}

/// The next two requests, which have to be fetches for these values, given in
/// this order. They reach the origin in any.
async fn next_fetches(origin: &mut Origin, values: [(&str, &str); 2]) -> [Exchange; 2] {
    let mut fetches = [origin.request().await, origin.request().await];
    if origin_of(&fetches[0]) != values[0].1 {
        fetches.reverse();
    }
    for (fetch, value) in fetches.iter().zip(values) {
        assert!(fetch.request.headers.contains_key("accept-encoding"));
        assert_eq!(origin_of(fetch), value.1);
    }
    fetches
}

/// The next request that the origin gets, which has to be a pass.
async fn next_pass(origin: &mut Origin) -> Exchange {
    let exchange = origin.request().await;
    assert!(!exchange.request.headers.contains_key("accept-encoding"));
    exchange
}

/// Gives the head of a 200 with these headers, and what sends its body.
fn answer_in_parts(exchange: Exchange, lines: &Lines) -> BodySender {
    let mut head = Response::new(());
    head.headers_mut().extend(headers(lines));
    exchange.answer_in_parts(head)
}

type Waiting = JoinHandle<Response<Incoming>>;

/// Has a client with these headers wait for a response.
async fn wait(forebay: &Forebay, lines: &Lines) -> Waiting {
    send_all(forebay, [asks(lines)]).await.remove(0)
}

#[tokio::test]
async fn each_value_has_a_response_of_its_own() {
    let accept_encoding = ("vary", "Origin, accept-encoding");
    for vary in [
        &[BY_ORIGIN][..],
        &[("vary", "origin, ORIGIN")],
        &[("vary", "origin"), ("vary", "Origin")],
        &[accept_encoding, ("vary", "host")],
    ] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        let values: [(&Lines, &str); 5] = [
            (&[A], "a"),
            (&[B], "b"),
            (&[], "none"),
            (&[("origin", "")], "empty"),
            (&[A, B], "a and b"),
        ];
        let lines = [&[FRESH], vary].concat();
        let check_headers = |response: &Response<Incoming>| {
            let got = response.headers().get_all("vary").iter();
            let got: Vec<_> = got.map(|line| line.to_str().unwrap()).collect();
            let expected: Vec<_> = vary.iter().map(|line| line.1).collect();
            assert_eq!(got, expected, "it is not as the origin sent it");
        };
        for (at, (value, text)) in values.into_iter().enumerate() {
            let answer = ask(&forebay, &mut origin, value, &lines, text).await;
            check_headers(&answer);
            check(answer, if at == 0 { FIRST } else { STORED }, text).await;
        }
        for (value, text) in values {
            forebay.no_fetch_runs().await;
            let hit = send(&forebay, asks(value)).await;
            check_headers(&hit);
            check(hit, HIT, text).await;
        }
        // The space around a value is no part of it.
        check_hit(&forebay, &[("origin", " https://a.example ")], HIT, "a").await;
        assert_eq!(count(&forebay), values.len());
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_vary_that_names_only_the_coding_or_the_host_makes_no_variant() {
    for vary in ["Accept-Encoding", "Host", "host, accept-encoding"] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        let lines = [FRESH, ("vary", vary)];
        fetch(&forebay, &mut origin, &[A], &lines, FIRST, "some text").await;
        for value in [&[A][..], &[B], &[]] {
            check_hit(&forebay, value, HIT, "some text").await;
        }
        assert_eq!(count(&forebay), 1);
        forebay.clock.advance(60);
        let stale = "forebay; fwd=stale; fwd-status=200; stored";
        fetch(&forebay, &mut origin, &[B], &lines, stale, "new").await;
    }
}

#[tokio::test]
async fn cache_status_goes_by_the_variant_of_the_request() {
    let mut origin = Origin::start().await;
    let lines = [FRESH, BY_ORIGIN, ("etag", "\"a\"")];
    let forebay = start_with(&mut origin, &lines, &[A]).await;
    forebay.clock.advance(20);
    check_hit(&forebay, &[A], "forebay; hit; ttl=40", A.1).await;
    fetch(&forebay, &mut origin, &[B], &lines, STORED, B.1).await;
    forebay.clock.advance(40);
    check_hit(&forebay, &[B], "forebay; hit; ttl=20", B.1).await;

    let mut client = Client::connect(forebay.address()).await;
    let answer = response(304, &[], "");
    let refreshed = exchange(&mut client, &mut origin, asks(&[A]), answer).await;
    check(refreshed, "forebay; fwd=stale; fwd-status=304; stored", A.1).await;
    check_hit(&forebay, &[A], HIT, A.1).await;
    let private = [("cache-control", "private"), BY_ORIGIN];
    let not_stored = "forebay; fwd=vary-miss; fwd-status=200; detail=private";
    fetch(&forebay, &mut origin, &[C], &private, not_stored, "c").await;
    origin.got_nothing();
}

#[tokio::test]
async fn many_clients_with_one_value_cost_the_origin_one_request() {
    for is_known in [false, true] {
        let mut origin = Origin::start().await;
        let known: &Lines = if is_known { &[B] } else { &[] };
        let forebay = start_with(&mut origin, &[FRESH, BY_ORIGIN], known).await;
        let waiting = send_all(&forebay, (0..10).map(|_| asks(&[A]))).await;
        let fetch = next_fetch(&mut origin, A).await;
        origin.got_nothing();
        fetch.answer(response(200, &[FRESH, BY_ORIGIN], "a"));
        for (at, response) in waiting.into_iter().enumerate() {
            let stored = if is_known { STORED } else { FIRST };
            let joined = if at == 0 { "" } else { "; collapsed" };
            let response = response.await.unwrap();
            check(response, &format!("{stored}{joined}"), "a").await;
        }
        check_hit(&forebay, &[A], HIT, "a").await;
        origin.got_nothing();
    }
}

/// Has three clients for each of three values wait for the first response of
/// a key, and checks what they get. `is_held` says whether its body ends only
/// when the others have their responses.
async fn check_three_values(is_held: bool) {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let values = [A, B, C, C, B, A, A, B, C];
    let waiting = send_all(&forebay, values.map(|value| asks(&[value]))).await;
    let first = next_fetch(&mut origin, A).await;
    origin.got_nothing();
    let mut parts = Some(answer_in_parts(first, &[FRESH, BY_ORIGIN]));
    let text = parts.as_mut().unwrap().send_data(A.1.into());
    text.await.unwrap();
    if !is_held {
        parts = None;
    }

    for fetch in next_fetches(&mut origin, [B, C]).await {
        let text = origin_of(&fetch).to_owned();
        fetch.answer(response(200, &[FRESH, BY_ORIGIN], &text));
    }
    let mut members: Vec<(&str, String)> = Vec::new();
    let mut of_a = Vec::new();
    for (response, value) in waiting.into_iter().zip(values) {
        let mut response = response.await.unwrap();
        members.push((value.1, cache_status(&response).to_owned()));
        if value == A {
            assert_eq!(part(&mut response).await, A.1);
            of_a.push(response);
        } else {
            assert_eq!(status_and_text(response).await.1, value.1);
        }
    }
    drop(parts);
    for response in of_a {
        assert_eq!(status_and_text(response).await.1, "");
    }
    for value in [A, B, C] {
        let member = if value == A { FIRST } else { STORED };
        let of_value = members.iter().filter(|(of, _)| *of == value.1);
        let mut others: Vec<_> = of_value.map(|(_, member)| member).collect();
        // Any of them starts the fetch when they look again. One that does so
        // after its end finds the response in the store.
        let started = others.iter().position(|other| *other == member);
        others.remove(started.expect("one starts the fetch"));
        assert_eq!(others.len(), 2);
        let joined = format!("{member}; collapsed");
        let expected = |other: &&String| **other == joined || value != A && *other == HIT;
        assert!(others.iter().all(expected), "{members:?}");
    }
    origin.got_nothing();
    for value in [A, B, C] {
        check_hit(&forebay, &[value], HIT, value.1).await;
    }
    assert_eq!(count(&forebay), 3);
    origin.got_nothing();
}

#[tokio::test]
async fn who_waits_with_another_value_for_the_first_response_of_a_key_gets_one_of_its_own() {
    for is_held in [true, false] {
        check_three_values(is_held).await;
    }
}

#[tokio::test]
async fn a_fetch_for_one_value_holds_up_no_client_with_another() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, &[FRESH, BY_ORIGIN], &[C]).await;
    let waiting = wait(&forebay, &[A]).await;
    let held = next_fetch(&mut origin, A).await;
    let mut client = Client::connect(forebay.address()).await;
    let answer = response(200, &[FRESH, BY_ORIGIN], "b");
    let of_b = exchange(&mut client, &mut origin, asks(&[B]), answer).await;
    check(of_b, STORED, "b").await;
    check(send(&forebay, asks(&[C])).await, HIT, C.1).await;
    assert!(!waiting.is_finished());
    held.answer(response(200, &[FRESH, BY_ORIGIN], "a"));
    check(waiting.await.unwrap(), STORED, "a").await;
    origin.got_nothing();
}

/// The body of a response, decoded.
async fn decoded(response: Response<Incoming>) -> String {
    let coding = response.headers().get("content-encoding").cloned();
    let coded = body(response).await.unwrap();
    let mut text = String::new();
    match coding.as_ref().map(|coding| coding.to_str().unwrap()) {
        Some("br") => Decompressor::new(&coded[..], 4096).read_to_string(&mut text),
        Some("gzip") => flate2::read::GzDecoder::new(&coded[..]).read_to_string(&mut text),
        _ => (&coded[..]).read_to_string(&mut text),
    }
    .unwrap();
    text
}

#[tokio::test]
async fn each_variant_has_forms_of_its_own() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let lines = [
        FRESH,
        BY_ORIGIN,
        ("content-type", "text/html"),
        ("content-encoding", "gzip"),
        ("etag", "\"a\""),
    ];
    let texts = [
        (A, "text of a\n".repeat(200)),
        (B, "for b text\n".repeat(200)),
    ];
    for (value, text) in &texts {
        let waiting = wait(&forebay, &[*value, GZIP]).await;
        let mut parts = answer_in_parts(origin.request().await, &lines);
        let coded = gzip(text);
        let (start, end) = coded.split_at(10);
        parts.send_data(start.to_vec().into()).await.unwrap();
        let first = waiting.await.unwrap();
        // There is no other form before the body has ended.
        let mut client = Client::connect(forebay.address()).await;
        let (passed, ()) = tokio::join!(client.send(asks(&[*value])), async {
            let answer = response(200, &[FRESH, BY_ORIGIN], "passed");
            next_pass(&mut origin).await.answer(answer);
        });
        check(passed, "forebay; fwd=vary-miss; fwd-status=200", "passed").await;
        parts.send_data(end.to_vec().into()).await.unwrap();
        drop(parts);
        assert_eq!(first.headers()["content-encoding"], "gzip");
        assert_eq!(decoded(first).await, *text);
        forebay.no_fetch_runs().await;
    }
    in_time(forebay.server.forms_are_made()).await;
    for (value, text) in &texts {
        for (accepted, coding) in [
            (&[][..], None),
            (&[GZIP], Some("gzip")),
            (&[BROTLI], Some("br")),
            (&[("accept-encoding", "gzip, br")], Some("br")),
        ] {
            let hit = send(&forebay, asks(&[&[*value], accepted].concat())).await;
            assert_eq!(cache_status(&hit), HIT);
            let got = hit.headers().get("content-encoding");
            assert_eq!(got.map(|got| got.to_str().unwrap()), coding);
            assert_eq!(hit.headers()["vary"], "Origin, Accept-Encoding");
            assert_eq!(decoded(hit).await, *text, "{accepted:?}");
        }
    }
    origin.got_nothing();
}

#[tokio::test]
async fn variants_take_the_place_of_an_object_without_names() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    fetch(&forebay, &mut origin, &[], &[FRESH], FIRST, "old").await;
    forebay.clock.advance(60);
    let stale = "forebay; fwd=stale; fwd-status=200; stored";
    let lines = [FRESH, BY_ORIGIN];
    fetch(&forebay, &mut origin, &[A], &lines, stale, "a").await;
    assert_eq!(count(&forebay), 1);
    check_hit(&forebay, &[A], HIT, "a").await;
    fetch(&forebay, &mut origin, &[], &lines, STORED, "none").await;
    assert_eq!(count(&forebay), 2);
}

#[tokio::test]
async fn what_is_stored_last_takes_the_place_of_all_variants_by_another_list() {
    let cookie = |value| ("cookie", value);
    for (vary, same, other) in [
        // It answers every request.
        (&[][..], &[B][..], None),
        (
            &[("vary", "Cookie")],
            &[B, cookie("a=1")],
            Some(&[A, cookie("a=2")][..]),
        ),
        (
            &[("vary", "Cookie, Origin")],
            &[A, cookie("a=1")],
            Some(&[B, cookie("a=1")]),
        ),
    ] {
        let mut origin = Origin::start().await;
        let forebay = start_with(&mut origin, &[FRESH, BY_ORIGIN], &[A, B, C]).await;
        forebay.clock.advance(60);
        let stale = "forebay; fwd=stale; fwd-status=200; stored";
        let lines = [&[FRESH], vary].concat();
        let asked = [A, cookie("a=1")];
        fetch(&forebay, &mut origin, &asked, &lines, stale, "new").await;
        assert_eq!(count(&forebay), 1, "the others are still there");
        check_hit(&forebay, same, HIT, "new").await;
        origin.got_nothing();
        if let Some(other) = other {
            fetch(&forebay, &mut origin, other, &lines, STORED, "other").await;
            assert_eq!(count(&forebay), 2);
        }
    }
}

#[tokio::test]
async fn a_304_refreshes_the_variant_that_it_is_about_and_no_other() {
    let mut origin = Origin::start().await;
    let lines = [FRESH, BY_ORIGIN, ("etag", "\"a\"")];
    let forebay = start_with(&mut origin, &lines, &[A, B, C]).await;
    let refreshed = "forebay; fwd=stale; fwd-status=304; stored";
    forebay.clock.advance(60);
    for (value, vary) in [(A, &[][..]), (B, &[("vary", "ORIGIN, Accept-Encoding")])] {
        let mut waiting = send_all(&forebay, [asks(&[value]), asks(&[value])]).await;
        let fetch = next_fetch(&mut origin, value).await;
        assert!(is_conditional(&fetch));
        fetch.answer(response(304, vary, ""));
        let joined = waiting.pop().unwrap().await.unwrap();
        check(joined, &format!("{refreshed}; collapsed"), value.1).await;
        let first = waiting.pop().unwrap().await.unwrap();
        check(first, refreshed, value.1).await;
        check_hit(&forebay, &[value], HIT, value.1).await;
        origin.got_nothing();
    }
    // The last is as stale as it was.
    let waiting = wait(&forebay, &[C]).await;
    let revalidation = next_fetch(&mut origin, C).await;
    assert!(is_conditional(&revalidation));
    revalidation.answer(response(304, &[], ""));
    check(waiting.await.unwrap(), refreshed, C.1).await;
    assert_eq!(count(&forebay), 3);
}

#[tokio::test]
async fn a_304_that_gives_another_list_removes_the_variant_and_everyone_is_passed() {
    for vary in ["Cookie", "Origin, Cookie", "Accept-Encoding", "*"] {
        let mut origin = Origin::start().await;
        let lines = [FRESH, BY_ORIGIN, ("etag", "\"a\"")];
        let forebay = start_with(&mut origin, &lines, &[A, B]).await;
        forebay.clock.advance(60);
        let waiting = send_all(&forebay, [asks(&[A]), asks(&[A])]).await;
        let fetch = next_fetch(&mut origin, A).await;
        assert!(is_conditional(&fetch));
        fetch.answer(response(304, &[("vary", vary)], ""));
        for _ in 0..2 {
            let pass = next_pass(&mut origin).await;
            assert_eq!(origin_of(&pass), A.1);
            assert!(!is_conditional(&pass));
            pass.answer(response(200, &[FRESH, BY_ORIGIN], "passed"));
        }
        for response in waiting {
            let expected = "forebay; fwd=stale; fwd-status=200";
            check(response.await.unwrap(), expected, "passed").await;
        }
        forebay.no_fetch_runs().await;
        assert_eq!(count(&forebay), 1, "{vary}");
        fetch_stale(&forebay, &mut origin, B).await;
        fetch_absent(&forebay, &mut origin, A).await;
    }
}

/// Checks that a request with this value revalidates its variant.
async fn fetch_stale(forebay: &Forebay, origin: &mut Origin, value: (&'static str, &'static str)) {
    let waiting = wait(forebay, &[value]).await;
    let fetch = next_fetch(origin, value).await;
    assert!(is_conditional(&fetch));
    fetch.answer(response(304, &[], ""));
    let refreshed = "forebay; fwd=stale; fwd-status=304; stored";
    check(waiting.await.unwrap(), refreshed, value.1).await;
    forebay.no_fetch_runs().await;
}

/// Checks that there is no variant for a request with this value.
async fn fetch_absent(forebay: &Forebay, origin: &mut Origin, value: (&'static str, &'static str)) {
    let waiting = wait(forebay, &[value]).await;
    let fetch = next_fetch(origin, value).await;
    assert!(!is_conditional(&fetch));
    fetch.answer(response(200, &[FRESH, BY_ORIGIN], "new"));
    check(waiting.await.unwrap(), STORED, "new").await;
    forebay.no_fetch_runs().await;
}

#[tokio::test]
async fn a_response_that_is_not_stored_removes_the_variant_that_was_asked_about_alone() {
    for (lines, detail) in [
        (&[("cache-control", "no-store")][..], "no-store"),
        (&[FRESH, ("vary", "*")], "vary"),
        (&[FRESH, BY_ORIGIN, ("set-cookie", "a=1")], "set-cookie"),
    ] {
        let mut origin = Origin::start().await;
        let forebay = start_with(&mut origin, &[FRESH, BY_ORIGIN], &[A]).await;
        forebay.clock.advance(30);
        let by_origin = [FRESH, BY_ORIGIN];
        for value in [B, C] {
            fetch(&forebay, &mut origin, &[value], &by_origin, STORED, value.1).await;
        }
        forebay.clock.advance(30);
        let member = format!("forebay; fwd=stale; fwd-status=200; detail={detail}");
        fetch(&forebay, &mut origin, &[A], lines, &member, "new").await;
        assert_eq!(count(&forebay), 2);
        for value in [B, C] {
            check_hit(&forebay, &[value], "forebay; hit; ttl=30", value.1).await;
        }
        forebay.forget_unstored();
        fetch_absent(&forebay, &mut origin, A).await;
    }
}

/// Sends a body of 3 MB, while a tenth of the size of the cache is 2 MB, and has
/// the client that waits get all of it.
async fn grow_too_large(mut parts: BodySender, waiting: Waiting) {
    let sent = async {
        for _ in 0..3 {
            parts.send_data(vec![b'a'; 1_000_000].into()).await.unwrap();
        }
        drop(parts);
    };
    let received = async { body(waiting.await.unwrap()).await.unwrap().len() };
    let ((), length) = tokio::join!(sent, received);
    assert_eq!(length, 3_000_000);
}

#[tokio::test]
async fn a_body_that_grows_too_large_removes_the_variant_that_was_asked_about_alone() {
    let mut origin = Origin::start().await;
    let lines = [FRESH, BY_ORIGIN, ("etag", "\"a\"")];
    let forebay = start_with(&mut origin, &lines, &[A, B]).await;
    forebay.clock.advance(60);
    let mut waiting = send_all(&forebay, [asks(&[A]), asks(&[A])]).await;
    let parts = answer_in_parts(next_fetch(&mut origin, A).await, &lines);
    grow_too_large(parts, waiting.remove(0)).await;
    let joined = waiting.remove(0).await.unwrap();
    assert_eq!(body(joined).await.unwrap().len(), 3_000_000);
    forebay.no_fetch_runs().await;
    assert_eq!(count(&forebay), 1);
    fetch_stale(&forebay, &mut origin, B).await;
    fetch_absent(&forebay, &mut origin, A).await;
}

#[tokio::test]
async fn a_variant_that_grows_too_large_removes_the_object_without_names_that_was_asked_about() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let old = [FRESH, ("etag", "\"a\"")];
    fetch(&forebay, &mut origin, &[], &old, FIRST, "old").await;
    forebay.clock.advance(60);
    let waiting = wait(&forebay, &[A]).await;
    let revalidation = next_fetch(&mut origin, A).await;
    assert!(is_conditional(&revalidation));
    let parts = answer_in_parts(revalidation, &[FRESH, BY_ORIGIN]);
    grow_too_large(parts, waiting).await;
    forebay.no_fetch_runs().await;
    assert_eq!(count(&forebay), 0, "the old object is still there");

    let waiting = wait(&forebay, &[A]).await;
    let new = next_fetch(&mut origin, A).await;
    assert!(!is_conditional(&new), "it asks about the old object");
    new.answer(response(200, &[FRESH, BY_ORIGIN], "new"));
    check(waiting.await.unwrap(), FIRST, "new").await;
}

#[tokio::test]
async fn a_variant_that_could_only_be_revalidated_is_not_stored() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let lines = [("cache-control", "no-cache"), ("etag", "\"a\"")];
    for vary in ["Cookie", "Origin"] {
        let lines = [&lines[..], &[("vary", vary)]].concat();
        let not_stored = "forebay; fwd=uri-miss; fwd-status=200; detail=not-reusable";
        fetch(&forebay, &mut origin, &[A], &lines, not_stored, "a").await;
        assert_eq!(count(&forebay), 0);
        forebay.forget_unstored();
    }
    fetch(&forebay, &mut origin, &[A], &lines, FIRST, "a").await;
    let waiting = wait(&forebay, &[B]).await;
    let fetch = next_fetch(&mut origin, B).await;
    assert!(is_conditional(&fetch));
    fetch.answer(response(304, &[], ""));
    let refreshed = "forebay; fwd=stale; fwd-status=304; stored";
    check(waiting.await.unwrap(), refreshed, "a").await;
}

#[tokio::test]
async fn a_key_keeps_the_32_variants_that_were_used_last() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let lines = [("cache-control", "max-age=600"), BY_ORIGIN];
    let asks = |value: usize| {
        let mut request = asks(&[]);
        let value = value.to_string().parse().unwrap();
        request.headers_mut().insert("origin", value);
        request
    };
    let mut client = Client::connect(forebay.address()).await;
    let store = async |client: &mut Client, origin: &mut Origin, value: usize| {
        let answer = response(200, &lines, &value.to_string());
        let stored = exchange(client, origin, asks(value), answer).await;
        assert_eq!(status_and_text(stored).await.1, value.to_string());
        forebay.no_fetch_runs().await;
        forebay.clock.advance(1);
    };
    for value in 0..32 {
        store(&mut client, &mut origin, value).await;
    }
    // The first is not the one that was used longest ago then.
    let used = client.send(asks(0)).await;
    assert!(cache_status(&used).starts_with("forebay; hit; "));
    status_and_text(used).await;
    forebay.clock.advance(1);
    store(&mut client, &mut origin, 32).await;
    assert_eq!(count(&forebay), 32);
    for value in (0..=32).filter(|value| *value != 1) {
        let hit = client.send(asks(value)).await;
        let member = cache_status(&hit).to_owned();
        assert!(member.starts_with("forebay; hit; "), "{value}: {member}");
        assert_eq!(status_and_text(hit).await.1, value.to_string());
    }
    origin.got_nothing();
    let answer = response(200, &lines, "new");
    let new = exchange(&mut client, &mut origin, asks(1), answer).await;
    check(new, STORED, "new").await;
}

/// Starts forebay with a token.
async fn start_with_token(origin: &Origin) -> Forebay {
    let (_file, config) = with_token("made-up", &route_to(origin.address()));
    start(&config).await
}

#[tokio::test]
async fn a_purge_removes_every_variant_of_the_key() {
    let mut origin = Origin::start().await;
    let forebay = start_with_token(&origin).await;
    let lines = [FRESH, BY_ORIGIN];
    store_all(&forebay, &mut origin, &lines, &[A, B, C]).await;
    // It has no `Origin`.
    send_purge(&forebay, "/").await;
    assert_eq!(count(&forebay), 0);
    // The key has no names any more.
    fetch(&forebay, &mut origin, &[B], &lines, FIRST, "b").await;
    fetch(&forebay, &mut origin, &[A], &lines, STORED, "a").await;
}

#[tokio::test]
async fn a_purge_cuts_off_every_fetch_that_runs_for_the_key() {
    // Whether the purge comes when both have their heads.
    for has_heads in [false, true] {
        let mut origin = Origin::start().await;
        let forebay = start_with_token(&origin).await;
        store_all(&forebay, &mut origin, &[FRESH, BY_ORIGIN], &[C]).await;
        let waiting = send_all(&forebay, [asks(&[A]), asks(&[B])]).await;
        let fetches = next_fetches(&mut origin, [A, B]).await;
        assert_eq!(forebay.server.running_fetches(), 2);
        if !has_heads {
            send_purge(&forebay, "/").await;
        }
        let mut parts = Vec::new();
        for fetch in fetches {
            parts.push(answer_in_parts(fetch, &[FRESH, BY_ORIGIN]));
        }
        let mut responses = Vec::new();
        for response in waiting {
            responses.push(response.await.unwrap());
        }
        if has_heads {
            send_purge(&forebay, "/").await;
        }
        assert_eq!(forebay.server.running_fetches(), 0);
        for ((response, mut parts), value) in responses.into_iter().zip(parts).zip([A, B]) {
            parts.send_data(value.1.into()).await.unwrap();
            drop(parts);
            let purged = "forebay; fwd=vary-miss; fwd-status=200; detail=purged";
            let member = if has_heads { STORED } else { purged };
            check(response, member, value.1).await;
        }
        let tmp = forebay.dir.path().join("tmp");
        in_time(async {
            while !files(&tmp).is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(count(&forebay), 0);
        fetch(&forebay, &mut origin, &[A], &[FRESH], FIRST, "new").await;
    }
}

#[tokio::test]
async fn who_has_another_value_than_a_fetch_that_was_purged_finds_no_names_from_it() {
    let mut origin = Origin::start().await;
    let forebay = start_with_token(&origin).await;
    let mut waiting = send_all(&forebay, [asks(&[A]), asks(&[B]), asks(&[A])]).await;
    let old = next_fetch(&mut origin, A).await;
    send_purge(&forebay, "/").await;
    old.answer(response(200, &[FRESH, BY_ORIGIN], "old"));
    let new = next_fetch(&mut origin, B).await;
    let purged = "forebay; fwd=uri-miss; fwd-status=200";
    let joined = waiting.pop().unwrap().await.unwrap();
    let member = format!("{purged}; collapsed; detail=purged");
    check(joined, &member, "old").await;
    new.answer(response(200, &[FRESH, BY_ORIGIN], "new"));
    check(waiting.pop().unwrap().await.unwrap(), FIRST, "new").await;
    let first = waiting.pop().unwrap().await.unwrap();
    check(first, &format!("{purged}; detail=purged"), "old").await;
    check_hit(&forebay, &[B], HIT, "new").await;
    assert_eq!(count(&forebay), 1);
}

#[tokio::test]
async fn a_request_looks_its_key_up_again_three_times_and_is_passed_then() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let names = ["x-0", "x-1", "x-2", "x-3", "x-4", "x-5"];
    let waiting = send_all(&forebay, names.map(|name| asks(&[(name, "1")]))).await;
    // Each response is for the one that has its header, which is the one that
    // started the fetch. The others all have none, and wait for one more.
    let name_of = |exchange: &Exchange| {
        let mut names = names.into_iter();
        names.find(|name| exchange.request.headers.contains_key(*name))
    };
    let mut fetched = Vec::new();
    for _ in 0..4 {
        let fetch = origin.request().await;
        assert!(fetch.request.headers.contains_key("accept-encoding"));
        origin.got_nothing();
        let name = name_of(&fetch).unwrap();
        fetched.push(name);
        fetch.answer(response(200, &[FRESH, ("vary", name)], name));
    }
    for _ in 0..2 {
        let pass = next_pass(&mut origin).await;
        let name = name_of(&pass).unwrap();
        pass.answer(response(200, &[FRESH, ("vary", name)], name));
    }
    let mut members = Vec::new();
    for (response, name) in waiting.into_iter().zip(names) {
        let response = response.await.unwrap();
        members.push(cache_status(&response).to_owned());
        assert_eq!(status_and_text(response).await.1, name);
        let is_passed = members.last().unwrap() == "forebay; fwd=vary-miss; fwd-status=200";
        assert_eq!(is_passed, !fetched.contains(&name), "{members:?}");
    }
    assert_eq!(members[0], FIRST);
    let stored = members[1..].iter().filter(|member| *member == STORED);
    assert_eq!(stored.count(), 3, "{members:?}");
    origin.got_nothing();
}

/// A response that may be served for 300 seconds after a minute when a fetch
/// fails.
const IF_ERROR: [(&str, &str); 3] = [
    ("cache-control", "max-age=60, stale-if-error=300"),
    BY_ORIGIN,
    ("etag", "\"a\""),
];

const STALE: &str = "forebay; hit; ttl=0; detail=stale-if-error";

#[tokio::test]
async fn a_failure_is_one_for_the_value_that_it_came_for() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, &IF_ERROR, &[A, B]).await;
    forebay.clock.advance(60);
    let down = || response(503, &[], "down");
    let mut client = Client::connect(forebay.address()).await;
    let failed = exchange(&mut client, &mut origin, asks(&[A]), down()).await;
    let member = "forebay; fwd=stale; fwd-status=503; ttl=0; detail=stale-if-error";
    check(failed, member, A.1).await;
    // None is for this value.
    let failed = exchange(&mut client, &mut origin, asks(&[C]), down()).await;
    assert_eq!(failed.status(), StatusCode::SERVICE_UNAVAILABLE);
    check(failed, "forebay; fwd=vary-miss; fwd-status=503", "down").await;

    // The 10 seconds are those of the first.
    check_hit(&forebay, &[A], STALE, A.1).await;
    origin.got_nothing();
    let failed = exchange(&mut client, &mut origin, asks(&[C]), down()).await;
    check(failed, "forebay; fwd=vary-miss; fwd-status=503", "down").await;
    let failed = exchange(&mut client, &mut origin, asks(&[B]), down()).await;
    check(failed, member, B.1).await;
    forebay.clock.advance(10);
    let waiting = wait(&forebay, &[A]).await;
    next_fetch(&mut origin, A).await.answer(down());
    let member = "forebay; fwd=stale; fwd-status=503; ttl=-10; detail=stale-if-error";
    check(waiting.await.unwrap(), member, A.1).await;
    assert_eq!(count(&forebay), 2);
}

#[tokio::test]
async fn a_connection_that_does_not_open_gives_a_stale_variant_to_its_value_alone() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, &IF_ERROR, &[A]).await;
    forebay.clock.advance(60);
    let (_socket, upstream) = no_upstream();
    forebay.reload(&route_to(upstream));
    let failed = send(&forebay, asks(&[A])).await;
    let member = "forebay; fwd=stale; ttl=0; detail=stale-if-error";
    check(failed, member, A.1).await;
    let failed = send(&forebay, asks(&[B])).await;
    assert_eq!(failed.status(), StatusCode::BAD_GATEWAY);
    check_hit(&forebay, &[A], STALE, A.1).await;
}

#[tokio::test]
async fn a_late_fetch_gives_the_stale_variant_to_its_own_value() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, &IF_ERROR, &[A]).await;
    forebay.clock.advance(60);
    let mut waiting = send_all(&forebay, [asks(&[A]), asks(&[B])]).await;
    let [of_a, of_b] = next_fetches(&mut origin, [A, B]).await;
    move_time(15).await;
    let late = "forebay; fwd=stale; ttl=0; detail=stale-if-error";
    check(waiting.remove(0).await.unwrap(), late, A.1).await;
    let joined = "forebay; fwd=stale; collapsed; ttl=0; detail=stale-if-error";
    check(send(&forebay, asks(&[A])).await, joined, A.1).await;
    forebay.has_seen_all().await;
    assert!(!waiting[0].is_finished());
    of_b.answer(response(200, &IF_ERROR, "new b"));
    check(waiting.remove(0).await.unwrap(), STORED, "new b").await;
    of_a.answer(response(200, &IF_ERROR, "new a"));
    check_hit(&forebay, &[A], HIT, "new a").await;
    check_hit(&forebay, &[B], HIT, "new b").await;
}

#[tokio::test]
async fn an_object_by_another_list_than_a_head_gives_counts_as_absent_for_a_fetch() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let old = [IF_ERROR[0], IF_ERROR[2]];
    fetch(&forebay, &mut origin, &[], &old, FIRST, "old").await;
    forebay.clock.advance(60);
    let waiting = wait(&forebay, &[A]).await;
    let of_a = next_fetch(&mut origin, A).await;
    assert!(is_conditional(&of_a));
    let mut parts = answer_in_parts(of_a, &[FRESH, BY_ORIGIN]);
    let first = waiting.await.unwrap();

    // Those with its value join it, and those with another start their own.
    let joined = send(&forebay, asks(&[A])).await;
    origin.got_nothing();
    let mut client = Client::connect(forebay.address()).await;
    let ((), failed) = tokio::join!(
        async {
            let of_b = next_fetch(&mut origin, B).await;
            assert!(!is_conditional(&of_b), "it asks about the old object");
            of_b.answer(response(503, &[], "down"));
        },
        client.send(asks(&[B]))
    );
    check(failed, "forebay; fwd=vary-miss; fwd-status=503", "down").await;
    let ((), failed) = tokio::join!(
        async {
            // It is sent once more.
            drop(next_fetch(&mut origin, B).await);
            drop(next_fetch(&mut origin, B).await);
        },
        client.send(asks(&[B]))
    );
    assert_eq!(failed.status(), StatusCode::BAD_GATEWAY);
    // A late one does not give it either.
    let waiting = wait(&forebay, &[B]).await;
    let of_b = next_fetch(&mut origin, B).await;
    move_time(15).await;
    forebay.has_seen_all().await;
    assert!(!waiting.is_finished());
    of_b.answer(response(503, &[], "down"));
    check(
        waiting.await.unwrap(),
        "forebay; fwd=vary-miss; fwd-status=503",
        "down",
    )
    .await;
    let mut client = Client::connect(forebay.address()).await;
    let answer = response(200, &[], "");
    let head = request(Method::HEAD, &[B]);
    let passed = exchange(&mut client, &mut origin, head, answer).await;
    check(passed, "forebay; fwd=vary-miss; fwd-status=200", "").await;

    parts.send_data("a".into()).await.unwrap();
    drop(parts);
    let stale = "forebay; fwd=stale; fwd-status=200; stored";
    check(first, stale, "a").await;
    let member = "forebay; fwd=vary-miss; fwd-status=200; stored; collapsed";
    check(joined, member, "a").await;
    check_hit(&forebay, &[A], HIT, "a").await;
    assert_eq!(count(&forebay), 1);
}

#[tokio::test]
async fn who_has_no_form_of_a_variant_says_what_an_absent_object_does_by_the_list_of_a_head() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let old = [
        // It never has another form.
        (
            "cache-control",
            "max-age=60, stale-if-error=300, no-transform",
        ),
        BY_ORIGIN,
        ("content-encoding", "gzip"),
    ];
    fetch(&forebay, &mut origin, &[A, GZIP], &old, FIRST, "old").await;
    forebay.clock.advance(60);
    let mut client = Client::connect(forebay.address()).await;
    let down = response(503, &[], "down");
    let failed = exchange(&mut client, &mut origin, asks(&[A, GZIP]), down).await;
    let member = "forebay; fwd=stale; fwd-status=503; ttl=0; detail=stale-if-error";
    check(failed, member, "old").await;
    forebay.no_fetch_runs().await;

    // The failure holds back no fetch for one that no form answers.
    let waiting = wait(&forebay, &[A]).await;
    let mut parts = answer_in_parts(next_fetch(&mut origin, A).await, &[FRESH]);
    let first = waiting.await.unwrap();
    // The head has no names, and there is no object without names.
    let joined = send(&forebay, asks(&[A])).await;
    parts.send_data("new".into()).await.unwrap();
    drop(parts);
    check(first, STORED, "new").await;
    check(joined, &format!("{FIRST}; collapsed"), "new").await;
    origin.got_nothing();
}

#[tokio::test]
async fn a_list_goes_with_a_fetch_whose_body_breaks_off() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let old = [IF_ERROR[0], IF_ERROR[2]];
    fetch(&forebay, &mut origin, &[], &old, FIRST, "old").await;
    forebay.clock.advance(60);
    let waiting = wait(&forebay, &[A]).await;
    let of_a = next_fetch(&mut origin, A).await;
    let lines = [FRESH, BY_ORIGIN, ("content-length", "9")];
    let parts = answer_in_parts(of_a, &lines);
    let first = waiting.await.unwrap();
    drop(parts);
    assert!(body(first).await.is_err());
    // The failure is one of the object that it was started for.
    for value in [A, B] {
        check_hit(&forebay, &[value], STALE, "old").await;
    }
    origin.got_nothing();
}

#[tokio::test]
async fn an_object_that_is_revalidated_in_the_background_is_served_while_a_head_has_names() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let old = [
        ("cache-control", "max-age=60, stale-while-revalidate=30"),
        ("etag", "\"a\""),
    ];
    fetch(&forebay, &mut origin, &[], &old, FIRST, "old").await;
    forebay.clock.advance(70);
    let stale = "forebay; hit; ttl=-10; detail=stale-while-revalidate";
    check(send(&forebay, asks(&[A])).await, stale, "old").await;
    let of_a = next_fetch(&mut origin, A).await;
    assert!(is_conditional(&of_a));
    let mut parts = answer_in_parts(of_a, &[FRESH, BY_ORIGIN]);
    // forebay has the head when it asks for another value.
    let of_b = in_time(async {
        loop {
            check(send(&forebay, asks(&[B])).await, stale, "old").await;
            if forebay.server.running_fetches() == 2 {
                break next_fetch(&mut origin, B).await;
            }
        }
    })
    .await;
    assert!(!is_conditional(&of_b), "it asks about the old object");
    for value in [A, B] {
        check(send(&forebay, asks(&[value])).await, stale, "old").await;
    }
    forebay.has_seen_all().await;
    origin.got_nothing();

    of_b.answer(response(200, &[FRESH, BY_ORIGIN], "b"));
    parts.send_data("a".into()).await.unwrap();
    drop(parts);
    check_hit(&forebay, &[A], HIT, "a").await;
    check_hit(&forebay, &[B], HIT, "b").await;
    assert_eq!(count(&forebay), 2);
}

#[tokio::test]
async fn two_fetches_that_write_the_same_variant_do_not_meet() {
    // Which of the two ends first.
    for is_first in [true, false] {
        let mut origin = Origin::start().await;
        let lines = [FRESH, BY_ORIGIN];
        let forebay = start_with(&mut origin, &lines, &[C]).await;
        let one = wait(&forebay, &[A]).await;
        let of_one = next_fetch(&mut origin, A).await;
        // A response without names for another value takes the names away.
        let stale = [("cache-control", "max-age=0, stale-while-revalidate=5")];
        fetch_beside(&forebay, &mut origin, B, &stale).await;
        forebay.clock.advance(5);
        let other = wait(&forebay, &[A]).await;
        let of_other = next_fetch(&mut origin, A).await;
        assert_eq!(forebay.server.running_fetches(), 2);

        let mut parts = [of_one, of_other].map(|fetch| Some(answer_in_parts(fetch, &lines)));
        let responses = [one.await.unwrap(), other.await.unwrap()];
        for (parts, text) in parts.iter_mut().zip(["one", "other"]) {
            let parts = parts.as_mut().unwrap();
            parts.send_data(text.into()).await.unwrap();
        }
        let (first, last) = if is_first { (0, 1) } else { (1, 0) };
        let texts = ["one", "other"];
        // The first was asked for 5 seconds before the other.
        let hits = ["forebay; hit; ttl=55", HIT];
        let mut responses = responses.map(Some);
        for (at, left) in [(first, 1), (last, 0)] {
            parts[at] = None;
            let response = responses[at].take().unwrap();
            assert_eq!(status_and_text(response).await.1, texts[at]);
            in_time(async {
                while forebay.server.running_fetches() != left {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            let hit = send(&forebay, asks(&[A])).await;
            check(hit, hits[at], texts[at]).await;
        }
        assert_eq!(count(&forebay), 1);
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_fetch_that_hung_leaves_a_newer_body_as_it_is() {
    // The first fetch has stored nothing.
    let not_stored = "forebay; fwd=stale; fwd-status=304";
    let late = ("x-late", "1");
    let longer = [("cache-control", "max-age=1000"), late];
    // Neither of these refreshes the body that the first fetch asked about.
    let other_tag = [("etag", "\"c\""), late];
    let no_store = [("cache-control", "no-store"), late];
    // The `Cache-Control` of the newer body, the status and the headers that the
    // first fetch gets, and what its client learns when it gets that body.
    for (cache_control, status, lines, member) in [
        ("max-age=100", 304, longer, Some(not_stored)),
        ("max-age=100", 304, other_tag, Some(not_stored)),
        ("max-age=100", 304, no_store, Some(not_stored)),
        (
            "max-age=60, stale-while-revalidate=10",
            304,
            longer,
            Some(not_stored),
        ),
        ("max-age=60", 304, longer, None),
        ("max-age=60", 304, other_tag, None),
        ("max-age=60", 304, no_store, None),
        (
            "max-age=60, stale-if-error=300",
            503,
            longer,
            Some("forebay; fwd=stale; fwd-status=503; ttl=0; detail=stale-if-error"),
        ),
    ] {
        let name = format!("{cache_control}, {status} with {lines:?}");
        let mut origin = Origin::start().await;
        let forebay = start_with(&mut origin, &[FRESH, BY_ORIGIN, ("etag", "\"a\"")], &[A]).await;
        forebay.clock.advance(60);
        let first = wait(&forebay, &[A]).await;
        let hung = next_fetch(&mut origin, A).await;
        assert!(is_conditional(&hung));
        // A response without names for another value takes the variant away.
        let over = [("cache-control", "max-age=0, stale-while-revalidate=5")];
        fetch_beside(&forebay, &mut origin, B, &over).await;
        assert_eq!(count(&forebay), 1);
        forebay.clock.advance(5);
        let second = wait(&forebay, &[A]).await;
        let fetch = next_fetch(&mut origin, A).await;
        assert!(!is_conditional(&fetch));
        let newer = [
            ("cache-control", cache_control),
            BY_ORIGIN,
            ("etag", "\"b\""),
        ];
        fetch.answer(response(200, &newer, "newer"));
        assert_eq!(status_and_text(second.await.unwrap()).await.1, "newer");
        in_time(async {
            while forebay.server.running_fetches() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        let file = object_files(forebay.dir.path()).remove(0);
        let before = fs::read(&file).unwrap();
        forebay.clock.advance(60);
        // One that still needs a fetch joins the one that hangs.
        let is_over = member.is_none() || status == 503;
        let mut waiting = vec![first];
        if is_over {
            waiting.push(wait(&forebay, &[A]).await);
        }
        origin.got_nothing();

        hung.answer(response(status, &lines, ""));
        if member.is_none() {
            for _ in &waiting {
                let pass = next_pass(&mut origin).await;
                pass.answer(response(200, &[], "passed"));
            }
        }
        for (at, waiting) in waiting.into_iter().enumerate() {
            let got = waiting.await.unwrap();
            if let Some(member) = member {
                let joined = if at == 0 { "" } else { "; collapsed" };
                let member = match member.split_once("; ttl") {
                    Some((start, end)) => format!("{start}{joined}; ttl{end}"),
                    None => format!("{member}{joined}"),
                };
                check(got, &member, "newer").await;
            } else {
                assert_eq!(status_and_text(got).await.1, "passed", "{name}");
            }
        }
        forebay.no_fetch_runs().await;
        assert!(fs::read(&file).unwrap() == before, "{name}");
        assert_eq!(count(&forebay), 1, "{name}");
        if is_over && status == 304 {
            // The next one asks about the body that is there.
            let next = wait(&forebay, &[A]).await;
            let fetch = next_fetch(&mut origin, A).await;
            assert_eq!(fetch.request.headers["if-none-match"], "\"b\"");
            fetch.answer(response(304, &[], ""));
            let refreshed = "forebay; fwd=stale; fwd-status=304; stored";
            check(next.await.unwrap(), refreshed, "newer").await;
        } else {
            let hit = send(&forebay, asks(&[A])).await;
            assert!(!hit.headers().contains_key("x-late"), "{name}");
            assert!(cache_status(&hit).starts_with("forebay; hit"), "{name}");
            assert_eq!(status_and_text(hit).await.1, "newer", "{name}");
        }
    }
}

/// Has a request with this value get a 200 with these headers while other
/// fetches run, and returns when that is stored.
async fn fetch_beside(
    forebay: &Forebay,
    origin: &mut Origin,
    value: (&'static str, &'static str),
    lines: &Lines,
) {
    let running = forebay.server.running_fetches();
    let waiting = wait(forebay, &[value]).await;
    let answer = response(200, lines, value.1);
    next_fetch(origin, value).await.answer(answer);
    check(waiting.await.unwrap(), STORED, value.1).await;
    in_time(async {
        while forebay.server.running_fetches() != running {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

#[tokio::test]
async fn a_variant_answers_a_condition_a_range_and_a_head_as_any_object_does() {
    let mut origin = Origin::start().await;
    let lines = [FRESH, BY_ORIGIN, ("etag", "\"a\"")];
    let forebay = start_with(&mut origin, &lines, &[A, B]).await;
    for value in [A, B] {
        let part = send(&forebay, asks(&[value, ("range", "bytes=8-8")])).await;
        assert_eq!(part.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(part.headers()["vary"], "Origin");
        check(part, HIT, &value.1[8..9]).await;
        let head = send(&forebay, request(Method::HEAD, &[value])).await;
        assert_eq!(head.headers()["content-length"], "17");
        check(head, HIT, "").await;
        let matches = asks(&[value, ("if-none-match", "\"a\"")]);
        let not_modified = send(&forebay, matches).await;
        assert_eq!(not_modified.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(not_modified.headers()["vary"], "Origin");
        check(not_modified, HIT, "").await;
    }
    origin.got_nothing();

    // Nothing is there for this value, and neither of these starts a fetch.
    let far = [C, ("range", "bytes=9000000-")];
    for (request, detail) in [
        (request(Method::HEAD, &[C]), ""),
        (asks(&far), "; detail=range"),
    ] {
        let method = request.method().clone();
        let mut client = Client::connect(forebay.address()).await;
        let (passed, ()) = tokio::join!(client.send(request), async {
            let pass = origin.request().await;
            assert_eq!(pass.request.method, method);
            pass.answer(response(200, &lines, ""));
        });
        let member = format!("forebay; fwd=vary-miss; fwd-status=200{detail}");
        check(passed, &member, "").await;
        assert_eq!(forebay.server.running_fetches(), 0);
    }
    assert_eq!(count(&forebay), 2);
}

#[tokio::test]
async fn a_part_from_the_end_comes_from_the_variant_that_is_written_for_its_value_alone() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let first = wait(&forebay, &[A]).await;
    let lines = [FRESH, BY_ORIGIN, ("content-length", "5")];
    let mut parts = answer_in_parts(next_fetch(&mut origin, A).await, &lines);
    let first = first.await.unwrap();

    let end = ("range", "bytes=-2");
    let joined = send(&forebay, asks(&[A, end])).await;
    assert_eq!(joined.status(), StatusCode::PARTIAL_CONTENT);
    let waiting = wait(&forebay, &[B, end]).await;
    let pass = origin.request().await;
    assert_eq!(origin_of(&pass), B.1);
    assert_eq!(pass.request.headers["range"], end.1, "it is no pass");
    pass.answer(response(206, &lines[..2], "of b"));
    let passed = "forebay; fwd=vary-miss; fwd-status=206; detail=range";
    check(waiting.await.unwrap(), passed, "of b").await;

    parts.send_data("abcde".into()).await.unwrap();
    drop(parts);
    check(first, FIRST, "abcde").await;
    check(joined, &format!("{STORED}; collapsed"), "de").await;
    origin.got_nothing();
}

/// The object for `/` of a request with this value of `Origin`.
fn id(value: (&'static str, &'static str)) -> ObjectId {
    let names = Names::of_vary(&headers(&[BY_ORIGIN])).unwrap();
    let key = Key::new("www.example.com", "/");
    ObjectId::of_request(key, &names, &headers(&[value]))
}

#[tokio::test]
async fn the_variants_answer_after_a_restart_and_get_the_forms_that_they_lack() {
    let mut origin = Origin::start().await;
    let lines = [FRESH, BY_ORIGIN, ("content-type", "text/html")];
    let forebay = start_with(&mut origin, &lines, &[A, B]).await;
    let Forebay { server, clock, dir } = forebay;
    server.shutdown().await;

    // Nothing has made the forms of this one.
    let store = open_store(dir.path(), 20_000_000, clock.now());
    let fresh = clock.now() + Duration::from_secs(60);
    let head = Head {
        times: Times {
            born: clock.now(),
            fresh,
            while_revalidate: fresh,
            if_error: fresh,
            keep: fresh,
        },
        status: StatusCode::OK,
        headers: headers(&lines),
    };
    let text = "some text\n".repeat(200);
    let mut writer = store.write(&id(C), head, Coding::Identity).await.unwrap();
    writer.write(text.clone().into()).await.unwrap();
    writer.end(clock.now(), QuotaGroup::default).await.unwrap();
    store.close().await;

    let (_socket, upstream) = no_upstream();
    let forebay = crate::start_in(dir, clock, &route_to(upstream)).await;
    in_time(forebay.server.forms_are_made()).await;
    for value in [A, B] {
        check_hit(&forebay, &[value], HIT, value.1).await;
    }
    let hit = send(&forebay, asks(&[C, BROTLI])).await;
    assert_eq!(hit.headers()["content-encoding"], "br");
    assert_eq!(decoded(hit).await, text);
    // Another value has none, and nobody gives it one.
    let failed = send(&forebay, asks(&[])).await;
    assert_eq!(failed.status(), StatusCode::BAD_GATEWAY);
}
