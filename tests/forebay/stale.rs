use std::fs;

use hyper::{
    Method, Response, StatusCode,
    body::Incoming,
    header::{AGE, IF_NONE_MATCH},
};
use tokio::time::{Instant, pause, resume};

use crate::{
    Body, Forebay, Held, cache_status,
    client::{self, Client, part, status_and_text},
    files, get, head, headers, in_time, no_upstream, object_files,
    origin::{Exchange, Origin},
    route_to, send_all, start_for, store,
    timeouts::{assert_elapsed, move_time},
    whole,
};

pub fn response(status: u16, cache_control: &'static str, text: &'static str) -> Response<Body> {
    let mut response = Response::new(whole(text));
    *response.status_mut() = StatusCode::from_u16(status).unwrap();
    let lines = [("cache-control", cache_control), ("etag", "\"a\"")];
    response.headers_mut().extend(headers(&lines));
    response
}

/// Starts forebay with an object for `/` that has this `Cache-Control`, is
/// stored now and has the text `old`.
async fn start_with(origin: &mut Origin, cache_control: &'static str) -> Forebay {
    let forebay = start_for(origin.address()).await;
    store(&forebay, origin, response(200, cache_control, "old")).await;
    forebay
}

/// Checks that a GET and a HEAD for `/` get the old object at once with this
/// member of `Cache-Status`.
pub async fn check_old(forebay: &Forebay, member: &str) {
    for (request, text) in [(get("/"), "old"), (head("/"), "")] {
        let mut client = Client::connect(forebay.address()).await;
        check_is_old(client.send(request).await, member, text).await;
    }
}

async fn check_is_old(response: Response<Incoming>, member: &str, text: &str) {
    assert_eq!(cache_status(&response), member);
    assert_eq!(response.headers()["content-length"], "3");
    let expected = (StatusCode::OK, text.to_owned());
    assert_eq!(status_and_text(response).await, expected);
}

/// Has the fetch of `exchange` fail, with a 503 or without a response, and
/// returns when it is over.
pub async fn fail(forebay: &Forebay, origin: &mut Origin, exchange: Exchange, has_response: bool) {
    if has_response {
        exchange.answer(response(503, "no-store", "down"));
    } else {
        drop(exchange);
        drop(origin.request().await);
    }
    forebay.no_fetch_runs().await;
}

#[tokio::test]
async fn a_stale_object_is_served_at_once_while_one_fetch_runs() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, "max-age=60, stale-while-revalidate=30").await;
    forebay.clock.advance(70);
    let stale = "forebay; hit; ttl=-10; detail=stale-while-revalidate";
    for _ in 0..5 {
        check_old(&forebay, stale).await;
    }
    let exchange = origin.request().await;
    assert_eq!(exchange.request.method, Method::GET);
    assert_eq!(exchange.request.headers[IF_NONE_MATCH], "\"a\"");
    origin.got_nothing();
    forebay.clock.advance(19);
    let mut client = Client::connect(forebay.address()).await;
    let response = client.send(get("/")).await;
    assert_eq!(response.headers()[AGE], "89");
    let last = "forebay; hit; ttl=-29; detail=stale-while-revalidate";
    check_is_old(response, last, "old").await;

    // Past that time a request waits for the fetch that runs.
    forebay.clock.advance(1);
    let waiting = send_all(&forebay, [get("/")]).await;
    exchange.answer(new_object());
    for response in waiting {
        let response = response.await.unwrap();
        let joined = "forebay; fwd=stale; fwd-status=200; stored; collapsed";
        assert_eq!(cache_status(&response), joined);
        assert_eq!(status_and_text(response).await.1, "new");
    }
    let response = forebay.get_after_fetch("/").await;
    // It is as old as the time that the fetch took.
    assert_eq!(cache_status(&response), "forebay; hit; ttl=40");
    assert_eq!(status_and_text(response).await.1, "new");
    origin.got_nothing();
}

fn new_object() -> Response<Body> {
    response(200, "max-age=60", "new")
}

#[tokio::test]
async fn a_fetch_in_the_background_or_a_late_one_acts_on_the_object_like_any_other() {
    for (times, is_late) in [
        ("max-age=60, stale-while-revalidate=30", false),
        ("max-age=60, stale-if-error=30", true),
    ] {
        for (answer, member, text) in [
            (
                response(304, "max-age=60", ""),
                "forebay; hit; ttl=60",
                "old",
            ),
            (new_object(), "forebay; hit; ttl=60", "new"),
            (
                response(200, "no-store", "private"),
                "forebay; fwd=uri-miss; fwd-status=200; stored",
                "new",
            ),
            (
                response(304, "no-store", ""),
                "forebay; fwd=uri-miss; fwd-status=200; stored",
                "new",
            ),
        ] {
            let mut origin = Origin::start().await;
            let forebay = start_with(&mut origin, times).await;
            forebay.clock.advance(60);
            let exchange = if is_late {
                become_late(&forebay, &mut origin).await
            } else {
                let stale = "forebay; hit; ttl=0; detail=stale-while-revalidate";
                check_old(&forebay, stale).await;
                origin.request().await
            };
            let is_a_200 = answer.status() == StatusCode::OK;
            exchange.answer(answer);
            forebay.no_fetch_runs().await;
            // The 304 is not remembered.
            if member.contains("miss") && is_a_200 {
                forebay.forget_unstored();
            }
            let mut waiting = send_all(&forebay, [get("/")]).await;
            if member.contains("miss") {
                origin.request().await.answer(new_object());
            }
            let response = waiting.remove(0).await.unwrap();
            assert_eq!(cache_status(&response), member);
            assert_eq!(status_and_text(response).await.1, text);
            origin.got_nothing();
        }
    }
}

#[tokio::test]
async fn a_stale_object_that_cannot_be_read_counts_as_absent() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, "max-age=60, stale-while-revalidate=30").await;
    forebay.clock.advance(60);
    fs::write(&object_files(forebay.dir.path())[0], "").unwrap();
    let mut waiting = send_all(&forebay, [get("/")]).await;
    let exchange = origin.request().await;
    assert!(!exchange.request.headers.contains_key(IF_NONE_MATCH));
    exchange.answer(new_object());
    let response = waiting.remove(0).await.unwrap();
    let expected = "forebay; fwd=uri-miss; fwd-status=200; stored";
    assert_eq!(cache_status(&response), expected);
    assert_eq!(status_and_text(response).await.1, "new");
}

#[tokio::test]
async fn a_stale_object_is_served_while_the_origin_is_down_a_month_later() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, "max-age=60, stale-if-error=2592000").await;
    let (_socket, upstream) = no_upstream();
    let forebay = forebay.restart(&route_to(upstream)).await;
    forebay.clock.advance(2_592_000);
    let mut client = Client::connect(forebay.address()).await;
    let response = client.send(get("/")).await;
    assert_eq!(response.headers()[AGE], "2592000");
    let failed = "forebay; fwd=stale; ttl=-2591940; detail=stale-if-error";
    check_is_old(response, failed, "old").await;

    // The last second of its if-error time, and the end of it.
    forebay.clock.advance(59);
    let response = client.send(get("/")).await;
    let failed = "forebay; fwd=stale; ttl=-2591999; detail=stale-if-error";
    check_is_old(response, failed, "old").await;
    forebay.clock.advance(1);
    let response = client.send(get("/")).await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(cache_status(&response), "");
}

#[tokio::test]
async fn everyone_who_waits_gets_the_object_when_the_fetch_fails() {
    for status in [Some(500), Some(502), Some(503), Some(504), None] {
        let mut origin = Origin::start().await;
        let forebay = start_with(&mut origin, "max-age=60, stale-if-error=30").await;
        forebay.clock.advance(70);
        let waiting = send_all(&forebay, [get("/"), get("/"), head("/")]).await;
        let exchange = origin.request().await;
        let fwd_status = match status {
            Some(status) => {
                exchange.answer(response(status, "max-age=60", "down"));
                format!("; fwd-status={status}")
            }
            None => {
                drop(exchange);
                drop(origin.request().await);
                String::new()
            }
        };
        let joined = ["", "; collapsed", "; collapsed"];
        for ((response, joined), text) in waiting.into_iter().zip(joined).zip(["old", "old", ""]) {
            let response = response.await.unwrap();
            let expected =
                format!("forebay; fwd=stale{fwd_status}{joined}; ttl=-10; detail=stale-if-error");
            assert_eq!(response.headers()[AGE], "70");
            check_is_old(response, &expected, text).await;
        }
        origin.got_nothing();
        assert_eq!(object_files(forebay.dir.path()).len(), 1);
    }
}

#[tokio::test]
async fn an_object_without_a_validator_or_of_another_status_is_served_on_a_failure_too() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut missing = response(404, "max-age=60, stale-if-error=30", "old");
    missing.headers_mut().remove("etag");
    store(&forebay, &mut origin, missing).await;
    forebay.clock.advance(60);
    let mut waiting = send_all(&forebay, [get("/")]).await;
    let exchange = origin.request().await;
    fail(&forebay, &mut origin, exchange, true).await;
    let response = waiting.remove(0).await.unwrap();
    let expected = "forebay; fwd=stale; fwd-status=503; ttl=0; detail=stale-if-error";
    assert_eq!(cache_status(&response), expected);
    let expected = (StatusCode::NOT_FOUND, "old".to_owned());
    assert_eq!(status_and_text(response).await, expected);
}

/// Has a GET for `/` start a fetch that becomes late, and checks that it gets
/// the old object then. Gives the request of the fetch, which still runs.
pub async fn become_late(forebay: &Forebay, origin: &mut Origin) -> Exchange {
    let mut waiting = send_all(forebay, [get("/")]).await;
    let exchange = origin.request().await;
    move_time(15).await;
    let response = waiting.remove(0).await.unwrap();
    assert!(cache_status(&response).starts_with("forebay; fwd=stale; ttl="));
    assert_eq!(status_and_text(response).await.1, "old");
    assert_eq!(forebay.server.running_fetches(), 1);
    exchange
}

#[tokio::test]
async fn everyone_gets_the_object_15_seconds_after_the_start_of_a_fetch_that_still_runs() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, "max-age=60, stale-if-error=30").await;
    forebay.clock.advance(70);
    let mut waiting = send_all(&forebay, [get("/")]).await;
    let exchange = origin.request().await;
    let start = Instant::now();
    move_time(10).await;
    waiting.extend(send_all(&forebay, [get("/"), head("/")]).await);
    pause();
    let expected = [("", "old"), ("; collapsed", "old"), ("; collapsed", "")];
    for (response, (joined, text)) in waiting.into_iter().zip(expected) {
        let member = format!("forebay; fwd=stale{joined}; ttl=-10; detail=stale-if-error");
        check_is_old(response.await.unwrap(), &member, text).await;
    }
    assert_elapsed(start, 15);
    resume();

    // Those who come later get it at once, also past its if-error time.
    for ttl in [-10, -110] {
        let member = format!("forebay; fwd=stale; collapsed; ttl={ttl}; detail=stale-if-error");
        check_old(&forebay, &member).await;
        forebay.clock.advance(100);
    }
    origin.got_nothing();
    assert_eq!(forebay.server.running_fetches(), 1);
    drop(exchange);
}

#[tokio::test]
async fn a_request_reads_the_new_object_once_a_late_fetch_has_its_head() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, "max-age=60, stale-if-error=30").await;
    forebay.clock.advance(60);
    let exchange = become_late(&forebay, &mut origin).await;
    let mut body = exchange.answer_in_parts(new_object().map(|_| ()));
    let mut response = in_time(async {
        loop {
            let mut client = Client::connect(forebay.address()).await;
            let response = client.send(get("/")).await;
            if !cache_status(&response).contains("stale-if-error") {
                break response;
            }
        }
    })
    .await;
    let member = "forebay; fwd=stale; fwd-status=200; stored; collapsed";
    assert_eq!(cache_status(&response), member);
    body.send_data("first".into()).await.unwrap();
    assert_eq!(part(&mut response).await, "first");
    origin.got_nothing();
}

/// How the fetch ends that is late.
#[derive(Clone, Copy, Debug)]
enum End {
    Status,
    Broken,
    Timeout,
}

#[tokio::test]
async fn the_10_seconds_begin_when_a_late_fetch_fails() {
    for end in [End::Status, End::Broken, End::Timeout] {
        let mut origin = Origin::start().await;
        let forebay = start_with(&mut origin, "max-age=60, stale-if-error=300").await;
        forebay.clock.advance(60);
        let exchange = become_late(&forebay, &mut origin).await;
        forebay.clock.advance(45);
        match end {
            End::Status => fail(&forebay, &mut origin, exchange, true).await,
            End::Broken => fail(&forebay, &mut origin, exchange, false).await,
            End::Timeout => {
                move_time(44).await;
                let member = "forebay; fwd=stale; collapsed; ttl=-45; detail=stale-if-error";
                check_old(&forebay, member).await;
                move_time(1).await;
                forebay.no_fetch_runs().await;
                drop(exchange);
            }
        }
        for ttl in [-45, -54] {
            let member = format!("forebay; hit; ttl={ttl}; detail=stale-if-error");
            check_old(&forebay, &member).await;
            forebay.clock.advance(9);
        }
        origin.got_nothing();
        let mut waiting = send_all(&forebay, [get("/")]).await;
        origin.request().await.answer(new_object());
        let response = waiting.remove(0).await.unwrap();
        assert_eq!(status_and_text(response).await.1, "new", "{end:?}");
    }
}

/// What is stored for `/` when a fetch starts that does not serve it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NotServed {
    Nothing,
    Damaged,
    WithoutIfErrorTime,
    /// Its if-error time ends when the fetch starts.
    Past,
    /// Its if-error time ends before the fetch is late.
    PastWhenLate,
}

#[tokio::test]
async fn everyone_waits_for_a_late_fetch_when_no_object_may_be_served() {
    use NotServed::*;
    for what in [Nothing, Damaged, WithoutIfErrorTime, Past, PastWhenLate] {
        for has_response in [true, false] {
            let mut origin = Origin::start().await;
            let forebay = match what {
                Nothing => start_for(origin.address()).await,
                WithoutIfErrorTime => start_with(&mut origin, "max-age=60").await,
                _ => start_with(&mut origin, "max-age=60, stale-if-error=30").await,
            };
            if what == Damaged {
                fs::write(&object_files(forebay.dir.path())[0], "").unwrap();
            }
            forebay.clock.advance(if what == Past { 90 } else { 80 });
            let mut waiting = send_all(&forebay, [get("/")]).await;
            let exchange = origin.request().await;
            if what == PastWhenLate {
                forebay.clock.advance(10);
            }
            move_time(15).await;
            waiting.extend(send_all(&forebay, [get("/")]).await);
            move_time(44).await;
            forebay.has_seen_all().await;
            let expected = if has_response {
                exchange.answer(new_object());
                (StatusCode::OK, "new")
            } else {
                move_time(1).await;
                let text = "the upstream did not respond in time\n";
                (StatusCode::GATEWAY_TIMEOUT, text)
            };
            for response in waiting {
                let (status, text) = status_and_text(response.await.unwrap()).await;
                assert_eq!((status, &text[..]), expected, "{what:?}");
            }
            origin.got_nothing();
        }
    }
}

#[tokio::test]
async fn the_time_when_the_failure_is_known_decides() {
    for has_response in [true, false] {
        for (seconds, is_served) in [(9, true), (10, false)] {
            let mut origin = Origin::start().await;
            let forebay = start_with(&mut origin, "max-age=60, stale-if-error=30").await;
            forebay.clock.advance(80);
            let mut waiting = send_all(&forebay, [get("/")]).await;
            let exchange = origin.request().await;
            forebay.clock.advance(seconds);
            fail(&forebay, &mut origin, exchange, has_response).await;
            // What comes after it changes nothing.
            forebay.clock.advance(100);
            let response = waiting.remove(0).await.unwrap();
            let expected = match (is_served, has_response) {
                (true, _) => StatusCode::OK,
                (false, true) => StatusCode::SERVICE_UNAVAILABLE,
                (false, false) => StatusCode::BAD_GATEWAY,
            };
            assert_eq!(response.status(), expected, "{seconds} {has_response}");
            assert_eq!(object_files(forebay.dir.path()).len(), 1);
        }
    }
}

#[tokio::test]
async fn no_fetch_starts_for_10_seconds_after_a_failure() {
    for has_response in [true, false] {
        let mut origin = Origin::start().await;
        let forebay = start_with(&mut origin, "max-age=60, stale-if-error=300").await;
        forebay.clock.advance(60);
        let mut waiting = send_all(&forebay, [get("/")]).await;
        for ttl in [-5, -20] {
            let exchange = origin.request().await;
            // They count from when the failure is known.
            forebay.clock.advance(5);
            fail(&forebay, &mut origin, exchange, has_response).await;
            waiting.remove(0).await.unwrap();
            let member = |ttl| format!("forebay; hit; ttl={ttl}; detail=stale-if-error");
            check_old(&forebay, &member(ttl)).await;
            forebay.clock.advance(9);
            check_old(&forebay, &member(ttl - 9)).await;
            origin.got_nothing();
            forebay.clock.advance(1);
            waiting = send_all(&forebay, [get("/")]).await;
        }

        origin
            .request()
            .await
            .answer(response(304, "max-age=60", ""));
        let response = waiting.remove(0).await.unwrap();
        let expected = "forebay; fwd=stale; fwd-status=304; stored";
        check_is_old(response, expected, "old").await;
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_failure_in_the_background_holds_back_the_next_only_with_an_if_error_time() {
    let mut origin = Origin::start().await;
    let both = "max-age=60, stale-while-revalidate=5, stale-if-error=30";
    let forebay = start_with(&mut origin, both).await;
    forebay.clock.advance(61);
    let while_revalidate = "forebay; hit; ttl=-1; detail=stale-while-revalidate";
    check_old(&forebay, while_revalidate).await;
    let exchange = origin.request().await;
    fail(&forebay, &mut origin, exchange, true).await;
    check_old(&forebay, while_revalidate).await;
    forebay.clock.advance(5);
    let if_error = "forebay; hit; ttl=-6; detail=stale-if-error";
    check_old(&forebay, if_error).await;
    origin.got_nothing();

    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, "max-age=60, stale-while-revalidate=5").await;
    forebay.clock.advance(61);
    for _ in 0..2 {
        check_old(&forebay, while_revalidate).await;
        let exchange = origin.request().await;
        fail(&forebay, &mut origin, exchange, true).await;
    }
    origin.got_nothing();
}

#[tokio::test]
async fn a_body_that_breaks_off_is_a_failure_too() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, "max-age=60, stale-if-error=30").await;
    forebay.clock.advance(60);
    let mut waiting = send_all(&forebay, [get("/")]).await;
    let answer = Response::builder()
        .header("cache-control", "max-age=60")
        .header("content-length", "10")
        .body(())
        .unwrap();
    let mut body = origin.request().await.answer_in_parts(answer);
    body.send_data("first".into()).await.unwrap();
    let mut response = waiting.remove(0).await.unwrap();
    assert_eq!(part(&mut response).await, "first");
    drop(body);
    assert!(client::body(response).await.is_err());
    forebay.no_fetch_runs().await;
    forebay.clock.advance(9);
    check_old(&forebay, "forebay; hit; ttl=-9; detail=stale-if-error").await;
    origin.got_nothing();
    assert!(files(&forebay.dir.path().join("tmp")).is_empty());

    forebay.clock.advance(1);
    let mut waiting = send_all(&forebay, [get("/")]).await;
    origin.request().await.answer(new_object());
    let response = waiting.remove(0).await.unwrap();
    assert_eq!(status_and_text(response).await.1, "new");
}

#[tokio::test]
async fn an_object_that_forbids_it_is_never_served_stale() {
    for cache_control in [
        "max-age=60, stale-while-revalidate=30, stale-if-error=30, must-revalidate",
        "max-age=60, stale-while-revalidate=30, stale-if-error=30, proxy-revalidate",
        "s-maxage=60, stale-while-revalidate=30, stale-if-error=30",
        "max-age=60, stale-while-revalidate=30, stale-if-error=30, no-cache",
        "max-age=60",
    ] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        let mut waiting = send_all(&forebay, [get("/")]).await;
        let answer = response(200, cache_control, "old");
        origin.request().await.answer(answer);
        status_and_text(waiting.remove(0).await.unwrap()).await;
        forebay.no_fetch_runs().await;
        forebay.clock.advance(61);
        // The second one comes within 10 seconds after the failure.
        for has_response in [true, false] {
            let mut waiting = send_all(&forebay, [get("/")]).await;
            let exchange = origin.request().await;
            fail(&forebay, &mut origin, exchange, has_response).await;
            let response = waiting.remove(0).await.unwrap();
            let expected = if has_response { 503 } else { 502 };
            assert_eq!(response.status(), expected, "{cache_control}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failure_while_a_request_is_looked_up_starts_no_fetch() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, "max-age=60, stale-if-error=300").await;
    forebay.clock.advance(60);
    let mut client = Client::connect(forebay.address()).await;
    let first = tokio::spawn(async move { client.send(get("/")).await });
    let exchange = origin.request().await;

    let mut client = Client::connect(forebay.address()).await;
    let held = forebay.clock.hold(0);
    let second = tokio::spawn(async move { client.send(get("/")).await });
    let held = held.await;
    forebay.clock.advance(1);
    fail(&forebay, &mut origin, exchange, true).await;
    drop(held);
    let response = tokio::select! {
        response = second => response.unwrap(),
        exchange = origin.request() => panic!("the origin got {:?}", exchange.request),
    };
    let expected = "forebay; hit; ttl=-1; detail=stale-if-error";
    check_is_old(response, expected, "old").await;
    status_and_text(first.await.unwrap()).await;
}

/// Checks that a request may join the fetch until its failure is noted.
/// `held` is the one that takes the time to note it.
async fn check_is_still_joined(forebay: &Forebay, held: impl Future<Output = Held>) {
    let held = held.await;
    let running = forebay.server.running_fetches();
    assert_eq!(running, 1, "a request in between starts another fetch");
    drop(held);
    forebay.no_fetch_runs().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_joins_a_fetch_until_its_failure_is_noted() {
    let mut origin = Origin::start().await;
    let forebay = start_with(&mut origin, "max-age=60, stale-if-error=300").await;
    let address = forebay.address();
    let send = || {
        forebay.clock.advance(60);
        tokio::spawn(async move { Client::connect(address).await.send(get("/")).await })
    };

    let waiting = send();
    let exchange = origin.request().await;
    // The first to take the time is the one who gets the head.
    let held = forebay.clock.hold(1);
    exchange.answer(response(503, "no-store", "down"));
    check_is_still_joined(&forebay, held).await;
    waiting.await.unwrap();

    let waiting = send();
    drop(origin.request().await);
    let exchange = origin.request().await;
    let held = forebay.clock.hold(0);
    drop(exchange);
    check_is_still_joined(&forebay, held).await;
    waiting.await.unwrap();

    let waiting = send();
    let answer = Response::builder()
        .header("cache-control", "max-age=60")
        .header("content-length", "10")
        .body(())
        .unwrap();
    let body = origin.request().await.answer_in_parts(answer);
    waiting.await.unwrap();
    let held = forebay.clock.hold(0);
    drop(body);
    check_is_still_joined(&forebay, held).await;
}
