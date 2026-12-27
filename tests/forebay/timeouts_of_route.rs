//! Routes with times of their own for a fetch and a pass.

use http_body_util::BodyExt;
use hyper::{
    Request, Response, StatusCode,
    body::Incoming,
    header::{HOST, RANGE},
};
use tokio::{
    task::JoinHandle,
    time::{Instant, pause, resume},
};

use crate::{
    Body, Forebay,
    addresses::failure,
    cache_status,
    client::{Client, part, status_and_text},
    exchange, files, fresh, get, head, in_parts,
    lifetime::{silent, start_with_keys},
    origin::{Exchange, Origin},
    passed, send_all,
    stale::response,
    start,
    timeouts::{assert_elapsed, bounded, move_time},
};

/// The times of a route, in seconds, and a path that it takes.
struct Times {
    uri: &'static str,
    head_timeout: u64,
    body_timeout: u64,
    late_after: u64,
}

const ROUTES: [Times; 3] = [
    Times {
        uri: "/a.short",
        head_timeout: 20,
        body_timeout: 30,
        late_after: 8,
    },
    Times {
        uri: "/a.long",
        head_timeout: 80,
        body_timeout: 100,
        late_after: 25,
    },
    // It has none of the keys.
    Times {
        uri: "/a.none",
        head_timeout: 60,
        body_timeout: 60,
        late_after: 15,
    },
];

/// Starts forebay with the [`ROUTES`], which all have `origins` as the addresses
/// of their upstream. Each may serve an object for a second while it asks
/// for it again, and for an hour when that fails.
async fn start_with_routes(origins: &[Origin; 2]) -> Forebay {
    let addresses = origins
        .each_ref()
        .map(|origin| origin.address().to_string());
    let [short, long, _] = ROUTES;
    let keys = |times: Times| {
        format!(
            r#"head_timeout = "{}s", body_timeout = "{}s", late_after = "{}s""#,
            times.head_timeout, times.body_timeout, times.late_after
        )
    };
    let (short, long) = (keys(short), keys(long));
    let all = format!(
        r#"upstream = {addresses:?}, lifetime = "0s", stale_while_revalidate = "1s",
            stale_if_error = "1h""#
    );
    start(&format!(
        r#"route = [
            {{ suffix = ".short", {all}, {short} }},
            {{ suffix = ".long", {all}, {long} }},
            {{ {all} }},
        ]"#
    ))
    .await
}

/// Has an object with the text `old` stored for `uri`.
async fn store_old(forebay: &Forebay, origin: &mut Origin, uri: &str) {
    let mut client = Client::connect(forebay.address()).await;
    let answer = silent(StatusCode::OK, "old");
    let response = exchange(&mut client, origin, get(uri), answer).await;
    let member = "forebay; fwd=uri-miss; fwd-status=200; stored";
    assert_eq!(cache_status(&response), member);
    status_and_text(response).await;
    forebay.no_fetch_runs().await;
}

async fn check_old(response: Response<Incoming>, member: &str) {
    assert_eq!(cache_status(&response), member);
    assert_eq!(status_and_text(response).await.1, "old");
}

/// Which sending of a request the test leaves without an answer. Those before it
/// take 5 seconds.
#[derive(Clone, Copy, Debug)]
enum Sending {
    First,
    /// To the same address, after a connection that broke.
    OnceMore,
    /// To the next address, after a 503.
    NextAddress,
}

const SENDINGS: [Sending; 3] = [Sending::First, Sending::OnceMore, Sending::NextAddress];

/// Has the request that comes next get as far as this sending, and gives that.
async fn reach([first, second]: &mut [Origin; 2], sending: Sending) -> Exchange {
    let exchange = first.request().await;
    match sending {
        Sending::First => exchange,
        Sending::OnceMore => {
            move_time(5).await;
            drop(exchange);
            first.request().await
        }
        Sending::NextAddress => {
            move_time(5).await;
            exchange.answer(failure(503, "first"));
            second.request().await
        }
    }
}

async fn start_origins() -> [Origin; 2] {
    [Origin::start().await, Origin::start().await]
}

#[tokio::test]
async fn a_fetch_is_late_after_the_time_of_its_route() {
    let mut origins = start_origins().await;
    for (sending, is_in_background) in SENDINGS.into_iter().flat_map(|s| [(s, false), (s, true)]) {
        let forebay = start_with_routes(&origins).await;
        for Times {
            uri, late_after, ..
        } in ROUTES
        {
            store_old(&forebay, &mut origins[0], uri).await;
            let mut client = Client::connect(forebay.address()).await;
            let mut waiting = Vec::new();
            if is_in_background {
                let at_once = "forebay; hit; ttl=0; detail=stale-while-revalidate";
                check_old(client.send(get(uri)).await, at_once).await;
                forebay.clock.advance(1);
            } else {
                forebay.clock.advance(1);
                waiting = send_all(&forebay, [get(uri)]).await;
            }
            // Counted from the first sending, whichever is in progress then.
            let start = Instant::now();
            let exchange = reach(&mut origins, sending).await;
            move_time(1).await;
            let mut members = vec![""; waiting.len()];
            members.push("; collapsed");
            waiting.extend(send_all(&forebay, [get(uri)]).await);
            pause();
            for (response, joined) in waiting.into_iter().zip(members) {
                let member = format!("forebay; fwd=stale{joined}; ttl=-1; detail=stale-if-error");
                check_old(response.await.unwrap(), &member).await;
                assert_elapsed(start, late_after);
            }
            resume();

            assert_eq!(forebay.server.running_fetches(), 1, "{uri}");
            let late = "forebay; fwd=stale; collapsed; ttl=-1; detail=stale-if-error";
            check_old(client.send(get(uri)).await, late).await;
            // Unlike a 503, it is not sent on to the next address.
            exchange.answer(failure(500, "down"));
            forebay.no_fetch_runs().await;
            let failed = "forebay; hit; ttl=-1; detail=stale-if-error";
            check_old(client.send(get(uri)).await, failed).await;
            for origin in &mut origins {
                origin.got_nothing();
            }
        }
    }
}

/// Checks that a request which waits for a head from now on gets a response
/// with this status after so many seconds.
async fn check_out_of_time(
    waiting: JoinHandle<Response<Incoming>>,
    seconds: u64,
    status: StatusCode,
) {
    pause();
    let start = Instant::now();
    let response = bounded(waiting).await.unwrap();
    assert_elapsed(start, seconds);
    resume();
    assert_eq!(response.status(), status);
}

/// A GET for a part that is far from the start, which is passed when nothing is
/// stored.
fn far(uri: &str) -> Request<Body> {
    let mut request = get(uri);
    let range = "bytes=9000000-9000001".parse().unwrap();
    request.headers_mut().insert(RANGE, range);
    request
}

#[tokio::test]
async fn a_head_has_the_time_of_its_route_to_arrive() {
    let mut origins = start_origins().await;
    let forebay = start_with_routes(&origins).await;
    for Times {
        uri, head_timeout, ..
    } in ROUTES
    {
        for sending in SENDINGS {
            let status = match sending {
                Sending::First | Sending::OnceMore => StatusCode::GATEWAY_TIMEOUT,
                Sending::NextAddress => StatusCode::SERVICE_UNAVAILABLE,
            };
            for request in [get(uri), passed(uri), head(uri), far(uri)] {
                let mut waiting = send_all(&forebay, [request]).await;
                let _exchange = reach(&mut origins, sending).await;
                check_out_of_time(waiting.remove(0), head_timeout, status).await;
            }
        }

        // The second is passed when the fetch stores nothing.
        let mut waiting = send_all(&forebay, [get(uri), get(uri)]).await;
        let fetch = origins[0].request().await;
        fetch.answer(response(200, "no-store", "one"));
        let _passed = origins[0].request().await;
        check_out_of_time(waiting.remove(1), head_timeout, StatusCode::GATEWAY_TIMEOUT).await;
        for origin in &mut origins {
            origin.got_nothing();
        }
    }
}

#[tokio::test]
async fn a_head_has_the_time_of_its_route_after_the_body_of_the_request_last_moved() {
    let mut origins = start_origins().await;
    let forebay = start_with_routes(&origins).await;
    for Times {
        uri, head_timeout, ..
    } in ROUTES
    {
        let (mut body, request_body) = in_parts();
        let request = Request::post(uri).header(HOST, "www.example.com");
        let request = request.body(request_body).unwrap();
        let mut waiting = send_all(&forebay, [request]).await;
        let mut exchange = origins[0].request().await;
        // The last move is soon after the time that the head had at first.
        for seconds in [head_timeout - 10, 15] {
            move_time(seconds).await;
            body.send_data("part".into()).await.unwrap();
            assert_eq!(exchange.part().await.unwrap(), "part");
        }
        check_out_of_time(waiting.remove(0), head_timeout, StatusCode::GATEWAY_TIMEOUT).await;
    }
}

#[tokio::test]
async fn a_body_may_stand_still_for_the_time_of_its_route() {
    let mut origins = start_origins().await;
    let forebay = start_with_routes(&origins).await;
    for Times {
        uri, body_timeout, ..
    } in ROUTES
    {
        for (sending, request) in SENDINGS
            .into_iter()
            .flat_map(|sending| [(sending, get(uri)), (sending, passed(uri))])
        {
            let mut waiting = send_all(&forebay, [request]).await;
            let head = fresh("").map(|_| ());
            let mut body = reach(&mut origins, sending).await.answer_in_parts(head);
            body.send_data("first".into()).await.unwrap();
            let mut response = waiting.remove(0).await.unwrap();
            assert_eq!(part(&mut response).await, "first");
            pause();
            let start = Instant::now();
            let end = bounded(response.frame()).await;
            assert!(end.expect("the body does not end").is_err(), "{uri}");
            assert_elapsed(start, body_timeout);
            resume();
            forebay.no_fetch_runs().await;
            assert!(files(&forebay.dir.path().join("tmp")).is_empty());
        }
    }
}

#[tokio::test]
async fn a_head_that_is_out_of_time_before_the_fetch_is_late_is_a_failure() {
    let mut origin = Origin::start().await;
    let keys =
        r#", lifetime = "0s", stale_if_error = "30s", head_timeout = "10s", late_after = "20s""#;
    let forebay = start_with_keys(&origin, keys).await;
    store_old(&forebay, &mut origin, "/").await;

    let mut waiting = send_all(&forebay, [get("/")]).await;
    let exchange = origin.request().await;
    pause();
    let start = Instant::now();
    let response = bounded(waiting.remove(0)).await.unwrap();
    let stale = "forebay; fwd=stale; ttl=0; detail=stale-if-error";
    check_old(response, stale).await;
    assert_elapsed(start, 10);
    resume();
    assert_eq!(forebay.server.running_fetches(), 0);
    drop(exchange);
    forebay.clock.advance(9);
    let response = forebay.get_after_fetch("/").await;
    check_old(response, "forebay; hit; ttl=-9; detail=stale-if-error").await;
    origin.got_nothing();

    // Without an object that may be served, everyone gets the timeout.
    forebay.clock.advance(21);
    let mut waiting = send_all(&forebay, [get("/")]).await;
    let _exchange = origin.request().await;
    pause();
    let start = Instant::now();
    let response = bounded(waiting.remove(0)).await.unwrap();
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert_elapsed(start, 10);
}

#[tokio::test]
async fn a_time_that_is_too_far_away_never_comes() {
    let mut origin = Origin::start().await;
    let far = |key| format!(r#", {key} = "18446744073709551615s""#);
    let times = ["head_timeout", "body_timeout", "late_after"].map(far);
    let keys = format!(
        r#", lifetime = "0s", stale_if_error = "1h"{}"#,
        times.concat()
    );
    let forebay = start_with_keys(&origin, &keys).await;
    store_old(&forebay, &mut origin, "/").await;
    for request in [get("/"), passed("/")] {
        let mut waiting = send_all(&forebay, [request]).await;
        let exchange = origin.request().await;
        move_time(100_000).await;
        forebay.has_seen_all().await;
        assert!(!waiting[0].is_finished());
        let mut body = exchange.answer_in_parts(fresh("").map(|_| ()));
        let mut response = waiting.remove(0).await.unwrap();
        body.send_data("first".into()).await.unwrap();
        assert_eq!(part(&mut response).await, "first");
        move_time(100_000).await;
        forebay.has_seen_all().await;
        body.send_data("last".into()).await.unwrap();
        drop(body);
        assert_eq!(status_and_text(response).await.1, "last");
        forebay.no_fetch_runs().await;
    }
}
