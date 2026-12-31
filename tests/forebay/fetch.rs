use std::{collections::HashSet, fs, net::SocketAddr, path::Path, time::Duration};

use http_body_util::BodyExt;
use hyper::{
    Method, Request, Response, StatusCode, Version,
    body::Incoming,
    header::{
        ACCEPT_ENCODING, AGE, CACHE_CONTROL, CONNECTION, CONTENT_LENGTH, ETAG, HOST, HeaderMap,
        HeaderValue, TRANSFER_ENCODING, UPGRADE,
    },
    http::request::Parts,
};
use tokio::{
    task::JoinHandle,
    time::{Instant, advance, pause, resume},
};

use crate::{
    Body, Forebay, cache_status,
    client::{self, Client, part, status_and_text},
    exchange, files, fresh, get, head, headers, in_time, log, no_upstream, object_files,
    origin::{Exchange, Origin, start_raw, start_raw_told},
    passed, route_to, send_all, start_for, store, whole,
};

/// An `Accept-Encoding` that no fetch sends.
const MARK: HeaderValue = HeaderValue::from_static("gzip, deflate");

/// A request for `/` whose `Accept-Encoding` tells it from that of a fetch.
fn marked(method: Method) -> Request<Body> {
    let mut request = get("/");
    *request.method_mut() = method;
    request.headers_mut().insert(ACCEPT_ENCODING, MARK);
    request
}

fn is_of_a_fetch(headers: &HeaderMap) -> bool {
    headers[ACCEPT_ENCODING] != MARK
}

/// Starts forebay with an object for `/`, which is stale.
pub async fn start_with_stale(origin: &mut Origin) -> Forebay {
    let forebay = start_for(origin.address()).await;
    store(&forebay, origin, fresh("stale")).await;
    forebay.clock.advance(60);
    forebay
}

/// Checks that a stale object of `start_with_stale` is still there, and no
/// unfinished file.
#[track_caller]
fn check_stays(forebay: &Forebay) {
    let dir = forebay.dir.path();
    let objects = object_files(dir);
    assert_eq!(objects.len(), 1);
    assert!(fs::read(&objects[0]).unwrap().ends_with(b"stale"));
    assert!(files(&dir.join("tmp")).is_empty());
}

/// Has forebay keep `count` connections to the origin, and gives their ends.
pub async fn keep_connections(
    forebay: &Forebay,
    origin: &mut Origin,
    count: usize,
) -> Vec<SocketAddr> {
    let waiting = send_all(forebay, (0..count).map(|_| passed("/passed"))).await;
    let mut exchanges = Vec::new();
    for _ in 0..count {
        exchanges.push(origin.request().await);
    }
    let peers = exchanges.iter().map(|exchange| exchange.peer).collect();
    for exchange in exchanges {
        exchange.answer(Response::new(whole("")));
    }
    for response in waiting {
        status_and_text(response.await.unwrap()).await;
    }
    forebay.has_seen_all().await;
    peers
}

/// What `future` gives while the origin closes the connection of every
/// request, with how many it got.
async fn while_dropped<F: Future>(origin: &mut Origin, future: F) -> (F::Output, usize) {
    let mut requests = 0;
    let output = tokio::select! {
        output = future => output,
        _ = async {
            loop {
                drop(origin.request().await);
                requests += 1;
            }
        } => unreachable!(),
    };
    origin.got_nothing();
    (output, requests)
}

/// Checks that `second` is the request `first`, which came from `peer`, once
/// more, on a connection that is neither that one nor one of `kept`.
#[track_caller]
fn check_second(second: &Exchange, first: &Parts, peer: SocketAddr, kept: &[SocketAddr]) {
    assert_ne!(second.peer, peer);
    assert!(
        !kept.contains(&second.peer),
        "the second request came on a connection that was kept"
    );
    assert_eq!(second.request.method, first.method);
    assert_eq!(second.request.uri, first.uri);
    assert_eq!(second.request.headers, first.headers);
}

/// The body that a client gets for a request with this method when a GET gets
/// `text`.
fn text_for(method: &Method, text: &'static str) -> &'static str {
    if method == Method::HEAD { "" } else { text }
}

/// Checks that the response to a request with this method is the 502 for an
/// upstream that gave none.
async fn check_no_response(method: &Method, response: Response<Incoming>) {
    assert_eq!(cache_status(&response), "");
    let (status, text) = status_and_text(response).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(text, text_for(method, "the upstream gave no response\n"));
}

#[tokio::test]
async fn one_request_to_the_origin_serves_everyone_while_the_body_arrives() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let waiting = send_all(&forebay, (0..10).map(|_| get("/"))).await;
    let answer = Response::builder()
        .header(CACHE_CONTROL, "max-age=60")
        .body(())
        .unwrap();
    let mut body = origin.request().await.answer_in_parts(answer);
    let mut responses = Vec::new();
    for response in waiting {
        responses.push(response.await.unwrap());
    }
    body.send_data("first".into()).await.unwrap();
    for response in &mut responses {
        assert_eq!(part(response).await, "first");
    }

    let mut late = Client::connect(forebay.address()).await;
    let mut late = late.send(get("/")).await;
    assert_eq!(part(&mut late).await, "first");
    responses.push(late);
    body.send_data("second".into()).await.unwrap();
    drop(body);
    for response in responses {
        assert_eq!(response.headers()[TRANSFER_ENCODING], "chunked");
        assert_eq!(status_and_text(response).await.1, "second");
    }
    let response = forebay.get_after_fetch("/").await;
    assert_eq!(response.headers()[CONTENT_LENGTH], "11");
    assert_eq!(status_and_text(response).await.1, "firstsecond");
    origin.got_nothing();
}

#[tokio::test]
async fn an_object_answers_until_it_is_stale_and_is_then_replaced() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    for text in ["one", "two"] {
        let answer = exchange(&mut client, &mut origin, get("/"), fresh(text)).await;
        assert_eq!(answer.headers()[AGE], "0");
        assert_eq!(answer.headers()[CONTENT_LENGTH], "3");
        assert_eq!(status_and_text(answer).await.1, text);
        for (seconds, age, ttl) in [(0, "0", 60), (20, "20", 40), (39, "59", 1)] {
            forebay.clock.advance(seconds);
            let response = forebay.get_after_fetch("/").await;
            assert_eq!(response.headers()[AGE], age);
            assert_eq!(cache_status(&response), format!("forebay; hit; ttl={ttl}"));
            assert_eq!(status_and_text(response).await.1, text);
            origin.got_nothing();
        }
        forebay.clock.advance(1);
    }
}

#[tokio::test]
async fn the_time_that_the_head_took_counts_to_the_age() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut waiting = send_all(&forebay, [get("/")]).await;
    let exchange = origin.request().await;
    forebay.clock.advance(10);
    exchange.answer(fresh("some text"));
    let response = waiting.remove(0).await.unwrap();
    assert_eq!(response.headers()[AGE], "10");
    status_and_text(response).await;

    forebay.clock.advance(5);
    let response = forebay.get_after_fetch("/").await;
    assert_eq!(response.headers()[AGE], "15");
    assert_eq!(cache_status(&response), "forebay; hit; ttl=45");
}

#[tokio::test]
async fn a_second_forebay_answers_from_the_directory_with_the_origin_gone() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut answer = fresh("some text");
    answer.headers_mut().extend(headers(&[
        ("age", "7"),
        ("etag", "\"a\""),
        ("connection", "x-named"),
        ("x-named", "1"),
    ]));
    answer
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("max-age=5000000"));
    *answer.status_mut() = StatusCode::GONE;
    store(&forebay, &mut origin, answer).await;

    let (_socket, upstream) = no_upstream();
    let forebay = forebay.restart(&route_to(upstream)).await;
    // A month.
    forebay.clock.advance(2_592_000);
    let mut client = Client::connect(forebay.address()).await;
    let response = client.send(get("/")).await;
    assert_eq!(
        *response.headers(),
        headers(&[
            // When it came, as the origin gave none.
            ("date", "Tue, 01 Dec 2026 10:00:00 GMT"),
            ("cache-control", "max-age=5000000"),
            ("age", "2592007"),
            ("etag", "\"a\""),
            ("content-length", "9"),
            ("cache-status", "forebay; hit; ttl=2407993"),
        ])
    );
    assert_eq!(
        status_and_text(response).await,
        (StatusCode::GONE, "some text".to_owned())
    );
}

/// Checks the responses to three requests that waited for a fetch when the
/// response of the origin is `status` with `lines` and none that the others
/// may have. The lines that a `connection` among them names are to be gone.
async fn check_not_shared(
    forebay: &Forebay,
    origin: &mut Origin,
    status: u16,
    lines: &[(&'static str, &'static str)],
    detail: &str,
) {
    let answer = |text| {
        let mut answer = Response::new(whole(text));
        *answer.status_mut() = StatusCode::from_u16(status).unwrap();
        answer.headers_mut().extend(headers(lines));
        answer
    };
    let methods = [Method::GET, Method::GET, Method::HEAD];
    let mut waiting = send_all(forebay, methods.map(marked)).await;
    let first = origin.request().await;
    assert!(is_of_a_fetch(&first.request.headers));
    origin.got_nothing();
    first.answer(answer("first"));
    let expected = format!("forebay; fwd=stale; fwd-status={status}{detail}");
    let named = lines.iter().find(|(name, _)| *name == "connection");
    let is_of_connection =
        |line: &str| named.is_some_and(|named| [named.0, named.1].contains(&line));
    let check = |response: &Response<Incoming>| {
        assert_eq!(response.status(), status);
        for &(name, value) in lines {
            let expected = (!is_of_connection(name)).then_some(value);
            let got = response.headers().get(name);
            let got = got.map(|got| got.to_str().unwrap());
            assert_eq!(got, expected, "{status} {lines:?}");
        }
        assert!(!response.headers().contains_key(AGE));
        assert_eq!(cache_status(response), expected, "{status} {lines:?}");
    };
    let response = waiting.remove(0).await.unwrap();
    check(&response);
    assert_eq!(status_and_text(response).await.1, "first");

    for _ in 0..2 {
        let other = origin.request().await;
        assert!(!is_of_a_fetch(&other.request.headers), "it is passed");
        other.answer(answer("other"));
    }
    for (response, text) in waiting.into_iter().zip(["other", ""]) {
        let response = response.await.unwrap();
        check(&response);
        assert_eq!(status_and_text(response).await.1, text);
    }
    origin.got_nothing();
}

#[tokio::test]
async fn a_response_that_is_not_stored_goes_to_one_and_removes_the_object() {
    for (status, lines, detail) in [
        (200, &[][..], "no-lifetime"),
        (200, &[("cache-control", "no-store")], "no-store"),
        (200, &[("cache-control", "private")], "private"),
        (200, &[("cache-control", "a b")], "unreadable-cache-control"),
        (200, &[("cache-control", "max-age=0")], "not-reusable"),
        (
            200,
            &[("cache-control", "max-age=60"), ("set-cookie", "a=1")],
            "set-cookie",
        ),
        (
            200,
            &[("cache-control", "max-age=60"), ("vary", "*")],
            "vary",
        ),
        (
            200,
            &[("cache-control", "max-age=60"), ("content-encoding", "br")],
            "content-encoding",
        ),
        // It is judged by the headers that came, also those that go no further.
        (
            200,
            &[
                ("connection", "set-cookie"),
                ("cache-control", "max-age=60"),
                ("set-cookie", "a=1"),
            ],
            "set-cookie",
        ),
        (
            200,
            &[
                ("connection", "cache-control"),
                ("cache-control", "private"),
            ],
            "private",
        ),
        (403, &[("cache-control", "max-age=60")], "status"),
        (501, &[], "status"),
    ] {
        let mut origin = Origin::start().await;
        let forebay = start_with_stale(&mut origin).await;
        let detail = format!("; detail={detail}");
        check_not_shared(&forebay, &mut origin, status, lines, &detail).await;
        assert!(object_files(forebay.dir.path()).is_empty(), "{lines:?}");
        assert!(files(&forebay.dir.path().join("tmp")).is_empty());
    }
}

#[tokio::test]
async fn a_failure_of_the_origin_goes_to_one_and_the_object_stays() {
    for status in [500, 502, 503, 504] {
        let mut origin = Origin::start().await;
        let forebay = start_with_stale(&mut origin).await;
        let lines = &[("cache-control", "max-age=60"), ("retry-after", "5")];
        check_not_shared(&forebay, &mut origin, status, lines, "").await;
        check_stays(&forebay);
    }
}

#[tokio::test]
async fn a_request_that_waited_says_what_its_own_response_is() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut waiting = send_all(&forebay, [get("/"), get("/")]).await;
    let mut failure = Response::new(whole(""));
    *failure.status_mut() = StatusCode::BAD_GATEWAY;
    origin.request().await.answer(failure);
    let private = Response::builder()
        .header(CACHE_CONTROL, "private")
        .body(whole(""))
        .unwrap();
    origin.request().await.answer(private);
    let other = waiting.pop().unwrap().await.unwrap();
    let first = waiting.pop().unwrap().await.unwrap();
    assert_eq!(
        cache_status(&first),
        "forebay; fwd=uri-miss; fwd-status=502"
    );
    assert_eq!(
        cache_status(&other),
        "forebay; fwd=uri-miss; fwd-status=200; detail=private"
    );
}

#[tokio::test]
async fn everyone_gets_the_502_when_the_connection_breaks_and_the_object_stays() {
    let mut origin = Origin::start().await;
    let forebay = start_with_stale(&mut origin).await;
    let waiting = send_all(&forebay, (0..3).map(|_| get("/"))).await;
    let (responses, requests) = while_dropped(&mut origin, async {
        let mut responses = Vec::new();
        for response in waiting {
            responses.push(response.await.unwrap());
        }
        responses
    })
    .await;
    assert_eq!(requests, 2);
    for response in responses {
        check_no_response(&Method::GET, response).await;
    }
    check_stays(&forebay);

    // The next request is not held to the fetch that failed.
    store(&forebay, &mut origin, fresh("new")).await;
}

#[tokio::test]
async fn a_fetch_that_the_origin_drops_is_sent_once_more_on_a_new_connection() {
    for (kept, all_close) in [(0, false), (1, false), (3, false), (3, true)] {
        let mut origin = Origin::start().await;
        let forebay = start_with_stale(&mut origin).await;
        // The one of the stale object is not to be kept.
        origin.break_connections();
        forebay.has_seen_all().await;
        let peers = keep_connections(&forebay, &mut origin, kept).await;
        let logged = log::lines().len();

        let waiting = send_all(&forebay, (0..3).map(|_| marked(Method::GET))).await;
        let first = origin.request().await;
        assert_eq!(peers.contains(&first.peer), kept > 0, "{kept} are kept");
        let (peer, request) = (first.peer, first.request.clone());
        if all_close {
            origin.break_connections();
        } else {
            drop(first);
        }
        let second = origin.request().await;
        check_second(&second, &request, peer, &peers);
        second.answer(fresh("some text"));

        for (at, response) in waiting.into_iter().enumerate() {
            let response = response.await.unwrap();
            let joined = if at > 0 { "; collapsed" } else { "" };
            let expected = format!("forebay; fwd=stale; fwd-status=200; stored{joined}");
            assert_eq!(cache_status(&response), expected);
            assert_eq!(status_and_text(response).await.1, "some text");
        }
        let response = forebay.get_after_fetch("/").await;
        assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
        assert_eq!(status_and_text(response).await.1, "some text");
        origin.got_nothing();
        let lines = log::lines().split_off(logged);
        let is_of_a_request =
            |line: &&String| line.contains(r#"path="/" "#) || line.contains(r#"path="*" "#);
        let others: Vec<_> = lines.iter().filter(|line| !is_of_a_request(line)).collect();
        assert!(others.is_empty(), "{others:#?}");
    }
}

#[tokio::test]
async fn the_connection_of_a_second_request_is_not_used_again() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut peers = Vec::new();
    for uri in ["/a", "/b"] {
        let mut waiting = send_all(&forebay, [get(uri)]).await;
        drop(origin.request().await);
        let second = origin.request().await;
        peers.push(second.peer);
        second.answer(fresh("some text"));
        let response = waiting.remove(0).await.unwrap();
        assert_eq!(status_and_text(response).await.1, "some text");
        forebay.no_fetch_runs().await;
        forebay.has_seen_all().await;
    }
    assert_ne!(peers[0], peers[1], "two second requests share a connection");
}

#[tokio::test]
async fn the_age_counts_from_the_request_that_got_the_response() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut waiting = send_all(&forebay, [get("/")]).await;
    let first = origin.request().await;
    forebay.clock.advance(10);
    drop(first);
    let second = origin.request().await;
    forebay.clock.advance(5);
    second.answer(fresh("some text"));
    let response = waiting.remove(0).await.unwrap();
    assert_eq!(response.headers()[AGE], "5");
    status_and_text(response).await;
}

#[tokio::test]
async fn the_second_request_of_a_fetch_has_60_seconds_of_its_own() {
    let mut origin = Origin::start().await;
    let forebay = start_with_stale(&mut origin).await;
    let mut waiting = send_all(&forebay, [get("/")]).await;
    let first = origin.request().await;
    pause();
    advance(Duration::from_secs(40)).await;
    resume();
    drop(first);
    let second = origin.request().await;
    pause();
    let start = Instant::now();
    let response = waiting.remove(0).await.unwrap();
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    let elapsed = start.elapsed().as_secs();
    assert!((59..62).contains(&elapsed), "it took {elapsed} s");
    drop(second);
    origin.got_nothing();
    check_stays(&forebay);
}

/// Requests without a body that are passed when nothing is stored, each with
/// the member of `Cache-Status` that a 200 for it gets.
fn passes_without_a_body() -> [(Request<Body>, &'static str); 3] {
    let mut partial = passed("/a?b=c");
    partial.headers_mut().extend(headers(&[
        ("range", "bytes=0-4"),
        ("if-range", "\"a\""),
        ("if-none-match", "\"b\""),
        ("if-modified-since", "Tue, 01 Dec 2026 10:00:00 GMT"),
        ("accept-encoding", "gzip"),
        ("content-length", "0"),
        ("x-forwarded-for", "192.0.2.1"),
        ("x-forwarded-for", "192.0.2.2"),
    ]));
    let mut named = get("/");
    let lines = [("connection", "x-named"), ("x-named", "1")];
    named.headers_mut().extend(headers(&lines));
    [
        (
            partial,
            "forebay; fwd=bypass; fwd-status=200; detail=authorization",
        ),
        (
            named,
            "forebay; fwd=bypass; fwd-status=200; detail=connection",
        ),
        (head("/"), "forebay; fwd=uri-miss; fwd-status=200"),
    ]
}

#[tokio::test]
async fn a_pass_without_a_body_that_the_origin_drops_is_sent_once_more_on_a_new_connection() {
    for kept in [0, 1, 3] {
        for (request, expected) in passes_without_a_body() {
            let mut origin = Origin::start().await;
            let forebay = start_for(origin.address()).await;
            let peers = keep_connections(&forebay, &mut origin, kept).await;
            let logged = log::lines().len();
            let method = request.method().clone();
            let mut sent = request.headers().clone();
            sent.remove(CONNECTION);
            sent.remove("x-named");
            let mut client = Client::connect(forebay.address()).await;
            let (response, ()) = tokio::join!(client.send(request), async {
                let first = origin.request().await;
                let is_reused = kept > 0 && method != Method::HEAD;
                assert_eq!(peers.contains(&first.peer), is_reused, "{kept} are kept");
                let (peer, request) = (first.peer, first.request.clone());
                assert_eq!(request.method, method);
                assert_eq!(request.headers, sent);
                drop(first);
                let second = origin.request().await;
                check_second(&second, &request, peer, &peers);
                second.answer(Response::new(whole("second")));
            });
            assert_eq!(cache_status(&response), expected);
            assert_eq!(response.status(), StatusCode::OK);
            let text = text_for(&method, "second");
            assert_eq!(status_and_text(response).await.1, text);
            origin.got_nothing();
            assert_eq!(log::lines().len(), logged + 1, "{:#?}", log::lines());
        }
    }
}

/// Has a request for `/` wait for a fetch of another that is not stored, and
/// gives its response once the origin has what the fetch asked for.
async fn wait_for_a_fetch(
    forebay: &Forebay,
    origin: &mut Origin,
) -> JoinHandle<Response<Incoming>> {
    let mut waiting = send_all(forebay, [get("/"), marked(Method::GET)]).await;
    let fetch = origin.request().await;
    assert!(is_of_a_fetch(&fetch.request.headers));
    origin.got_nothing();
    fetch.answer(Response::new(whole("first")));
    let first = waiting.remove(0).await.unwrap();
    assert_eq!(status_and_text(first).await.1, "first");
    waiting.remove(0)
}

#[tokio::test]
async fn a_request_that_waited_and_that_the_origin_drops_is_sent_once_more() {
    for kept in [0, 3] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        let peers = keep_connections(&forebay, &mut origin, kept).await;
        let waiting = wait_for_a_fetch(&forebay, &mut origin).await;
        let first = origin.request().await;
        assert!(!is_of_a_fetch(&first.request.headers), "it is passed");
        let (peer, request) = (first.peer, first.request.clone());
        drop(first);
        let second = origin.request().await;
        check_second(&second, &request, peer, &peers);
        second.answer(Response::new(whole("second")));
        let response = waiting.await.unwrap();
        assert_eq!(
            cache_status(&response),
            "forebay; fwd=uri-miss; fwd-status=200; detail=no-lifetime"
        );
        assert_eq!(status_and_text(response).await.1, "second");
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_pass_without_a_body_that_the_origin_drops_twice_is_a_502() {
    for kept in [0, 1] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        for (request, _) in passes_without_a_body() {
            keep_connections(&forebay, &mut origin, kept).await;
            let method = request.method().clone();
            let mut client = Client::connect(forebay.address()).await;
            let (response, requests) = while_dropped(&mut origin, client.send(request)).await;
            assert_eq!(requests, 2);
            check_no_response(&method, response).await;
        }
        keep_connections(&forebay, &mut origin, kept).await;
        let waiting = wait_for_a_fetch(&forebay, &mut origin).await;
        let (response, requests) = while_dropped(&mut origin, waiting).await;
        assert_eq!(requests, 2);
        check_no_response(&Method::GET, response.unwrap()).await;
    }
}

#[tokio::test]
async fn any_other_pass_that_the_origin_drops_is_not_sent_again() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    for kept in [0, 1] {
        for (method, text, is_chunked) in [
            (Method::POST, "", false),
            (Method::POST, "some text", false),
            (Method::DELETE, "", false),
            (Method::GET, "some text", false),
            (Method::GET, "some text", true),
            (Method::HEAD, "some text", false),
        ] {
            keep_connections(&forebay, &mut origin, kept).await;
            let mut request = get("/");
            *request.method_mut() = method.clone();
            *request.body_mut() = whole(text);
            if is_chunked {
                let chunked = HeaderValue::from_static("chunked");
                request.headers_mut().insert(TRANSFER_ENCODING, chunked);
            } else if !text.is_empty() {
                request
                    .headers_mut()
                    .insert(CONTENT_LENGTH, text.len().into());
            }
            let mut client = Client::connect(forebay.address()).await;
            let (response, requests) = while_dropped(&mut origin, client.send(request)).await;
            assert_eq!(requests, 1, "{method} {text:?} {is_chunked}");
            check_no_response(&method, response).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connection_that_does_not_open_is_not_tried_again() {
    // Each takes the time so often until the first try is over.
    for (request, times) in [(get("/"), 3), (passed("/"), 1)] {
        let (socket, upstream) = no_upstream();
        let forebay = start_for(upstream).await;
        let mut client = Client::connect(forebay.address()).await;
        let held = forebay.clock.hold(times);
        let response = tokio::spawn(async move { client.send(request).await });
        let held = held.await;
        // From here on a connection opens.
        let listener = socket.listen(1).unwrap();
        drop(held);
        let response = tokio::select! {
            response = response => response.unwrap(),
            _ = listener.accept() => panic!("forebay opened a second connection"),
        };
        check_no_response(&Method::GET, response).await;
    }
}

#[tokio::test]
async fn a_response_that_forebay_refuses_is_not_asked_for_again() {
    let mut switched = fresh("");
    *switched.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
    let upgrade = HeaderValue::from_static("upgrade");
    switched.headers_mut().insert(CONNECTION, upgrade);
    let protocol = HeaderValue::from_static("x");
    switched.headers_mut().insert(UPGRADE, protocol);
    let mut coded = fresh("");
    let coding = HeaderValue::from_static("gzip, chunked");
    coded.headers_mut().insert(TRANSFER_ENCODING, coding);
    for (answer, text) in [
        (switched, "the upstream switched to another protocol\n"),
        (
            coded,
            "the upstream used a transfer coding other than chunked\n",
        ),
    ] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        let mut waiting = send_all(&forebay, [get("/")]).await;
        origin.request().await.answer(answer);
        let response = tokio::select! {
            response = waiting.remove(0) => response.unwrap(),
            second = origin.request() => panic!("the origin got {:?}", second.request),
        };
        assert_eq!(
            status_and_text(response).await,
            (StatusCode::BAD_GATEWAY, text.to_owned())
        );
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_fetch_uses_no_connection_that_the_origin_has_closed() {
    let mut origin = Origin::start().await;
    let forebay = start_with_stale(&mut origin).await;
    origin.break_connections();
    forebay.has_seen_all().await;
    store(&forebay, &mut origin, fresh("new")).await;
}

/// Checks that a fetch and a pass are a 502 after so many requests, each on a
/// connection of its own, when `answer` is all that comes on each before it
/// closes.
async fn check_requests(answer: &'static str, requests: usize) {
    let (upstream, mut peers) = start_raw_told(answer).await;
    let forebay = start_for(upstream).await;
    let mut client = Client::connect(forebay.address()).await;
    for request in [get("/"), passed("/")] {
        check_no_response(&Method::GET, client.send(request).await).await;
        let start: String = answer.chars().take(50).collect();
        assert_eq!(peers.len(), requests, "requests that got {start:?}");
        let mut different = HashSet::new();
        while let Ok(peer) = peers.try_recv() {
            assert!(different.insert(peer), "{peer} sent two requests");
        }
    }
}

#[tokio::test]
async fn a_head_that_cannot_be_read_is_not_asked_for_again() {
    let many = format!("HTTP/1.1 200 OK\r\n{}\r\n", "x-a: 1\r\n".repeat(101));
    for answer in [
        "garbage\r\n\r\n",
        "HTTP/1.1 200 OK\r\ncontent-length: x\r\n\r\n",
        many.leak(),
    ] {
        check_requests(answer, 1).await;
    }
}

#[tokio::test]
async fn a_head_that_breaks_off_is_asked_for_once_more() {
    for answer in [
        "",
        "HTTP/1.1 200 OK\r\ncontent-le",
        "HTTP/1.1 103 Early Hints\r\nlink: </a>\r\n\r\n",
    ] {
        check_requests(answer, 2).await;
    }
}

#[tokio::test]
async fn everyone_gets_the_504_when_no_head_arrives_and_the_object_stays() {
    let mut origin = Origin::start().await;
    let forebay = start_with_stale(&mut origin).await;
    let waiting = send_all(&forebay, (0..3).map(|_| get("/"))).await;
    let exchange = origin.request().await;
    pause();
    let start = Instant::now();
    for response in waiting {
        assert_eq!(
            status_and_text(response.await.unwrap()).await,
            (
                StatusCode::GATEWAY_TIMEOUT,
                "the upstream did not respond in time\n".to_owned()
            )
        );
    }
    let elapsed = start.elapsed().as_secs();
    assert!((59..62).contains(&elapsed), "it took {elapsed} s");
    drop(exchange);
    origin.got_nothing();
    check_stays(&forebay);
}

#[tokio::test]
async fn a_response_that_a_pass_does_not_take_is_none_to_a_fetch() {
    let (_socket, refused) = no_upstream();
    for (upstream, text) in [
        (refused, "the upstream gave no response\n"),
        (
            start_raw("HTTP/1.1 101 Switching Protocols\r\nupgrade: x\r\nconnection: upgrade\r\n\r\n").await,
            "the upstream switched to another protocol\n",
        ),
        (
            start_raw("HTTP/1.1 200 OK\r\ncache-control: max-age=60\r\ntransfer-encoding: gzip, chunked\r\n\r\n0\r\n\r\n").await,
            "the upstream used a transfer coding other than chunked\n",
        ),
    ] {
        let forebay = start_for(upstream).await;
        let mut client = Client::connect(forebay.address()).await;
        let response = client.send(get("/")).await;
        assert_eq!(
            status_and_text(response).await,
            (StatusCode::BAD_GATEWAY, text.to_owned())
        );
        assert!(object_files(forebay.dir.path()).is_empty());
    }
}

#[tokio::test]
async fn a_body_that_breaks_off_breaks_the_connections_and_stores_nothing() {
    let mut origin = Origin::start().await;
    let forebay = start_with_stale(&mut origin).await;
    for length in [Some("10"), None] {
        let waiting = send_all(&forebay, (0..3).map(|_| get("/"))).await;
        let mut answer = Response::builder().header(CACHE_CONTROL, "max-age=60");
        if let Some(length) = length {
            answer = answer.header(CONTENT_LENGTH, length);
        }
        let mut body = origin
            .request()
            .await
            .answer_in_parts(answer.body(()).unwrap());
        body.send_data("first".into()).await.unwrap();
        let mut responses = Vec::new();
        for response in waiting {
            let mut response = response.await.unwrap();
            assert_eq!(part(&mut response).await, "first");
            responses.push(response);
        }
        if length.is_some() {
            drop(body);
        } else {
            origin.break_connections();
        }
        for response in responses {
            assert!(
                client::body(response).await.is_err(),
                "the body is not whole"
            );
        }
        tokio::select! {
            () = forebay.no_fetch_runs() => {}
            second = origin.request() => panic!("the origin got {:?}", second.request),
        }
        origin.got_nothing();
        check_stays(&forebay);
    }

    // The next request is not held to the one that failed.
    store(&forebay, &mut origin, fresh("new")).await;
}

#[tokio::test]
async fn a_body_that_stands_still_breaks_the_connections_after_60_seconds() {
    let mut origin = Origin::start().await;
    let forebay = start_with_stale(&mut origin).await;
    let waiting = send_all(&forebay, (0..3).map(|_| get("/"))).await;
    let answer = Response::builder()
        .header(CACHE_CONTROL, "max-age=60")
        .body(())
        .unwrap();
    let mut body = origin.request().await.answer_in_parts(answer);
    body.send_data("first".into()).await.unwrap();
    let mut responses = Vec::new();
    for response in waiting {
        let mut response = response.await.unwrap();
        assert_eq!(part(&mut response).await, "first");
        responses.push(response);
    }
    pause();
    let start = Instant::now();
    for response in &mut responses {
        let frame = in_time(response.frame()).await;
        assert!(frame.expect("the body does not end").is_err());
    }
    let elapsed = start.elapsed().as_secs();
    assert!((59..62).contains(&elapsed), "it took {elapsed} s");
    check_stays(&forebay);
}

#[tokio::test]
async fn a_client_that_goes_away_stops_nothing() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let answer = || {
        Response::builder()
            .header(CACHE_CONTROL, "max-age=60")
            .body(())
            .unwrap()
    };

    let mut client = Client::connect(forebay.address()).await;
    let exchange = tokio::select! {
        _ = client.send(get("/before")) => unreachable!("the origin has not answered"),
        exchange = origin.request() => exchange,
    };
    client.leave().await;
    let mut body = exchange.answer_in_parts(answer());
    body.send_data("before".into()).await.unwrap();
    drop(body);

    let mut client = Client::connect(forebay.address()).await;
    let (mut response, mut body) = tokio::join!(client.send(get("/after")), async {
        origin.request().await.answer_in_parts(answer())
    });
    body.send_data("af".into()).await.unwrap();
    assert_eq!(part(&mut response).await, "af");
    client.leave().await;
    drop(response);
    body.send_data("ter".into()).await.unwrap();
    drop(body);

    for (uri, text) in [("/before", "before"), ("/after", "after")] {
        let response = forebay.get_after_fetch(uri).await;
        assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
        assert_eq!(status_and_text(response).await.1, text);
    }
    origin.got_nothing();
}

#[tokio::test]
async fn a_response_for_one_that_went_away_goes_to_nobody_else() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let first = tokio::select! {
        _ = client.send(marked(Method::GET)) => unreachable!("the origin has not answered"),
        exchange = origin.request() => exchange,
    };
    let mut waiting = send_all(&forebay, [marked(Method::GET)]).await;
    client.leave().await;
    first.answer(Response::new(whole("first")));
    let other = origin.request().await;
    assert!(!is_of_a_fetch(&other.request.headers), "it is passed");
    other.answer(Response::new(whole("other")));
    let response = waiting.remove(0).await.unwrap();
    assert_eq!(status_and_text(response).await.1, "other");
}

#[tokio::test]
async fn a_head_without_an_object_is_passed_and_stores_nothing() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    // A fetch that runs changes nothing: there is no object yet.
    let waiting = send_all(&forebay, [get("/fetched")]).await;
    let fetch = origin.request().await;
    for uri in ["/", "/", "/fetched"] {
        let (response, ()) = tokio::join!(client.send(head(uri)), async {
            let exchange = origin.request().await;
            assert_eq!(exchange.request.method, Method::HEAD);
            assert_eq!(exchange.request.uri, uri);
            exchange.answer(fresh(""));
        });
        assert_eq!(
            cache_status(&response),
            "forebay; fwd=uri-miss; fwd-status=200"
        );
    }
    assert!(object_files(forebay.dir.path()).is_empty());
    assert_eq!(files(&forebay.dir.path().join("tmp")).len(), 0);
    drop((fetch, waiting));
}

#[tokio::test]
async fn a_head_for_a_stale_object_starts_a_get_and_gets_its_head() {
    for length in [Some("4"), None] {
        let mut origin = Origin::start().await;
        let forebay = start_with_stale(&mut origin).await;
        let mut client = Client::connect(forebay.address()).await;
        let mut answer = Response::builder().header(CACHE_CONTROL, "max-age=60");
        if let Some(length) = length {
            answer = answer.header(CONTENT_LENGTH, length);
        }
        let (response, mut body) = tokio::join!(client.send(head("/")), async {
            let exchange = origin.request().await;
            assert_eq!(exchange.request.method, Method::GET);
            exchange.answer_in_parts(answer.body(()).unwrap())
        });
        assert_eq!(
            cache_status(&response),
            "forebay; fwd=stale; fwd-status=200; stored"
        );
        let got = response.headers().get(CONTENT_LENGTH);
        assert_eq!(got.map(|got| got.to_str().unwrap()), length);
        assert!(!response.headers().contains_key(TRANSFER_ENCODING));
        assert_eq!(status_and_text(response).await.1, "");

        body.send_data("text".into()).await.unwrap();
        drop(body);
        let response = forebay.get_after_fetch("/").await;
        assert_eq!(status_and_text(response).await.1, "text");
        let response = client.send(head("/")).await;
        assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
        assert_eq!(response.headers()[CONTENT_LENGTH], "4");
        assert_eq!(status_and_text(response).await.1, "");
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_head_gets_no_body_of_a_get_that_is_not_stored() {
    for length in [Some("4"), None] {
        let mut origin = Origin::start().await;
        let forebay = start_with_stale(&mut origin).await;
        let mut client = Client::connect(forebay.address()).await;
        let mut answer = Response::builder();
        if let Some(length) = length {
            answer = answer.header(CONTENT_LENGTH, length);
        }
        let (response, _body) = tokio::join!(client.send(head("/")), async {
            let exchange = origin.request().await;
            assert_eq!(exchange.request.method, Method::GET);
            exchange.answer_in_parts(answer.body(()).unwrap())
        });
        let got = response.headers().get(CONTENT_LENGTH);
        assert_eq!(got.map(|got| got.to_str().unwrap()), length);
        assert_eq!(status_and_text(response).await.1, "");
    }
}

#[tokio::test]
async fn a_fetch_asks_for_the_whole_response_in_the_codings_of_its_request() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    for (method, connection, codings) in [
        (Method::GET, "close", "br, gzip"),
        // It finds the object of the first, which is stale, and has a `Range`.
        (Method::HEAD, "close", "identity"),
        // It names a header that only the fetch has.
        (Method::GET, "accept-encoding", "identity"),
    ] {
        let mut client = Client::connect(forebay.address()).await;
        let mut request = Request::builder()
            .method(method)
            .uri("http://WWW.example.com/?a=1&b")
            .body(whole(""))
            .unwrap();
        request.headers_mut().extend(headers(&[
            ("host", "files.example.com"),
            ("connection", connection),
            ("te", "trailers"),
            ("if-match", "\"a\""),
            ("if-none-match", "\"a\""),
            ("if-modified-since", "Tue, 01 Dec 2026 10:00:00 GMT"),
            ("if-unmodified-since", "Tue, 01 Dec 2026 10:00:00 GMT"),
            ("if-range", "\"a\""),
            ("range", "bytes=0-4"),
            ("cookie", "a=1"),
            ("cache-control", "no-cache"),
            ("x-forwarded-for", "192.0.2.1"),
        ]));
        if request.method() == Method::GET {
            // With it the request is passed.
            let left_out = if connection == "close" {
                &["range"][..]
            } else {
                &["if-match", "if-unmodified-since"]
            };
            for name in left_out {
                request.headers_mut().remove(*name);
            }
        }
        if connection == "close" {
            let encodings = [("accept-encoding", "gzip"), ("accept-encoding", "br")];
            request.headers_mut().extend(headers(&encodings));
        }
        let (response, ()) = tokio::join!(client.send(request), async {
            let exchange = origin.request().await;
            assert_eq!(exchange.request.method, Method::GET);
            assert_eq!(exchange.request.uri, "/?a=1&b");
            assert_eq!(
                exchange.request.headers,
                headers(&[
                    ("host", "WWW.example.com"),
                    ("cookie", "a=1"),
                    ("cache-control", "no-cache"),
                    ("x-forwarded-for", "192.0.2.1"),
                    ("accept-encoding", codings),
                ])
            );
            exchange.answer(fresh("some text"));
        });
        assert_eq!(response.status(), StatusCode::OK);
        status_and_text(response).await;
        let response = forebay.get_after_fetch("/?a=1&b").await;
        assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
        status_and_text(response).await;
        forebay.clock.advance(60);
    }
}

#[tokio::test]
async fn an_object_that_is_gone_or_damaged_is_a_miss_and_is_stored_again() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let damages: [fn(&Path); 4] = [
        |file| fs::remove_file(file).unwrap(),
        |file| fs::write(file, "").unwrap(),
        |file| {
            let bytes = fs::read(file).unwrap();
            fs::write(file, &bytes[..bytes.len() - 1]).unwrap();
        },
        |file| {
            // The object of another key.
            let mut bytes = fs::read(file).unwrap();
            let at = bytes.windows(3).position(|part| part == b"www");
            bytes[at.expect("the key is in the file")] = b'x';
            fs::write(file, bytes).unwrap();
        },
    ];
    store(&forebay, &mut origin, fresh("some text")).await;
    let mut client = Client::connect(forebay.address()).await;
    for damage in damages {
        damage(&object_files(forebay.dir.path())[0]);
        let request = head("/");
        let response = exchange(&mut client, &mut origin, request, fresh("")).await;
        let expected = "forebay; fwd=uri-miss; fwd-status=200";
        assert_eq!(cache_status(&response), expected);
        let response = exchange(&mut client, &mut origin, get("/"), fresh("new")).await;
        let expected = "forebay; fwd=uri-miss; fwd-status=200; stored";
        assert_eq!(cache_status(&response), expected);
        assert_eq!(status_and_text(response).await.1, "new");
        let response = forebay.get_after_fetch("/").await;
        assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
        assert_eq!(status_and_text(response).await.1, "new");
    }
    origin.got_nothing();
}

#[tokio::test]
async fn an_error_of_the_store_costs_the_client_nothing_and_is_logged() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let request = || get("/not-a-file?secret");
    let response = exchange(&mut client, &mut origin, request(), fresh("some text")).await;
    status_and_text(response).await;
    forebay.no_fetch_runs().await;
    // Neither can be read as a file, and nothing can take its name.
    let file = object_files(forebay.dir.path()).remove(0);
    fs::remove_file(&file).unwrap();
    fs::create_dir(&file).unwrap();
    for _ in 0..2 {
        let response = exchange(&mut client, &mut origin, request(), fresh("new")).await;
        let expected = "forebay; fwd=uri-miss; fwd-status=200; stored";
        assert_eq!(cache_status(&response), expected);
        assert_eq!(status_and_text(response).await.1, "new");
        forebay.no_fetch_runs().await;
    }

    // No file can be made there any more.
    let dir = forebay.dir.path();
    fs::rename(dir.join("tmp"), dir.join("gone")).unwrap();
    let mut waiting = send_all(&forebay, [get("/a?secret"), get("/a?secret")]).await;
    origin.request().await.answer(fresh("first"));
    origin.request().await.answer(fresh("other"));
    let other = waiting.pop().unwrap().await.unwrap();
    let first = waiting.pop().unwrap().await.unwrap();
    let expected = "forebay; fwd=uri-miss; fwd-status=200; detail=store-error";
    assert_eq!(cache_status(&first), expected);
    assert_eq!(status_and_text(first).await.1, "first");
    let expected = "forebay; fwd=uri-miss; fwd-status=200";
    assert_eq!(cache_status(&other), expected);
    assert_eq!(status_and_text(other).await.1, "other");

    let lines = log::lines();
    for expected in [
        "WARN forebay::fetch: cannot store the object of www.example.com/not-a-file: ",
        "WARN forebay::fetch: cannot store the object of www.example.com/a: ",
    ] {
        assert!(
            lines.iter().any(|line| line.contains(expected)),
            "{expected} is not in {lines:#?}"
        );
    }
    assert!(!lines.iter().any(|line| line.contains("secret")));
    // One for each request and one for the fetch that it starts.
    let not_read = log::lines_with("cannot read the object of www.example.com/not-a-file");
    assert_eq!(not_read.len(), 4, "{not_read:#?}");
    let expected = "WARN forebay::store: cannot read the object of www.example.com/not-a-file: ";
    assert!(not_read[0].contains(expected), "{not_read:#?}");
}

#[tokio::test]
async fn a_body_without_a_length_is_stored_when_the_connection_ends_it() {
    let answer = "HTTP/1.0 200 OK\r\ncache-control: max-age=60\r\n\r\nsome text";
    let forebay = start_for(start_raw(answer).await).await;
    let mut client = Client::connect(forebay.address()).await;
    let mut request = get("/");
    *request.version_mut() = Version::HTTP_10;
    let response = client.send(request).await;
    assert_eq!(response.version(), Version::HTTP_10);
    assert_eq!(status_and_text(response).await.1, "some text");
    let response = forebay.get_after_fetch("/").await;
    assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
    assert_eq!(response.headers()[CONTENT_LENGTH], "9");
    assert_eq!(status_and_text(response).await.1, "some text");
}

#[tokio::test]
async fn an_object_that_is_never_fresh_is_fetched_again() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let answer = |text| {
        Response::builder()
            .header(CACHE_CONTROL, "no-cache")
            .header(ETAG, "\"a\"")
            .body(whole(text))
            .unwrap()
    };
    let response = exchange(&mut client, &mut origin, get("/"), answer("one")).await;
    assert_eq!(status_and_text(response).await.1, "one");
    forebay.no_fetch_runs().await;
    let response = exchange(&mut client, &mut origin, get("/"), answer("two")).await;
    assert_eq!(
        cache_status(&response),
        "forebay; fwd=stale; fwd-status=200; stored"
    );
    assert_eq!(status_and_text(response).await.1, "two");
    forebay.no_fetch_runs().await;
}

#[tokio::test]
async fn a_shutdown_waits_for_no_fetch() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let _exchange = tokio::select! {
        _ = client.send(get("/")) => unreachable!("the origin has not answered"),
        exchange = origin.request() => exchange,
    };
    client.leave().await;
    in_time(forebay.shutdown()).await;
}

#[tokio::test]
async fn hosts_paths_and_queries_have_objects_of_their_own() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let request = |uri: &str, host: &'static str| {
        let mut request = get(uri);
        let host = HeaderValue::from_static(host);
        request.headers_mut().insert(HOST, host);
        request
    };
    let cases = [
        ("/", "www.example.com", "a"),
        ("/", "files.example.com", "b"),
        ("/", "www.example.com:8080", "c"),
        ("/?a", "www.example.com", "d"),
        ("/a", "www.example.com", "e"),
    ];
    for (uri, host, text) in cases {
        let request = request(uri, host);
        let response = exchange(&mut client, &mut origin, request, fresh(text)).await;
        assert_eq!(status_and_text(response).await.1, text);
    }
    forebay.no_fetch_runs().await;
    for (uri, host, text) in cases {
        let response = client.send(request(uri, host)).await;
        assert_eq!(status_and_text(response).await.1, text);
    }
    origin.got_nothing();
}
