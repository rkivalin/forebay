use std::{
    cell::RefCell,
    fs::{self, File, Permissions},
    io,
    net::SocketAddr,
    os::unix::fs::PermissionsExt,
    sync::{Mutex, Once},
    time::{Duration, SystemTime},
};

use forebay::{
    index::QuotaGroup,
    policy::{Coding, Key, ObjectId, Times},
    store::{Head, Store, Writer},
};
use http_body_util::BodyExt;
use hyper::{HeaderMap, Method, Response, StatusCode, header::HOST};
use tempfile::TempDir;
use tokio::{
    runtime::Runtime,
    task::JoinHandle,
    time::{pause, resume},
};

use crate::{
    Forebay,
    addresses::{failure, is_back, open, send, start_for_all},
    client::{self, Client, part, status_and_text},
    exchange, files, fresh, get, head, headers, in_parts, no_upstream, object_files, open_store,
    origin::{Exchange, Origin, start_raw},
    passed, send_all, silent_upstream, start, start_for, store,
    timeouts::{bounded, move_time},
    whole,
};

thread_local! {
    static LOG: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// What all threads have logged.
static OF_ALL: Mutex<Vec<u8>> = Mutex::new(Vec::new());

/// Keeps what a thread logs for `lines`. A test and its forebay share one
/// thread, and no other test runs on it. What the store logs while it works on a
/// file comes from other threads, and is only in `lines_with`.
struct Log;

impl io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        OF_ALL.lock().unwrap().extend(bytes);
        LOG.with_borrow_mut(|log| log.write(bytes))
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Collects the log of every test from here on. It has to run before
/// anything is logged: tracing remembers for the whole process that a line
/// had no reader.
pub fn collect() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| tracing_subscriber::fmt().with_writer(|| Log).init());
}

/// What the test has logged so far.
pub fn lines() -> Vec<String> {
    LOG.with_borrow(|log| {
        let log = str::from_utf8(log).unwrap();
        log.lines().map(str::to_owned).collect()
    })
}

/// The lines with `text` that all tests have logged so far, in any thread.
pub fn lines_with(text: &str) -> Vec<String> {
    let log = OF_ALL.lock().unwrap();
    let lines = str::from_utf8(&log).unwrap().lines();
    let lines = lines.filter(|line| line.contains(text));
    lines.map(str::to_owned).collect()
}

#[tokio::test]
async fn each_request_is_one_line() {
    let mut origin = Origin::start().await;
    let forebay = start(&format!(
        r#"route = [{{ path = "/a", upstream = "{}" }}]"#,
        origin.address()
    ))
    .await;

    let mut client = Client::connect(forebay.address()).await;
    let (response, ()) = tokio::join!(client.send(passed("/a/b?secret")), async {
        let exchange = origin.request().await;
        exchange.answer(Response::new(whole("some text")));
    });
    status_and_text(response).await;
    status_and_text(client.send(get("/b")).await).await;
    let mut request = get("/a");
    request
        .headers_mut()
        .insert(HOST, "user:password@www.example.com".parse().unwrap());
    status_and_text(client.send(request).await).await;
    let mut request = get("/a");
    request.headers_mut().remove(HOST);
    status_and_text(client.send(request).await).await;
    let request = get("http://user:password@files.example.com:8080/b");
    status_and_text(client.send(request).await).await;
    let mut request = get("/a");
    *request.method_mut() = Method::from_bytes(b"PURGE").unwrap();
    status_and_text(client.send(request).await).await;
    let exchange = tokio::select! {
        _ = client.send(get("/a/c")) => unreachable!("the origin has not answered"),
        exchange = origin.request() => exchange,
    };
    client.leave().await;
    forebay.shutdown().await;
    drop(exchange);

    let expected = [
        r#"method="GET" host="www.example.com" path="/a/b" status=200 cache="pass" bytes=9 time="#,
        r#"method="GET" host="www.example.com" path="/b" status=404 bytes=28 time="#,
        r#"method="GET" host="www.example.com" path="/a" status=400 bytes=52 time="#,
        r#"method="GET" path="/a" status=400 bytes=31 time="#,
        r#"method="GET" host="files.example.com:8080" path="/b" status=404 bytes=28 time="#,
        r#"method="PURGE" host="www.example.com" path="/a" status=405 bytes=44 time="#,
        r#"method="GET" host="www.example.com" path="/a/c" status="none" cache="miss" bytes=0 time="#,
    ];
    let lines = lines();
    assert_eq!(lines.len(), expected.len(), "{lines:#?}");
    for (line, expected) in lines.iter().zip(expected) {
        assert!(line.contains(expected), "{expected} is not in {line}");
    }
}

#[tokio::test]
async fn a_line_says_whether_an_object_answered() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let response = exchange(&mut client, &mut origin, head("/"), fresh("")).await;
    status_and_text(response).await;
    let response = exchange(&mut client, &mut origin, get("/"), fresh("some text")).await;
    status_and_text(response).await;
    let response = forebay.get_after_fetch("/").await;
    status_and_text(response).await;
    status_and_text(client.send(head("/")).await).await;
    forebay.shutdown().await;

    let lines: Vec<_> = lines()
        .into_iter()
        .filter(|line| line.contains("method="))
        .collect();
    let expected = [
        r#"method="HEAD" host="www.example.com" path="/" status=200 cache="miss" bytes=0 "#,
        r#"method="GET" host="www.example.com" path="/" status=200 cache="miss" bytes=9 "#,
        r#"method="GET" host="www.example.com" path="/" status=200 cache="hit" bytes=9 "#,
        r#"method="HEAD" host="www.example.com" path="/" status=200 cache="hit" bytes=0 "#,
    ];
    assert_eq!(lines.len(), expected.len(), "{lines:#?}");
    for (line, expected) in lines.iter().zip(expected) {
        assert!(line.contains(expected), "{expected} is not in {line}");
    }
}

#[tokio::test]
async fn a_line_says_when_a_304_refreshed_the_object() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut answer = fresh("some text");
    let etag = headers(&[("etag", "\"a\"")]);
    answer.headers_mut().extend(etag);
    store(&forebay, &mut origin, answer).await;
    forebay.clock.advance(60);
    let logged = lines().len();
    let mut waiting = send_all(&forebay, [get("/"), head("/")]).await;
    let mut not_modified = Response::new(whole(""));
    *not_modified.status_mut() = StatusCode::NOT_MODIFIED;
    origin.request().await.answer(not_modified);
    for response in waiting.drain(..) {
        status_and_text(response.await.unwrap()).await;
    }
    forebay.shutdown().await;
    let lines = lines().split_off(logged);
    for expected in [
        r#"method="GET" host="www.example.com" path="/" status=200 cache="revalidated" bytes=9 "#,
        r#"method="HEAD" host="www.example.com" path="/" status=200 cache="revalidated" bytes=0 "#,
    ] {
        let found = lines.iter().any(|line| line.contains(expected));
        assert!(found, "{expected} is not in {lines:#?}");
    }
}

#[tokio::test]
async fn a_line_says_when_the_object_was_stale() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut answer = Response::new(whole("some text"));
    let times = "max-age=60, stale-while-revalidate=10, stale-if-error=60";
    answer
        .headers_mut()
        .extend(headers(&[("cache-control", times)]));
    store(&forebay, &mut origin, answer).await;
    let logged = lines().len();
    // While a fetch runs, when one fails, and after it.
    forebay.clock.advance(60);
    let mut waiting = send_all(&forebay, [get("/")]).await;
    let exchange = origin.request().await;
    forebay.clock.advance(10);
    waiting.extend(send_all(&forebay, [get("/")]).await);
    let mut failure = Response::new(whole(""));
    *failure.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
    exchange.answer(failure);
    for response in waiting {
        status_and_text(response.await.unwrap()).await;
    }
    status_and_text(forebay.get_after_fetch("/").await).await;
    // When one is late.
    forebay.clock.advance(10);
    let mut waiting = send_all(&forebay, [get("/")]).await;
    let exchange = origin.request().await;
    move_time(15).await;
    status_and_text(waiting.remove(0).await.unwrap()).await;
    drop(exchange);
    forebay.shutdown().await;
    let lines = lines().split_off(logged);
    let expected =
        r#"method="GET" host="www.example.com" path="/" status=200 cache="stale" bytes=9 "#;
    let found = lines.iter().filter(|line| line.contains(expected)).count();
    assert_eq!(found, 4, "{lines:#?}");
}

/// Checks that the lines of the requests for a path since the first `logged`
/// lines name these addresses, in any order. `None` is a line that names none.
#[track_caller]
fn check_named(logged: usize, expected: &[Option<SocketAddr>]) {
    let mut lines = lines().split_off(logged);
    // Those of `has_seen_all` say nothing here.
    lines.retain(|line| !line.contains("path=\"*\""));
    let named = |line: &String| {
        let (_, after) = line.split_once(" time=")?;
        Some(
            after
                .split_once(" upstream=")
                .map(|(_, name)| name.to_owned()),
        )
    };
    let mut named: Vec<_> = lines.iter().filter_map(named).collect();
    let mut expected: Vec<_> = expected
        .iter()
        .map(|address| address.map(|address| format!("\"{address}\"")))
        .collect();
    named.sort();
    expected.sort();
    assert_eq!(named, expected, "{lines:#?}");
}

#[tokio::test]
async fn a_line_names_the_address_that_gave_the_response() {
    let mut first = Origin::start().await;
    let mut second = Origin::start().await;
    let by_first = Some(first.address());
    let by_second = Some(second.address());
    let forebay = start_for_all(&[first.address(), second.address()]).await;

    // A pass, and a purge without a token.
    let response = send(&forebay, passed("/"));
    first.request().await.answer(failure(503, "first"));
    second.request().await.answer(fresh("second"));
    status_and_text(response.await.unwrap()).await;
    let mut purge = get("/");
    *purge.method_mut() = Method::from_bytes(b"PURGE").unwrap();
    status_and_text(send(&forebay, purge).await.unwrap()).await;
    check_named(0, &[by_second, None]);

    // A fetch that is started and joined, and hits.
    let logged = lines().len();
    let object = |status| {
        let mut object = failure(status, "object");
        let times = "max-age=60, stale-while-revalidate=10, stale-if-error=60";
        let times = headers(&[("cache-control", times), ("etag", "\"a\"")]);
        object.headers_mut().extend(times);
        object
    };
    let requests = || [get("/"), get("/"), head("/")];
    let get_all = |waiting: Vec<JoinHandle<_>>| async {
        for response in waiting {
            status_and_text(response.await.unwrap()).await;
        }
        forebay.no_fetch_runs().await;
    };
    let waiting = send_all(&forebay, [get("/"), get("/")]).await;
    first.request().await.answer(failure(503, "first"));
    second.request().await.answer(object(200));
    get_all(waiting).await;
    get_all(send_all(&forebay, requests()).await).await;
    check_named(logged, &[by_second, by_second, None, None, None]);

    // While a revalidation runs in the background.
    let logged = lines().len();
    forebay.clock.advance(60);
    for response in send_all(&forebay, requests()).await {
        status_and_text(response.await.unwrap()).await;
    }
    first.request().await.answer(object(304));
    forebay.no_fetch_runs().await;
    check_named(logged, &[None; 3]);

    // Those who wait for a 304, for a failure with a response, which leaves
    // the object, and for one without.
    let logged = lines().len();
    forebay.clock.advance(70);
    let waiting = send_all(&forebay, requests()).await;
    first.request().await.answer(object(304));
    get_all(waiting).await;
    check_named(logged, &[by_first; 3]);
    let logged = lines().len();
    forebay.clock.advance(70);
    let waiting = send_all(&forebay, requests()).await;
    first.request().await.answer(failure(503, "first"));
    second.request().await.answer(failure(502, "second"));
    get_all(waiting).await;
    check_named(logged, &[by_second; 3]);
    let logged = lines().len();
    forebay.clock.advance(10);
    let waiting = send_all(&forebay, requests()).await;
    drop(first.request().await);
    drop(first.request().await);
    get_all(waiting).await;
    check_named(logged, &[None; 3]);

    // Those who get the object from a fetch that is late, whatever comes then.
    let logged = lines().len();
    forebay.clock.advance(10);
    let waiting = send_all(&forebay, requests()).await;
    let late = first.request().await;
    move_time(15).await;
    for response in waiting {
        status_and_text(response.await.unwrap()).await;
    }
    drop(late);
    drop(first.request().await);
    forebay.no_fetch_runs().await;
    check_named(logged, &[None; 3]);

    // A response that is not stored goes to one, and the others ask again.
    let logged = lines().len();
    forebay.clock.advance(10);
    let waiting = send_all(&forebay, [get("/"), get("/")]).await;
    first.request().await.answer(Response::new(whole("one")));
    first.request().await.answer(failure(503, "first"));
    second.request().await.answer(Response::new(whole("other")));
    get_all(waiting).await;
    check_named(logged, &[by_first, by_second]);
}

/// What the lines of requests and of fetches say since the first `logged` lines,
/// without the time, those of an earlier moment first.
fn told(logged: usize) -> Vec<String> {
    let lines = lines().split_off(logged);
    // Those of `has_seen_all` say nothing here.
    let lines = lines.iter().filter(|line| !line.contains("path=\"*\""));
    let told = lines.filter_map(|line| {
        if let Some((_, line)) = line.split_once("INFO forebay::handler: ") {
            let (before, after) = line.split_once(" time=")?;
            let after = after.split_once(' ').map_or("", |(_, after)| after);
            return Some(format!("{before} {after}").trim_end().to_owned());
        }
        let (_, line) = line.split_once("WARN forebay::fetch: ")?;
        Some(line.to_owned())
    });
    told.collect()
}

/// The line of a GET for `/` at `www.example.com` that says `rest`.
fn line_of_get(rest: &str) -> String {
    format!(r#"method="GET" host="www.example.com" path="/" {rest}"#)
}

/// The warning about a fetch for `/` at `www.example.com` that says `rest`.
fn warning(rest: &str) -> String {
    format!(r#"a fetch failed host="www.example.com" path="/" {rest}"#)
}

#[tokio::test]
async fn a_line_says_why_the_upstream_gave_no_response() {
    let (_socket, refused) = no_upstream();
    let (_silent, silent) = silent_upstream().await;
    let mut origin = Origin::start().await;
    let garbage = start_raw("no response\r\n\r\n").await;
    let coded = start_raw("HTTP/1.1 200 OK\r\ntransfer-encoding: gzip\r\n\r\n").await;
    let switched = start_raw("HTTP/1.1 101 Switching Protocols\r\n\r\n").await;
    for (upstream, status, bytes, error) in [
        (refused, 502, 30, "not-opened"),
        (silent, 504, 37, "not-opened-in-time"),
        (origin.address(), 502, 30, "broken"),
        (origin.address(), 504, 37, "head-timeout"),
        (garbage, 502, 30, "bad-response"),
        (coded, 502, 55, "bad-response"),
        (switched, 502, 42, "bad-response"),
    ] {
        for (request, cache) in [(passed("/"), "pass"), (get("/"), "miss")] {
            let forebay = start_for(upstream).await;
            let logged = lines().len();
            let response = send(&forebay, request);
            let mut kept = Vec::new();
            match error {
                "broken" => {
                    drop(origin.request().await);
                    drop(origin.request().await);
                }
                "head-timeout" => kept.push(origin.request().await),
                _ => {}
            }
            pause();
            let response = bounded(response).await.unwrap();
            resume();
            status_and_text(response).await;
            // The address is down now, and nobody is asked.
            let is_down = error.starts_with("not-opened");
            if is_down {
                status_and_text(send(&forebay, get("/")).await.unwrap()).await;
            }
            forebay.shutdown().await;
            let mut expected = vec![line_of_get(&format!(
                r#"status={status} cache="{cache}" bytes={bytes} error="{error}""#
            ))];
            if is_down {
                let rest = r#"status=502 cache="miss" bytes=30 error="not-opened""#;
                expected.push(line_of_get(rest));
            }
            assert_eq!(told(logged), expected);
        }
    }
}

#[tokio::test]
async fn a_line_says_why_the_body_was_cut() {
    let mut origin = Origin::start().await;
    let address = origin.address();
    for error in ["body-broken", "body-timeout", "client-left"] {
        for is_passed in [true, false] {
            let forebay = start_for(address).await;
            let logged = lines().len();
            let request = || if is_passed { passed("/") } else { get("/") };
            let mut responses = Vec::new();
            let mut bodies = Vec::new();
            for _ in 0..2 {
                let mut client = Client::connect(forebay.address()).await;
                let answered = async {
                    if is_passed || bodies.is_empty() {
                        let head = Response::builder().header("cache-control", "max-age=60");
                        let exchange = origin.request().await;
                        bodies.push(exchange.answer_in_parts(head.body(()).unwrap()));
                        let body = bodies.last_mut().unwrap();
                        body.send_data("first".into()).await.unwrap();
                    }
                };
                let (mut response, ()) = tokio::join!(client.send(request()), answered);
                assert_eq!(part(&mut response).await, "first");
                responses.push((client, response));
            }
            match error {
                "body-broken" => origin.break_connections(),
                "body-timeout" => pause(),
                _ => {}
            }
            for (client, response) in responses {
                if error == "client-left" {
                    client.leave().await;
                } else {
                    assert!(bounded(response.into_body().collect()).await.is_err());
                }
            }
            if error == "body-timeout" {
                resume();
            }
            drop(bodies);
            forebay.no_fetch_runs().await;
            forebay.shutdown().await;
            let cache = if is_passed { "pass" } else { "miss" };
            let rest = format!(
                r#"status=200 cache="{cache}" bytes=5 upstream="{address}" error="{error}""#
            );
            assert_eq!(told(logged), [line_of_get(&rest), line_of_get(&rest)]);
        }
    }
}

#[tokio::test]
async fn a_line_of_a_request_that_went_well_has_no_error() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let logged = lines().len();
    let empty = |status: u16| {
        let mut response = failure(status, "");
        response
            .headers_mut()
            .extend(headers(&[("x-made-up", "a")]));
        response
    };
    let get_with = |name, value| {
        let mut request = get("/");
        request.headers_mut().extend(headers(&[(name, value)]));
        request
    };
    // Two whose length nobody says.
    let [chunked, other_chunked] = [(); 2].map(|()| {
        let (mut sender, body) = in_parts();
        tokio::spawn(async move { sender.send_data("in parts".into()).await });
        Response::builder()
            .header("cache-control", "max-age=60")
            .body(body)
            .unwrap()
    });
    let mut client = Client::connect(forebay.address()).await;
    let mut stored = fresh("some text");
    let etag = headers(&[("etag", "\"a\"")]);
    stored.headers_mut().extend(etag);
    for (request, answer) in [
        (get("/"), Some(stored)),
        (get("/"), None),
        (head("/"), None),
        (get_with("if-none-match", "\"a\""), None),
        (get_with("range", "bytes=0-3"), None),
        (get_with("range", "bytes=50-"), None),
        (passed("/"), Some(empty(204))),
        (passed("/"), Some(empty(304))),
        (passed("/"), Some(empty(200))),
        (passed("/"), Some(failure(503, "down"))),
        (head("/other"), Some(fresh("other"))),
        (get("/not-stored"), Some(Response::new(whole("other")))),
        (passed("/"), Some(chunked)),
        (get("/in-parts"), Some(other_chunked)),
        (get("/in-parts"), None),
    ] {
        let response = match answer {
            Some(answer) => exchange(&mut client, &mut origin, request, answer).await,
            None => client.send(request).await,
        };
        status_and_text(response).await;
        forebay.no_fetch_runs().await;
    }
    client.leave().await;
    forebay.shutdown().await;
    let told = told(logged);
    assert_eq!(told.len(), 15, "{told:#?}");
    let has_error = |line: &String| line.contains("error=") || line.contains("a fetch failed");
    assert!(!told.iter().any(has_error), "{told:#?}");
}

#[tokio::test]
async fn a_body_with_trailers_that_is_sent_whole_has_no_error() {
    let answer = "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n\
                  5\r\nhello\r\n0\r\nx-sum: 1\r\n\r\n";
    let address = start_raw(answer).await;
    let forebay = start_for(address).await;
    let logged = lines().len();
    for request in [passed("/"), get("/")] {
        let mut client = Client::connect(forebay.address()).await;
        assert_eq!(status_and_text(client.send(request).await).await.1, "hello");
        forebay.no_fetch_runs().await;
    }
    forebay.shutdown().await;
    let expected = ["pass", "miss"].map(|cache| {
        line_of_get(&format!(
            r#"status=200 cache="{cache}" bytes=5 upstream="{address}""#
        ))
    });
    assert_eq!(told(logged), expected);
}

/// Starts forebay with a stale object for `/` whose if-error time has 5 minutes
/// left and whose while-revalidate time is over, unless `is_revalidated`.
async fn start_stale(origin: &mut Origin, is_revalidated: bool) -> Forebay {
    let forebay = start_for(origin.address()).await;
    let mut answer = fresh("old");
    let times = if is_revalidated {
        "max-age=60, stale-while-revalidate=300, stale-if-error=300"
    } else {
        "max-age=60, stale-if-error=300"
    };
    *answer.headers_mut() = headers(&[("cache-control", times)]);
    store(&forebay, origin, answer).await;
    forebay.clock.advance(60);
    forebay
}

/// How a fetch ends that brings nothing.
#[derive(Clone, Copy, Debug)]
enum End {
    Status,
    Broken,
    HeadTimeout,
    BodyBroken,
}

/// Has the fetch of `exchange` end so, and returns when it is over.
async fn end(forebay: &Forebay, origin: &mut Origin, exchange: Exchange, end: End) {
    match end {
        End::Status => exchange.answer(failure(500, "down")),
        End::Broken => {
            drop(exchange);
            drop(origin.request().await);
        }
        End::HeadTimeout => {
            move_time(60).await;
            forebay.no_fetch_runs().await;
            drop(exchange);
        }
        End::BodyBroken => {
            let head = Response::builder()
                .header("cache-control", "max-age=60")
                .header("content-length", "9");
            let _body = exchange.answer_in_parts(head.body(()).unwrap());
            // The head goes out before the body breaks off.
            forebay.has_seen_all().await;
        }
    }
    forebay.no_fetch_runs().await;
}

#[tokio::test]
async fn a_line_says_why_the_object_was_stale_where_a_failure_has_a_word() {
    let mut origin = Origin::start().await;
    let address = origin.address();
    for (how, error) in [(End::Broken, "broken"), (End::Status, "")] {
        let forebay = start_stale(&mut origin, false).await;
        let logged = lines().len();
        let waiting = send_all(&forebay, [get("/"), get("/")]).await;
        let exchange = origin.request().await;
        end(&forebay, &mut origin, exchange, how).await;
        for response in waiting {
            assert_eq!(status_and_text(response.await.unwrap()).await.1, "old");
        }
        // A request that waits for no fetch, as one has just failed.
        status_and_text(forebay.get_after_fetch("/").await).await;
        forebay.shutdown().await;
        let line = r#"status=200 cache="stale" bytes=3"#;
        let expected = if error.is_empty() {
            // The status of the origin is in no line of a request.
            let waited = line_of_get(&format!(r#"{line} upstream="{address}""#));
            let warning = warning(&format!(r#"status=500 upstream="{address}""#));
            vec![waited.clone(), waited, warning, line_of_get(line)]
        } else {
            vec![line_of_get(&format!(r#"{line} error="{error}""#)); 3]
        };
        assert_eq!(told(logged), expected);
    }
}

#[tokio::test]
async fn a_failure_with_a_status_takes_the_place_of_the_word_of_an_earlier_one() {
    let mut origin = Origin::start().await;
    let forebay = start_stale(&mut origin, false).await;
    let logged = lines().len();
    for how in [End::Broken, End::Status] {
        let waiting = send_all(&forebay, [get("/")]).await;
        let exchange = origin.request().await;
        end(&forebay, &mut origin, exchange, how).await;
        for response in waiting {
            status_and_text(response.await.unwrap()).await;
        }
        status_and_text(forebay.get_after_fetch("/").await).await;
        forebay.clock.advance(10);
    }
    forebay.shutdown().await;
    let at_once = r#"status=200 cache="stale" bytes=3"#;
    let told = told(logged);
    assert_eq!(
        told[1],
        line_of_get(&format!(r#"{at_once} error="broken""#))
    );
    assert_eq!(told.last(), Some(&line_of_get(at_once)), "{told:#?}");
}

#[tokio::test]
async fn a_fetch_that_is_late_has_a_warning_only_for_what_no_line_says() {
    let mut origin = Origin::start().await;
    let address = origin.address();
    for (how, expected) in [
        (None, None),
        (Some(End::HeadTimeout), None),
        (Some(End::Broken), Some(r#"error="broken""#)),
        (Some(End::BodyBroken), Some(r#"error="body-broken""#)),
        (Some(End::Status), Some("status=500")),
    ] {
        let forebay = start_stale(&mut origin, false).await;
        let logged = lines().len();
        let mut waiting = send_all(&forebay, [get("/")]).await;
        let exchange = origin.request().await;
        move_time(15).await;
        let response = waiting.remove(0).await.unwrap();
        assert_eq!(status_and_text(response).await.1, "old");
        match how {
            Some(how) => end(&forebay, &mut origin, exchange, how).await,
            None => exchange.answer(fresh("new")),
        }
        forebay.no_fetch_runs().await;
        forebay.shutdown().await;
        let line = r#"status=200 cache="stale" bytes=3 error="head-timeout""#;
        let mut lines = vec![line_of_get(line)];
        lines.extend(expected.map(|what| {
            let upstream = format!(r#"upstream="{address}""#);
            match how {
                Some(End::Status) => warning(&format!("{what} {upstream}")),
                _ => warning(&format!("{upstream} {what}")),
            }
        }));
        assert_eq!(told(logged), lines, "{how:?}");
    }
}

#[tokio::test]
async fn a_fetch_that_fails_behind_the_clients_is_one_warning() {
    let mut origin = Origin::start().await;
    let address = origin.address();
    for (how, what) in [
        (End::Status, format!(r#"status=500 upstream="{address}""#)),
        (
            End::Broken,
            format!(r#"upstream="{address}" error="broken""#),
        ),
        (
            End::HeadTimeout,
            format!(r#"upstream="{address}" error="head-timeout""#),
        ),
        (
            End::BodyBroken,
            format!(r#"upstream="{address}" error="body-broken""#),
        ),
    ] {
        // One in the background, whose query is not told.
        let forebay = start_stale(&mut origin, true).await;
        let logged = lines().len();
        for response in send_all(&forebay, [get("/"), get("/")]).await {
            status_and_text(response.await.unwrap()).await;
        }
        let exchange = origin.request().await;
        end(&forebay, &mut origin, exchange, how).await;
        let line = line_of_get(r#"status=200 cache="stale" bytes=3"#);
        assert_eq!(told(logged), [line.clone(), line.clone(), warning(&what)]);

        // For 10 seconds none starts that could fail.
        let logged = lines().len();
        forebay.clock.advance(9);
        status_and_text(forebay.get_after_fetch("/").await).await;
        assert_eq!(told(logged), [line]);

        // One whose client is gone.
        let logged = lines().len();
        let mut client = Client::connect(forebay.address()).await;
        let exchange = tokio::select! {
            _ = client.send(get("/a?secret")) => unreachable!("the origin has not answered"),
            exchange = origin.request() => exchange,
        };
        client.leave().await;
        forebay.has_seen_all().await;
        end(&forebay, &mut origin, exchange, how).await;
        forebay.shutdown().await;
        let gone = r#"status="none" cache="miss" bytes=0 error="client-left""#;
        let expected = [line_of_get(gone), warning(&what)];
        let expected = expected.map(|line| line.replace("path=\"/\"", "path=\"/a\""));
        assert_eq!(told(logged), expected);
    }
}

#[tokio::test]
async fn a_failure_that_one_request_tells_is_no_warning() {
    let mut origin = Origin::start().await;
    let address = origin.address();
    let forebay = start_for(address).await;
    let logged = lines().len();
    let mut client = Client::connect(forebay.address()).await;
    let response = exchange(&mut client, &mut origin, get("/"), failure(500, "down")).await;
    status_and_text(response).await;
    forebay.no_fetch_runs().await;
    let line = format!(r#"status=500 cache="miss" bytes=4 upstream="{address}""#);
    assert_eq!(told(logged), [line_of_get(&line)]);

    // One client leaves, and the body breaks off for the other.
    let logged = lines().len();
    let (mut response, mut body) = tokio::join!(client.send(get("/")), async {
        let head = Response::builder().header("cache-control", "max-age=60");
        origin
            .request()
            .await
            .answer_in_parts(head.body(()).unwrap())
    });
    body.send_data("first".into()).await.unwrap();
    assert_eq!(part(&mut response).await, "first");
    let mut other = send(&forebay, get("/")).await.unwrap();
    assert_eq!(part(&mut other).await, "first");
    client.leave().await;
    forebay.has_seen_all().await;
    origin.break_connections();
    assert!(client::body(other).await.is_err());
    forebay.no_fetch_runs().await;
    forebay.shutdown().await;
    let expected = ["client-left", "body-broken"].map(|error| {
        let line = r#"status=200 cache="miss" bytes=5"#;
        line_of_get(&format!(r#"{line} upstream="{address}" error="{error}""#))
    });
    assert_eq!(told(logged), expected);
}

#[tokio::test]
async fn a_request_that_is_passed_in_the_end_tells_of_no_fetch() {
    let mut origin = Origin::start().await;
    let address = origin.address();
    let forebay = start_for(address).await;
    let logged = lines().len();
    let mut client = Client::connect(forebay.address()).await;
    let fetch = tokio::select! {
        _ = client.send(get("/")) => unreachable!("the origin has not answered"),
        exchange = origin.request() => exchange,
    };
    let mut waiting = send_all(&forebay, [get("/")]).await;
    client.leave().await;
    forebay.has_seen_all().await;
    fetch.answer(failure(500, "nobody's"));
    origin.request().await.answer(failure(500, "its own"));
    let response = waiting.remove(0).await.unwrap();
    assert_eq!(status_and_text(response).await.1, "its own");
    forebay.shutdown().await;
    let own = format!(r#"status=500 cache="miss" bytes=7 upstream="{address}""#);
    let expected = [
        line_of_get(r#"status="none" cache="miss" bytes=0 error="client-left""#),
        warning(&format!(r#"status=500 upstream="{address}""#)),
        line_of_get(&own),
    ];
    assert_eq!(told(logged), expected);
}

#[tokio::test]
async fn a_warning_names_no_address_where_none_was_asked() {
    let (_socket, refused) = no_upstream();
    let mut origin = Origin::start().await;
    let forebay = start_stale(&mut origin, true).await;
    forebay.reload(&crate::route_to(refused));
    let logged = lines().len();
    for uri in ["/", "/other", "/"] {
        status_and_text(forebay.get_after_fetch(uri).await).await;
        forebay.no_fetch_runs().await;
        forebay.clock.advance(10);
    }
    forebay.shutdown().await;
    let stale = line_of_get(r#"status=200 cache="stale" bytes=3"#);
    let other = line_of_get(r#"status=502 cache="miss" bytes=30 error="not-opened""#);
    let mut expected = [
        stale.clone(),
        warning(&format!(r#"upstream="{refused}" error="not-opened""#)),
        other.replace("path=\"/\"", "path=\"/other\""),
        stale,
        warning(r#"error="not-opened""#),
    ];
    // A stale response does not wait for its fetch, which may tell of its end first.
    let mut told = told(logged);
    told.sort();
    expected.sort();
    assert_eq!(told, expected);
}

#[tokio::test]
async fn an_address_that_goes_down_is_one_line_and_one_that_is_back_too() {
    let (socket, refused) = no_upstream();
    let ((listener, _first), silent) = silent_upstream().await;
    let forebay = start_for_all(&[refused, silent]).await;
    pause();
    let waiting = [send(&forebay, passed("/")), send(&forebay, passed("/"))];
    for response in waiting {
        status_and_text(response.await.unwrap()).await;
    }
    status_and_text(send(&forebay, passed("/")).await.unwrap()).await;
    resume();
    let _origin = open(socket);
    listener.accept().await.unwrap();
    is_back(refused).await;
    is_back(silent).await;

    let lines: Vec<_> = lines()
        .into_iter()
        .filter(|line| line.contains("forebay::upstream"))
        .collect();
    let expected = [
        format!("WARN forebay::upstream: {refused} is down: Connection refused (os error 111)"),
        format!("WARN forebay::upstream: {silent} is down: no connection opened in 5s"),
        format!("INFO forebay::upstream: {refused} is back"),
        format!("INFO forebay::upstream: {silent} is back"),
    ];
    assert_eq!(lines.len(), expected.len(), "{lines:#?}");
    for (line, expected) in lines.iter().zip(&expected) {
        assert!(line.ends_with(expected), "{expected} is not in {line}");
    }
}

/// Starts to write an object with this path in its key.
async fn write_object(store: &Store, path: &str, now: SystemTime) -> Writer {
    let later = now + Duration::from_secs(1);
    let head = Head {
        times: Times {
            born: now,
            fresh: later,
            while_revalidate: later,
            if_error: later,
            keep: later,
        },
        status: StatusCode::OK,
        headers: HeaderMap::new(),
    };
    let id = ObjectId::without_names(Key::new("www.example.com", path));
    store.write(&id, head, Coding::Identity).await.unwrap()
}

/// Stores an object with this path in its key and no body.
async fn store_object(store: &Store, path: &str, now: SystemTime) {
    let writer = write_object(store, path, now).await;
    writer.end(now, QuotaGroup::default).await.unwrap();
}

#[tokio::test]
async fn a_start_names_a_file_that_it_cannot_read_and_leaves_it_alone() {
    collect();
    let dir = TempDir::new().unwrap();
    let now = SystemTime::now();
    let id = ObjectId::without_names(Key::new("www.example.com", "/"));
    store_object(&open_store(dir.path(), u64::MAX, now), "/", now).await;
    let files = object_files(dir.path());
    fs::set_permissions(&files[0], Permissions::from_mode(0o000)).unwrap();
    if File::open(&files[0]).is_ok() {
        eprintln!("nothing is checked: this user may read every file");
        return;
    }

    let store = open_store(dir.path(), u64::MAX, now);
    assert_eq!(store.state(&id), None);
    assert_eq!(object_files(dir.path()), files);
    let expected = format!(
        "WARN forebay::store: cannot read {}: Permission denied (os error 13)",
        files[0].display()
    );
    let lines = lines();
    assert!(
        lines.iter().any(|line| line.ends_with(&expected)),
        "{expected} is not in {lines:#?}"
    );

    fs::set_permissions(&files[0], Permissions::from_mode(0o600)).unwrap();
    drop(store);
    let store = open_store(dir.path(), u64::MAX, now);
    assert!(store.state(&id).is_some());
}

#[tokio::test]
async fn a_start_says_what_it_found() {
    collect();
    let dir = TempDir::new().unwrap();
    let now = SystemTime::now();
    let store = open_store(dir.path(), u64::MAX, now);
    store_object(&store, "/", now).await;
    store_object(&store, "/longer", now).await;
    let files = object_files(dir.path());
    let bytes: u64 = files
        .iter()
        .map(|file| file.metadata().unwrap().len())
        .sum();
    fs::write(files[0].with_file_name("foreign"), "").unwrap();
    for name in ["tmp/1", "tmp/2"] {
        fs::write(dir.path().join(name), "left").unwrap();
    }

    drop(store);
    drop(open_store(dir.path(), u64::MAX, now));
    let lines = lines();
    let expected = [
        "INFO forebay::store: opened the store objects=0 bytes=0 removed=0".to_owned(),
        format!("INFO forebay::store: opened the store objects=2 bytes={bytes} removed=3"),
    ];
    assert_eq!(lines.len(), expected.len(), "{lines:#?}");
    for (line, expected) in lines.iter().zip(&expected) {
        assert!(line.ends_with(expected), "{expected} is not in {line}");
    }
}

#[tokio::test]
async fn a_removal_that_makes_room_says_how_much_it_made() {
    collect();
    let dir = TempDir::new().unwrap();
    let now = SystemTime::now();
    let store = open_store(dir.path(), u64::MAX, now);
    for (age, path) in ["/0", "/1", "/2", "/3", "/4"].into_iter().enumerate() {
        store_object(&store, path, now - Duration::from_millis(age as u64)).await;
    }
    drop(store);
    let objects = object_files(dir.path());
    let object = objects[0].metadata().unwrap().len();
    drop(open_store(dir.path(), 5 * object, now));
    drop(open_store(dir.path(), 4 * object, now));
    let lines = lines();
    let opened = format!("opened the store objects=5 bytes={} removed=0", 5 * object);
    let expected = [
        "opened the store objects=0 bytes=0 removed=0".to_owned(),
        opened.clone(),
        opened,
        format!(
            "made room in the store objects=2 bytes={} left={}",
            2 * object,
            3 * object
        ),
    ];
    assert_eq!(lines.len(), expected.len(), "{lines:#?}");
    for (line, expected) in lines.iter().zip(&expected) {
        let expected = format!("INFO forebay::store: {expected}");
        assert!(line.ends_with(&expected), "{expected} is not in {line}");
    }
}

#[test]
fn a_file_that_cannot_be_removed_to_make_room_is_named() {
    collect();
    let dir = TempDir::new().unwrap();
    let now = SystemTime::now();
    let runtime = Runtime::new().unwrap();
    let store = open_store(dir.path(), u64::MAX, now);
    runtime.block_on(store_object(&store, "/", now));
    drop(store);
    let file = object_files(dir.path()).remove(0);
    let parent = file.parent().unwrap();
    fs::set_permissions(parent, Permissions::from_mode(0o500)).unwrap();
    let store = open_store(dir.path(), 1, now);
    fs::set_permissions(parent, Permissions::from_mode(0o700)).unwrap();
    if !file.exists() {
        eprintln!("nothing is checked: this user may remove every file");
        return;
    }
    let id = ObjectId::without_names(Key::new("www.example.com", "/"));
    assert!(store.state(&id).is_some());
    let expected = format!(
        "WARN forebay::store: cannot remove {}: Permission denied (os error 13)",
        file.display()
    );
    let lines = lines();
    assert!(lines.last().unwrap().ends_with(&expected), "{lines:#?}");
}

#[test]
fn an_unfinished_file_that_is_gone_already_is_no_warning() {
    collect();
    let dir = TempDir::new().unwrap();
    let tmp = dir.path().join("tmp");
    let now = SystemTime::now();
    let store = open_store(dir.path(), u64::MAX, now);
    for is_gone in [true, false] {
        let runtime = Runtime::new().unwrap();
        let writer = runtime.block_on(write_object(&store, "/", now));
        // Without a runtime the writer removes its file in this thread.
        drop(runtime);
        let file = files(&tmp).remove(0);
        fs::remove_file(&file).unwrap();
        if !is_gone {
            fs::create_dir(&file).unwrap();
        }
        drop(writer);
        let expected = format!("cannot remove {}: ", file.display());
        let is_logged = lines().iter().any(|line| line.contains(&expected));
        assert_eq!(is_logged, !is_gone, "{:#?}", lines());
    }
}
