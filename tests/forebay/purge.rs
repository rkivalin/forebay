use std::{fs, io::Write, net::SocketAddr};

use hyper::{
    Method, Request, Response, StatusCode,
    body::Incoming,
    header::{
        ACCEPT_ENCODING, AUTHORIZATION, DATE, HOST, HeaderValue, IF_NONE_MATCH, TRANSFER_ENCODING,
    },
};
use tempfile::NamedTempFile;
use tokio::task::{JoinHandle, yield_now};

use crate::{
    Body, BodySender, Forebay, cache_status,
    client::{Client, part, status_and_text},
    exchange, files, fresh, get, head, headers, in_parts, in_time, log, object_files,
    origin::{Exchange, Origin},
    route_to, send_all, start, start_for, store,
    timeouts::move_time,
    whole,
};

/// The configuration of a forebay whose token file holds `text`, with that
/// file, which has to be there when forebay starts.
pub fn with_token(text: &str, routes: &str) -> (NamedTempFile, String) {
    let mut file = NamedTempFile::new().unwrap();
    file.write_all(text.as_bytes()).unwrap();
    let config = format!("purge = {{ token_file = {:?} }}\n{routes}", file.path());
    (file, config)
}

/// Starts forebay with one route, which takes every request to `upstream`,
/// and with a token.
async fn start_with_token(upstream: SocketAddr) -> Forebay {
    let (_file, config) = with_token("made-up\n", &route_to(upstream));
    start(&config).await
}

/// A PURGE for `uri` at `www.example.com` with these lines of
/// `Authorization`.
pub fn purge_with(uri: &str, lines: &[&'static str]) -> Request<Body> {
    let mut request = get(uri);
    *request.method_mut() = Method::from_bytes(b"PURGE").unwrap();
    for line in lines {
        let line = HeaderValue::from_static(line);
        request.headers_mut().append(AUTHORIZATION, line);
    }
    request
}

/// A PURGE for `uri` at `www.example.com` with the token.
fn purge(uri: &str) -> Request<Body> {
    purge_with(uri, &["Bearer made-up"])
}

/// Checks that `response` says that a purge was carried out.
async fn check_purged(response: Response<Incoming>) {
    let names: Vec<_> = response.headers().keys().cloned().collect();
    assert_eq!(names, [DATE]);
    let expected = (StatusCode::NO_CONTENT, String::new());
    assert_eq!(status_and_text(response).await, expected);
}

/// Purges `uri` on a connection of its own.
pub async fn send_purge(forebay: &Forebay, uri: &str) {
    let mut client = Client::connect(forebay.address()).await;
    check_purged(client.send(purge(uri)).await).await;
}

/// A response with an `ETag`.
fn tagged(status: u16, cache_control: &'static str, text: &'static str) -> Response<Body> {
    let mut response = Response::new(whole(text));
    *response.status_mut() = StatusCode::from_u16(status).unwrap();
    let lines = [("cache-control", cache_control), ("etag", "\"a\"")];
    response.headers_mut().extend(headers(&lines));
    response
}

/// Starts forebay with an object for `/` that is stale and may be served when
/// a fetch fails.
async fn start_with_stale(origin: &mut Origin) -> Forebay {
    let forebay = start_with_token(origin.address()).await;
    let answer = tagged(200, "max-age=60, stale-if-error=300", "purged");
    store(&forebay, origin, answer).await;
    forebay.clock.advance(60);
    forebay
}

/// Checks that a GET for `/` gets this text from an object.
async fn check_hit(forebay: &Forebay, text: &str) {
    let response = forebay.get_after_fetch("/").await;
    assert!(cache_status(&response).starts_with("forebay; hit; "));
    assert_eq!(status_and_text(response).await.1, text);
}

/// Returns when so many files are under `tmp/`. A fetch that was cut off is
/// over when its file is gone.
pub async fn has_unfinished(forebay: &Forebay, count: usize) {
    let tmp = forebay.dir.path().join("tmp");
    in_time(async {
        while files(&tmp).len() != count {
            yield_now().await;
        }
    })
    .await;
}

/// Sends a GET for `/`, which starts a fetch although another one still runs
/// that was cut off, and gives what the origin gets.
pub async fn start_new_fetch(
    forebay: &Forebay,
    origin: &mut Origin,
) -> (JoinHandle<Response<Incoming>>, Exchange) {
    assert_eq!(forebay.server.running_fetches(), 0);
    let mut waiting = send_all(forebay, [get("/")]).await;
    let exchange = origin.request().await;
    assert!(!exchange.request.headers.contains_key(IF_NONE_MATCH));
    assert_eq!(forebay.server.running_fetches(), 1);
    (waiting.remove(0), exchange)
}

/// Checks what the new fetch of `start_new_fetch` gives when its response is
/// `answer`.
pub async fn check_new_fetch(
    forebay: &Forebay,
    (waiting, exchange): (JoinHandle<Response<Incoming>>, Exchange),
    answer: Response<Body>,
) {
    exchange.answer(answer);
    let response = waiting.await.unwrap();
    let expected = "forebay; fwd=uri-miss; fwd-status=200; stored";
    assert_eq!(cache_status(&response), expected);
    assert_eq!(status_and_text(response).await.1, "new");
    check_hit(forebay, "new").await;
}

/// Checks that a request joins the new fetch, which still runs.
async fn check_joins(forebay: &Forebay, origin: &mut Origin) -> JoinHandle<Response<Incoming>> {
    assert_eq!(forebay.server.running_fetches(), 1);
    let waiting = send_all(forebay, [get("/")]).await.remove(0);
    origin.got_nothing();
    waiting
}

#[tokio::test]
async fn a_purge_removes_the_object_of_its_key_and_no_other() {
    let of = |mut request: Request<Body>, host: &'static str| {
        let host = HeaderValue::from_static(host);
        request.headers_mut().insert(HOST, host);
        request
    };
    let objects = [
        ("/a?b=c", "www.example.com"),
        ("/a?b=d", "www.example.com"),
        ("/a?", "www.example.com"),
        ("/a", "www.example.com"),
        ("/a/", "www.example.com"),
        ("/", "www.example.com"),
        ("/a?b=c", "files.example.com"),
        ("/a?b=c", "www.example.com:8080"),
    ];
    // With and without a newline in the file of the token.
    for text in ["made-up\n", "made-up"] {
        let mut origin = Origin::start().await;
        let (file, config) = with_token(text, &route_to(origin.address()));
        let forebay = start(&config).await;
        // It is read once.
        drop(file);
        let mut client = Client::connect(forebay.address()).await;
        for (uri, host) in objects {
            let request = of(get(uri), host);
            let response = exchange(&mut client, &mut origin, request, fresh("old")).await;
            status_and_text(response).await;
        }
        forebay.no_fetch_runs().await;
        let before = object_files(forebay.dir.path());
        assert_eq!(before.len(), objects.len());

        check_purged(client.send(of(purge("/a?b=c"), "WWW.example.com")).await).await;
        let after = object_files(forebay.dir.path());
        assert_eq!(after.len(), objects.len() - 1);
        assert!(after.iter().all(|file| before.contains(file)));
        for (uri, host) in &objects[1..] {
            let response = client.send(of(get(uri), host)).await;
            assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
            assert_eq!(status_and_text(response).await.1, "old");
        }
        origin.got_nothing();

        let request = head("/a?b=c");
        let response = exchange(&mut client, &mut origin, request, fresh("")).await;
        let expected = "forebay; fwd=uri-miss; fwd-status=200";
        assert_eq!(cache_status(&response), expected);
        let request = get("/a?b=c");
        let response = exchange(&mut client, &mut origin, request, fresh("new")).await;
        let expected = "forebay; fwd=uri-miss; fwd-status=200; stored";
        assert_eq!(cache_status(&response), expected);
        assert_eq!(status_and_text(response).await.1, "new");
        let response = forebay.get_after_fetch("/a?b=c").await;
        assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
        assert_eq!(status_and_text(response).await.1, "new");
    }
}

#[tokio::test]
async fn a_purge_without_an_object_is_a_204_too() {
    let mut origin = Origin::start().await;
    let forebay = start_with_token(origin.address()).await;
    for _ in 0..2 {
        send_purge(&forebay, "/").await;
    }
    store(&forebay, &mut origin, fresh("some text")).await;
    for _ in 0..2 {
        send_purge(&forebay, "/").await;
        assert!(object_files(forebay.dir.path()).is_empty());
    }
    origin.got_nothing();
}

#[tokio::test]
async fn a_purge_does_not_read_its_body() {
    let origin = Origin::start().await;
    let forebay = start_with_token(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let mut request = purge("/");
    let chunked = HeaderValue::from_static("chunked");
    request.headers_mut().insert(TRANSFER_ENCODING, chunked);
    let (_sender, body) = in_parts();
    *request.body_mut() = body;
    let response = client.send(request).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn a_purge_without_the_token_is_a_403_and_the_object_stays() {
    let mut origin = Origin::start().await;
    let forebay = start_with_token(origin.address()).await;
    store(&forebay, &mut origin, fresh("some text")).await;
    let mut client = Client::connect(forebay.address()).await;
    for lines in [
        &[][..],
        &["Bearer made-up", "Bearer made-up"],
        &["Basic made-up"],
        &["Bearer another"],
        &["Bearer made-"],
        &["Bearer made-up2"],
        &["made-up"],
    ] {
        let response = client.send(purge_with("/", lines)).await;
        assert_eq!(cache_status(&response), "", "{lines:?}");
        let text = "the request does not have the token of a purge\n".to_owned();
        let expected = (StatusCode::FORBIDDEN, text);
        assert_eq!(status_and_text(response).await, expected, "{lines:?}");
        check_hit(&forebay, "some text").await;
    }
    for line in ["bearer made-up", "BEARER   made-up"] {
        check_purged(client.send(purge_with("/", &[line])).await).await;
        assert!(object_files(forebay.dir.path()).is_empty());
        store(&forebay, &mut origin, fresh("some text")).await;
    }
    origin.got_nothing();
}

#[tokio::test]
async fn a_purge_is_a_405_when_there_is_no_token() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    store(&forebay, &mut origin, fresh("some text")).await;
    let mut client = Client::connect(forebay.address()).await;
    for request in [purge("/"), purge_with("/", &[]), purge("/a")] {
        let response = client.send(request).await;
        assert!(!response.headers().contains_key("allow"));
        assert_eq!(cache_status(&response), "");
        let text = "forebay has no [purge] in its configuration\n".to_owned();
        let expected = (StatusCode::METHOD_NOT_ALLOWED, text);
        assert_eq!(status_and_text(response).await, expected);
    }
    check_hit(&forebay, "some text").await;
    origin.got_nothing();
}

#[tokio::test]
async fn a_purge_that_no_route_takes_is_a_404() {
    let route = r#"route = [{ path = "/a", upstream = "192.0.2.10:8080" }]"#;
    let (_file, config) = with_token("made-up", route);
    for config in [&config, route] {
        let forebay = start(config).await;
        let mut client = Client::connect(forebay.address()).await;
        for request in [purge("/"), purge_with("/", &[])] {
            let text = "no route takes this request\n".to_owned();
            let response = client.send(request).await;
            assert_eq!(cache_status(&response), "");
            let expected = (StatusCode::NOT_FOUND, text);
            assert_eq!(status_and_text(response).await, expected);
        }
    }
}

#[tokio::test]
async fn an_object_is_still_gone_after_a_restart() {
    let mut origin = Origin::start().await;
    let forebay = start_with_token(origin.address()).await;
    store(&forebay, &mut origin, fresh("old")).await;
    send_purge(&forebay, "/").await;
    let forebay = forebay.restart(&route_to(origin.address())).await;
    let mut client = Client::connect(forebay.address()).await;
    let response = exchange(&mut client, &mut origin, get("/"), fresh("new")).await;
    let expected = "forebay; fwd=uri-miss; fwd-status=200; stored";
    assert_eq!(cache_status(&response), expected);
    assert_eq!(status_and_text(response).await.1, "new");
}

#[tokio::test]
async fn an_object_that_cannot_be_removed_is_a_500() {
    let mut origin = Origin::start().await;
    let forebay = start_with_token(origin.address()).await;
    store(&forebay, &mut origin, fresh("some text")).await;
    let file = object_files(forebay.dir.path()).remove(0);
    fs::remove_file(&file).unwrap();
    fs::create_dir(&file).unwrap();
    let mut client = Client::connect(forebay.address()).await;
    let response = client.send(purge("/")).await;
    assert_eq!(cache_status(&response), "");
    let text = "forebay cannot remove the object\n".to_owned();
    let expected = (StatusCode::INTERNAL_SERVER_ERROR, text);
    assert_eq!(status_and_text(response).await, expected);

    // The key is not held by the purge that failed.
    fs::remove_dir(&file).unwrap();
    send_purge(&forebay, "/").await;
    store(&forebay, &mut origin, fresh("new")).await;
}

#[tokio::test]
async fn the_log_says_what_was_purged_and_never_the_token() {
    let mut origin = Origin::start().await;
    let forebay = start_with_token(origin.address()).await;
    store(&forebay, &mut origin, fresh("some text")).await;
    let logged = log::lines().len();
    let mut client = Client::connect(forebay.address()).await;
    client.send(purge("/?secret")).await;
    for lines in [&["Bearer made-up2"][..], &["Basic made-up"]] {
        let response = client.send(purge_with("/", lines)).await;
        status_and_text(response).await;
    }
    let file = object_files(forebay.dir.path()).remove(0);
    fs::remove_file(&file).unwrap();
    fs::create_dir(&file).unwrap();
    status_and_text(client.send(purge("/")).await).await;
    forebay.shutdown().await;

    let refused = r#"method="PURGE" host="www.example.com" path="/" status=403 bytes=47 time="#;
    let expected = [
        r#"method="PURGE" host="www.example.com" path="/" status=204 cache="purged" bytes=0 time="#,
        refused,
        refused,
        "WARN forebay::fetch: cannot remove the object of www.example.com/: ",
        r#"method="PURGE" host="www.example.com" path="/" status=500 bytes=33 time="#,
    ];
    let lines = log::lines();
    assert!(!lines.iter().any(|line| line.contains("made-up")));
    let lines = &lines[logged..];
    assert_eq!(lines.len(), expected.len(), "{lines:#?}");
    for (line, expected) in lines.iter().zip(expected) {
        assert!(line.contains(expected), "{expected} is not in {line}");
    }
}

#[tokio::test]
async fn a_fetch_that_is_purged_before_its_head_gives_the_response_and_stores_nothing() {
    for old_is_first in [true, false] {
        let mut origin = Origin::start().await;
        let forebay = start_with_token(origin.address()).await;
        let waiting = send_all(&forebay, [get("/"), get("/")]).await;
        let old = origin.request().await;
        send_purge(&forebay, "/").await;
        let mut new = Some(start_new_fetch(&forebay, &mut origin).await);
        if !old_is_first {
            check_new_fetch(&forebay, new.take().unwrap(), fresh("new")).await;
        }

        old.answer(fresh("old"));
        for (response, joined) in waiting.into_iter().zip(["", "; collapsed"]) {
            let response = response.await.unwrap();
            let expected = format!("forebay; fwd=uri-miss; fwd-status=200{joined}; detail=purged");
            assert_eq!(cache_status(&response), expected);
            assert_eq!(status_and_text(response).await.1, "old");
        }
        has_unfinished(&forebay, 0).await;
        if let Some(new) = new {
            assert!(object_files(forebay.dir.path()).is_empty());
            let joined = check_joins(&forebay, &mut origin).await;
            check_new_fetch(&forebay, new, fresh("new")).await;
            assert_eq!(status_and_text(joined.await.unwrap()).await.1, "new");
        }
        check_hit(&forebay, "new").await;
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_late_fetch_that_is_purged_stores_nothing_and_gives_no_purged_object() {
    for is_late_first in [true, false] {
        let mut origin = Origin::start().await;
        let forebay = start_with_stale(&mut origin).await;
        let waiting = send_all(&forebay, [get("/")]).await.remove(0);
        let old = origin.request().await;
        let mut waiting = Some(waiting);
        if is_late_first {
            move_time(15).await;
            let response = waiting.take().unwrap().await.unwrap();
            assert_eq!(status_and_text(response).await.1, "purged");
        }
        send_purge(&forebay, "/").await;
        assert!(object_files(forebay.dir.path()).is_empty());
        if !is_late_first {
            // tokio rounds a timer up to the next millisecond, and the fetch began
            // just before this: after 15 seconds its timer may still be running.
            move_time(16).await;
        }
        let new = start_new_fetch(&forebay, &mut origin).await;

        let answer = Response::builder().header("cache-control", "max-age=60");
        let mut body = old.answer_in_parts(answer.body(()).unwrap());
        body.send_data("old".into()).await.unwrap();
        has_unfinished(&forebay, 1).await;
        drop(body);
        if let Some(waiting) = waiting {
            let response = waiting.await.unwrap();
            let expected = "forebay; fwd=stale; fwd-status=200; detail=purged";
            assert_eq!(cache_status(&response), expected);
            assert_eq!(status_and_text(response).await.1, "old");
        }
        has_unfinished(&forebay, 0).await;
        assert!(object_files(forebay.dir.path()).is_empty());
        check_new_fetch(&forebay, new, fresh("new")).await;
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_body_that_is_purged_while_it_arrives_is_read_to_its_end_and_not_stored() {
    for old_is_first in [true, false] {
        let mut origin = Origin::start().await;
        let forebay = start_with_stale(&mut origin).await;
        let waiting = send_all(&forebay, [get("/"), get("/")]).await;
        let answer = Response::builder().header("cache-control", "max-age=60");
        let mut body = origin
            .request()
            .await
            .answer_in_parts(answer.body(()).unwrap());
        body.send_data("first".into()).await.unwrap();
        let mut responses = Vec::new();
        for (response, joined) in waiting.into_iter().zip(["", "; collapsed"]) {
            let mut response = response.await.unwrap();
            // They have their heads from before the purge.
            let expected = format!("forebay; fwd=stale; fwd-status=200; stored{joined}");
            assert_eq!(cache_status(&response), expected);
            assert_eq!(part(&mut response).await, "first");
            responses.push(response);
        }

        send_purge(&forebay, "/").await;
        assert!(object_files(forebay.dir.path()).is_empty());
        let mut new = Some(start_new_fetch(&forebay, &mut origin).await);
        if !old_is_first {
            check_new_fetch(&forebay, new.take().unwrap(), fresh("new")).await;
        }
        body.send_data("second".into()).await.unwrap();
        for response in &mut responses {
            assert_eq!(part(response).await, "second");
        }
        body.send_data("third".into()).await.unwrap();
        drop(body);
        for response in responses {
            assert_eq!(status_and_text(response).await.1, "third");
        }
        has_unfinished(&forebay, 0).await;
        if let Some(new) = new {
            assert!(object_files(forebay.dir.path()).is_empty());
            let joined = check_joins(&forebay, &mut origin).await;
            check_new_fetch(&forebay, new, fresh("new")).await;
            assert_eq!(status_and_text(joined.await.unwrap()).await.1, "new");
        }
        check_hit(&forebay, "new").await;
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_304_after_a_purge_writes_nothing_and_everyone_passes() {
    // The second would not refresh the object in any case, but remove it.
    for cache_control in ["max-age=60", "no-store"] {
        let mut origin = Origin::start().await;
        let forebay = start_with_stale(&mut origin).await;
        let requests = [get("/"), get("/"), head("/")].map(|mut request| {
            let gzip = HeaderValue::from_static("gzip");
            request.headers_mut().insert(ACCEPT_ENCODING, gzip);
            request
        });
        let waiting = send_all(&forebay, requests).await;
        let old = origin.request().await;
        assert_eq!(old.request.headers[IF_NONE_MATCH], "\"a\"");
        send_purge(&forebay, "/").await;
        assert!(object_files(forebay.dir.path()).is_empty());
        let new = start_new_fetch(&forebay, &mut origin).await;
        check_new_fetch(&forebay, new, fresh("new")).await;

        // A file that is written now is an error in the log.
        let dir = forebay.dir.path();
        fs::rename(dir.join("tmp"), dir.join("gone")).unwrap();
        old.answer(tagged(304, cache_control, ""));
        for _ in 0..3 {
            let pass = origin.request().await;
            assert_eq!(pass.request.headers[ACCEPT_ENCODING], "gzip");
            assert!(!pass.request.headers.contains_key(IF_NONE_MATCH));
            pass.answer(fresh("passed"));
        }
        for (response, text) in waiting.into_iter().zip(["passed", "passed", ""]) {
            let response = response.await.unwrap();
            let expected = "forebay; fwd=stale; fwd-status=200";
            assert_eq!(cache_status(&response), expected);
            assert_eq!(status_and_text(response).await.1, text);
        }
        let lines = log::lines();
        assert!(!lines.iter().any(|line| line.contains("WARN")), "{lines:?}");
        check_hit(&forebay, "new").await;
        origin.got_nothing();
    }
}

/// How the fetch that was cut off fails.
#[derive(Clone, Copy, Debug)]
enum Failure {
    Status,
    NoResponse,
    Body,
}

/// Has the fetch of `old` fail, which `waiting` wait for, and checks what
/// they get.
async fn check_failure(
    origin: &mut Origin,
    old: Exchange,
    waiting: Vec<JoinHandle<Response<Incoming>>>,
    failure: Failure,
) {
    let mut body: Option<BodySender> = None;
    match failure {
        Failure::Status => {
            old.answer(tagged(503, "no-store", "down"));
            origin.request().await.answer(tagged(503, "", "still down"));
        }
        Failure::NoResponse => {
            drop(old);
            drop(origin.request().await);
        }
        Failure::Body => {
            let answer = Response::builder()
                .header("cache-control", "max-age=60")
                .header("content-length", "10");
            body = Some(old.answer_in_parts(answer.body(()).unwrap()));
        }
    }
    for (response, text) in waiting.into_iter().zip(["down", "still down"]) {
        let response = response.await.unwrap();
        match failure {
            Failure::Status => {
                let expected = "forebay; fwd=stale; fwd-status=503";
                assert_eq!(cache_status(&response), expected);
                let expected = (StatusCode::SERVICE_UNAVAILABLE, text.to_owned());
                assert_eq!(status_and_text(response).await, expected);
            }
            Failure::NoResponse => {
                assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
            }
            Failure::Body => {
                body = None;
                assert!(crate::client::body(response).await.is_err());
            }
        }
    }
    drop(body);
}

#[tokio::test]
async fn a_failure_after_a_purge_brings_nothing_back_and_holds_no_fetch_back() {
    for failure in [Failure::Status, Failure::NoResponse, Failure::Body] {
        let mut origin = Origin::start().await;
        let forebay = start_with_stale(&mut origin).await;
        let waiting = send_all(&forebay, [get("/"), get("/")]).await;
        let old = origin.request().await;
        send_purge(&forebay, "/").await;
        let new = start_new_fetch(&forebay, &mut origin).await;
        let answer = tagged(200, "max-age=5, stale-if-error=300", "new");
        check_new_fetch(&forebay, new, answer).await;
        check_failure(&mut origin, old, waiting, failure).await;
        has_unfinished(&forebay, 0).await;
        check_hit(&forebay, "new").await;

        // The new object is stale within 10 seconds after the failure.
        forebay.clock.advance(5);
        let mut waiting = send_all(&forebay, [get("/")]).await;
        let sent = async { origin.request().await.answer(fresh("newer")) };
        tokio::select! {
            () = sent => {}
            response = &mut waiting[0] => {
                panic!("{failure:?} holds it back: {:?}", response.unwrap());
            }
        }
        let response = waiting.remove(0).await.unwrap();
        assert_eq!(status_and_text(response).await.1, "newer");
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_response_that_is_not_stored_removes_no_object_after_a_purge() {
    let mut origin = Origin::start().await;
    let forebay = start_with_stale(&mut origin).await;
    let waiting = send_all(&forebay, [get("/"), get("/")]).await;
    let old = origin.request().await;
    send_purge(&forebay, "/").await;
    let new = start_new_fetch(&forebay, &mut origin).await;
    check_new_fetch(&forebay, new, fresh("new")).await;

    old.answer(tagged(200, "no-store", "first"));
    origin
        .request()
        .await
        .answer(tagged(200, "private", "other"));
    let expected = [("no-store", "first"), ("private", "other")];
    for (response, (detail, text)) in waiting.into_iter().zip(expected) {
        let response = response.await.unwrap();
        let expected = format!("forebay; fwd=stale; fwd-status=200; detail={detail}");
        assert_eq!(cache_status(&response), expected);
        assert_eq!(status_and_text(response).await.1, text);
    }
    check_hit(&forebay, "new").await;
    origin.got_nothing();
}

/// Has a fetch for `/` hold when it is about to store its object, and gives
/// what lets it go on. Its place is that of a purge once one has begun.
async fn hold_a_fetch_that_stores(forebay: &Forebay, origin: &mut Origin) -> crate::Held {
    let mut waiting = send_all(forebay, [get("/")]).await;
    let answer = Response::builder().header("cache-control", "max-age=60");
    let body = origin
        .request()
        .await
        .answer_in_parts(answer.body(()).unwrap());
    let response = waiting.remove(0).await.unwrap();
    let held = forebay.clock.hold(0);
    drop(body);
    let held = held.await;
    drop(response);
    held
}

/// Returns when a purge has cut off the fetch that runs.
async fn is_cut_off(forebay: &Forebay) {
    forebay.no_fetch_runs().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_purge_removes_what_is_stored_just_then_and_nothing_starts_before_it_is_over() {
    let mut origin = Origin::start().await;
    let forebay = start_with_token(origin.address()).await;
    let held = hold_a_fetch_that_stores(&forebay, &mut origin).await;
    assert_eq!(forebay.server.running_fetches(), 1);
    let purges = send_all(&forebay, [purge("/"), purge("/")]).await;
    is_cut_off(&forebay).await;
    // It has asked for the object, which is not there yet, when it asks for
    // the time.
    let held_request = forebay.clock.hold(0);
    let mut client = Client::connect(forebay.address()).await;
    let waiting = tokio::spawn(async move { client.send(get("/")).await });
    held_request.await.go_on();
    assert_eq!(forebay.server.running_fetches(), 0, "a fetch has started");
    origin.got_nothing();
    for task in purges.iter().chain([&waiting]) {
        assert!(!task.is_finished(), "it waits for the one that stores");
    }

    drop(held);
    let exchange = origin.request().await;
    assert!(!exchange.request.headers.contains_key(IF_NONE_MATCH));
    exchange.answer(fresh("new"));
    // The second purge may come before that is stored, or after it.
    let response = waiting.await.unwrap();
    assert_eq!(status_and_text(response).await.1, "new");
    for purge in purges {
        check_purged(in_time(purge).await.unwrap()).await;
    }
    origin.got_nothing();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_object_that_a_304_refreshes_just_then_is_removed_by_the_purge() {
    let mut origin = Origin::start().await;
    let forebay = start_with_token(origin.address()).await;
    let times = "max-age=60, stale-while-revalidate=60";
    store(&forebay, &mut origin, tagged(200, times, "old")).await;
    forebay.clock.advance(60);
    let mut client = Client::connect(forebay.address()).await;
    let response = client.send(get("/")).await;
    assert_eq!(status_and_text(response).await.1, "old");
    let revalidation = origin.request().await;
    // The first to ask for the time is the one who gets the head.
    let held = forebay.clock.hold(1);
    revalidation.answer(tagged(304, times, ""));
    let held = held.await;
    let purged = send_all(&forebay, [purge("/")]).await.remove(0);
    is_cut_off(&forebay).await;
    assert!(!purged.is_finished(), "it waits for the one that stores");
    drop(held);
    check_purged(purged.await.unwrap()).await;
    assert!(object_files(forebay.dir.path()).is_empty());
    has_unfinished(&forebay, 0).await;
    let response = exchange(&mut client, &mut origin, get("/"), fresh("new")).await;
    let expected = "forebay; fwd=uri-miss; fwd-status=200; stored";
    assert_eq!(cache_status(&response), expected);
    assert_eq!(status_and_text(response).await.1, "new");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_purge_goes_on_when_its_client_goes_away() {
    let mut origin = Origin::start().await;
    let forebay = start_with_token(origin.address()).await;
    let held = hold_a_fetch_that_stores(&forebay, &mut origin).await;
    let mut client = Client::connect(forebay.address()).await;
    tokio::select! {
        _ = client.send(purge("/")) => panic!("the fetch still stores"),
        () = is_cut_off(&forebay) => {}
    }
    client.leave().await;
    forebay.has_seen_all().await;
    drop(held);
    // The file is under `tmp/` until it is an object.
    has_unfinished(&forebay, 0).await;
    in_time(async {
        while !object_files(forebay.dir.path()).is_empty() {
            yield_now().await;
        }
    })
    .await;
}
