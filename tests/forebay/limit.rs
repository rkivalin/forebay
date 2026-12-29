use hyper::{
    Response, StatusCode,
    body::Incoming,
    header::{CACHE_CONTROL, CONTENT_LENGTH, IF_NONE_MATCH},
};
use tempfile::TempDir;

use crate::{
    Body, BodySender, Forebay, TestClock, cache_status,
    client::{self, Client, part, status_and_text},
    exchange, fresh, get, headers, in_parts, object_files,
    origin::Origin,
    purge::{check_new_fetch, has_unfinished, send_purge, start_new_fetch, with_token},
    route_to, send_all, try_start_with_size, whole,
};

/// The length of the largest body that is stored in a cache of 10 kB.
const LARGEST: usize = 1000;

/// How many objects `start_with_objects` stores next to that for `/`.
const OTHERS: usize = 6;

/// A text of this length.
fn text(length: usize) -> &'static str {
    "a".repeat(length).leak()
}

/// Starts forebay with room for `size`, a token and one route to `origin`.
async fn start(dir: TempDir, clock: TestClock, size: &str, origin: &Origin) -> Forebay {
    let listen = "127.0.0.1:0".parse().unwrap();
    let (_file, config) = with_token("made-up", &route_to(origin.address()));
    let started = try_start_with_size(listen, dir.path(), &clock, size, &config).await;
    let server = started.unwrap();
    Forebay { server, clock, dir }
}

/// Has the response stored for `uri`.
async fn store(forebay: &Forebay, origin: &mut Origin, uri: &str, answer: Response<Body>) {
    let mut client = Client::connect(forebay.address()).await;
    let response = exchange(&mut client, origin, get(uri), answer).await;
    let expected = "forebay; fwd=uri-miss; fwd-status=200; stored";
    assert_eq!(cache_status(&response), expected);
    client::body(response).await.unwrap();
    forebay.no_fetch_runs().await;
}

/// A response with an `ETag` that is fresh for a minute, and may be served
/// for more when a fetch fails.
fn tagged(body: Body) -> Response<Body> {
    let mut response = Response::new(body);
    let lines = [
        ("cache-control", "max-age=60, stale-if-error=300"),
        ("etag", "\"a\""),
    ];
    response.headers_mut().extend(headers(&lines));
    response
}

/// Starts forebay with room for 10 kB, with objects that fill most of it, and
/// with one for `/` that is stale.
async fn start_with_objects(origin: &mut Origin) -> Forebay {
    let forebay = start(TempDir::new().unwrap(), TestClock::new(), "10kB", origin).await;
    for number in 0..OTHERS {
        let answer = Response::builder().header(CACHE_CONTROL, "max-age=3600");
        let answer = answer.body(whole(text(LARGEST))).unwrap();
        store(&forebay, origin, &format!("/{number}"), answer).await;
    }
    store(&forebay, origin, "/", tagged(whole("old"))).await;
    forebay.clock.advance(60);
    forebay
}

/// Checks that the other objects are there, and that nothing stays under `tmp/`.
/// `is_there` says whether there is one for `/`.
async fn check_objects(forebay: &Forebay, origin: &mut Origin, is_there: bool) {
    forebay.no_fetch_runs().await;
    let objects = object_files(forebay.dir.path()).len();
    assert_eq!(objects, OTHERS + usize::from(is_there));
    has_unfinished(forebay, 0).await;
    for number in 0..OTHERS {
        let response = forebay.get_after_fetch(&format!("/{number}")).await;
        assert!(cache_status(&response).starts_with("forebay; hit"));
        assert_eq!(status_and_text(response).await.1.len(), LARGEST);
    }
    origin.got_nothing();
}

/// Checks that the next request for `/` starts a fetch like that for an object
/// that was never there, and that its response is stored.
async fn check_next(forebay: &Forebay, origin: &mut Origin) {
    let mut client = Client::connect(forebay.address()).await;
    let (response, ()) = tokio::join!(client.send(get("/")), async {
        let exchange = origin.request().await;
        assert!(!exchange.request.headers.contains_key(IF_NONE_MATCH));
        exchange.answer(fresh("new"));
    });
    let expected = "forebay; fwd=uri-miss; fwd-status=200; stored";
    assert_eq!(cache_status(&response), expected);
    assert_eq!(status_and_text(response).await.1, "new");
    check_objects(forebay, origin, true).await;
}

/// Reads the next `length` bytes of the body of a response. More must not be
/// there yet.
async fn read(response: &mut Response<Incoming>, length: usize) {
    let mut left = length;
    while left > 0 {
        left -= part(response).await.len();
    }
}

/// Has two requests for `/` wait for a fetch, and sends them the head of a
/// response without a length and a body that is as large as is still stored.
/// They read it, and so does one that joins them then. Gives the responses of
/// the three, and what sends the rest of the body.
async fn start_long_body(
    forebay: &Forebay,
    origin: &mut Origin,
) -> (Vec<Response<Incoming>>, BodySender) {
    let waiting = send_all(forebay, [get("/"), get("/")]).await;
    let head = Response::builder().header(CACHE_CONTROL, "max-age=60");
    let exchange = origin.request().await;
    let mut body = exchange.answer_in_parts(head.body(()).unwrap());
    body.send_data(text(LARGEST).into()).await.unwrap();
    let mut responses = Vec::new();
    for response in waiting {
        let mut response = response.await.unwrap();
        read(&mut response, LARGEST).await;
        responses.push(response);
    }
    responses.push(join(forebay).await);
    for (response, joined) in responses.iter().zip(["", "; collapsed", "; collapsed"]) {
        let expected = format!("forebay; fwd=stale; fwd-status=200; stored{joined}");
        assert_eq!(cache_status(response), expected);
    }
    read(&mut responses[2], LARGEST).await;
    (responses, body)
}

/// The response to a GET for `/` that joins a fetch.
async fn join(forebay: &Forebay) -> Response<Incoming> {
    let waiting = send_all(forebay, [get("/")]).await.remove(0);
    waiting.await.unwrap()
}

/// Has the body of `start_long_body` pass what is stored by a byte, which
/// `responses` read, and adds the response to one that joins them then.
async fn pass_the_limit(
    forebay: &Forebay,
    responses: &mut Vec<Response<Incoming>>,
    body: &mut BodySender,
) {
    body.send_data("a".into()).await.unwrap();
    for response in &mut *responses {
        read(response, 1).await;
    }
    let mut late = join(forebay).await;
    let expected = "forebay; fwd=stale; fwd-status=200; collapsed; detail=too-large";
    assert_eq!(cache_status(&late), expected);
    read(&mut late, LARGEST + 1).await;
    responses.push(late);
}

/// Has two requests for `/` wait for a fetch, and gives their responses when
/// the origin gives `first` to the fetch. As many of them as `passes` says
/// have to pass then, and get a body of this length with its
/// `Content-Length`.
async fn send_two(
    forebay: &Forebay,
    origin: &mut Origin,
    first: Response<Body>,
    passes: usize,
    length: usize,
) -> Vec<Response<Incoming>> {
    let waiting = send_all(forebay, [get("/"), get("/")]).await;
    let exchange = origin.request().await;
    assert_eq!(exchange.request.headers[IF_NONE_MATCH], "\"a\"");
    exchange.answer(first);
    for _ in 0..passes {
        let pass = origin.request().await;
        assert!(!pass.request.headers.contains_key(IF_NONE_MATCH));
        pass.answer(tagged(whole(text(length))));
    }
    let mut responses = Vec::new();
    for response in waiting {
        responses.push(response.await.unwrap());
    }
    responses
}

#[tokio::test]
async fn a_response_whose_length_is_above_the_limit_goes_to_one_and_the_others_pass() {
    for length in [LARGEST + 1, 20_000] {
        let mut origin = Origin::start().await;
        let forebay = start_with_objects(&mut origin).await;
        let first = tagged(whole(text(length)));
        for response in send_two(&forebay, &mut origin, first, 1, length).await {
            let expected = "forebay; fwd=stale; fwd-status=200; detail=too-large";
            assert_eq!(cache_status(&response), expected);
            assert_eq!(response.headers()[CONTENT_LENGTH], length.to_string());
            assert_eq!(status_and_text(response).await.1.len(), length);
        }
        check_objects(&forebay, &mut origin, false).await;
        forebay.forget_unstored();
        check_next(&forebay, &mut origin).await;
    }
}

#[tokio::test]
async fn a_response_whose_length_is_at_the_limit_is_stored() {
    let mut origin = Origin::start().await;
    let forebay = start_with_objects(&mut origin).await;
    let first = tagged(whole(text(LARGEST)));
    let responses = send_two(&forebay, &mut origin, first, 0, 0).await;
    for (response, joined) in responses.into_iter().zip(["", "; collapsed"]) {
        let expected = format!("forebay; fwd=stale; fwd-status=200; stored{joined}");
        assert_eq!(cache_status(&response), expected);
        assert_eq!(status_and_text(response).await.1.len(), LARGEST);
    }
    check_objects(&forebay, &mut origin, true).await;
}

/// Starts forebay with room for 10 kB on a cache that had room for more, and
/// has only an object for `/` whose body has this length. The object came with
/// a `Content-Length` or without, and is stale.
async fn start_smaller(origin: &mut Origin, length: usize, has_length: bool) -> Forebay {
    let forebay = start(TempDir::new().unwrap(), TestClock::new(), "1MB", origin).await;
    let body = if has_length {
        whole(text(length))
    } else {
        let (mut sender, body) = in_parts();
        tokio::spawn(async move { sender.send_data(text(length).into()).await });
        body
    };
    store(&forebay, origin, "/", tagged(body)).await;
    let Forebay { server, clock, dir } = forebay;
    server.shutdown().await;
    let forebay = start(dir, clock, "10kB", origin).await;
    // The start removes nothing for the limit, and a hit does not either.
    let response = forebay.get_after_fetch("/").await;
    assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
    assert_eq!(status_and_text(response).await.1.len(), length);
    assert_eq!(object_files(forebay.dir.path()).len(), 1);
    forebay.clock.advance(60);
    forebay
}

/// A 304 that lays nothing over the headers of an object.
fn not_modified() -> Response<Body> {
    let mut response = Response::new(whole(""));
    *response.status_mut() = StatusCode::NOT_MODIFIED;
    response
}

#[tokio::test]
async fn a_304_removes_an_object_that_is_too_large_since_a_restart() {
    for has_length in [true, false] {
        let mut origin = Origin::start().await;
        let length = LARGEST + 1;
        let forebay = start_smaller(&mut origin, length, has_length).await;
        for response in send_two(&forebay, &mut origin, not_modified(), 2, length).await {
            let expected = "forebay; fwd=stale; fwd-status=200; detail=too-large";
            assert_eq!(cache_status(&response), expected);
            assert_eq!(status_and_text(response).await.1.len(), length);
        }
        forebay.no_fetch_runs().await;
        let objects = object_files(forebay.dir.path());
        assert!(objects.is_empty(), "with a length: {has_length}");
        has_unfinished(&forebay, 0).await;
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_304_refreshes_an_object_at_the_limit() {
    for has_length in [true, false] {
        let mut origin = Origin::start().await;
        let forebay = start_smaller(&mut origin, LARGEST, has_length).await;
        let responses = send_two(&forebay, &mut origin, not_modified(), 0, 0).await;
        for (response, joined) in responses.into_iter().zip(["", "; collapsed"]) {
            let expected = format!("forebay; fwd=stale; fwd-status=304; stored{joined}");
            assert_eq!(cache_status(&response), expected);
            assert_eq!(status_and_text(response).await.1.len(), LARGEST);
        }
        let response = forebay.get_after_fetch("/").await;
        assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
        assert_eq!(status_and_text(response).await.1.len(), LARGEST);
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_body_that_grows_too_large_is_read_to_its_end_and_not_stored() {
    let mut origin = Origin::start().await;
    let forebay = start_with_objects(&mut origin).await;
    let (mut responses, mut body) = start_long_body(&forebay, &mut origin).await;
    pass_the_limit(&forebay, &mut responses, &mut body).await;
    // The object that was there is removed only at the end.
    assert_eq!(object_files(forebay.dir.path()).len(), OTHERS + 1);
    let rest = text(20_000);
    body.send_data(rest.into()).await.unwrap();
    drop(body);
    for response in responses {
        assert_eq!(status_and_text(response).await.1, rest);
    }
    check_objects(&forebay, &mut origin, false).await;
    check_next(&forebay, &mut origin).await;
}

#[tokio::test]
async fn a_body_that_ends_at_the_limit_is_stored() {
    let mut origin = Origin::start().await;
    let forebay = start_with_objects(&mut origin).await;
    let (responses, body) = start_long_body(&forebay, &mut origin).await;
    drop(body);
    for response in responses {
        assert_eq!(status_and_text(response).await.1, "");
    }
    check_objects(&forebay, &mut origin, true).await;
    let response = forebay.get_after_fetch("/").await;
    assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
    assert_eq!(status_and_text(response).await.1.len(), LARGEST);
}

#[tokio::test]
async fn a_body_that_breaks_off_once_it_is_too_large_leaves_the_object() {
    let mut origin = Origin::start().await;
    let forebay = start_with_objects(&mut origin).await;
    let (mut responses, mut body) = start_long_body(&forebay, &mut origin).await;
    pass_the_limit(&forebay, &mut responses, &mut body).await;
    origin.break_connections();
    for response in responses {
        assert!(client::body(response).await.is_err());
    }
    check_objects(&forebay, &mut origin, true).await;
    // It is a failure, so no fetch starts.
    let response = forebay.get_after_fetch("/").await;
    let expected = "forebay; hit; ttl=0; detail=stale-if-error";
    assert_eq!(cache_status(&response), expected);
    let expected = (StatusCode::OK, "old".to_owned());
    assert_eq!(status_and_text(response).await, expected);
    origin.got_nothing();
}

#[tokio::test]
async fn a_body_that_grows_too_large_removes_nothing_after_a_purge() {
    for is_purged_first in [true, false] {
        let mut origin = Origin::start().await;
        let forebay = start_with_objects(&mut origin).await;
        let (mut responses, mut body) = start_long_body(&forebay, &mut origin).await;
        if !is_purged_first {
            pass_the_limit(&forebay, &mut responses, &mut body).await;
        }
        send_purge(&forebay, "/").await;
        let new = start_new_fetch(&forebay, &mut origin).await;
        check_new_fetch(&forebay, new, fresh("new")).await;
        let object = object_files(forebay.dir.path());

        let rest = text(20_000);
        body.send_data(rest.into()).await.unwrap();
        drop(body);
        for response in responses {
            assert_eq!(status_and_text(response).await.1, rest);
        }
        has_unfinished(&forebay, 0).await;
        assert_eq!(object_files(forebay.dir.path()), object);
        let response = forebay.get_after_fetch("/").await;
        assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
        assert_eq!(status_and_text(response).await.1, "new");
        check_objects(&forebay, &mut origin, true).await;
    }
}
