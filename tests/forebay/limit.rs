use hyper::{
    Response, StatusCode,
    body::Incoming,
    header::{CACHE_CONTROL, IF_NONE_MATCH},
};
use tempfile::TempDir;

use crate::{
    Body, BodySender, Forebay, TestClock, cache_status,
    client::{self, Client, part, status_and_text},
    exchange, fresh, get, headers, object_files,
    origin::Origin,
    purge::{check_new_fetch, has_unfinished, send_purge, start_new_fetch, with_token},
    route_to, send_all, try_start_with_size, whole,
};

/// The length of the largest body that is stored in a cache of 10 kB.
const LARGEST: usize = 1000;

/// How many objects `start_with_objects` stores next to that for `/`.
const OTHERS: usize = 7;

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
