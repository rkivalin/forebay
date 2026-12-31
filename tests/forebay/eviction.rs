use std::fs;

use hyper::{
    Response, StatusCode,
    header::{ACCEPT_ENCODING, CACHE_CONTROL, CONTENT_ENCODING, ETAG, HeaderValue, IF_NONE_MATCH},
};
use tempfile::TempDir;
use tokio::{net::TcpListener, task::yield_now};

use crate::{
    Body, Forebay, TestClock, cache_status,
    client::{self, Client, status_and_text},
    config, exchange, get, in_time, object_files,
    origin::Origin,
    route_to, send_all, try_start_with_size, whole,
};

/// A body of 10 kB.
static BODY: [u8; 10_000] = [b'a'; 10_000];

/// Stops forebay, which waits for the removals that make room, and starts it
/// again.
async fn restart(forebay: Forebay, size: &str, origin: &Origin) -> Forebay {
    restart_with(forebay, size, &route_to(origin.address())).await
}

async fn restart_with(forebay: Forebay, size: &str, routes: &str) -> Forebay {
    let Forebay { server, clock, dir } = forebay;
    server.shutdown().await;
    start_with(dir, clock, size, routes).await
}

/// Starts forebay with room for `size`, and one route to `origin`.
async fn start(dir: TempDir, clock: TestClock, size: &str, origin: &Origin) -> Forebay {
    start_with(dir, clock, size, &route_to(origin.address())).await
}

async fn start_with(dir: TempDir, clock: TestClock, size: &str, routes: &str) -> Forebay {
    let listen = "127.0.0.1:0".parse().unwrap();
    let started = try_start_with_size(listen, dir.path(), &clock, size, routes).await;
    let server = started.unwrap();
    Forebay { server, clock, dir }
}

/// A response that is fresh for an hour.
fn lasting(body: &'static [u8]) -> Response<Body> {
    let text = str::from_utf8(body).unwrap();
    Response::builder()
        .header(CACHE_CONTROL, "max-age=3600")
        .body(whole(text))
        .unwrap()
}

/// Has forebay store the response for `uri`, a second after the last.
async fn store(forebay: &Forebay, origin: &mut Origin, uri: &str) {
    forebay.clock.advance(1);
    let mut client = Client::connect(forebay.address()).await;
    let response = exchange(&mut client, origin, get(uri), lasting(&BODY)).await;
    assert_eq!(
        cache_status(&response),
        "forebay; fwd=uri-miss; fwd-status=200; stored"
    );
    assert!(client::body(response).await.unwrap() == BODY[..]);
    forebay.no_fetch_runs().await;
}

/// Whether forebay answers a GET for `uri` from an object. The origin answers
/// it otherwise, with a response that is not stored.
async fn is_hit(forebay: &Forebay, origin: &mut Origin, uri: &str) -> bool {
    status_of(forebay, origin, uri)
        .await
        .starts_with("forebay; hit")
}

/// What forebay says that the cache did with such a GET.
async fn status_of(forebay: &Forebay, origin: &mut Origin, uri: &str) -> String {
    let mut client = Client::connect(forebay.address()).await;
    let answered = async {
        let answer = Response::new(whole(""));
        origin.request().await.answer(answer);
        std::future::pending().await
    };
    let response = tokio::select! {
        response = client.send(get(uri)) => response,
        () = answered => unreachable!(),
    };
    forebay.no_fetch_runs().await;
    cache_status(&response).to_owned()
}

#[tokio::test]
async fn an_object_that_was_hit_stays_when_others_make_room() {
    let mut origin = Origin::start().await;
    let forebay = start(TempDir::new().unwrap(), TestClock::new(), "100kB", &origin).await;
    for number in 0..9 {
        store(&forebay, &mut origin, &format!("/{number}")).await;
    }
    assert_eq!(object_files(forebay.dir.path()).len(), 9);
    forebay.clock.advance(1);
    assert!(is_hit(&forebay, &mut origin, "/0").await);
    store(&forebay, &mut origin, "/9").await;
    let forebay = restart(forebay, "1MB", &origin).await;
    assert_eq!(object_files(forebay.dir.path()).len(), 8);
    for number in 0..10 {
        let expected = ![1, 2].contains(&number);
        let uri = format!("/{number}");
        assert_eq!(is_hit(&forebay, &mut origin, &uri).await, expected, "{uri}");
    }
}

#[tokio::test]
async fn a_304_brings_no_object_back_that_made_room_while_its_fetch_ran() {
    let mut origin = Origin::start().await;
    let forebay = start(TempDir::new().unwrap(), TestClock::new(), "100kB", &origin).await;
    let mut answer = lasting(&BODY);
    let etag = HeaderValue::from_static("\"a\"");
    answer.headers_mut().insert(ETAG, etag);
    let mut client = Client::connect(forebay.address()).await;
    let stored = exchange(&mut client, &mut origin, get("/old"), answer).await;
    client::body(stored).await.unwrap();
    forebay.no_fetch_runs().await;
    forebay.clock.advance(3600);
    let waiting = send_all(&forebay, [get("/old")]).await.remove(0);
    let revalidation = origin.request().await;
    assert!(revalidation.request.headers.contains_key(IF_NONE_MATCH));
    for number in 0..9 {
        forebay.clock.advance(1);
        let uri = format!("/{number}");
        let stored = exchange(&mut client, &mut origin, get(&uri), lasting(&BODY)).await;
        client::body(stored).await.unwrap();
        in_time(async {
            while forebay.server.running_fetches() > 1 {
                yield_now().await;
            }
        })
        .await;
    }
    in_time(async {
        while forebay.server.stored_objects() == 10 {
            yield_now().await;
        }
    })
    .await;
    let mut not_modified = Response::new(whole(""));
    *not_modified.status_mut() = StatusCode::NOT_MODIFIED;
    revalidation.answer(not_modified);
    let pass = origin.request().await;
    assert!(!pass.request.headers.contains_key(IF_NONE_MATCH));
    pass.answer(Response::new(whole("passed")));
    assert_eq!(status_and_text(waiting.await.unwrap()).await.1, "passed");
    forebay.no_fetch_runs().await;
    let status = status_of(&forebay, &mut origin, "/old").await;
    assert!(status.starts_with("forebay; fwd=uri-miss"), "{status}");
}

#[tokio::test]
async fn an_object_counts_as_used_when_a_request_is_passed_that_no_form_of_it_answers() {
    let mut origin = Origin::start().await;
    let forebay = start(TempDir::new().unwrap(), TestClock::new(), "100kB", &origin).await;
    // The body is no gzip, so forebay makes no identity form of it.
    let mut in_gzip = lasting(&BODY);
    let gzip = HeaderValue::from_static("gzip");
    in_gzip.headers_mut().insert(CONTENT_ENCODING, gzip.clone());
    let mut request = get("/0");
    request.headers_mut().insert(ACCEPT_ENCODING, gzip);
    let mut client = Client::connect(forebay.address()).await;
    let response = exchange(&mut client, &mut origin, request, in_gzip).await;
    client::body(response).await.unwrap();
    forebay.no_fetch_runs().await;
    for number in 1..9 {
        store(&forebay, &mut origin, &format!("/{number}")).await;
    }
    forebay.clock.advance(1);
    let passed = "forebay; fwd=vary-miss; fwd-status=200";
    assert_eq!(status_of(&forebay, &mut origin, "/0").await, passed);
    store(&forebay, &mut origin, "/9").await;
    let Forebay { server, dir, .. } = forebay;
    server.shutdown().await;
    let objects = object_files(dir.path());
    assert_eq!(objects.len(), 8);
    let has = |key: &str| {
        let is_in = |file| {
            fs::read(file)
                .unwrap()
                .windows(key.len())
                .any(|at| at == key.as_bytes())
        };
        objects.iter().any(is_in)
    };
    assert!(has("www.example.com/0"), "it was used last");
    assert!(!has("www.example.com/1"));
}

#[tokio::test]
async fn a_start_with_a_smaller_size_makes_room_before_it_listens() {
    let mut origin = Origin::start().await;
    let forebay = start(TempDir::new().unwrap(), TestClock::new(), "1MB", &origin).await;
    for uri in ["/a", "/b", "/c", "/d"] {
        store(&forebay, &mut origin, uri).await;
    }
    forebay.clock.advance(1);
    assert!(is_hit(&forebay, &mut origin, "/a").await);
    let Forebay { server, clock, dir } = forebay;
    server.shutdown().await;
    assert_eq!(object_files(dir.path()).len(), 4);

    let taken = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listen = taken.local_addr().unwrap();
    let route = route_to(origin.address());
    let started = try_start_with_size(listen, dir.path(), &clock, "40kB", &route).await;
    let error = started.err().expect("the start fails").to_string();
    assert!(error.starts_with("cannot listen on "), "{error}");
    assert_eq!(object_files(dir.path()).len(), 3);

    let forebay = start(dir, clock, "40kB", &origin).await;
    // The hit is forgotten: it was born first.
    for (uri, expected) in [("/a", false), ("/b", true), ("/c", true), ("/d", true)] {
        assert_eq!(is_hit(&forebay, &mut origin, uri).await, expected, "{uri}");
    }
}

/// A route to `origin` for each path, with its `eviction_order`.
fn ordered(origin: &Origin, routes: &[(&str, i32)]) -> String {
    let route = |(path, order): &(&str, i32)| {
        let upstream = origin.address();
        format!(
            "[[route]]\npath = \"{path}\"\nupstream = \"{upstream}\"\neviction_order = {order}\n"
        )
    };
    routes.iter().map(route).collect()
}

/// Starts forebay on a directory of its own with room for nine objects.
async fn start_ordered(origin: &Origin, routes: &[(&str, i32)]) -> Forebay {
    let dir = TempDir::new().unwrap();
    start_with(dir, TestClock::new(), "100kB", &ordered(origin, routes)).await
}

/// Has a forebay of `start_ordered` read these routes again.
fn reload(forebay: &Forebay, origin: &Origin, routes: &[(&str, i32)]) {
    let listen = "127.0.0.1:0".parse().unwrap();
    let routes = ordered(origin, routes);
    let config = config(listen, forebay.dir.path(), "100kB", &routes);
    forebay.reload_file(&config).unwrap();
}

/// Which of `uris` have an object, and nothing else has. Another forebay says
/// so, which has waited for the removals.
async fn left<'a>(forebay: Forebay, origin: &mut Origin, uris: &[&'a str]) -> Vec<&'a str> {
    let forebay = restart(forebay, "1MB", origin).await;
    let files = object_files(forebay.dir.path()).len();
    let mut left = Vec::new();
    for &uri in uris {
        // A stale one is there too.
        let status = status_of(&forebay, origin, uri).await;
        if !status.starts_with("forebay; fwd=uri-miss") {
            left.push(uri);
        }
    }
    assert_eq!(files, left.len());
    left
}

#[tokio::test]
async fn the_objects_of_the_lower_number_go_first_though_they_were_used_last() {
    let mut origin = Origin::start().await;
    let forebay = start_ordered(&origin, &[("/low", -1), ("/high", 1)]).await;
    let uris = [
        "/high/0", "/high/1", "/high/2", "/high/3", "/high/4", "/low/0", "/low/1", "/low/2",
        "/low/3", "/high/5",
    ];
    for uri in &uris[..9] {
        store(&forebay, &mut origin, uri).await;
    }
    // Among them the one used longest ago goes first.
    for uri in ["/low/0", "/low/2"] {
        forebay.clock.advance(1);
        assert!(is_hit(&forebay, &mut origin, uri).await);
    }
    store(&forebay, &mut origin, "/high/5").await;
    let mut expected = uris.to_vec();
    expected.retain(|uri| !["/low/1", "/low/3"].contains(uri));
    assert_eq!(left(forebay, &mut origin, &uris).await, expected);
}

#[tokio::test]
async fn a_route_with_the_lowest_number_keeps_nothing_while_another_fills_the_cache() {
    let mut origin = Origin::start().await;
    let forebay = start_ordered(&origin, &[("/low", -1), ("/", 0)]).await;
    let uris = [
        "/0", "/1", "/2", "/3", "/4", "/5", "/6", "/7", "/low/0", "/low/1", "/low/2", "/low/3",
    ];
    for uri in uris {
        store(&forebay, &mut origin, uri).await;
    }
    assert_eq!(left(forebay, &mut origin, &uris).await, uris[..8]);
}

#[tokio::test]
async fn the_order_holds_after_a_restart_and_what_no_route_takes_goes_first() {
    let mut origin = Origin::start().await;
    let routes = [("/none", 9), ("/high", 1), ("/low", -1)];
    let forebay = start_ordered(&origin, &routes).await;
    // The first that is stored is of those that stay.
    let uris = [
        "/high/0", "/high/1", "/low/0", "/low/1", "/none/0", "/none/1",
    ];
    for uri in uris {
        store(&forebay, &mut origin, uri).await;
    }
    let routes = ordered(&origin, &routes[1..]);
    let forebay = restart_with(forebay, "50kB", &routes).await;
    assert_eq!(object_files(forebay.dir.path()).len(), 4);
    for uri in &uris[..4] {
        assert!(is_hit(&forebay, &mut origin, uri).await, "{uri}");
    }
    let forebay = restart_with(forebay, "30kB", &routes).await;
    assert_eq!(left(forebay, &mut origin, &uris).await, uris[..2]);
}

#[tokio::test]
async fn an_object_gets_a_new_number_with_the_next_request_for_it() {
    let mut origin = Origin::start().await;
    let forebay = start_ordered(&origin, &[("/a", 1), ("/", 0)]).await;
    let uris = [
        "/a/1", "/2", "/a/0", "/3", "/4", "/5", "/6", "/7", "/8", "/9",
    ];
    for uri in &uris[..9] {
        store(&forebay, &mut origin, uri).await;
    }
    reload(&forebay, &origin, &[("/a", -1), ("/", 0)]);
    forebay.clock.advance(1);
    assert!(is_hit(&forebay, &mut origin, "/a/1").await);
    store(&forebay, &mut origin, "/9").await;
    assert_eq!(left(forebay, &mut origin, &uris).await, uris[2..]);
}

/// A response that says what is done once it is stale.
fn short(cache_control: &'static str) -> Response<Body> {
    let mut response = lasting(&BODY);
    let headers = response.headers_mut();
    headers.insert(CACHE_CONTROL, cache_control.parse().unwrap());
    headers.insert(ETAG, "\"a\"".parse().unwrap());
    response
}

#[tokio::test]
async fn an_object_keeps_its_number_when_a_fetch_for_it_fails() {
    let mut origin = Origin::start().await;
    let routes = [("/low", -1), ("/high", 1), ("/", 0)];
    let forebay = start_ordered(&origin, &routes).await;
    let uris = [
        "/low", "/1", "/high", "/2", "/3", "/4", "/5", "/6", "/7", "/8",
    ];
    let mut client = Client::connect(forebay.address()).await;
    for status in [StatusCode::OK, StatusCode::SERVICE_UNAVAILABLE] {
        for uri in ["/low", "/high"] {
            let mut answer = short("max-age=60, stale-if-error=3600");
            *answer.status_mut() = status;
            let response = exchange(&mut client, &mut origin, get(uri), answer).await;
            assert_eq!(response.status(), StatusCode::OK);
            client::body(response).await.unwrap();
            forebay.no_fetch_runs().await;
        }
        forebay.clock.advance(60);
    }
    for uri in ["/1", "/2", "/3", "/4", "/5", "/6", "/7", "/8"] {
        store(&forebay, &mut origin, uri).await;
    }
    assert_eq!(left(forebay, &mut origin, &uris).await, uris[2..]);
}

#[tokio::test]
async fn a_fetch_gives_its_object_the_number_of_the_last_request_for_it() {
    let waits = "max-age=60";
    let in_background = "max-age=60, stale-while-revalidate=60";
    let on_failure = "max-age=60, stale-if-error=3600";
    for (what, cache_control, status) in [
        ("confirms", waits, StatusCode::NOT_MODIFIED),
        (
            "confirms in the background",
            in_background,
            StatusCode::NOT_MODIFIED,
        ),
        ("stores", waits, StatusCode::OK),
        ("stores in the background", in_background, StatusCode::OK),
        ("is joined", waits, StatusCode::OK),
        ("fails", on_failure, StatusCode::SERVICE_UNAVAILABLE),
        (
            "fails and is joined",
            on_failure,
            StatusCode::SERVICE_UNAVAILABLE,
        ),
    ] {
        let mut origin = Origin::start().await;
        let (before, after) = ([("/a", 1), ("/", 0)], [("/a", -1), ("/", 0)]);
        let forebay = start_ordered(&origin, &before).await;
        let uris = ["/a", "/1", "/2", "/3", "/4", "/5", "/6", "/7", "/8", "/9"];
        for uri in &uris[1..9] {
            store(&forebay, &mut origin, uri).await;
        }
        let mut client = Client::connect(forebay.address()).await;
        let first = exchange(&mut client, &mut origin, get("/a"), short(cache_control)).await;
        client::body(first).await.unwrap();
        forebay.no_fetch_runs().await;

        forebay.clock.advance(60);
        let mut answer = short("max-age=3600");
        *answer.status_mut() = status;
        if status == StatusCode::NOT_MODIFIED {
            *answer.body_mut() = whole("");
        }
        let mut responses = Vec::new();
        if what.ends_with("is joined") {
            responses.extend(send_all(&forebay, [get("/a")]).await);
        }
        reload(&forebay, &origin, &after);
        responses.extend(send_all(&forebay, [get("/a")]).await);
        origin.request().await.answer(answer);
        for response in responses {
            client::body(response.await.unwrap()).await.unwrap();
        }
        forebay.no_fetch_runs().await;
        origin.got_nothing();

        store(&forebay, &mut origin, "/9").await;
        let left = left(forebay, &mut origin, &uris).await;
        assert_eq!(left, uris[2..], "a fetch that {what}");
    }
}
