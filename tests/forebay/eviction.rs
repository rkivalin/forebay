use hyper::{Response, StatusCode, header::CACHE_CONTROL};
use tempfile::TempDir;
use tokio::net::TcpListener;

use crate::{
    Body, Forebay, TestClock, cache_status,
    client::{self, Client},
    exchange, files, get, object_files,
    origin::Origin,
    route_to, try_start_with_size, whole,
};

/// A body of 10 kB.
static BODY: [u8; 10_000] = [b'a'; 10_000];

/// Stops forebay, which waits for the removals that make room, and starts it
/// again.
async fn restart(forebay: Forebay, size: &str, origin: &Origin) -> Forebay {
    let Forebay { server, clock, dir } = forebay;
    server.shutdown().await;
    start(dir, clock, size, origin).await
}

/// Starts forebay with room for `size`, and one route to `origin`.
async fn start(dir: TempDir, clock: TestClock, size: &str, origin: &Origin) -> Forebay {
    let listen = "127.0.0.1:0".parse().unwrap();
    let route = route_to(origin.address());
    let started = try_start_with_size(listen, dir.path(), &clock, size, &route).await;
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
    cache_status(&response).starts_with("forebay; hit")
}

#[tokio::test]
async fn an_object_that_was_hit_stays_when_another_makes_room() {
    let mut origin = Origin::start().await;
    let forebay = start(TempDir::new().unwrap(), TestClock::new(), "40kB", &origin).await;
    for uri in ["/a", "/b", "/c"] {
        store(&forebay, &mut origin, uri).await;
    }
    assert_eq!(object_files(forebay.dir.path()).len(), 3);
    forebay.clock.advance(1);
    assert!(is_hit(&forebay, &mut origin, "/a").await);
    store(&forebay, &mut origin, "/d").await;
    let forebay = restart(forebay, "1MB", &origin).await;
    assert_eq!(object_files(forebay.dir.path()).len(), 3);
    for (uri, expected) in [("/a", true), ("/b", false), ("/c", true), ("/d", true)] {
        assert_eq!(is_hit(&forebay, &mut origin, uri).await, expected, "{uri}");
    }
}

#[tokio::test]
async fn an_object_larger_than_the_size_reaches_its_clients_whole_and_is_gone() {
    static LARGE: [u8; 200_000] = [b'b'; 200_000];
    let mut origin = Origin::start().await;
    let forebay = start(TempDir::new().unwrap(), TestClock::new(), "100kB", &origin).await;
    store(&forebay, &mut origin, "/small").await;
    forebay.clock.advance(1);
    let mut first = Client::connect(forebay.address()).await;
    let mut second = Client::connect(forebay.address()).await;
    let answered = async {
        let exchange = origin.request().await;
        forebay.has_seen_all().await;
        exchange.answer(lasting(&LARGE));
    };
    let (first, second, ()) = tokio::join!(
        first.send(get("/large")),
        second.send(get("/large")),
        answered
    );
    for response in [first, second] {
        assert_eq!(response.status(), StatusCode::OK);
        assert!(client::body(response).await.unwrap() == LARGE[..]);
    }
    forebay.no_fetch_runs().await;
    let forebay = restart(forebay, "1MB", &origin).await;
    let dir = forebay.dir.path();
    assert!(object_files(dir).is_empty());
    assert!(files(&dir.join("tmp")).is_empty());
    assert!(!is_hit(&forebay, &mut origin, "/large").await);
    assert!(!is_hit(&forebay, &mut origin, "/small").await);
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
