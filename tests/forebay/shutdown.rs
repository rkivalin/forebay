use hyper::Response;
use tempfile::TempDir;
use tokio::{net::TcpStream, task::yield_now};

use crate::{
    TestClock, cache_status,
    client::{Client, part, status_and_text},
    exchange, fresh, get, in_time, log,
    origin::Origin,
    passed, route_to, start_for, start_in, whole,
};

#[tokio::test]
async fn a_request_in_progress_finishes_and_no_other_starts() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let address = forebay.address();

    let mut idle = Client::connect(address).await;
    tokio::join!(idle.send(passed("/")), async {
        origin.request().await.answer(Response::new(whole("")));
    });
    let mut client = Client::connect(address).await;
    let (mut response, mut body) = tokio::join!(client.send(passed("/")), async {
        origin.request().await.answer_in_parts(Response::new(()))
    });
    body.send_data("first".into()).await.unwrap();
    assert_eq!(part(&mut response).await, "first");

    let stopping = tokio::spawn(forebay.shutdown());
    idle.closed().await;
    let mut tries = 0;
    while TcpStream::connect(address).await.is_ok() {
        tries += 1;
        assert!(tries < 100, "forebay still listens");
        yield_now().await;
    }
    assert!(!stopping.is_finished());

    body.send_data("second".into()).await.unwrap();
    drop(body);
    assert_eq!(status_and_text(response).await.1, "second");
    client.closed().await;
    stopping.await.unwrap();
}

#[tokio::test]
async fn a_start_succeeds_while_a_fetch_of_the_last_forebay_runs_and_is_not_changed_by_it() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let head = Response::builder().header("cache-control", "max-age=60");
    let (mut response, mut body) = tokio::join!(client.send(get("/")), async {
        let head = head.body(()).unwrap();
        origin.request().await.answer_in_parts(head)
    });
    body.send_data("late".into()).await.unwrap();
    assert_eq!(part(&mut response).await, "late");
    client.leave().await;

    let forebay = in_time(forebay.restart(&route_to(origin.address()))).await;
    let mut client = Client::connect(forebay.address()).await;
    let response = exchange(&mut client, &mut origin, get("/"), fresh("new")).await;
    assert_eq!(status_and_text(response).await.1, "new");
    forebay.no_fetch_runs().await;

    drop(body);
    let expected = "cannot store the object of www.example.com/: the store is closed";
    in_time(async {
        while !log::lines().iter().any(|line| line.ends_with(expected)) {
            yield_now().await;
        }
    })
    .await;
    let response = client.send(get("/")).await;
    assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
    assert_eq!(status_and_text(response).await.1, "new");
}

#[tokio::test]
async fn a_shutdown_stores_the_object_whose_body_has_just_ended() {
    let mut origin = Origin::start().await;
    let route = route_to(origin.address());
    // On a disk, where the object takes a while to get its name.
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let mut forebay = start_in(dir, TestClock::new(), &route).await;
    for uri in ["/a", "/b", "/c", "/d", "/e"] {
        let mut client = Client::connect(forebay.address()).await;
        let head = Response::builder().header("cache-control", "max-age=60");
        let (response, mut body) = tokio::join!(client.send(get(uri)), async {
            let head = head.body(()).unwrap();
            origin.request().await.answer_in_parts(head)
        });
        body.send_data("some text".into()).await.unwrap();
        drop(body);
        assert_eq!(status_and_text(response).await.1, "some text");

        forebay = in_time(forebay.restart(&route)).await;
        let mut client = Client::connect(forebay.address()).await;
        let sent = in_time(async {
            tokio::select! {
                response = client.send(get(uri)) => response,
                _ = origin.request() => panic!("the object of {uri} is not stored"),
            }
        });
        let response = sent.await;
        assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
        assert_eq!(status_and_text(response).await.1, "some text");
    }
}
