use std::{ops::Range, time::Duration};

use http_body_util::BodyExt;
use hyper::{Request, Response, StatusCode, body::Incoming, header};
use tokio::time::{Instant, advance, pause, resume, sleep, timeout};

use crate::{
    BodySender,
    client::{Client, part, status_and_text},
    get, in_parts,
    origin::Origin,
    passed, silent_upstream, start_for, whole,
};

/// Checks that `seconds` have passed since `from`, give or take what the
/// test itself takes.
#[track_caller]
pub fn assert_elapsed(from: Instant, seconds: u64) {
    let expected: Range<Duration> =
        Duration::from_secs(seconds - 1)..Duration::from_secs(seconds + 2);
    let elapsed = from.elapsed();
    assert!(
        expected.contains(&elapsed),
        "it took {elapsed:?} and not {seconds} s"
    );
}

/// What `future` gives. The test fails when that takes longer than any
/// timeout of forebay, which paused time makes no wait at all.
pub async fn bounded<F: IntoFuture>(future: F) -> F::Output {
    timeout(Duration::from_secs(600), future)
        .await
        .expect("forebay gives up in time")
}

/// Moves tokio's time on, which goes on by itself then.
pub async fn move_time(seconds: u64) {
    pause();
    advance(Duration::from_secs(seconds)).await;
    resume();
}

#[tokio::test]
async fn a_connection_that_does_not_open_is_a_504_after_5_seconds() {
    let (_silent, address) = silent_upstream().await;
    pause();
    for request in [passed("/"), get("/")] {
        let forebay = start_for(address).await;
        let mut client = Client::connect(forebay.address()).await;
        let start = Instant::now();
        let response = bounded(client.send(request)).await;
        assert_eq!(
            status_and_text(response).await.0,
            StatusCode::GATEWAY_TIMEOUT
        );
        assert_elapsed(start, 5);
    }
}

#[tokio::test]
async fn a_head_that_does_not_arrive_is_a_504_after_60_seconds() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let response = tokio::spawn(async move { client.send(passed("/")).await });
    let exchange = origin.request().await;
    pause();
    let start = Instant::now();
    let response = bounded(response).await.unwrap();
    assert_elapsed(start, 60);
    assert_eq!(
        status_and_text(response).await,
        (
            StatusCode::GATEWAY_TIMEOUT,
            "the upstream did not respond in time\n".to_owned()
        )
    );
    drop(exchange);
    origin.got_nothing();
}

#[tokio::test]
async fn the_head_does_not_time_out_while_the_body_of_the_request_moves() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let (mut body, request_body) = in_parts();
    let request = Request::post("/")
        .header(header::HOST, "www.example.com")
        .body(request_body)
        .unwrap();
    let response = tokio::spawn(async move { client.send(request).await });
    let mut exchange = origin.request().await;
    pause();
    for _ in 0..3 {
        advance(Duration::from_secs(40)).await;
        body.send_data("part".into()).await.unwrap();
        assert_eq!(bounded(exchange.part()).await.unwrap(), "part");
    }
    drop(body);
    assert_eq!(bounded(exchange.part()).await, None);
    advance(Duration::from_secs(40)).await;
    exchange.answer(Response::new(whole("")));
    let response = bounded(response).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn a_body_that_stands_still_is_cut_after_60_seconds() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let (mut response, mut body) = tokio::join!(client.send(passed("/")), async {
        let exchange = origin.request().await;
        exchange.answer_in_parts(Response::new(()))
    });
    body.send_data("first".into()).await.unwrap();
    assert_eq!(part(&mut response).await, "first");
    pause();
    let start = Instant::now();
    let error = bounded(response.frame())
        .await
        .expect("the body does not end");
    assert!(error.is_err(), "the client can tell that the body is cut");
    assert_elapsed(start, 60);
    bounded(client.closed()).await;
}

#[tokio::test]
async fn a_body_that_moves_is_not_cut() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let (mut response, mut body) = tokio::join!(client.send(passed("/")), async {
        let exchange = origin.request().await;
        exchange.answer_in_parts(Response::new(()))
    });
    pause();
    for _ in 0..3 {
        advance(Duration::from_secs(40)).await;
        body.send_data("part".into()).await.unwrap();
        assert_eq!(bounded(part(&mut response)).await, "part");
    }
    drop(body);
    assert_eq!(bounded(status_and_text(response)).await.1, "");
}

/// Has a GET for the last 4 of 9 bytes start a fetch whose response is not
/// stored, and gives the head of the 206 and what sends the 9 bytes.
async fn start_part(client: &mut Client, origin: &mut Origin) -> (Response<Incoming>, BodySender) {
    let mut request = get("/");
    let range = "bytes=5-8".parse().unwrap();
    request.headers_mut().insert(header::RANGE, range);
    let (response, body) = tokio::join!(client.send(request), async {
        let head = Response::builder().header(header::CONTENT_LENGTH, "9");
        let exchange = origin.request().await;
        exchange.answer_in_parts(head.body(()).unwrap())
    });
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    (response, body)
}

#[tokio::test]
async fn a_part_whose_body_moves_before_it_is_not_cut() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let (response, mut body) = start_part(&mut client, &mut origin).await;
    pause();
    let start = Instant::now();
    for text in ["so", "me", " te", "xt"] {
        // The time moves once forebay has dropped what came before.
        sleep(Duration::from_secs(40)).await;
        body.send_data(text.into()).await.unwrap();
    }
    assert_eq!(bounded(status_and_text(response)).await.1, "text");
    assert_elapsed(start, 160);
}

#[tokio::test]
async fn a_part_whose_body_stands_still_before_it_is_cut_after_60_seconds() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let (mut response, mut body) = start_part(&mut client, &mut origin).await;
    pause();
    sleep(Duration::from_secs(40)).await;
    body.send_data("some".into()).await.unwrap();
    let start = Instant::now();
    let error = bounded(response.frame())
        .await
        .expect("the body does not end");
    assert!(error.is_err(), "the client can tell that the body is cut");
    assert_elapsed(start, 60);
    bounded(client.closed()).await;
}
