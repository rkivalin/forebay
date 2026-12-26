use hyper::Response;
use tokio::{net::TcpStream, task::yield_now};

use crate::{
    client::{Client, part, status_and_text},
    origin::Origin,
    passed, start_for, whole,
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
