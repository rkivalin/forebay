//! What each address of an upstream gets as `Host`.

use hyper::{
    Method, Request, Response, StatusCode,
    body::Incoming,
    header::{CONTENT_LENGTH, ETAG, HOST, IF_NONE_MATCH},
};

use crate::{
    Body, Forebay,
    addresses::{failure, send},
    cache_status,
    client::status_and_text,
    fresh, get, no_upstream,
    origin::{Exchange, Origin},
    passed, start, whole,
};

/// Two origins, and forebay with one route to an upstream of both of them, which has
/// `keys` after its addresses. It writes the first as `localhost` and the second
/// as `127.0.0.1`.
async fn start_two(keys: &str) -> (Origin, Origin, Forebay) {
    let first = Origin::start().await;
    let second = Origin::start().await;
    let upstream = [
        own_host(&first, "localhost"),
        own_host(&second, "127.0.0.1"),
    ];
    let forebay = start(&format!(
        "upstream.all = {{ address = {upstream:?}{keys} }}\n{ROUTE}"
    ))
    .await;
    (first, second, forebay)
}

const ROUTE: &str = r#"route = [{ upstream = "all" }]"#;

const OWN: &str = r#", host = "address""#;

fn own_host(origin: &Origin, name: &str) -> String {
    format!("{name}:{}", origin.address().port())
}

/// The next request that `origin` gets, once it is checked to have `host`.
async fn request_with(origin: &mut Origin, host: &str) -> Exchange {
    let exchange = origin.request().await;
    let hosts: Vec<_> = exchange.request.headers.get_all(HOST).iter().collect();
    assert_eq!(hosts, [host]);
    exchange
}

async fn check_text(response: Response<Incoming>, text: &str) {
    let expected = (StatusCode::OK, text.to_owned());
    assert_eq!(status_and_text(response).await, expected);
}

fn with_etag(mut response: Response<Body>) -> Response<Body> {
    let etag = "\"a\"".parse().unwrap();
    response.headers_mut().insert(ETAG, etag);
    response
}

#[tokio::test]
async fn each_address_that_a_fetch_asks_gets_its_own_host() {
    let (mut first, mut second, forebay) = start_two(OWN).await;
    let first_host = own_host(&first, "localhost");
    let second_host = own_host(&second, "127.0.0.1");

    let response = send(&forebay, get("/"));
    let exchange = request_with(&mut first, &first_host).await;
    exchange.answer(failure(503, "first"));
    let exchange = request_with(&mut second, &second_host).await;
    exchange.answer(with_etag(fresh("second")));
    check_text(response.await.unwrap(), "second").await;

    // The key has the host of the request.
    let response = forebay.get_after_fetch("/").await;
    assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
    check_text(response, "second").await;
    let mut other = get("/");
    other
        .headers_mut()
        .insert(HOST, second_host.parse().unwrap());
    let response = send(&forebay, other);
    let exchange = request_with(&mut first, &first_host).await;
    exchange.answer(fresh("other"));
    check_text(response.await.unwrap(), "other").await;

    forebay.no_fetch_runs().await;
    forebay.clock.advance(60);
    let response = send(&forebay, get("/"));
    let exchange = request_with(&mut first, &first_host).await;
    assert_eq!(exchange.request.headers[IF_NONE_MATCH], "\"a\"");
    exchange.answer(failure(503, "first"));
    let exchange = request_with(&mut second, &second_host).await;
    assert_eq!(exchange.request.headers[IF_NONE_MATCH], "\"a\"");
    let mut not_modified = fresh("");
    *not_modified.status_mut() = StatusCode::NOT_MODIFIED;
    exchange.answer(not_modified);
    check_text(response.await.unwrap(), "second").await;
}

/// A POST with a body.
fn post(text: &'static str) -> Request<Body> {
    let mut request = get("/");
    *request.method_mut() = Method::POST;
    *request.body_mut() = whole(text);
    let length = text.len().into();
    request.headers_mut().insert(CONTENT_LENGTH, length);
    request
}

#[tokio::test]
async fn an_address_that_a_pass_asks_gets_its_own_host() {
    let (mut first, mut second, forebay) = start_two(OWN).await;
    let first_host = own_host(&first, "localhost");
    let second_host = own_host(&second, "127.0.0.1");

    let response = send(&forebay, post("some text"));
    let mut exchange = request_with(&mut first, &first_host).await;
    assert_eq!(exchange.rest().await, "some text");
    exchange.answer(fresh("first"));
    check_text(response.await.unwrap(), "first").await;

    let response = send(&forebay, passed("/"));
    let exchange = request_with(&mut first, &first_host).await;
    exchange.answer(failure(503, "first"));
    let exchange = request_with(&mut second, &second_host).await;
    exchange.answer(fresh("second"));
    check_text(response.await.unwrap(), "second").await;

    let (_socket, refused) = no_upstream();
    let upstream = [refused.to_string(), second_host.clone()];
    forebay.reload(&format!(
        "upstream.all = {{ address = {upstream:?}{OWN} }}\n{ROUTE}"
    ));
    let response = send(&forebay, post("some text"));
    let mut exchange = request_with(&mut second, &second_host).await;
    assert_eq!(exchange.rest().await, "some text");
    exchange.answer(fresh("second"));
    check_text(response.await.unwrap(), "second").await;
}

#[tokio::test]
async fn a_backup_gets_its_own_host() {
    let (_socket, refused) = no_upstream();
    let mut backup = Origin::start().await;
    let backup_host = own_host(&backup, "localhost");
    let route = |keys| {
        format!(
            "upstream.all = {{ address = \"{refused}\", backup = \"{backup_host}\"{keys} }}\n{ROUTE}"
        )
    };
    let forebay = start(&route(OWN)).await;
    for host in [&backup_host, "www.example.com"] {
        for request in [post("some text"), passed("/")] {
            let response = send(&forebay, request);
            let exchange = request_with(&mut backup, host).await;
            exchange.answer(fresh("backup"));
            check_text(response.await.unwrap(), "backup").await;
        }
        forebay.reload(&route(""));
    }
}

#[tokio::test]
async fn otherwise_every_address_gets_the_host_of_the_request() {
    for keys in ["", r#", host = "request""#] {
        let (mut first, mut second, forebay) = start_two(keys).await;
        for request in [get("/"), passed("/")] {
            let response = send(&forebay, request);
            let exchange = request_with(&mut first, "www.example.com").await;
            exchange.answer(failure(503, "first"));
            let exchange = request_with(&mut second, "www.example.com").await;
            exchange.answer(fresh("second"));
            check_text(response.await.unwrap(), "second").await;
        }
        let response = send(&forebay, post("some text"));
        let exchange = request_with(&mut first, "www.example.com").await;
        exchange.answer(fresh("first"));
        check_text(response.await.unwrap(), "first").await;
    }
}
