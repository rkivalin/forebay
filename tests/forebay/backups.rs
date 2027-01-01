//! The addresses that are asked after those of the upstream.

use std::net::SocketAddr;

use hyper::{Response, StatusCode};

use crate::{
    Forebay,
    addresses::{
        check, check_goes_to, check_is_answered_at_once, every_kind, failure, is_back, open,
        repeatable, send, single,
    },
    fresh, no_upstream,
    origin::Origin,
    passed, start, whole,
};

/// An upstream with this name, these addresses and these backups, and a route for
/// every request below `path` that names it. The upstream has `keys` after them.
fn named(
    name: &str,
    addresses: &[SocketAddr],
    backup: &[SocketAddr],
    keys: &str,
    path: &str,
) -> String {
    let [addresses, backup] = [addresses, backup]
        .map(|list| -> Vec<_> { list.iter().map(SocketAddr::to_string).collect() });
    format!(
        "[upstream.{name}]\naddress = {addresses:?}\nbackup = {backup:?}\n{keys}\n\
         [[route]]\npath = \"{path}\"\nupstream = \"{name}\"\n"
    )
}

/// The same with a route for every request.
fn route(addresses: &[SocketAddr], backup: &[SocketAddr], keys: &str) -> String {
    named("all", addresses, backup, keys, "/")
}

async fn start_with(upstream: &[SocketAddr], backup: &[SocketAddr]) -> Forebay {
    start(&route(upstream, backup, "")).await
}

#[tokio::test]
async fn a_backup_answers_while_no_address_is_up() {
    for request in every_kind() {
        let (socket, refused) = no_upstream();
        let mut backup = Origin::start().await;
        let forebay = start_with(&[refused], &[backup.address()]).await;
        let method = request.method().clone();
        let response = send(&forebay, request);
        let exchange = backup.request().await;
        assert_eq!(exchange.request.method, method);
        exchange.answer(Response::new(whole("backup")));
        check(response.await.unwrap(), &method, 200, "backup").await;

        let mut first = open(socket);
        check_goes_to(&forebay, &mut backup, &mut [&mut first]).await;
        is_back(refused).await;
        check_goes_to(&forebay, &mut first, &mut [&mut backup]).await;
    }
}

#[tokio::test]
async fn backups_are_asked_in_their_order_after_every_address() {
    for order in ["list", "turns"] {
        for request in repeatable() {
            let mut origins = [
                Origin::start().await,
                Origin::start().await,
                Origin::start().await,
                Origin::start().await,
            ];
            let [first, second, third, fourth] = origins.each_ref().map(Origin::address);
            let keys = format!("order = \"{order}\"");
            let routes = route(&[first, second], &[third, fourth], &keys);
            let forebay = start(&routes).await;
            let method = request.method().clone();
            let response = send(&forebay, request);
            for (at, (status, text)) in [
                (503, "first"),
                (502, "second"),
                (504, "third"),
                (503, "fourth"),
            ]
            .into_iter()
            .enumerate()
            {
                let exchange = origins[at].request().await;
                for origin in &mut origins {
                    origin.got_nothing();
                }
                exchange.answer(failure(status, text));
            }
            check(response.await.unwrap(), &method, 503, "fourth").await;
        }
    }
}

#[tokio::test]
async fn a_response_of_an_address_or_of_a_backup_goes_to_the_client() {
    let mut first = Origin::start().await;
    let mut second = Origin::start().await;
    let mut third = Origin::start().await;
    let forebay = start_with(&[first.address()], &[second.address(), third.address()]).await;
    for request in repeatable() {
        let method = request.method().clone();
        let response = send(&forebay, request);
        first.request().await.answer(failure(500, "first"));
        check(response.await.unwrap(), &method, 500, "first").await;
        second.got_nothing();
    }
    for request in repeatable() {
        let method = request.method().clone();
        let response = send(&forebay, request);
        first.request().await.answer(failure(503, "first"));
        second.request().await.answer(failure(500, "second"));
        check(response.await.unwrap(), &method, 500, "second").await;
    }
    for request in single() {
        let method = request.method().clone();
        let response = send(&forebay, request);
        first.request().await.answer(failure(503, "first"));
        check(response.await.unwrap(), &method, 503, "first").await;
        second.got_nothing();
    }
    third.got_nothing();
}

#[tokio::test]
async fn a_backup_is_down_as_any_address_is() {
    let (socket, refused) = no_upstream();
    let mut first = Origin::start().await;
    let mut third = Origin::start().await;
    let of_backup = named("pub", &[refused], &[third.address()], "", "/pub/");
    let routes = route(&[first.address()], &[refused, third.address()], "");
    let forebay = start(&(of_backup + &routes)).await;
    let response = send(&forebay, passed("/pub/"));
    third.request().await.answer(fresh("third"));
    response.await.unwrap();

    let mut second = open(socket);
    let response = send(&forebay, passed("/"));
    first.request().await.answer(failure(503, "first"));
    third.request().await.answer(fresh("third"));
    response.await.unwrap();
    second.got_nothing();
    is_back(refused).await;
    let response = send(&forebay, passed("/"));
    first.request().await.answer(failure(503, "first"));
    second.request().await.answer(fresh("second"));
    response.await.unwrap();
    third.got_nothing();
}

#[tokio::test]
async fn a_request_is_answered_at_once_when_every_backup_is_down_too() {
    let (first_socket, first) = no_upstream();
    let (second_socket, second) = no_upstream();
    let forebay = start_with(&[first], &[second]).await;
    let response = send(&forebay, passed("/")).await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let mut origins = [open(first_socket), open(second_socket)];
    check_is_answered_at_once(&forebay).await;
    for origin in &mut origins {
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_reload_keeps_an_address_down_that_becomes_a_backup() {
    let (socket, refused) = no_upstream();
    let mut first = Origin::start().await;
    let mut third = Origin::start().await;
    let (at_first, at_third) = (first.address(), third.address());
    let forebay = start_with(&[refused, at_first], &[at_third]).await;
    let response = send(&forebay, passed("/"));
    first.request().await.answer(fresh("first"));
    response.await.unwrap();

    let mut second = open(socket);
    for _ in 0..2 {
        forebay.reload(&route(&[at_first], &[refused, at_third], ""));
        let response = send(&forebay, passed("/"));
        first.request().await.answer(failure(503, "first"));
        third.request().await.answer(fresh("third"));
        response.await.unwrap();
    }
    forebay.reload(&route(&[refused], &[at_third], ""));
    let response = send(&forebay, passed("/"));
    third.request().await.answer(fresh("third"));
    response.await.unwrap();
    second.got_nothing();
}
