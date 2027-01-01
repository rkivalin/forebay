//! The addresses of an upstream in turn.

use std::net::SocketAddr;

use hyper::{Method, Response, StatusCode};

use crate::{
    Forebay,
    addresses::{every_kind, failure, is_back, open, send},
    cache_status,
    client::status_and_text,
    fresh, get, no_upstream,
    origin::Origin,
    passed, send_all, start, whole,
};

/// An upstream with this name, which takes requests to these addresses in turn.
fn in_turn(name: &str, addresses: &[SocketAddr]) -> String {
    let addresses: Vec<_> = addresses.iter().map(SocketAddr::to_string).collect();
    format!("[upstream.{name}]\naddress = {addresses:?}\norder = \"turns\"\n")
}

/// One route, which takes every request to these addresses in turn.
fn route_in_turn(addresses: &[SocketAddr]) -> String {
    in_turn("all", addresses) + "[[route]]\nupstream = \"all\"\n"
}

async fn start_in_turn<const N: usize>() -> ([Origin; N], Forebay) {
    let mut origins = Vec::new();
    for _ in 0..N {
        origins.push(Origin::start().await);
    }
    let addresses: Vec<_> = origins.iter().map(Origin::address).collect();
    let forebay = start(&route_in_turn(&addresses)).await;
    (origins.try_into().ok().unwrap(), forebay)
}

/// Checks that a pass goes to the origin at `at` and to no other.
async fn check_goes_to(forebay: &Forebay, origins: &mut [Origin], at: usize) {
    let mut response = send(forebay, passed("/passed"));
    let exchange = tokio::select! {
        exchange = origins[at].request() => exchange,
        response = &mut response => panic!("the origin at {at} got nothing: {response:?}"),
    };
    exchange.answer(Response::new(whole("here")));
    let expected = (StatusCode::OK, "here".to_owned());
    assert_eq!(status_and_text(response.await.unwrap()).await, expected);
    for origin in origins {
        origin.got_nothing();
    }
}

async fn check_origins_take_turns<const N: usize>() {
    let (mut origins, forebay) = start_in_turn::<N>().await;
    let mut turns = (0..N).cycle();
    for _ in 0..N {
        for request in every_kind() {
            let method = request.method().clone();
            let response = send(&forebay, request);
            let exchange = origins[turns.next().unwrap()].request().await;
            assert_eq!(exchange.request.method, method);
            exchange.answer(Response::new(whole("")));
            assert_eq!(response.await.unwrap().status(), StatusCode::OK);
            forebay.no_fetch_runs().await;
        }
    }
    for origin in &mut origins {
        origin.got_nothing();
    }
}

#[tokio::test]
async fn requests_of_every_kind_go_to_each_address_in_turn() {
    check_origins_take_turns::<2>().await;
    check_origins_take_turns::<3>().await;
}

#[tokio::test]
async fn an_address_that_is_down_is_passed_over() {
    for other_origins in [1, 2] {
        let (socket, refused) = no_upstream();
        let mut origins = Vec::new();
        for _ in 0..other_origins {
            origins.push(Origin::start().await);
        }
        let mut addresses = vec![refused];
        addresses.extend(origins.iter().map(Origin::address));
        let forebay = start(&route_in_turn(&addresses)).await;
        // It begins at the address that is found down, and so the next one begins
        // where this one ends.
        check_goes_to(&forebay, &mut origins, 0).await;
        for _ in 0..2 {
            for at in 0..other_origins {
                check_goes_to(&forebay, &mut origins, at).await;
            }
        }

        origins.insert(0, open(socket));
        is_back(refused).await;
        for at in 0..=other_origins {
            check_goes_to(&forebay, &mut origins, at).await;
        }
    }
}

#[tokio::test]
async fn a_request_goes_on_around_the_list() {
    let (mut origins, forebay) = start_in_turn::<3>().await;
    check_goes_to(&forebay, &mut origins, 0).await;
    let response = send(&forebay, get("/"));
    for (at, status) in [(1, 502), (2, 503), (0, 504)] {
        let exchange = origins[at].request().await;
        for origin in &mut origins {
            origin.got_nothing();
        }
        exchange.answer(failure(status, "failed"));
    }
    let status = response.await.unwrap().status();
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
    forebay.no_fetch_runs().await;
    // The turns go by where a request began.
    check_goes_to(&forebay, &mut origins, 2).await;

    let mut post = get("/");
    *post.method_mut() = Method::POST;
    let response = send(&forebay, post);
    origins[0].request().await.answer(failure(503, "failed"));
    let status = response.await.unwrap().status();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    check_goes_to(&forebay, &mut origins, 1).await;
}

#[tokio::test]
async fn a_fetch_takes_one_turn_and_a_hit_none() {
    let (mut origins, forebay) = start_in_turn::<3>().await;
    let waiting = send_all(&forebay, (0..4).map(|_| get("/"))).await;
    origins[0].request().await.answer(fresh("some text"));
    for response in waiting {
        status_and_text(response.await.unwrap()).await;
    }
    let response = forebay.get_after_fetch("/").await;
    assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
    check_goes_to(&forebay, &mut origins, 1).await;
}

#[tokio::test]
async fn a_request_that_is_sent_once_more_takes_one_turn() {
    let (mut origins, forebay) = start_in_turn::<3>().await;
    for (at, request) in [get("/"), passed("/")].into_iter().enumerate() {
        let response = send(&forebay, request);
        drop(origins[at].request().await);
        let exchange = origins[at].request().await;
        exchange.answer(Response::new(whole("")));
        assert_eq!(response.await.unwrap().status(), StatusCode::OK);
        forebay.no_fetch_runs().await;
    }
    check_goes_to(&forebay, &mut origins, 2).await;
}

#[tokio::test]
async fn the_turns_are_of_an_upstream_and_shared_by_the_routes_that_name_it() {
    let mut origins = [Origin::start().await, Origin::start().await];
    let addresses = origins.each_ref().map(Origin::address);
    let route = |path: &str, upstream: &str| {
        format!("[[route]]\npath = \"{path}\"\nupstream = {upstream}\n")
    };
    let written_out = format!("{:?}", addresses.map(|address| address.to_string()));
    let forebay = start(
        &[
            in_turn("shared", &addresses),
            in_turn("other", &addresses),
            route("/first", "\"shared\""),
            route("/second", "\"shared\""),
            route("/other", "\"other\""),
            route("/written", &written_out),
            route("/out", &written_out),
        ]
        .concat(),
    )
    .await;
    for (path, at) in [
        ("/first", 0),
        ("/second", 1),
        ("/second", 0),
        ("/other", 0),
        ("/written", 0),
        ("/out", 0),
        ("/first", 1),
        ("/other", 1),
        ("/written", 0),
    ] {
        let response = send(&forebay, passed(path));
        let exchange = tokio::select! {
            exchange = origins[at].request() => exchange,
            _ = response => panic!("{path} does not go to the origin at {at}"),
        };
        exchange.answer(fresh(""));
        for origin in &mut origins {
            origin.got_nothing();
        }
    }
}

#[tokio::test]
async fn a_reload_begins_the_turns_anew_and_keeps_an_address_down() {
    let (mut origins, forebay) = start_in_turn::<2>().await;
    let addresses = origins.each_ref().map(Origin::address);
    check_goes_to(&forebay, &mut origins, 0).await;
    forebay.reload(&route_in_turn(&addresses));
    check_goes_to(&forebay, &mut origins, 0).await;

    let (socket, refused) = no_upstream();
    let route = route_in_turn(&[refused, addresses[0], addresses[1]]);
    forebay.reload(&route);
    check_goes_to(&forebay, &mut origins, 0).await;
    let mut first = open(socket);
    forebay.reload(&route);
    for at in [0, 1, 0] {
        check_goes_to(&forebay, &mut origins, at).await;
    }
    first.got_nothing();
    is_back(refused).await;
    check_goes_to(&forebay, &mut origins, 1).await;
    let response = send(&forebay, passed("/"));
    first.request().await.answer(fresh("first"));
    let expected = (StatusCode::OK, "first".to_owned());
    assert_eq!(status_and_text(response.await.unwrap()).await, expected);
}
