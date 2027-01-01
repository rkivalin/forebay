//! A configuration that is read again.

use std::{fs, net::SocketAddr, path::Path, time::Duration};

use hyper::{Response, StatusCode};
use tokio::time::{pause, resume, sleep};

use crate::{
    Forebay,
    addresses::{failure, is_back, open, route_to_all, send},
    cache_status,
    client::{part, status_and_text},
    config,
    fetch::keep_connections,
    fresh, get, no_upstream,
    origin::Origin,
    passed,
    purge::{purge_with, with_token},
    route_to, start, start_for, store, whole,
};

/// Routes, each with the path that it takes, its upstream and what else it
/// says.
fn routes(routes: &[(&str, SocketAddr, &str)]) -> String {
    let route = |(path, upstream, rest): &(&str, SocketAddr, &str)| {
        format!("[[route]]\npath = \"{path}\"\nupstream = \"{upstream}\"\n{rest}\n")
    };
    routes.iter().map(route).collect()
}

/// Checks that `origin` gets a request for `uri`.
async fn check_goes_to(forebay: &Forebay, uri: &str, origin: &mut Origin) {
    let response = send(forebay, passed(uri));
    origin.request().await.answer(Response::new(whole("here")));
    let expected = (StatusCode::OK, "here".to_owned());
    assert_eq!(status_and_text(response.await.unwrap()).await, expected);
}

/// The status of a PURGE with this token.
async fn purge_status(forebay: &Forebay, token: &'static str) -> u16 {
    let response = send(forebay, purge_with("/", &[token])).await.unwrap();
    response.status().as_u16()
}

#[tokio::test]
async fn a_reload_adds_changes_and_removes_routes() {
    let mut first = Origin::start().await;
    let mut second = Origin::start().await;
    let forebay = start(&routes(&[
        ("/changed", first.address(), ""),
        ("/removed", first.address(), ""),
        ("/same", first.address(), ""),
    ]))
    .await;
    check_goes_to(&forebay, "/changed", &mut first).await;
    check_goes_to(&forebay, "/removed", &mut first).await;
    let response = send(&forebay, passed("/added")).await.unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    forebay.reload(&routes(&[
        ("/added", first.address(), ""),
        ("/changed", second.address(), "lifetime = \"1h\""),
        ("/same", first.address(), ""),
    ]));
    check_goes_to(&forebay, "/added", &mut first).await;
    check_goes_to(&forebay, "/same", &mut first).await;
    let response = send(&forebay, passed("/removed")).await.unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = send(&forebay, get("/changed"));
    second.request().await.answer(Response::new(whole("new")));
    status_and_text(response.await.unwrap()).await;
    let response = forebay.get_after_fetch("/changed").await;
    assert_eq!(cache_status(&response), "forebay; hit; ttl=3600");
    first.got_nothing();
}

#[tokio::test]
async fn a_reload_changes_an_upstream_for_every_route_that_names_it() {
    let mut first = Origin::start().await;
    let mut second = Origin::start().await;
    let (socket, refused) = no_upstream();
    let with_block = |addresses: &[SocketAddr], keys: &str| {
        let addresses: Vec<_> = addresses.iter().map(SocketAddr::to_string).collect();
        format!(
            r#"
            [upstream.shared]
            address = {addresses:?}
            {keys}
            [[route]]
            path = "/a"
            upstream = "shared"
            [[route]]
            path = "/b"
            upstream = "shared"
            "#
        )
    };
    let forebay = start(&with_block(&[refused, first.address()], "")).await;
    for uri in ["/a", "/b"] {
        check_goes_to(&forebay, uri, &mut first).await;
    }

    // The address that is down stays so.
    let mut opened = open(socket);
    let both = [second.address(), refused, first.address()];
    forebay.reload(&with_block(&both, "order = \"turns\""));
    check_goes_to(&forebay, "/a", &mut second).await;
    check_goes_to(&forebay, "/b", &mut first).await;
    check_goes_to(&forebay, "/a", &mut second).await;
    opened.got_nothing();
    first.got_nothing();

    forebay.reload(&with_block(&[first.address()], ""));
    for uri in ["/a", "/b"] {
        check_goes_to(&forebay, uri, &mut first).await;
    }
    second.got_nothing();
}

#[tokio::test]
async fn an_object_stays_as_it_was_stored_when_its_route_changes() {
    let mut first = Origin::start().await;
    let mut second = Origin::start().await;
    let forebay = start_for(first.address()).await;
    store(&forebay, &mut first, fresh("old")).await;
    let other = routes(&[("/", second.address(), "lifetime = \"1h\"")]);
    forebay.reload(&other);
    let response = forebay.get_after_fetch("/").await;
    assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
    assert_eq!(status_and_text(response).await.1, "old");
    second.got_nothing();
}

#[tokio::test]
async fn a_reload_adds_changes_and_removes_the_token() {
    let route = route_to("192.0.2.10:8080".parse().unwrap());
    let forebay = start(&route).await;
    assert_eq!(purge_status(&forebay, "Bearer first").await, 405);

    let (file, config) = with_token("first", &route);
    forebay.reload(&config);
    assert_eq!(purge_status(&forebay, "Bearer first").await, 204);
    assert_eq!(purge_status(&forebay, "Bearer second").await, 403);

    fs::write(&file, "second").unwrap();
    assert_eq!(purge_status(&forebay, "Bearer first").await, 204);
    forebay.reload(&config);
    assert_eq!(purge_status(&forebay, "Bearer first").await, 403);
    assert_eq!(purge_status(&forebay, "Bearer second").await, 204);

    forebay.reload(&route);
    assert_eq!(purge_status(&forebay, "Bearer second").await, 405);
}

#[tokio::test]
async fn a_file_that_forebay_refuses_changes_nothing() {
    let mut origin = Origin::start().await;
    let mut other = Origin::start().await;
    let (_file, first) = with_token("first", &route_to(origin.address()));
    let (_other_file, second) = with_token("second", &route_to(other.address()));
    let (empty, without_token) = with_token("", &route_to(other.address()));
    let forebay = start(&first).await;
    let (dir, listen) = (forebay.dir.path(), "127.0.0.1:0".parse().unwrap());
    let good = config(listen, dir, "20MB", &second);
    let not_of_start = |key| format!("`{key}` is not that of the start, and only a restart");
    for (text, expected) in [
        (format!("{good}\nroute"), "TOML parse error".to_owned()),
        (
            good.replace("upstream", "upstreams"),
            "unknown field".into(),
        ),
        (
            config(listen, dir, "20MB", &without_token),
            format!("cannot use the token file {}: ", empty.path().display()),
        ),
        (
            config("127.0.0.1:1".parse().unwrap(), dir, "20MB", &second),
            not_of_start("listen"),
        ),
        (
            good.replace("listen = \"127.0.0.1:0\"", ""),
            not_of_start("listen"),
        ),
        (
            config(listen, dir, "21MB", &second),
            not_of_start("[cache]"),
        ),
        (
            config(listen, &dir.join("other"), "20MB", &second),
            not_of_start("[cache]"),
        ),
    ] {
        let Err(error) = forebay.reload_file(&text) else {
            panic!("forebay takes {text}");
        };
        let error = error.to_string();
        assert!(error.contains(&expected), "{expected} is not in {error}");
        check_goes_to(&forebay, "/", &mut origin).await;
        assert_eq!(purge_status(&forebay, "Bearer first").await, 204);
        assert_eq!(purge_status(&forebay, "Bearer second").await, 403);
    }
    let missing = forebay
        .server
        .reload(Path::new("/nonexistent/forebay.toml"));
    let error = missing.expect_err("there is no file").to_string();
    let expected = "/nonexistent/forebay.toml: No such file or directory (os error 2)";
    assert_eq!(error, expected);
    check_goes_to(&forebay, "/", &mut origin).await;
    other.got_nothing();

    // What was refused is nothing but what each case says.
    forebay.reload_file(&good).unwrap();
    check_goes_to(&forebay, "/", &mut other).await;
}

#[tokio::test]
async fn what_is_in_progress_ends_by_the_route_that_it_began_with() {
    let mut first = Origin::start().await;
    let mut second = Origin::start().await;
    let old = [("/", first.address(), "lifetime = \"1h\"")];
    let forebay = start(&routes(&old)).await;
    let waiting = send(&forebay, passed("/waits"));
    let waits = first.request().await;
    let body = send(&forebay, passed("/body"));
    let exchange = first.request().await;
    let mut parts = exchange.answer_in_parts(Response::new(()));
    let mut body = body.await.unwrap();
    parts.send_data("first ".into()).await.unwrap();
    assert_eq!(part(&mut body).await, "first ");
    let fetching = send(&forebay, get("/fetched"));
    let fetch = first.request().await;

    forebay.reload(&routes(&[("/other", second.address(), "")]));
    let response = send(&forebay, passed("/waits")).await.unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    waits.answer(Response::new(whole("waited")));
    let response = waiting.await.unwrap();
    assert_eq!(status_and_text(response).await.1, "waited");
    parts.send_data("second".into()).await.unwrap();
    drop(parts);
    assert_eq!(status_and_text(body).await.1, "second");
    fetch.answer(Response::new(whole("fetched")));
    let response = fetching.await.unwrap();
    assert_eq!(
        cache_status(&response),
        "forebay; fwd=uri-miss; fwd-status=200; stored"
    );
    assert_eq!(status_and_text(response).await.1, "fetched");

    // A route for it finds the object, with the lifetime of the first one.
    forebay.no_fetch_runs().await;
    forebay.reload(&route_to(second.address()));
    let response = forebay.get_after_fetch("/fetched").await;
    assert_eq!(cache_status(&response), "forebay; hit; ttl=3600");
    second.got_nothing();
}

#[tokio::test]
async fn an_address_that_stays_is_down_until_it_opens_connections_again() {
    let (socket, refused) = no_upstream();
    let mut second = Origin::start().await;
    let both = route_to_all(&[refused, second.address()]);
    let forebay = start(&both).await;
    check_goes_to(&forebay, "/", &mut second).await;

    let mut first = open(socket);
    for _ in 0..2 {
        forebay.reload(&both);
        check_goes_to(&forebay, "/", &mut second).await;
    }
    first.got_nothing();
    is_back(refused).await;
    check_goes_to(&forebay, "/", &mut first).await;
}

#[tokio::test]
async fn an_address_stays_down_wherever_the_routes_name_it() {
    let (socket, refused) = no_upstream();
    let mut first = Origin::start().await;
    let config = format!(
        r#"
        [[route]]
        path = "/other"
        upstream = "192.0.2.10:8080"
        [[route]]
        upstream = ["{}", "{refused}"]
        "#,
        first.address()
    );
    let forebay = start(&config).await;
    let response = send(&forebay, passed("/"));
    first.request().await.answer(failure(503, "first"));
    let response = response.await.unwrap();
    assert_eq!(status_and_text(response).await.1, "first");

    let mut second = open(socket);
    forebay.reload(&config);
    let response = send(&forebay, passed("/"));
    first.request().await.answer(failure(503, "first"));
    let response = tokio::select! {
        response = response => response.unwrap(),
        _ = second.request() => panic!("forebay asks the address that is down"),
    };
    assert_eq!(status_and_text(response).await.1, "first");

    is_back(refused).await;
    let response = send(&forebay, passed("/"));
    first.request().await.answer(failure(503, "first"));
    second.request().await.answer(fresh("second"));
    let response = response.await.unwrap();
    assert_eq!(status_and_text(response).await.1, "second");
}

#[tokio::test]
async fn an_address_that_no_route_names_any_more_is_tried_no_more() {
    let (socket, refused) = no_upstream();
    let mut second = Origin::start().await;
    let slow = ("/slow", second.address(), "");
    let forebay = start(&routes(&[slow, ("/", refused, "")])).await;
    let response = send(&forebay, passed("/")).await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    // A request in progress holds on to the address of its own route only.
    let waiting = send(&forebay, passed("/slow"));
    let exchange = second.request().await;
    forebay.reload(&routes(&[slow]));

    let listener = socket.listen(16).unwrap();
    pause();
    tokio::select! {
        _ = listener.accept() => panic!("forebay tries it"),
        () = sleep(Duration::from_secs(30)) => {}
    }
    resume();
    exchange.answer(Response::new(whole("slow")));
    assert_eq!(status_and_text(waiting.await.unwrap()).await.1, "slow");

    // It is a new one when a route names it again.
    let mut first = Origin::start_on(listener);
    forebay.reload(&routes(&[slow, ("/", refused, "")]));
    check_goes_to(&forebay, "/", &mut first).await;
}

#[tokio::test]
async fn a_new_address_is_asked_at_once() {
    let mut first = Origin::start().await;
    let mut second = Origin::start().await;
    let forebay = start_for(second.address()).await;
    check_goes_to(&forebay, "/", &mut second).await;
    forebay.reload(&route_to_all(&[first.address(), second.address()]));
    check_goes_to(&forebay, "/", &mut first).await;
    second.got_nothing();
}

#[tokio::test]
async fn the_connections_to_an_address_that_stays_are_kept() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let kept = keep_connections(&forebay, &mut origin, 1).await;
    forebay.reload(&routes(&[("/", origin.address(), "lifetime = \"1h\"")]));
    assert_eq!(keep_connections(&forebay, &mut origin, 1).await, kept);
}
