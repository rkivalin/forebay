use std::{fs, net::SocketAddr};

use hyper::Response;
use tempfile::TempDir;
use tokio::net::TcpListener;

use crate::{
    TestClock, cache_status,
    client::{Client, part, status_and_text},
    files, get,
    origin::Origin,
    start_for, try_start,
};

const ROUTE: &str = r#"route = [{ upstream = "192.0.2.10:8080" }]"#;

#[tokio::test]
async fn a_store_that_cannot_be_opened_is_an_error_of_the_start() {
    let dir = TempDir::new().unwrap();
    let cache = dir.path().join("cache");
    fs::write(&cache, "a file").unwrap();
    // Nothing can listen there either: the store is opened first.
    let taken = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listen = taken.local_addr().unwrap();
    let started = try_start(listen, &cache, &TestClock::new(), ROUTE).await;
    let error = started.err().expect("the start fails").to_string();
    let expected = format!("cannot make {}: ", cache.display());
    assert!(error.starts_with(&expected), "{error}");
}

#[tokio::test]
async fn an_address_that_is_taken_is_an_error_of_the_start() {
    let dir = TempDir::new().unwrap();
    let taken = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listen: SocketAddr = taken.local_addr().unwrap();
    let started = try_start(listen, dir.path(), &TestClock::new(), ROUTE).await;
    let error = started.err().expect("the start fails").to_string();
    let expected = format!("cannot listen on {listen}: ");
    assert!(error.starts_with(&expected), "{error}");
}

#[tokio::test]
async fn a_token_file_that_gives_no_token_is_an_error_of_the_start() {
    let dir = TempDir::new().unwrap();
    let (cache, token) = (dir.path().join("cache"), dir.path().join("token"));
    let empty = "it has no token";
    let invalid = "the token has a byte that is not visible ASCII, such as a space or a newline";
    for (text, expected) in [
        (None, "No such file or directory (os error 2)"),
        (Some(&b""[..]), empty),
        (Some(b"\n"), empty),
        (Some(b"made up"), invalid),
        (Some(b"made-up\xe9"), invalid),
        (Some(b"made-up\n\n"), invalid),
    ] {
        if let Some(text) = text {
            fs::write(&token, text).unwrap();
        }
        let config = format!("purge = {{ token_file = {token:?} }}\n{ROUTE}");
        let listen = "127.0.0.1:0".parse().unwrap();
        let started = try_start(listen, &cache, &TestClock::new(), &config).await;
        let error = started.err().expect("the start fails").to_string();
        let path = token.display();
        let expected = format!("cannot use the token file {path}: {expected}");
        assert_eq!(error, expected);
        assert!(!cache.exists(), "the start changes nothing");
    }
}

#[tokio::test]
async fn a_directory_of_another_program_is_an_error_of_the_start() {
    let dir = TempDir::new().unwrap();
    let tmp = dir.path().join("tmp");
    fs::create_dir(&tmp).unwrap();
    fs::write(tmp.join("file"), "of somebody else").unwrap();
    let listen = "127.0.0.1:0".parse().unwrap();
    let started = try_start(listen, dir.path(), &TestClock::new(), ROUTE).await;
    let error = started.err().expect("the start fails").to_string();
    let expected = format!(
        "cannot use {}: it is not empty and has no file forebay_marker, which marks a \
         cache. If it is the right directory, write an empty file forebay_marker into it",
        dir.path().display()
    );
    assert_eq!(error, expected);
    assert_eq!(files(dir.path()), [dir.path().join("tmp")]);
    assert_eq!(files(&tmp), [tmp.join("file")]);
}

#[tokio::test]
async fn a_second_forebay_on_a_directory_does_not_start_and_costs_the_first_nothing() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let head = Response::builder().header("cache-control", "max-age=60");
    let (mut response, mut body) = tokio::join!(client.send(get("/")), async {
        let head = head.body(()).unwrap();
        origin.request().await.answer_in_parts(head)
    });
    body.send_data("some ".into()).await.unwrap();
    assert_eq!(part(&mut response).await, "some ");

    let dir = forebay.dir.path();
    let unfinished = files(&dir.join("tmp"));
    assert_eq!(unfinished.len(), 1);
    let listen = "127.0.0.1:0".parse().unwrap();
    let started = try_start(listen, dir, &forebay.clock, ROUTE).await;
    let error = started.err().expect("the start fails").to_string();
    let expected = format!("cannot use {}: another forebay runs on it", dir.display());
    assert_eq!(error, expected);
    assert_eq!(files(&dir.join("tmp")), unfinished);

    body.send_data("text".into()).await.unwrap();
    drop(body);
    assert_eq!(status_and_text(response).await.1, "text");
    let response = forebay.get_after_fetch("/").await;
    assert_eq!(cache_status(&response), "forebay; hit; ttl=60");
    assert_eq!(status_and_text(response).await.1, "some text");
}
