use std::{fs, net::SocketAddr};

use tempfile::TempDir;
use tokio::net::TcpListener;

use crate::{TestClock, try_start};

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
    let expected = format!("cannot make {}/objects: ", cache.display());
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
