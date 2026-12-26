use std::{cell::RefCell, io, sync::Once};

use hyper::{Response, header::HOST};

use crate::{
    client::{Client, status_and_text},
    get,
    origin::Origin,
    start, whole,
};

thread_local! {
    static LOG: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Keeps what a thread logs for `lines`. A test and its forebay share one
/// thread, and no other test runs on it.
struct Log;

impl io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        LOG.with_borrow_mut(|log| log.write(bytes))
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Collects the log of every test from here on. It has to run before
/// anything is logged: tracing remembers for the whole process that a line
/// had no reader.
pub fn collect() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| tracing_subscriber::fmt().with_writer(|| Log).init());
}

/// What the test has logged so far.
fn lines() -> Vec<String> {
    LOG.with_borrow(|log| {
        let log = str::from_utf8(log).unwrap();
        log.lines().map(str::to_owned).collect()
    })
}

#[tokio::test]
async fn each_request_is_one_line() {
    let mut origin = Origin::start().await;
    let forebay = start(&format!(
        r#"route = [{{ path = "/a", upstream = "{}" }}]"#,
        origin.address()
    ))
    .await;

    let mut client = Client::connect(forebay.address()).await;
    let (response, ()) = tokio::join!(client.send(get("/a/b?secret")), async {
        let exchange = origin.request().await;
        exchange.answer(Response::new(whole("some text")));
    });
    status_and_text(response).await;
    status_and_text(client.send(get("/b")).await).await;
    let mut request = get("/a");
    request
        .headers_mut()
        .insert(HOST, "user:password@www.example.com".parse().unwrap());
    status_and_text(client.send(request).await).await;
    let mut request = get("/a");
    request.headers_mut().remove(HOST);
    status_and_text(client.send(request).await).await;
    let request = get("http://user:password@files.example.com:8080/b");
    status_and_text(client.send(request).await).await;
    let exchange = tokio::select! {
        _ = client.send(get("/a/c")) => unreachable!("the origin has not answered"),
        exchange = origin.request() => exchange,
    };
    client.leave().await;
    forebay.shutdown().await;
    drop(exchange);

    let expected = [
        r#"method="GET" host="www.example.com" path="/a/b" status=200 cache="pass" bytes=9 time="#,
        r#"method="GET" host="www.example.com" path="/b" status=404 cache="pass" bytes=28 time="#,
        r#"method="GET" host="www.example.com" path="/a" status=400 cache="pass" bytes=52 time="#,
        r#"method="GET" path="/a" status=400 cache="pass" bytes=31 time="#,
        r#"method="GET" host="files.example.com:8080" path="/b" status=404 cache="pass" bytes=28 time="#,
        r#"method="GET" host="www.example.com" path="/a/c" cache="pass" bytes=0 time="#,
    ];
    let lines = lines();
    assert_eq!(lines.len(), expected.len(), "{lines:#?}");
    for (line, expected) in lines.iter().zip(expected) {
        assert!(line.contains(expected), "{expected} is not in {line}");
    }
}
