use std::{net::SocketAddr, path::Path, time::Duration};

use forebay::{
    policy::{Key, Times},
    store::{Head, Store},
};
use http_body_util::BodyExt;
use hyper::{HeaderMap, Method, StatusCode, header};
use tempfile::TempDir;
use tokio::net::TcpSocket;

use crate::{TestClock, client::Client, get, headers, route_to, start_in};

/// An upstream that refuses every connection as long as the socket is there.
fn no_upstream() -> (TcpSocket, SocketAddr) {
    // A socket that does not listen keeps its port from the other tests.
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = socket.local_addr().unwrap();
    (socket, address)
}

/// Stores an object for `/`, which was born at the time of `clock` and is
/// fresh for a minute.
async fn store(
    dir: &Path,
    clock: &TestClock,
    status: StatusCode,
    headers: HeaderMap,
    body: &'static [u8],
) {
    let born = clock.now();
    let fresh = born + Duration::from_secs(60);
    let head = Head {
        times: Times {
            born,
            fresh,
            while_revalidate: fresh,
            if_error: fresh,
            keep: fresh + Duration::from_secs(60),
        },
        status,
        headers,
    };
    let store = Store::open(dir, born).unwrap();
    let key = Key::new("www.example.com", "/");
    let mut writer = store.write(&key, head).await.unwrap();
    writer.write(body.into()).await.unwrap();
    writer.end(born).await.unwrap();
}

#[tokio::test]
async fn a_fresh_object_is_the_response_with_its_age() {
    const DATE: (&str, &str) = ("date", "Tue, 01 Dec 2026 10:00:00 GMT");
    static LARGE: [u8; 200_000] = [b'a'; 200_000];
    let (_socket, upstream) = no_upstream();
    for (status, body, length) in [
        (StatusCode::OK, &LARGE[..], "200000"),
        (StatusCode::NOT_FOUND, b"some text", "9"),
        (StatusCode::PERMANENT_REDIRECT, b"", "0"),
    ] {
        let (dir, clock) = (TempDir::new().unwrap(), TestClock::new());
        let stored = headers(&[DATE, ("age", "5"), ("x-a", "1"), ("x-a", "2")]);
        store(dir.path(), &clock, status, stored, body).await;
        let forebay = start_in(dir, clock, &route_to(upstream)).await;
        forebay.clock.advance(59);
        let mut client = Client::connect(forebay.address()).await;
        for method in [Method::HEAD, Method::GET, Method::HEAD, Method::GET] {
            let mut request = get("/");
            *request.method_mut() = method.clone();
            let response = client.send(request).await;
            assert_eq!(response.status(), status, "{method}");
            let expected = [
                DATE,
                ("age", "59"),
                ("x-a", "1"),
                ("x-a", "2"),
                ("content-length", length),
                ("cache-status", "forebay; hit; ttl=1"),
            ];
            assert_eq!(*response.headers(), headers(&expected), "{method}");
            let got = response.collect().await.unwrap().to_bytes();
            let is_right = got == if method == Method::HEAD { b"" } else { body };
            assert!(is_right, "{method} {status} got {} bytes", got.len());
        }
        forebay.clock.advance(1);
        let response = client.send(get("/")).await;
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        assert!(!response.headers().contains_key(header::AGE));
    }
}
