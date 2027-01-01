use std::{fs, path::Path, time::Duration};

use forebay::{
    index::QuotaGroup,
    policy::{Coding, Key, ObjectId, Times},
    store::Head,
};
use hyper::{HeaderMap, Method, StatusCode, header};
use tempfile::TempDir;

use crate::{
    TestClock, cache_status,
    client::{self, Client},
    exchange, fresh, get, headers, no_upstream, object_files, open_store,
    origin::Origin,
    route_to, start_in,
};

/// Stores an object for `/`, which was born at the time of `clock` and is
/// fresh for a minute.
async fn store(
    dir: &Path,
    clock: &TestClock,
    status: StatusCode,
    headers: HeaderMap,
    body: &'static [u8],
) {
    let head = Head {
        times: times(clock, 60, 60),
        status,
        headers,
    };
    store_head(dir, clock, head, body).await;
}

/// The times of an object that is born now and is fresh for so many seconds,
/// and that is served while it is revalidated for so many.
fn times(clock: &TestClock, fresh: u64, while_revalidate: u64) -> Times {
    let born = clock.now();
    let fresh = born + Duration::from_secs(fresh);
    Times {
        born,
        fresh,
        while_revalidate: born + Duration::from_secs(while_revalidate),
        if_error: fresh,
        keep: born + Duration::from_secs(120),
    }
}

async fn store_head(dir: &Path, clock: &TestClock, head: Head, body: &'static [u8]) {
    let now = clock.now();
    let store = open_store(dir, u64::MAX, now);
    let id = ObjectId::without_names(Key::new("www.example.com", "/"));
    let mut writer = store.write(&id, head, Coding::Identity).await.unwrap();
    writer.write(body.into()).await.unwrap();
    writer.end(now, QuotaGroup::default).await.unwrap();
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
            let mut expected = headers(&[
                DATE,
                ("age", "59"),
                ("x-a", "1"),
                ("x-a", "2"),
                ("content-length", length),
                ("cache-status", "forebay; hit; ttl=1"),
            ]);
            if status == StatusCode::OK {
                expected.extend(headers(&[("accept-ranges", "bytes")]));
            }
            assert_eq!(*response.headers(), expected, "{method}");
            let got = client::body(response).await.unwrap();
            let is_right = got == if method == Method::HEAD { b"" } else { body };
            assert!(is_right, "{method} {status} got {} bytes", got.len());
        }
        forebay.clock.advance(1);
        let response = client.send(get("/")).await;
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        assert!(!response.headers().contains_key(header::AGE));
    }
}

#[tokio::test]
async fn the_times_in_the_file_decide_when_the_object_was_replaced_since_the_lookup() {
    for (indexed, in_file, member, text) in [
        (
            [60, 60],
            [10, 10],
            "forebay; fwd=uri-miss; fwd-status=200; stored",
            "fetched",
        ),
        ([10, 60], [60, 60], "forebay; hit; ttl=30", "in the file"),
        (
            [60, 60],
            [10, 60],
            "forebay; hit; ttl=-20; detail=stale-while-revalidate",
            "in the file",
        ),
    ] {
        let clock = TestClock::new();
        let dirs = [TempDir::new().unwrap(), TempDir::new().unwrap()];
        let bodies: [&[u8]; 2] = [b"indexed", b"in the file"];
        for ((dir, body), [fresh, while_revalidate]) in
            dirs.iter().zip(bodies).zip([indexed, in_file])
        {
            let head = Head {
                times: times(&clock, fresh, while_revalidate),
                status: StatusCode::OK,
                headers: HeaderMap::new(),
            };
            store_head(dir.path(), &clock, head, body).await;
        }
        let [dir, other] = dirs;
        let mut origin = Origin::start().await;
        let forebay = start_in(dir, clock, &route_to(origin.address())).await;
        let file = &object_files(forebay.dir.path())[0];
        fs::copy(&object_files(other.path())[0], file).unwrap();

        forebay.clock.advance(30);
        let mut client = Client::connect(forebay.address()).await;
        let response = if member.contains("miss") {
            exchange(&mut client, &mut origin, get("/"), fresh("fetched")).await
        } else {
            client.send(get("/")).await
        };
        assert_eq!(cache_status(&response), member);
        assert_eq!(client::status_and_text(response).await.1, text);
        if member.ends_with("ttl=30") {
            origin.got_nothing();
        }
    }
}
