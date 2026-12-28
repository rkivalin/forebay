use std::{fs, sync::LazyLock, time::Duration};

use forebay::{
    policy::{Key, Times},
    store::{Head, Store},
};
use hyper::{Response, StatusCode};
use tempfile::TempDir;

use crate::{
    Forebay, TestClock,
    client::{Client, status_and_text},
    get, headers, in_time, no_upstream, object_files,
    origin::Origin,
    route_to, start_for, start_in, store, whole,
};

/// A text that forebay compresses.
static TEXT: LazyLock<String> = LazyLock::new(|| "some text\n".repeat(200));

/// The headers of its response.
const HEADERS: &[(&str, &str)] = &[
    ("cache-control", "max-age=60"),
    ("content-type", "text/css"),
    ("date", "Tue, 01 Dec 2026 10:00:00 GMT"),
    ("etag", "\"a\""),
];

/// How many forms the one object of `forebay` has, by the header of its file.
fn count_forms(forebay: &Forebay) -> u8 {
    let files = object_files(forebay.dir.path());
    assert_eq!(files.len(), 1);
    fs::read(&files[0]).unwrap()[16]
}

/// Checks that a client gets the object for `/` as the origin sent it.
async fn check_first_form(forebay: &Forebay) {
    let mut client = Client::connect(forebay.address()).await;
    let response = client.send(get("/")).await;
    let mut expected = headers(HEADERS);
    expected.extend(headers(&[
        ("accept-ranges", "bytes"),
        ("age", "0"),
        ("cache-status", "forebay; hit; ttl=60"),
        ("content-length", "2000"),
    ]));
    assert_eq!(*response.headers(), expected);
    let expected = (StatusCode::OK, TEXT.clone());
    assert_eq!(status_and_text(response).await, expected);
}

#[tokio::test]
async fn an_object_that_got_a_form_is_served_as_it_was_also_after_a_restart() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut response = Response::new(whole(TEXT.as_str()));
    response.headers_mut().extend(headers(HEADERS));
    store(&forebay, &mut origin, response).await;
    in_time(forebay.server.forms_are_made()).await;
    assert_eq!(count_forms(&forebay), 2);
    check_first_form(&forebay).await;

    let forebay = forebay.restart(&route_to(origin.address())).await;
    assert_eq!(count_forms(&forebay), 2);
    check_first_form(&forebay).await;
    origin.got_nothing();
}

#[tokio::test]
async fn an_object_that_a_start_finds_without_a_form_gets_it() {
    let (dir, clock) = (TempDir::new().unwrap(), TestClock::new());
    let now = clock.now();
    let (store, _) = Store::open(dir.path(), u64::MAX, now, |_| None, |_, _| false).unwrap();
    let later = now + Duration::from_secs(60);
    let mut lines = headers(HEADERS);
    lines.extend(headers(&[("content-length", "2000")]));
    let head = Head {
        times: Times {
            born: now,
            fresh: later,
            while_revalidate: later,
            if_error: later,
            keep: later,
        },
        status: StatusCode::OK,
        headers: lines,
    };
    let key = Key::new("www.example.com", "/");
    let mut writer = store.write(&key, head).await.unwrap();
    writer.write(TEXT.as_str().into()).await.unwrap();
    writer.end(now, || 0).await.unwrap();
    store.close().await;

    let (_socket, upstream) = no_upstream();
    let forebay = start_in(dir, clock, &route_to(upstream)).await;
    in_time(forebay.server.forms_are_made()).await;
    assert_eq!(count_forms(&forebay), 2);
    check_first_form(&forebay).await;
}
