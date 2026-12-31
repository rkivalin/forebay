use std::{
    fs::{self, File},
    os::unix::fs::MetadataExt,
    path::Path,
};

use hyper::{
    Method, Request, Response, StatusCode,
    header::{ACCEPT_ENCODING, IF_MODIFIED_SINCE, IF_NONE_MATCH},
};

use crate::{
    Body, Forebay, cache_status,
    client::{Client, status_and_text},
    exchange, files, get, head, headers, log, object_files,
    origin::Origin,
    route_to, send_all, start_for, store, whole,
};

/// The headers of a response, each with its name.
type Lines = [(&'static str, &'static str)];

const MODIFIED: &str = "Mon, 30 Nov 2026 10:00:00 GMT";

fn response(status: StatusCode, lines: &Lines, text: &'static str) -> Response<Body> {
    let mut response = Response::new(whole(text));
    *response.status_mut() = status;
    response.headers_mut().extend(headers(lines));
    response
}

fn not_modified(lines: &Lines) -> Response<Body> {
    response(StatusCode::NOT_MODIFIED, lines, "")
}

/// Starts forebay with an object for `/`, which has a validator and has been
/// stale for 40 seconds.
async fn start_with_stale(origin: &mut Origin) -> Forebay {
    let forebay = start_for(origin.address()).await;
    let lines = &[
        ("cache-control", "max-age=60"),
        ("etag", "\"a\""),
        ("x-old", "1"),
        ("x-both", "1"),
        ("x-both", "2"),
    ];
    store(
        &forebay,
        origin,
        response(StatusCode::OK, lines, "old text"),
    )
    .await;
    forebay.clock.advance(100);
    forebay
}

#[tokio::test]
async fn a_revalidation_has_the_validators_of_the_object_and_no_condition_of_the_client() {
    let etag = ("etag", "\"a\"");
    let modified = ("last-modified", MODIFIED);
    let matches = ("if-none-match", "\"a\"");
    let since = ("if-modified-since", MODIFIED);
    for (status, validators, conditions) in [
        (200, &[etag, modified][..], &[matches, since][..]),
        (200, &[etag], &[matches]),
        (200, &[modified], &[since]),
        (200, &[("etag", "W/\"a\"")], &[("if-none-match", "W/\"a\"")]),
        (200, &[], &[]),
        (404, &[etag, modified], &[]),
    ] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        let status = StatusCode::from_u16(status).unwrap();
        let mut answer = response(status, validators, "one");
        let max_age = [("cache-control", "max-age=60")];
        answer.headers_mut().extend(headers(&max_age));
        store(&forebay, &mut origin, answer).await;
        forebay.clock.advance(60);

        // A GET with a `Range` and an `If-Match` is passed.
        let mut request = head("/");
        request.headers_mut().extend(headers(&[
            ("if-match", "\"b\""),
            ("if-none-match", "\"b\""),
            ("if-modified-since", "Sun, 29 Nov 2026 10:00:00 GMT"),
            ("if-unmodified-since", "Sun, 29 Nov 2026 10:00:00 GMT"),
            ("if-range", "\"b\""),
            ("range", "bytes=0-1"),
            ("cookie", "a=1"),
        ]));
        let mut client = Client::connect(forebay.address()).await;
        let (response, ()) = tokio::join!(client.send(request), async {
            let exchange = origin.request().await;
            let mut expected = headers(&[
                ("host", "www.example.com"),
                ("cookie", "a=1"),
                ("accept-encoding", "identity"),
            ]);
            expected.extend(headers(conditions));
            assert_eq!(exchange.request.headers, expected, "{validators:?}");
            exchange.answer(response(StatusCode::OK, &max_age, "two"));
        });
        let expected = "forebay; fwd=stale; fwd-status=200; stored";
        assert_eq!(cache_status(&response), expected);
        let response = forebay.get_after_fetch("/").await;
        assert_eq!(status_and_text(response).await.1, "two");
    }
}

#[tokio::test]
async fn a_304_refreshes_the_object_for_everyone_and_after_a_restart() {
    let mut origin = Origin::start().await;
    let forebay = start_with_stale(&mut origin).await;
    let requests = (0..10).map(|at| if at == 5 { head("/") } else { get("/") });
    let waiting = send_all(&forebay, requests).await;
    let exchange = origin.request().await;
    assert_eq!(exchange.request.headers[IF_NONE_MATCH], "\"a\"");
    exchange.answer(not_modified(&[
        ("cache-control", "max-age=200, stale-if-error=5"),
        ("x-both", "3"),
        ("x-new", "4"),
        ("content-encoding", "br"),
        ("connection", "x-old"),
        ("x-old", "5"),
    ]));
    let expected = |age: &'static str, member: &'static str| {
        headers(&[
            ("date", "Tue, 01 Dec 2026 10:01:40 GMT"),
            ("cache-control", "max-age=200, stale-if-error=5"),
            ("etag", "\"a\""),
            ("x-old", "1"),
            ("x-both", "3"),
            ("x-new", "4"),
            ("content-length", "8"),
            ("accept-ranges", "bytes"),
            ("age", age),
            ("cache-status", member),
        ])
    };
    for (at, response) in waiting.into_iter().enumerate() {
        let response = response.await.unwrap();
        let member = if at == 0 {
            "forebay; fwd=stale; fwd-status=304; stored"
        } else {
            "forebay; fwd=stale; fwd-status=304; stored; collapsed"
        };
        assert_eq!(*response.headers(), expected("0", member));
        let text = if at == 5 { "" } else { "old text" };
        let expected = (StatusCode::OK, text.to_owned());
        assert_eq!(status_and_text(response).await, expected);
    }

    forebay.clock.advance(150);
    let response = forebay.get_after_fetch("/").await;
    assert_eq!(*response.headers(), expected("150", "forebay; hit; ttl=50"));
    assert_eq!(status_and_text(response).await.1, "old text");
    assert_eq!(object_files(forebay.dir.path()).len(), 1);
    assert!(files(&forebay.dir.path().join("tmp")).is_empty());

    let forebay = forebay.restart(&route_to(origin.address())).await;
    forebay.clock.advance(49);
    let response = forebay.get_after_fetch("/").await;
    assert_eq!(*response.headers(), expected("199", "forebay; hit; ttl=1"));
    assert_eq!(status_and_text(response).await.1, "old text");
    origin.got_nothing();
}

/// The number and the bytes of the file of the one object in `dir`.
fn object(dir: &Path) -> (u64, Vec<u8>) {
    let files = object_files(dir);
    assert_eq!(files.len(), 1);
    let number = fs::metadata(&files[0]).unwrap().ino();
    (number, fs::read(&files[0]).unwrap())
}

/// Has a stale object for `/` be revalidated with a 304 that has these headers,
/// checks that the client gets the object, and returns when the fetch is over.
async fn refresh(forebay: &Forebay, origin: &mut Origin, lines: &[(&'static str, String)]) {
    let mut answer = not_modified(&[]);
    for (name, value) in lines {
        let value = value.parse().unwrap();
        answer.headers_mut().insert(*name, value);
    }
    let mut client = Client::connect(forebay.address()).await;
    let response = exchange(&mut client, origin, get("/"), answer).await;
    let expected = "forebay; fwd=stale; fwd-status=304; stored";
    assert_eq!(cache_status(&response), expected);
    for (name, value) in lines {
        assert_eq!(response.headers()[*name], value[..]);
    }
    assert_eq!(status_and_text(response).await.1, "old text");
    forebay.no_fetch_runs().await;
}

/// Checks that a GET for `/` is a hit with this `X-New`, age and time to live.
async fn check_new(forebay: &Forebay, new: &str, age: &str, ttl: u64) {
    let response = forebay.get_after_fetch("/").await;
    assert_eq!(cache_status(&response), format!("forebay; hit; ttl={ttl}"));
    assert_eq!(response.headers()["x-new"], new);
    assert_eq!(response.headers()["age"], age);
    assert_eq!(response.headers()["x-old"], "1");
    assert_eq!(status_and_text(response).await.1, "old text");
}

#[tokio::test]
async fn a_304_leaves_the_file_of_the_object_as_it_is() {
    let mut origin = Origin::start().await;
    let mut forebay = start_with_stale(&mut origin).await;
    let before = object(forebay.dir.path());
    // The last one takes nothing of the one before away but what it names.
    for (max_age, new) in [(100, "1"), (200, "2")] {
        let lines = [
            ("cache-control", format!("max-age={max_age}")),
            ("x-new", new.to_owned()),
        ];
        refresh(&forebay, &mut origin, &lines).await;
        assert!(object(forebay.dir.path()) == before, "it is another file");
        assert!(files(&forebay.dir.path().join("tmp")).is_empty());
        forebay.clock.advance(10);
        check_new(&forebay, new, "10", max_age - 10).await;
        forebay = forebay.restart(&route_to(origin.address())).await;
        forebay.clock.advance(10);
        check_new(&forebay, new, "20", max_age - 20).await;
        assert!(object(forebay.dir.path()) == before, "it is another file");
        forebay.clock.advance(max_age);
    }
    origin.got_nothing();
}

#[tokio::test]
async fn a_304_whose_headers_do_not_fit_next_to_the_file_has_it_written_again() {
    let mut origin = Origin::start().await;
    let forebay = start_with_stale(&mut origin).await;
    let before = object(forebay.dir.path());
    refresh(&forebay, &mut origin, &[("x-new", "1".to_owned())]).await;
    assert!(object(forebay.dir.path()) == before);
    forebay.clock.advance(60);
    // No file system of Linux takes an attribute of this size.
    let long = "a".repeat(70_000);
    refresh(&forebay, &mut origin, &[("x-new", long.clone())]).await;
    let copied = object(forebay.dir.path());
    assert_ne!(copied.0, before.0);
    assert!(copied.1.len() > 70_000);
    check_new(&forebay, &long, "0", 60).await;
    let forebay = forebay.restart(&route_to(origin.address())).await;
    check_new(&forebay, &long, "0", 60).await;

    forebay.clock.advance(60);
    refresh(&forebay, &mut origin, &[("x-new", "2".to_owned())]).await;
    assert!(object(forebay.dir.path()) == copied);
    check_new(&forebay, "2", "0", 60).await;
    let forebay = forebay.restart(&route_to(origin.address())).await;
    check_new(&forebay, "2", "0", 60).await;
    origin.got_nothing();
}

#[tokio::test]
async fn an_object_keeps_its_tag_and_its_digests_when_the_304_has_others() {
    for (own, other) in [("\"a\"", "W/\"a\""), ("W/\"a\"", "\"a\"")] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        let lines = &[
            ("cache-control", "max-age=60"),
            ("etag", own),
            ("content-md5", "YQ=="),
        ];
        let answer = response(StatusCode::OK, lines, "some text");
        store(&forebay, &mut origin, answer).await;
        forebay.clock.advance(60);
        let mut waiting = send_all(&forebay, [get("/")]).await;
        let exchange = origin.request().await;
        assert_eq!(exchange.request.headers[IF_NONE_MATCH], own);
        exchange.answer(not_modified(&[
            ("etag", other),
            ("content-md5", "Yg=="),
            ("repr-digest", "sha-256=:Yg==:"),
        ]));
        let refreshed = waiting.remove(0).await.unwrap();
        let expected = "forebay; fwd=stale; fwd-status=304; stored";
        assert_eq!(cache_status(&refreshed), expected, "{own}");
        for response in [refreshed, forebay.get_after_fetch("/").await] {
            assert_eq!(response.headers()["etag"], own);
            assert_eq!(response.headers()["content-md5"], "YQ==", "{own}");
            assert!(!response.headers().contains_key("repr-digest"), "{own}");
            assert_eq!(status_and_text(response).await.1, "some text");
        }
        origin.got_nothing();
    }
}

#[tokio::test]
async fn the_age_and_the_time_of_a_304_count_to_the_age_of_the_object() {
    let mut origin = Origin::start().await;
    let forebay = start_with_stale(&mut origin).await;
    let mut waiting = send_all(&forebay, [get("/")]).await;
    let exchange = origin.request().await;
    forebay.clock.advance(3);
    exchange.answer(not_modified(&[("age", "7")]));
    let response = waiting.remove(0).await.unwrap();
    assert_eq!(response.headers()["age"], "10");
    status_and_text(response).await;
    let response = forebay.get_after_fetch("/").await;
    assert_eq!(cache_status(&response), "forebay; hit; ttl=50");
}

#[tokio::test]
async fn a_304_that_does_not_refresh_the_object_removes_it_and_everyone_passes() {
    for lines in [
        &[("cache-control", "no-store")][..],
        &[("cache-control", "max-age=0"), ("age", "604800")],
        &[("set-cookie", "a=1")],
        // It is judged by the headers that came.
        &[
            ("connection", "cache-control"),
            ("cache-control", "private"),
        ],
        &[("etag", "\"b\"")],
        &[("etag", "W/\"b\"")],
    ] {
        let mut origin = Origin::start().await;
        let forebay = start_with_stale(&mut origin).await;
        let mark = |mut request: Request<Body>| {
            let conditions = headers(&[("if-none-match", "\"c\""), ("accept-encoding", "gzip")]);
            request.headers_mut().extend(conditions);
            request
        };
        let requests = [get("/"), get("/"), head("/")].map(mark);
        let waiting = send_all(&forebay, requests).await;
        let revalidation = origin.request().await;
        assert_eq!(revalidation.request.headers[IF_NONE_MATCH], "\"a\"");
        origin.got_nothing();
        revalidation.answer(not_modified(lines));
        let mut methods = Vec::new();
        for _ in 0..3 {
            let pass = origin.request().await;
            assert_eq!(pass.request.headers[ACCEPT_ENCODING], "gzip");
            assert_eq!(pass.request.headers[IF_NONE_MATCH], "\"c\"");
            methods.push(pass.request.method.clone());
            pass.answer(response(
                StatusCode::OK,
                &[("cache-control", "max-age=60")],
                "new",
            ));
        }
        methods.sort_by_key(|method| method.as_str().to_owned());
        assert_eq!(methods, [Method::GET, Method::GET, Method::HEAD]);
        for (response, text) in waiting.into_iter().zip(["new", "new", ""]) {
            let response = response.await.unwrap();
            let expected = "forebay; fwd=stale; fwd-status=200";
            assert_eq!(cache_status(&response), expected, "{lines:?}");
            assert_eq!(status_and_text(response).await.1, text);
        }
        origin.got_nothing();
        assert!(object_files(forebay.dir.path()).is_empty(), "{lines:?}");
        assert!(files(&forebay.dir.path().join("tmp")).is_empty());
    }
}

#[tokio::test]
async fn a_304_that_nobody_asked_for_is_a_response_like_any_other() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let answer = not_modified(&[("cache-control", "max-age=60"), ("etag", "\"a\"")]);
    let response = exchange(&mut client, &mut origin, get("/"), answer).await;
    assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(
        cache_status(&response),
        "forebay; fwd=uri-miss; fwd-status=304; detail=status"
    );
    assert!(object_files(forebay.dir.path()).is_empty());
}

#[tokio::test]
async fn a_304_to_a_fetch_without_conditions_removes_the_stale_object() {
    let max_age = ("cache-control", "max-age=60");
    let etag = ("etag", "\"a\"");
    for (status, lines) in [
        (StatusCode::NOT_FOUND, &[max_age, etag][..]),
        (StatusCode::OK, &[max_age]),
    ] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        store(&forebay, &mut origin, response(status, lines, "old")).await;
        forebay.clock.advance(60);
        let mut client = Client::connect(forebay.address()).await;
        let (response, ()) = tokio::join!(client.send(get("/")), async {
            let exchange = origin.request().await;
            assert!(!exchange.request.headers.contains_key(IF_NONE_MATCH));
            exchange.answer(not_modified(&[max_age, etag]));
        });
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED, "{status}");
        assert_eq!(
            cache_status(&response),
            "forebay; fwd=stale; fwd-status=304; detail=status"
        );
        forebay.no_fetch_runs().await;
        assert!(object_files(forebay.dir.path()).is_empty(), "{status}");
        origin.got_nothing();
    }
}

#[tokio::test]
async fn a_revalidation_that_the_origin_drops_is_sent_once_more_as_it_was() {
    let mut origin = Origin::start().await;
    let forebay = start_with_stale(&mut origin).await;
    let mut waiting = send_all(&forebay, [get("/")]).await;
    let first = origin.request().await;
    let request = first.request.clone();
    drop(first);
    let second = origin.request().await;
    assert_eq!(second.request.headers, request.headers);
    assert_eq!(second.request.headers[IF_NONE_MATCH], "\"a\"");
    second.answer(not_modified(&[]));
    let response = waiting.remove(0).await.unwrap();
    let expected = "forebay; fwd=stale; fwd-status=304; stored";
    assert_eq!(cache_status(&response), expected);
    assert_eq!(status_and_text(response).await.1, "old text");
}

#[tokio::test]
async fn an_object_is_refreshed_again_and_again() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let lines = &[("cache-control", "no-cache"), ("last-modified", MODIFIED)];
    let mut client = Client::connect(forebay.address()).await;
    let answer = response(StatusCode::OK, lines, "some text");
    let response = exchange(&mut client, &mut origin, get("/"), answer).await;
    status_and_text(response).await;
    for _ in 0..3 {
        forebay.no_fetch_runs().await;
        // Past the time when the first one would have been removed.
        forebay.clock.advance(500_000);
        let (response, ()) = tokio::join!(client.send(get("/")), async {
            let exchange = origin.request().await;
            assert_eq!(exchange.request.headers[IF_MODIFIED_SINCE], MODIFIED);
            exchange.answer(not_modified(&[]));
        });
        let expected = "forebay; fwd=stale; fwd-status=304; stored";
        assert_eq!(cache_status(&response), expected);
        assert_eq!(status_and_text(response).await.1, "some text");
    }
}

#[tokio::test]
async fn a_304_refreshes_an_object_where_no_file_can_be_written() {
    let mut origin = Origin::start().await;
    let forebay = start_with_stale(&mut origin).await;
    let dir = forebay.dir.path();
    fs::rename(dir.join("tmp"), dir.join("gone")).unwrap();
    refresh(&forebay, &mut origin, &[("x-new", "1".to_owned())]).await;
    check_new(&forebay, "1", "0", 60).await;
    origin.got_nothing();
}

#[tokio::test]
async fn a_304_costs_the_object_nothing_when_the_copy_that_it_needs_fails() {
    let mut origin = Origin::start().await;
    let forebay = start_with_stale(&mut origin).await;
    let dir = forebay.dir.path();
    let before = object(dir);
    fs::rename(dir.join("tmp"), dir.join("gone")).unwrap();
    let long = [("x-new", "a".repeat(70_000))];
    for failed in 1..=2 {
        // It is as stale as it was, and serves who waits all the same.
        refresh(&forebay, &mut origin, &long).await;
        assert!(object(dir) == before);
        let logged = log::lines();
        let says_so = |line: &&String| {
            line.contains("WARN") && line.contains("cannot store the object of www.example.com/: ")
        };
        assert_eq!(logged.iter().filter(says_so).count(), failed, "{logged:?}");
    }
    fs::rename(dir.join("gone"), dir.join("tmp")).unwrap();
    refresh(&forebay, &mut origin, &long).await;
    check_new(&forebay, &long[0].1, "0", 60).await;
    origin.got_nothing();
}

#[tokio::test]
async fn an_object_whose_file_is_damaged_when_the_304_comes_is_removed_and_everyone_passes() {
    let mut origin = Origin::start().await;
    let forebay = start_with_stale(&mut origin).await;
    let waiting = send_all(&forebay, [get("/"), get("/")]).await;
    let exchange = origin.request().await;
    let object = object_files(forebay.dir.path()).remove(0);
    let file = File::options().write(true).open(object).unwrap();
    file.set_len(file.metadata().unwrap().len() - 1).unwrap();
    exchange.answer(not_modified(&[]));
    for _ in 0..2 {
        let pass = origin.request().await;
        assert!(!pass.request.headers.contains_key(IF_NONE_MATCH));
        pass.answer(response(StatusCode::OK, &[], "new"));
    }
    for response in waiting {
        assert_eq!(status_and_text(response.await.unwrap()).await.1, "new");
    }
    forebay.no_fetch_runs().await;
    assert!(files(&forebay.dir.path().join("tmp")).is_empty());
    forebay.has_no_object().await;

    // The next request fetches it like one that is absent.
    let mut client = Client::connect(forebay.address()).await;
    let (response, ()) = tokio::join!(client.send(get("/")), async {
        let exchange = origin.request().await;
        assert!(!exchange.request.headers.contains_key(IF_NONE_MATCH));
        let lines = &[("cache-control", "max-age=60")];
        exchange.answer(response(StatusCode::OK, lines, "new"));
    });
    let expected = "forebay; fwd=uri-miss; fwd-status=200; stored";
    assert_eq!(cache_status(&response), expected);
    assert_eq!(status_and_text(response).await.1, "new");
}
