use std::{
    cell::RefCell,
    fs::{self, File, Permissions},
    io,
    net::SocketAddr,
    os::unix::fs::PermissionsExt,
    sync::{Mutex, Once},
    time::{Duration, SystemTime},
};

use forebay::{
    policy::{Coding, Key, ObjectId, Times},
    store::{Head, Store, Writer},
};
use hyper::{HeaderMap, Method, Response, StatusCode, header::HOST};
use tempfile::TempDir;
use tokio::{
    runtime::Runtime,
    task::JoinHandle,
    time::{pause, resume},
};

use crate::{
    addresses::{failure, is_back, open, send, start_for_all},
    client::{Client, status_and_text},
    exchange, files, fresh, get, head, headers, no_upstream, object_files, open_store,
    origin::Origin,
    passed, send_all, silent_upstream, start, start_for, store,
    timeouts::move_time,
    whole,
};

thread_local! {
    static LOG: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// What all threads have logged.
static OF_ALL: Mutex<Vec<u8>> = Mutex::new(Vec::new());

/// Keeps what a thread logs for `lines`. A test and its forebay share one
/// thread, and no other test runs on it. What the store logs while it works on a
/// file comes from other threads, and is only in `lines_with`.
struct Log;

impl io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        OF_ALL.lock().unwrap().extend(bytes);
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
pub fn lines() -> Vec<String> {
    LOG.with_borrow(|log| {
        let log = str::from_utf8(log).unwrap();
        log.lines().map(str::to_owned).collect()
    })
}

/// The lines with `text` that all tests have logged so far, in any thread.
pub fn lines_with(text: &str) -> Vec<String> {
    let log = OF_ALL.lock().unwrap();
    let lines = str::from_utf8(&log).unwrap().lines();
    let lines = lines.filter(|line| line.contains(text));
    lines.map(str::to_owned).collect()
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
    let (response, ()) = tokio::join!(client.send(passed("/a/b?secret")), async {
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
    let mut request = get("/a");
    *request.method_mut() = Method::from_bytes(b"PURGE").unwrap();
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
        r#"method="GET" host="www.example.com" path="/b" status=404 bytes=28 time="#,
        r#"method="GET" host="www.example.com" path="/a" status=400 bytes=52 time="#,
        r#"method="GET" path="/a" status=400 bytes=31 time="#,
        r#"method="GET" host="files.example.com:8080" path="/b" status=404 bytes=28 time="#,
        r#"method="PURGE" host="www.example.com" path="/a" status=405 bytes=44 time="#,
        r#"method="GET" host="www.example.com" path="/a/c" cache="miss" bytes=0 time="#,
    ];
    let lines = lines();
    assert_eq!(lines.len(), expected.len(), "{lines:#?}");
    for (line, expected) in lines.iter().zip(expected) {
        assert!(line.contains(expected), "{expected} is not in {line}");
    }
}

#[tokio::test]
async fn a_line_says_whether_an_object_answered() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let response = exchange(&mut client, &mut origin, head("/"), fresh("")).await;
    status_and_text(response).await;
    let response = exchange(&mut client, &mut origin, get("/"), fresh("some text")).await;
    status_and_text(response).await;
    let response = forebay.get_after_fetch("/").await;
    status_and_text(response).await;
    status_and_text(client.send(head("/")).await).await;
    forebay.shutdown().await;

    let lines: Vec<_> = lines()
        .into_iter()
        .filter(|line| line.contains("method="))
        .collect();
    let expected = [
        r#"method="HEAD" host="www.example.com" path="/" status=200 cache="miss" bytes=0 "#,
        r#"method="GET" host="www.example.com" path="/" status=200 cache="miss" bytes=9 "#,
        r#"method="GET" host="www.example.com" path="/" status=200 cache="hit" bytes=9 "#,
        r#"method="HEAD" host="www.example.com" path="/" status=200 cache="hit" bytes=0 "#,
    ];
    assert_eq!(lines.len(), expected.len(), "{lines:#?}");
    for (line, expected) in lines.iter().zip(expected) {
        assert!(line.contains(expected), "{expected} is not in {line}");
    }
}

#[tokio::test]
async fn a_line_says_when_a_304_refreshed_the_object() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut answer = fresh("some text");
    let etag = headers(&[("etag", "\"a\"")]);
    answer.headers_mut().extend(etag);
    store(&forebay, &mut origin, answer).await;
    forebay.clock.advance(60);
    let logged = lines().len();
    let mut waiting = send_all(&forebay, [get("/"), head("/")]).await;
    let mut not_modified = Response::new(whole(""));
    *not_modified.status_mut() = StatusCode::NOT_MODIFIED;
    origin.request().await.answer(not_modified);
    for response in waiting.drain(..) {
        status_and_text(response.await.unwrap()).await;
    }
    forebay.shutdown().await;
    let lines = lines().split_off(logged);
    for expected in [
        r#"method="GET" host="www.example.com" path="/" status=200 cache="revalidated" bytes=9 "#,
        r#"method="HEAD" host="www.example.com" path="/" status=200 cache="revalidated" bytes=0 "#,
    ] {
        let found = lines.iter().any(|line| line.contains(expected));
        assert!(found, "{expected} is not in {lines:#?}");
    }
}

#[tokio::test]
async fn a_line_says_when_the_object_was_stale() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut answer = Response::new(whole("some text"));
    let times = "max-age=60, stale-while-revalidate=10, stale-if-error=60";
    answer
        .headers_mut()
        .extend(headers(&[("cache-control", times)]));
    store(&forebay, &mut origin, answer).await;
    let logged = lines().len();
    // While a fetch runs, when one fails, and after it.
    forebay.clock.advance(60);
    let mut waiting = send_all(&forebay, [get("/")]).await;
    let exchange = origin.request().await;
    forebay.clock.advance(10);
    waiting.extend(send_all(&forebay, [get("/")]).await);
    let mut failure = Response::new(whole(""));
    *failure.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
    exchange.answer(failure);
    for response in waiting {
        status_and_text(response.await.unwrap()).await;
    }
    status_and_text(forebay.get_after_fetch("/").await).await;
    // When one is late.
    forebay.clock.advance(10);
    let mut waiting = send_all(&forebay, [get("/")]).await;
    let exchange = origin.request().await;
    move_time(15).await;
    status_and_text(waiting.remove(0).await.unwrap()).await;
    drop(exchange);
    forebay.shutdown().await;
    let lines = lines().split_off(logged);
    let expected =
        r#"method="GET" host="www.example.com" path="/" status=200 cache="stale" bytes=9 "#;
    let found = lines.iter().filter(|line| line.contains(expected)).count();
    assert_eq!(found, 4, "{lines:#?}");
}

/// Checks that the lines of the requests for a path since the first `logged`
/// lines name these addresses, in any order. `None` is a line that names none.
#[track_caller]
fn check_named(logged: usize, expected: &[Option<SocketAddr>]) {
    let mut lines = lines().split_off(logged);
    // Those of `has_seen_all` say nothing here.
    lines.retain(|line| !line.contains("path=\"*\""));
    let named = |line: &String| {
        let (_, after) = line.split_once(" time=")?;
        Some(
            after
                .split_once(" upstream=")
                .map(|(_, name)| name.to_owned()),
        )
    };
    let mut named: Vec<_> = lines.iter().filter_map(named).collect();
    let mut expected: Vec<_> = expected
        .iter()
        .map(|address| address.map(|address| format!("\"{address}\"")))
        .collect();
    named.sort();
    expected.sort();
    assert_eq!(named, expected, "{lines:#?}");
}

#[tokio::test]
async fn a_line_names_the_address_that_gave_the_response() {
    let mut first = Origin::start().await;
    let mut second = Origin::start().await;
    let by_first = Some(first.address());
    let by_second = Some(second.address());
    let forebay = start_for_all(&[first.address(), second.address()]).await;

    // A pass, and a purge without a token.
    let response = send(&forebay, passed("/"));
    first.request().await.answer(failure(503, "first"));
    second.request().await.answer(fresh("second"));
    status_and_text(response.await.unwrap()).await;
    let mut purge = get("/");
    *purge.method_mut() = Method::from_bytes(b"PURGE").unwrap();
    status_and_text(send(&forebay, purge).await.unwrap()).await;
    check_named(0, &[by_second, None]);

    // A fetch that is started and joined, and hits.
    let logged = lines().len();
    let object = |status| {
        let mut object = failure(status, "object");
        let times = "max-age=60, stale-while-revalidate=10, stale-if-error=60";
        let times = headers(&[("cache-control", times), ("etag", "\"a\"")]);
        object.headers_mut().extend(times);
        object
    };
    let requests = || [get("/"), get("/"), head("/")];
    let get_all = |waiting: Vec<JoinHandle<_>>| async {
        for response in waiting {
            status_and_text(response.await.unwrap()).await;
        }
        forebay.no_fetch_runs().await;
    };
    let waiting = send_all(&forebay, [get("/"), get("/")]).await;
    first.request().await.answer(failure(503, "first"));
    second.request().await.answer(object(200));
    get_all(waiting).await;
    get_all(send_all(&forebay, requests()).await).await;
    check_named(logged, &[by_second, by_second, None, None, None]);

    // While a revalidation runs in the background.
    let logged = lines().len();
    forebay.clock.advance(60);
    for response in send_all(&forebay, requests()).await {
        status_and_text(response.await.unwrap()).await;
    }
    first.request().await.answer(object(304));
    forebay.no_fetch_runs().await;
    check_named(logged, &[None; 3]);

    // Those who wait for a 304, for a failure with a response, which leaves
    // the object, and for one without.
    let logged = lines().len();
    forebay.clock.advance(70);
    let waiting = send_all(&forebay, requests()).await;
    first.request().await.answer(object(304));
    get_all(waiting).await;
    check_named(logged, &[by_first; 3]);
    let logged = lines().len();
    forebay.clock.advance(70);
    let waiting = send_all(&forebay, requests()).await;
    first.request().await.answer(failure(503, "first"));
    second.request().await.answer(failure(502, "second"));
    get_all(waiting).await;
    check_named(logged, &[by_second; 3]);
    let logged = lines().len();
    forebay.clock.advance(10);
    let waiting = send_all(&forebay, requests()).await;
    drop(first.request().await);
    drop(first.request().await);
    get_all(waiting).await;
    check_named(logged, &[None; 3]);

    // Those who get the object from a fetch that is late, whatever comes then.
    let logged = lines().len();
    forebay.clock.advance(10);
    let waiting = send_all(&forebay, requests()).await;
    let late = first.request().await;
    move_time(15).await;
    for response in waiting {
        status_and_text(response.await.unwrap()).await;
    }
    drop(late);
    drop(first.request().await);
    forebay.no_fetch_runs().await;
    check_named(logged, &[None; 3]);

    // A response that is not stored goes to one, and the others ask again.
    let logged = lines().len();
    forebay.clock.advance(10);
    let waiting = send_all(&forebay, [get("/"), get("/")]).await;
    first.request().await.answer(Response::new(whole("one")));
    first.request().await.answer(failure(503, "first"));
    second.request().await.answer(Response::new(whole("other")));
    get_all(waiting).await;
    check_named(logged, &[by_first, by_second]);
}

#[tokio::test]
async fn an_address_that_goes_down_is_one_line_and_one_that_is_back_too() {
    let (socket, refused) = no_upstream();
    let ((listener, _first), silent) = silent_upstream().await;
    let forebay = start_for_all(&[refused, silent]).await;
    pause();
    let waiting = [send(&forebay, passed("/")), send(&forebay, passed("/"))];
    for response in waiting {
        status_and_text(response.await.unwrap()).await;
    }
    status_and_text(send(&forebay, passed("/")).await.unwrap()).await;
    resume();
    let _origin = open(socket);
    listener.accept().await.unwrap();
    is_back(refused).await;
    is_back(silent).await;

    let lines: Vec<_> = lines()
        .into_iter()
        .filter(|line| line.contains("forebay::upstream"))
        .collect();
    let expected = [
        format!("WARN forebay::upstream: {refused} is down: Connection refused (os error 111)"),
        format!("WARN forebay::upstream: {silent} is down: no connection opened in 5s"),
        format!("INFO forebay::upstream: {refused} is back"),
        format!("INFO forebay::upstream: {silent} is back"),
    ];
    assert_eq!(lines.len(), expected.len(), "{lines:#?}");
    for (line, expected) in lines.iter().zip(&expected) {
        assert!(line.ends_with(expected), "{expected} is not in {line}");
    }
}

/// Starts to write an object with this path in its key.
async fn write_object(store: &Store, path: &str, now: SystemTime) -> Writer {
    let later = now + Duration::from_secs(1);
    let head = Head {
        times: Times {
            born: now,
            fresh: later,
            while_revalidate: later,
            if_error: later,
            keep: later,
        },
        status: StatusCode::OK,
        headers: HeaderMap::new(),
    };
    let id = ObjectId::without_names(Key::new("www.example.com", path));
    store.write(&id, head, Coding::Identity).await.unwrap()
}

/// Stores an object with this path in its key and no body.
async fn store_object(store: &Store, path: &str, now: SystemTime) {
    let writer = write_object(store, path, now).await;
    writer.end(now, || 0).await.unwrap();
}

#[tokio::test]
async fn a_start_names_a_file_that_it_cannot_read_and_leaves_it_alone() {
    collect();
    let dir = TempDir::new().unwrap();
    let now = SystemTime::now();
    let id = ObjectId::without_names(Key::new("www.example.com", "/"));
    store_object(&open_store(dir.path(), u64::MAX, now), "/", now).await;
    let files = object_files(dir.path());
    fs::set_permissions(&files[0], Permissions::from_mode(0o000)).unwrap();
    if File::open(&files[0]).is_ok() {
        eprintln!("nothing is checked: this user may read every file");
        return;
    }

    let store = open_store(dir.path(), u64::MAX, now);
    assert_eq!(store.state(&id), None);
    assert_eq!(object_files(dir.path()), files);
    let expected = format!(
        "WARN forebay::store: cannot read {}: Permission denied (os error 13)",
        files[0].display()
    );
    let lines = lines();
    assert!(
        lines.iter().any(|line| line.ends_with(&expected)),
        "{expected} is not in {lines:#?}"
    );

    fs::set_permissions(&files[0], Permissions::from_mode(0o600)).unwrap();
    drop(store);
    let store = open_store(dir.path(), u64::MAX, now);
    assert!(store.state(&id).is_some());
}

#[tokio::test]
async fn a_start_says_what_it_found() {
    collect();
    let dir = TempDir::new().unwrap();
    let now = SystemTime::now();
    let store = open_store(dir.path(), u64::MAX, now);
    store_object(&store, "/", now).await;
    store_object(&store, "/longer", now).await;
    let files = object_files(dir.path());
    let bytes: u64 = files
        .iter()
        .map(|file| file.metadata().unwrap().len())
        .sum();
    fs::write(files[0].with_file_name("foreign"), "").unwrap();
    for name in ["tmp/1", "tmp/2"] {
        fs::write(dir.path().join(name), "left").unwrap();
    }

    drop(store);
    drop(open_store(dir.path(), u64::MAX, now));
    let lines = lines();
    let expected = [
        "INFO forebay::store: opened the store objects=0 bytes=0 removed=0".to_owned(),
        format!("INFO forebay::store: opened the store objects=2 bytes={bytes} removed=3"),
    ];
    assert_eq!(lines.len(), expected.len(), "{lines:#?}");
    for (line, expected) in lines.iter().zip(&expected) {
        assert!(line.ends_with(expected), "{expected} is not in {line}");
    }
}

#[tokio::test]
async fn a_removal_that_makes_room_says_how_much_it_made() {
    collect();
    let dir = TempDir::new().unwrap();
    let now = SystemTime::now();
    let store = open_store(dir.path(), u64::MAX, now);
    for (age, path) in ["/0", "/1", "/2", "/3", "/4"].into_iter().enumerate() {
        store_object(&store, path, now - Duration::from_millis(age as u64)).await;
    }
    drop(store);
    let objects = object_files(dir.path());
    let object = objects[0].metadata().unwrap().len();
    drop(open_store(dir.path(), 5 * object, now));
    drop(open_store(dir.path(), 4 * object, now));
    let lines = lines();
    let opened = format!("opened the store objects=5 bytes={} removed=0", 5 * object);
    let expected = [
        "opened the store objects=0 bytes=0 removed=0".to_owned(),
        opened.clone(),
        opened,
        format!(
            "made room in the store objects=2 bytes={} left={}",
            2 * object,
            3 * object
        ),
    ];
    assert_eq!(lines.len(), expected.len(), "{lines:#?}");
    for (line, expected) in lines.iter().zip(&expected) {
        let expected = format!("INFO forebay::store: {expected}");
        assert!(line.ends_with(&expected), "{expected} is not in {line}");
    }
}

#[test]
fn a_file_that_cannot_be_removed_to_make_room_is_named() {
    collect();
    let dir = TempDir::new().unwrap();
    let now = SystemTime::now();
    let runtime = Runtime::new().unwrap();
    let store = open_store(dir.path(), u64::MAX, now);
    runtime.block_on(store_object(&store, "/", now));
    drop(store);
    let file = object_files(dir.path()).remove(0);
    let parent = file.parent().unwrap();
    fs::set_permissions(parent, Permissions::from_mode(0o500)).unwrap();
    let store = open_store(dir.path(), 1, now);
    fs::set_permissions(parent, Permissions::from_mode(0o700)).unwrap();
    if !file.exists() {
        eprintln!("nothing is checked: this user may remove every file");
        return;
    }
    let id = ObjectId::without_names(Key::new("www.example.com", "/"));
    assert!(store.state(&id).is_some());
    let expected = format!(
        "WARN forebay::store: cannot remove {}: Permission denied (os error 13)",
        file.display()
    );
    let lines = lines();
    assert!(lines.last().unwrap().ends_with(&expected), "{lines:#?}");
}

#[test]
fn an_unfinished_file_that_is_gone_already_is_no_warning() {
    collect();
    let dir = TempDir::new().unwrap();
    let tmp = dir.path().join("tmp");
    let now = SystemTime::now();
    let store = open_store(dir.path(), u64::MAX, now);
    for is_gone in [true, false] {
        let runtime = Runtime::new().unwrap();
        let writer = runtime.block_on(write_object(&store, "/", now));
        // Without a runtime the writer removes its file in this thread.
        drop(runtime);
        let file = files(&tmp).remove(0);
        fs::remove_file(&file).unwrap();
        if !is_gone {
            fs::create_dir(&file).unwrap();
        }
        drop(writer);
        let expected = format!("cannot remove {}: ", file.display());
        let is_logged = lines().iter().any(|line| line.contains(&expected));
        assert_eq!(is_logged, !is_gone, "{:#?}", lines());
    }
}
