//! What is stored, and what is not, where the disk or the cache has too little room.

use std::{
    fs::File,
    io,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use forebay::{
    room::{Disk, SystemDisk},
    server,
};
use hyper::{Response, StatusCode, header::CACHE_CONTROL};
use tempfile::TempDir;

use crate::{
    Body, BodySender, Forebay, TestClock, cache_status,
    client::{self, Client, part, status_and_text},
    codings::{GZIP, asks},
    config, exchange,
    forms::TEXT,
    fresh, get, headers,
    identity::{gzip, response},
    in_time, log,
    metrics::{check, with_metrics},
    object_files,
    origin::Origin,
    purge::has_unfinished,
    route_to, send_all, start_encoder, whole,
};

const STORED: &str = "forebay; fwd=uri-miss; fwd-status=200; stored";
const NO_ROOM: &str = "forebay; fwd=uri-miss; fwd-status=200; detail=no-room";

/// What a disk says and refuses.
#[derive(Clone, Copy)]
struct Says {
    free: u64,
    capacity: u64,
    /// The longest file that has a place.
    longest: u64,
    /// Whether it is full when a body comes.
    takes_no_body: bool,
    takes_no_file: bool,
}

/// It has room for everything.
const ENOUGH: Says = Says {
    free: u64::MAX,
    capacity: u64::MAX,
    longest: u64::MAX,
    takes_no_body: false,
    takes_no_file: false,
};

struct Script {
    says: Mutex<Says>,
    /// How many files were made.
    made: AtomicUsize,
}

impl Script {
    fn says(&self, says: Says) {
        *self.says.lock().unwrap() = says;
    }

    fn check(&self, takes: impl FnOnce(&Says) -> bool) -> io::Result<()> {
        if takes(&self.says.lock().unwrap()) {
            Ok(())
        } else {
            Err(io::ErrorKind::StorageFull.into())
        }
    }
}

impl Disk for Script {
    fn free(&self, _: &Path) -> io::Result<u64> {
        Ok(self.says.lock().unwrap().free)
    }

    fn capacity(&self, _: &Path) -> io::Result<u64> {
        Ok(self.says.lock().unwrap().capacity)
    }

    fn create(&self, path: &Path) -> io::Result<File> {
        self.check(|says| !says.takes_no_file)?;
        self.made.fetch_add(1, Ordering::Relaxed);
        SystemDisk.create(path)
    }

    fn copy(&self, source: &File, target: &File, length: u64) -> io::Result<u64> {
        SystemDisk.copy(source, target, length)
    }

    fn reserve(&self, file: &File, length: u64) -> io::Result<()> {
        self.check(|says| length <= says.longest)?;
        SystemDisk.reserve(file, length)
    }

    fn write(&self, file: &File, part: &[u8], position: u64) -> io::Result<()> {
        self.check(|says| position == 0 || !says.takes_no_body)?;
        SystemDisk.write(file, part, position)
    }

    fn sync(&self, file: &File) -> io::Result<()> {
        SystemDisk.sync(file)
    }
}

/// Starts forebay with room for `size`, and one route to `origin`. It leaves 1 MB
/// free on the disk that this gives too.
async fn start(origin: &Origin, size: &str) -> (Forebay, Arc<Script>) {
    start_with(origin, size, ENOUGH).await
}

async fn start_with(origin: &Origin, size: &str, says: Says) -> (Forebay, Arc<Script>) {
    let (dir, clock) = (TempDir::new().unwrap(), TestClock::new());
    let disk = Arc::new(Script {
        says: Mutex::new(says),
        made: AtomicUsize::new(0),
    });
    let listen = "127.0.0.1:0".parse().unwrap();
    let routes = with_metrics(&route_to(origin.address()));
    let config = config(listen, dir.path(), size, &routes);
    let config = config.replace("min_free = \"0\"", "min_free = \"1MB\"");
    log::collect();
    let time = clock.clone();
    let time = Arc::new(move || time.now());
    let started = server::start_on_disk(
        config.parse().unwrap(),
        None,
        time,
        Arc::new(start_encoder),
        disk.clone(),
    );
    let server = started.await.unwrap();
    (Forebay { server, clock, dir }, disk)
}

/// What the log has of the room of this forebay, without the time and the
/// directory.
fn of_room(forebay: &Forebay) -> Vec<String> {
    let dir = forebay.dir.path().to_str().unwrap();
    let lines = log::lines_with(dir);
    let told = |line: &String| {
        let at = line.find("there is")?;
        Some(line[at..].replace(dir, "DIR"))
    };
    lines.iter().filter_map(told).collect()
}

const IS_BACK: &str = "there is room to store in DIR again";

/// The lines of the requests in the log, by their path and what the cache did.
fn of_requests() -> Vec<String> {
    let of_request = |line: String| {
        let (path, _) = line.split_once("path=")?.1.split_once(" status")?;
        let cache = line.split_once("cache=")?.1.split(' ').next()?;
        Some(format!("{path} {cache}"))
    };
    log::lines().into_iter().filter_map(of_request).collect()
}

/// The response to a GET for `uri` when the origin gives `answer` to it, and its
/// body, once no fetch runs.
async fn ask(
    forebay: &Forebay,
    origin: &mut Origin,
    uri: &str,
    answer: Response<Body>,
) -> (String, String) {
    let mut client = Client::connect(forebay.address()).await;
    let response = exchange(&mut client, origin, get(uri), answer).await;
    let member = cache_status(&response).to_owned();
    let text = status_and_text(response).await.1;
    forebay.no_fetch_runs().await;
    (member, text)
}

fn gave(member: &str, text: &str) -> (String, String) {
    (member.to_owned(), text.to_owned())
}

#[tokio::test]
async fn a_response_that_has_no_place_is_passed_whole_to_all_who_wait() {
    let mut origin = Origin::start().await;
    let (forebay, disk) = start(&origin, "20MB").await;
    let refused = "store_refused_responses_total";
    check(&forebay, &[(refused, 0.0)]).await;
    for says in [
        Says {
            free: 1_000_100,
            ..ENOUGH
        },
        Says {
            longest: 100,
            ..ENOUGH
        },
    ] {
        disk.says(says);
        let waiting = send_all(&forebay, [get("/"), get("/"), get("/")]).await;
        let first = origin.request().await;
        origin.got_nothing();
        first.answer(fresh("some text"));
        for _ in 0..2 {
            origin.request().await.answer(fresh("some text"));
        }
        for waiting in waiting {
            let response = waiting.await.unwrap();
            assert_eq!(cache_status(&response), NO_ROOM);
            let expected = (StatusCode::OK, "some text".to_owned());
            assert_eq!(status_and_text(response).await, expected);
        }
        forebay.no_fetch_runs().await;
    }
    check(&forebay, &[(refused, 2.0), ("unstored_entries", 0.0)]).await;
    check(&forebay, &[(r#"store_errors_total{kind="write"}"#, 0.0)]).await;
    has_unfinished(&forebay, 0).await;
    assert_eq!(of_requests(), [r#""/" "pass""#; 6]);
    let no_room = "there is no room to store in DIR: less than `min_free` would be free";
    let logged = of_room(&forebay);
    assert_eq!(logged.len(), 1, "{logged:#?}");
    assert!(logged[0].starts_with(no_room), "{logged:#?}");

    // It is no property of the URL.
    disk.says(ENOUGH);
    let stored = ask(&forebay, &mut origin, "/", fresh("some text")).await;
    assert_eq!(stored, gave(STORED, "some text"));
    // It may be a small one that has room among large ones.
    assert_eq!(of_room(&forebay).len(), 1);
    forebay.clock.advance(10);
    for uri in ["/a", "/b"] {
        ask(&forebay, &mut origin, uri, fresh("some text")).await;
    }
    assert_eq!(of_room(&forebay)[1..], [IS_BACK]);
    disk.says(Says { free: 0, ..ENOUGH });
    ask(&forebay, &mut origin, "/c", fresh("some text")).await;
    assert_eq!(of_room(&forebay).len(), 3, "it begins anew");
}

#[tokio::test]
async fn a_304_and_a_part_of_a_response_without_a_place_say_so_too() {
    let mut origin = Origin::start().await;
    let (forebay, disk) = start(&origin, "20MB").await;
    disk.says(Says { free: 0, ..ENOUGH });
    let mut client = Client::connect(forebay.address()).await;
    for (name, value, status) in [("if-none-match", "\"a\"", 304), ("range", "bytes=0-3", 206)] {
        let mut request = get("/");
        request.headers_mut().extend(headers(&[(name, value)]));
        let mut answer = fresh("some text");
        answer.headers_mut().extend(headers(&[("etag", "\"a\"")]));
        let response = exchange(&mut client, &mut origin, request, answer).await;
        assert_eq!(response.status().as_u16(), status);
        assert_eq!(cache_status(&response), NO_ROOM);
        client::body(response).await.unwrap();
    }
    forebay.shutdown().await;
    assert_eq!(of_requests(), [r#""/" "pass""#; 2]);
}

/// Answers the next request with a head without a length, and gives what sends the
/// body.
async fn answer_without_length(origin: &mut Origin) -> BodySender {
    let head = Response::builder().header(CACHE_CONTROL, "max-age=60");
    let exchange = origin.request().await;
    exchange.answer_in_parts(head.body(()).unwrap())
}

#[tokio::test]
async fn a_write_that_fails_breaks_the_connections_once() {
    let mut origin = Origin::start().await;
    let (forebay, disk) = start(&origin, "20MB").await;
    let waiting = send_all(&forebay, [get("/"), get("/")]).await;
    let mut body = answer_without_length(&mut origin).await;
    body.send_data("some ".into()).await.unwrap();
    let mut responses = Vec::new();
    for waiting in waiting {
        let mut response = waiting.await.unwrap();
        assert_eq!(part(&mut response).await, "some ");
        responses.push(response);
    }
    disk.says(Says {
        takes_no_body: true,
        ..ENOUGH
    });
    let _ = body.send_data("text".into()).await;
    for response in responses {
        client::body(response).await.unwrap_err();
    }
    drop(body);
    forebay.no_fetch_runs().await;

    // The next would break as well, and so would one with a length.
    for uri in ["/", "/other"] {
        let passed = ask(&forebay, &mut origin, uri, fresh("some text")).await;
        assert_eq!(passed, gave(NO_ROOM, "some text"), "{uri}");
    }
    disk.says(ENOUGH);
    forebay.clock.advance(9);
    let passed = ask(&forebay, &mut origin, "/", fresh("some text")).await;
    assert_eq!(passed, gave(NO_ROOM, "some text"));
    forebay.clock.advance(1);
    let stored = ask(&forebay, &mut origin, "/", fresh("some text")).await;
    assert_eq!(stored, gave(STORED, "some text"));
    let expected = [
        "there is no room to store in DIR: a write failed, and nothing is stored for 10 seconds: \
         no storage space",
        IS_BACK,
    ];
    assert_eq!(of_room(&forebay), expected);
    let written = r#"store_errors_total{kind="write"}"#;
    let refused = "store_refused_responses_total";
    check(&forebay, &[(refused, 3.0), (written, 1.0)]).await;
}

#[tokio::test]
async fn a_start_warns_of_a_floor_that_the_disk_can_never_have_free() {
    let origin = Origin::start().await;
    for (capacity, warns) in [(999_999, true), (1_000_000, true), (1_000_001, false)] {
        let says = Says { capacity, ..ENOUGH };
        let (forebay, _disk) = start_with(&origin, "20MB", says).await;
        let dir = forebay.dir.path().to_str().unwrap();
        let expected = format!(
            "nothing can be stored in {dir}: `min_free` is 1000000 bytes, and the whole \
             file system has {capacity}"
        );
        assert_eq!(
            log::lines_with(&expected).len(),
            usize::from(warns),
            "{capacity}"
        );
    }
}

#[tokio::test]
async fn a_stale_object_is_removed_when_there_is_no_room_for_the_next() {
    let mut origin = Origin::start().await;
    let (forebay, disk) = start(&origin, "20MB").await;
    ask(&forebay, &mut origin, "/", fresh("old")).await;
    forebay.clock.advance(60);
    disk.says(Says {
        free: 1_000_001,
        ..ENOUGH
    });
    // The old one would not be enough room for it.
    let passed = ask(&forebay, &mut origin, "/", fresh(&TEXT)).await;
    let expected = "forebay; fwd=stale; fwd-status=200; detail=no-room";
    assert_eq!(passed, gave(expected, &TEXT));
    assert!(object_files(forebay.dir.path()).is_empty());
    check(&forebay, &[("store_evicted_objects_total", 0.0)]).await;
}

#[tokio::test]
async fn nothing_is_stored_for_ten_seconds_after_a_file_that_could_not_be_made() {
    let mut origin = Origin::start().await;
    let (forebay, disk) = start(&origin, "20MB").await;
    disk.says(Says {
        takes_no_file: true,
        ..ENOUGH
    });
    let passed = ask(&forebay, &mut origin, "/", fresh("some text")).await;
    assert_eq!(passed, gave(NO_ROOM, "some text"));
    disk.says(ENOUGH);
    forebay.clock.advance(9);
    let passed = ask(&forebay, &mut origin, "/", fresh("some text")).await;
    assert_eq!(passed, gave(NO_ROOM, "some text"));
    forebay.clock.advance(1);
    let stored = ask(&forebay, &mut origin, "/", fresh("some text")).await;
    assert_eq!(stored, gave(STORED, "some text"));
}

#[tokio::test]
async fn many_stores_at_once_stay_near_the_size() {
    const AT_ONCE: usize = 40;
    let mut origin = Origin::start().await;
    let (forebay, _disk) = start(&origin, "1MB").await;
    let body = vec![b'a'; 100_000];
    let lines = [("cache-control", "max-age=3600")];
    let of_files = |forebay: &Forebay| {
        let dir = forebay.dir.path();
        let unfinished = crate::files(&dir.join("tmp"));
        let files = object_files(dir).into_iter().chain(unfinished);
        // One may be removed meanwhile.
        let sizes = files.filter_map(|file| Some(file.metadata().ok()?.len()));
        sizes.sum::<u64>()
    };
    for round in 0..3 {
        let uris = (0..AT_ONCE).map(|number| get(&format!("/{round}/{number}")));
        let waiting = send_all(&forebay, uris).await;
        for _ in 0..AT_ONCE {
            let answer = response(200, &lines, &body);
            origin.request().await.answer(answer);
        }
        let mut stored = 0;
        let mut responses = Vec::new();
        for waiting in waiting {
            // All have a head, and nobody has read a body yet.
            let response = waiting.await.unwrap();
            match cache_status(&response) {
                STORED => stored += 1,
                other => assert_eq!(other, NO_ROOM),
            }
            responses.push(response);
        }
        // A tenth above the size, and one that began then.
        let size = of_files(&forebay);
        assert!(size <= 1_210_000, "{size} bytes in round {round}");
        assert!(round > 0 || stored >= 10, "{stored} are stored");
        for response in responses {
            assert!(client::body(response).await.unwrap() == body);
        }
        forebay.no_fetch_runs().await;
    }
    let logged = of_room(&forebay);
    let expected = "there is no room to store in DIR: the files are more than a tenth above `size`";
    assert_eq!(logged, [expected]);
}

#[tokio::test]
async fn a_form_without_a_place_is_made_when_a_request_asks_for_it_again() {
    let mut origin = Origin::start().await;
    let (forebay, disk) = start(&origin, "20MB").await;
    let coded = gzip(&TEXT);
    // For the object as it comes, and not for one with its text.
    disk.says(Says {
        longest: 1000,
        ..ENOUGH
    });
    let lines = [
        ("cache-control", "max-age=60"),
        ("content-encoding", "gzip"),
    ];
    let mut client = Client::connect(forebay.address()).await;
    let answer = response(200, &lines, &coded);
    let stored = exchange(&mut client, &mut origin, asks(&[GZIP]), answer).await;
    assert_eq!(cache_status(&stored), STORED);
    assert!(client::body(stored).await.unwrap() == coded);
    forebay.no_fetch_runs().await;
    in_time(forebay.server.forms_are_made()).await;
    let made = r#"forms_made_total{coding="identity"}"#;
    check(&forebay, &[(made, 0.0), ("forms_failed_total", 1.0)]).await;

    disk.says(ENOUGH);
    in_time(forebay.server.forms_are_made()).await;
    check(&forebay, &[(made, 0.0), ("forms_failed_total", 1.0)]).await;
    // Nothing is decoded where the object has no room again.
    disk.says(Says {
        free: 1_000_100,
        ..ENOUGH
    });
    let files = disk.made.load(Ordering::Relaxed);
    let answer = Response::builder().status(500).body(whole("passed"));
    ask(&forebay, &mut origin, "/", answer.unwrap()).await;
    in_time(forebay.server.forms_are_made()).await;
    check(&forebay, &[(made, 0.0), ("forms_failed_total", 2.0)]).await;
    assert_eq!(disk.made.load(Ordering::Relaxed), files);
    disk.says(ENOUGH);
    forebay.clock.advance(10);
    let passed = ask(&forebay, &mut origin, "/", fresh("passed")).await;
    assert_eq!(passed.1, "passed");
    in_time(forebay.server.forms_are_made()).await;
    check(&forebay, &[(made, 1.0), ("forms_failed_total", 2.0)]).await;
    let hit = client.send(get("/")).await;
    assert_eq!(status_and_text(hit).await.1, *TEXT);
    origin.got_nothing();
}
