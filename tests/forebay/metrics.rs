//! What forebay tells on the listener of the metrics.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, Permissions},
    net::SocketAddr,
    os::unix::fs::PermissionsExt,
    time::Duration,
};

use hyper::{Method, Response, StatusCode, header::HOST};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    task::yield_now,
    time::{advance, pause, resume},
};

use crate::{
    Forebay, TestClock,
    addresses::{route_to_all, send},
    client::{self, Client, part, status_and_text},
    codings::{GZIP, asks},
    config, exchange,
    forms::TEXT,
    fresh, get, headers,
    identity::{gzip, response},
    in_time, log, no_upstream, object_files,
    origin::{Origin, RawOrigin},
    passed,
    purge::{purge_with, with_token},
    route_to, send_all,
    socket::try_start_on,
    start, store,
    timeouts::{bounded, move_time},
    try_start, try_start_with_size,
    websocket::{joined, listen},
    whole,
};

/// What a text in the format of Prometheus says: the value of each series, by the
/// name and the labels as the text has them.
struct Metrics(BTreeMap<String, f64>);

impl Metrics {
    /// Reads a text, and fails the test where it breaks a rule of the format.
    #[track_caller]
    fn read(text: &str) -> Self {
        assert!(text.ends_with('\n'), "the last line has no end");
        let mut series = BTreeMap::new();
        let mut families = BTreeSet::new();
        let (mut name, mut kind) = ("", "");
        for line in text.lines() {
            if let Some(help) = line.strip_prefix("# HELP ") {
                name = help.split_once(' ').expect("a family has a help").0;
                kind = "";
                assert!(families.insert(name), "{name} is there twice");
                assert!(name.starts_with("forebay_"), "{name}");
                continue;
            }
            if let Some(of_type) = line.strip_prefix("# TYPE ") {
                let (of, is) = of_type.split_once(' ').unwrap();
                assert_eq!((of, kind), (name, ""), "{line}");
                assert!(["counter", "gauge", "histogram"].contains(&is), "{line}");
                assert_eq!(is == "counter", of.ends_with("_total"), "{line}");
                kind = is;
                continue;
            }
            let (id, value) = line.rsplit_once(' ').expect("a sample has a value");
            let (sample, labels) = id.split_at(id.find('{').unwrap_or(id.len()));
            let suffix = sample.strip_prefix(name);
            let suffix = suffix.unwrap_or_else(|| panic!("{line} is not of {name}"));
            let suffixes: &[&str] = match kind {
                "histogram" => &["_bucket", "_sum", "_count"],
                "" => panic!("{name} has no type"),
                _ => &[""],
            };
            assert!(suffixes.contains(&suffix), "{line} is not of a {kind}");
            read_labels(labels);
            let value = value.parse().unwrap();
            let other = series.insert(id.to_owned(), value);
            assert!(other.is_none(), "{id} is there twice");
            if suffix == "_count" {
                check_buckets(text, name, labels, value);
            }
        }
        Self(series)
    }

    /// The value of a series, or `None` when it is not there.
    fn get(&self, series: &str) -> Option<f64> {
        self.0.get(&format!("forebay_{series}")).copied()
    }

    /// The names and the labels of all series that `is_meant` chooses.
    fn series(&self, is_meant: impl Fn(&str) -> bool) -> BTreeSet<&str> {
        let series = self.0.keys().map(String::as_str);
        series.filter(|series| is_meant(series)).collect()
    }
}

/// The labels of a sample, such as `{a="b"}`, with their values as they were.
#[track_caller]
fn read_labels(text: &str) -> Vec<(&str, String)> {
    let mut labels = Vec::new();
    let Some(mut rest) = text.strip_prefix('{') else {
        assert_eq!(text, "");
        return labels;
    };
    loop {
        let (name, after) = rest.split_once("=\"").expect("a label has a value");
        let is_of_name = |c: char| c.is_ascii_lowercase() || c == '_';
        assert!(!name.is_empty() && name.chars().all(is_of_name), "{text}");
        let mut value = String::new();
        let mut chars = after.chars();
        loop {
            match chars.next().expect("a value has an end") {
                '"' => break,
                '\\' => value.push(match chars.next() {
                    Some('n') => '\n',
                    Some(c @ ('\\' | '"')) => c,
                    other => panic!("{other:?} is escaped in {text}"),
                }),
                c => value.push(c),
            }
        }
        labels.push((name, value));
        rest = chars.as_str();
        match rest.strip_prefix(',') {
            Some(next) => rest = next,
            None => break,
        }
    }
    assert_eq!(rest, "}", "{text}");
    labels
}

/// Checks that the buckets of a histogram are in order, that none has less than
/// the one before, and that the last has all.
#[track_caller]
fn check_buckets(text: &str, name: &str, labels: &str, count: f64) {
    let start = match labels.strip_suffix('}') {
        Some(labels) => format!("{name}_bucket{labels},le=\""),
        None => format!("{name}_bucket{{le=\""),
    };
    let buckets = text.lines().filter_map(|line| line.strip_prefix(&start));
    let buckets: Vec<(f64, f64)> = buckets
        .map(|bucket| {
            let (bound, count) = bucket.split_once("\"} ").unwrap();
            (bound.parse().unwrap(), count.parse().unwrap())
        })
        .collect();
    let bounds = [
        0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0, 60.0,
    ];
    let expected: Vec<_> = bounds.into_iter().chain([f64::INFINITY]).collect();
    let found: Vec<_> = buckets.iter().map(|bucket| bucket.0).collect();
    assert_eq!(found, expected, "{name}{labels}");
    assert!(buckets.is_sorted_by_key(|bucket| bucket.1), "{buckets:?}");
    assert_eq!(buckets.last().unwrap().1, count, "{name}{labels}");
    let sum = format!("\n{name}_sum{labels} ");
    assert!(text.contains(&sum), "{name}{labels} has no sum");
}

/// `routes` with metrics on a free port.
pub fn with_metrics(routes: &str) -> String {
    format!("metrics = {{ listen = \"127.0.0.1:0\" }}\n{routes}")
}

async fn metrics(forebay: &Forebay) -> Metrics {
    let address = forebay.server.metrics_address().unwrap();
    let response = Client::connect(address).await.send(get("/metrics")).await;
    let content_type = &response.headers()["content-type"];
    assert_eq!(content_type, "text/plain; version=0.0.4; charset=utf-8");
    let (status, text) = status_and_text(response).await;
    assert_eq!(status, StatusCode::OK);
    Metrics::read(&text)
}

/// Checks the values of these series.
pub async fn check(forebay: &Forebay, expected: &[(&str, f64)]) {
    let metrics = metrics(forebay).await;
    for (series, value) in expected {
        assert_eq!(metrics.get(series), Some(*value), "{series}");
    }
}

/// Returns when a series has this value.
async fn is_told(forebay: &Forebay, series: &str, value: f64) {
    in_time(async {
        while metrics(forebay).await.get(series) != Some(value) {
            yield_now().await;
        }
    })
    .await;
}

fn with_status(status: u16, text: &'static str) -> Response<crate::Body> {
    let mut response = Response::new(whole(text));
    *response.status_mut() = StatusCode::from_u16(status).unwrap();
    response
}

#[tokio::test]
async fn a_request_is_counted_by_what_the_cache_did_and_by_its_status() {
    let mut origin = Origin::start().await;
    let route = format!(
        "[[route]]\nhost = \"www.example.com\"\nupstream = \"{}\"\n",
        origin.address()
    );
    let (_file, config) = with_token("made-up", &with_metrics(&route));
    let forebay = start(&config).await;
    let mut client = Client::connect(forebay.address()).await;
    let mut answer = fresh("some text");
    let lines = [
        (
            "cache-control",
            "max-age=60, stale-while-revalidate=10, stale-if-error=20",
        ),
        ("etag", "\"a\""),
    ];
    answer.headers_mut().extend(headers(&lines));
    // A miss and a hit.
    store(&forebay, &mut origin, answer).await;
    // One that is stale while the 304 comes, and one that waits for the 304.
    forebay.clock.advance(65);
    let response = exchange(&mut client, &mut origin, get("/"), with_status(304, "")).await;
    status_and_text(response).await;
    forebay.no_fetch_runs().await;
    forebay.clock.advance(75);
    let response = exchange(&mut client, &mut origin, get("/"), with_status(304, "")).await;
    status_and_text(response).await;
    for status in [204, 302, 404, 503, 999] {
        let answer = with_status(status, "");
        let response = exchange(&mut client, &mut origin, passed("/"), answer).await;
        status_and_text(response).await;
    }
    for (token, status) in [("Bearer made-up", 204), ("Bearer other", 403)] {
        let response = client.send(purge_with("/", &[token])).await;
        assert_eq!(status_and_text(response).await.0, status);
    }
    let mut elsewhere = get("/");
    elsewhere
        .headers_mut()
        .insert(HOST, "files.example.com".parse().unwrap());
    status_and_text(client.send(elsewhere).await).await;
    let mut without_host = get("/");
    without_host.headers_mut().remove(HOST);
    status_and_text(client.send(without_host).await).await;

    let metrics = metrics(&forebay).await;
    let mut sum = 0.0;
    for (route, cache, status, expected) in [
        ("www.example.com", "miss", "2xx", 1.0),
        ("www.example.com", "hit", "2xx", 1.0),
        ("www.example.com", "stale", "2xx", 1.0),
        ("www.example.com", "revalidated", "2xx", 1.0),
        ("www.example.com", "pass", "1xx", 0.0),
        ("www.example.com", "pass", "2xx", 1.0),
        ("www.example.com", "pass", "3xx", 1.0),
        ("www.example.com", "pass", "4xx", 1.0),
        ("www.example.com", "pass", "5xx", 2.0),
        ("www.example.com", "purged", "2xx", 1.0),
        ("www.example.com", "none", "4xx", 1.0),
        ("", "none", "4xx", 2.0),
    ] {
        let labels = format!("route=\"{route}\",cache=\"{cache}\"");
        let series = format!("requests_total{{{labels},status=\"{status}\"}}");
        assert_eq!(metrics.get(&series), Some(expected), "{series}");
        sum += expected;
    }
    let is_of_requests = |series: &str| series.starts_with("forebay_requests_total");
    let all = metrics.series(is_of_requests);
    assert_eq!(
        all.iter().map(|series| metrics.0[*series]).sum::<f64>(),
        sum
    );
    let of = |name: &str, route, cache| {
        metrics.get(&format!("{name}{{route=\"{route}\",cache=\"{cache}\"}}"))
    };
    let host = "www.example.com";
    assert_eq!(
        of("request_duration_seconds_count", host, "pass"),
        Some(5.0)
    );
    assert_eq!(of("response_body_bytes_total", host, "hit"), Some(9.0));
    assert_eq!(of("response_body_bytes_total", "", "none"), Some(59.0));
    let version = format!("build_info{{version=\"{}\"}}", forebay::VERSION);
    assert_eq!(metrics.get(&version), Some(1.0));
}

#[tokio::test]
async fn the_time_of_a_request_ends_with_the_head_and_its_bytes_count_as_they_go() {
    let mut origin = Origin::start().await;
    let forebay = start(&with_metrics(&route_to(origin.address()))).await;
    let response = send(&forebay, passed("/"));
    let exchange = origin.request().await;
    pause();
    advance(Duration::from_secs(3)).await;
    let mut body = exchange.answer_in_parts(Response::new(()));
    let mut response = response.await.unwrap();
    advance(Duration::from_secs(30)).await;
    resume();
    body.send_data("some ".into()).await.unwrap();
    assert_eq!(part(&mut response).await, "some ");
    check(
        &forebay,
        &[
            (
                r#"requests_total{route="*",cache="pass",status="2xx"}"#,
                1.0,
            ),
            (r#"response_body_bytes_total{route="*",cache="pass"}"#, 5.0),
            (
                r#"request_duration_seconds_bucket{route="*",cache="pass",le="2.5"}"#,
                0.0,
            ),
            (
                r#"request_duration_seconds_bucket{route="*",cache="pass",le="5"}"#,
                1.0,
            ),
        ],
    )
    .await;
    body.send_data("text".into()).await.unwrap();
    drop(body);
    assert_eq!(status_and_text(response).await.1, "text");
    let metrics = metrics(&forebay).await;
    let bytes = metrics.get(r#"response_body_bytes_total{route="*",cache="pass"}"#);
    assert_eq!(bytes, Some(9.0));
    let sum = metrics.get(r#"request_duration_seconds_sum{route="*",cache="pass"}"#);
    assert!((3.0..5.0).contains(&sum.unwrap()), "{sum:?}");
}

#[tokio::test]
async fn a_request_whose_client_leaves_before_the_head_has_no_status() {
    let mut origin = Origin::start().await;
    let forebay = start(&with_metrics(&route_to(origin.address()))).await;
    let mut client = Client::connect(forebay.address()).await;
    let _exchange = tokio::select! {
        _ = client.send(passed("/")) => unreachable!("the origin has not answered"),
        exchange = origin.request() => exchange,
    };
    client.leave().await;
    let series = r#"requests_total{route="*",cache="pass",status="none"}"#;
    is_told(&forebay, series, 1.0).await;
    let durations = r#"request_duration_seconds_count{route="*",cache="pass"}"#;
    check(&forebay, &[(durations, 0.0)]).await;
}

#[tokio::test]
async fn nothing_that_a_client_sends_gives_a_series() {
    let mut origin = Origin::start().await;
    let route = format!(
        "[[route]]\npath = \"/a\"\nupstream = \"{}\"\n",
        origin.address()
    );
    let forebay = start(&with_metrics(&route)).await;
    let mut client = Client::connect(forebay.address()).await;
    let mut before = None;
    for (method, uri, host) in [
        ("GET", "/a", "www.example.com"),
        ("GET", "/a/made-up?made-up", "made-up.example.com:8080"),
        ("MADE-UP", "/a%22made-up", "made-up"),
    ] {
        for uri in [uri.to_owned(), uri.replace("/a", "/made-up")] {
            let mut request = passed(&uri);
            *request.method_mut() = Method::from_bytes(method.as_bytes()).unwrap();
            request.headers_mut().insert(HOST, host.parse().unwrap());
            let extra = headers(&[("made-up", "made-up"), ("user-agent", "made-up")]);
            request.headers_mut().extend(extra);
            if uri.starts_with("/a") {
                let answer = Response::new(whole(""));
                let response = exchange(&mut client, &mut origin, request, answer).await;
                status_and_text(response).await;
            } else {
                status_and_text(client.send(request).await).await;
            }
        }
        let metrics = metrics(&forebay).await;
        let series = metrics.series(|_| true);
        let series: Vec<_> = series.into_iter().map(str::to_owned).collect();
        assert_eq!(*before.get_or_insert_with(|| series.clone()), series);
    }
}

#[tokio::test]
async fn a_route_goes_on_counting_as_long_as_its_label_stays() {
    // Nothing listens there, and each request is a 502.
    let (_socket, refused) = no_upstream();
    let route = |path: &str, rest: &str| {
        format!("[[route]]\npath = \"{path}\"\nupstream = \"{refused}\"\n{rest}\n")
    };
    let both = with_metrics(&(route("/stays", "") + &route("/goes", "")));
    let forebay = start(&both).await;
    let series =
        |path: &str| format!("requests_total{{route=\"{path}\",cache=\"pass\",status=\"5xx\"}}");
    let (stays, goes) = (series("/stays"), series("/goes"));
    for path in ["/stays", "/goes", "/stays"] {
        send(&forebay, passed(path)).await.unwrap();
    }
    check(&forebay, &[(&stays, 2.0), (&goes, 1.0)]).await;

    forebay.reload(&with_metrics(
        &(route("/new", "") + &route("/stays", "lifetime = \"1h\"")),
    ));
    send(&forebay, passed("/stays")).await.unwrap();
    send(&forebay, passed("/goes")).await.unwrap();
    let metrics = metrics(&forebay).await;
    assert_eq!(metrics.get(&stays), Some(3.0));
    assert_eq!(metrics.series(|series| series.contains("/goes")).len(), 0);
    let unrouted = r#"requests_total{route="",cache="none",status="4xx"}"#;
    assert_eq!(metrics.get(unrouted), Some(1.0));

    forebay.reload(&both);
    send(&forebay, passed("/goes")).await.unwrap();
    check(&forebay, &[(&stays, 3.0), (&goes, 1.0)]).await;
}

#[tokio::test]
async fn a_request_for_the_metrics_is_neither_logged_nor_counted() {
    let forebay = start(&with_metrics(&route_to("192.0.2.10:80".parse().unwrap()))).await;
    let logged = log::lines().len();
    let before = metrics(&forebay).await.0;
    let address = forebay.server.metrics_address().unwrap();
    let response = Client::connect(address).await.send(get("/")).await;
    let expected = (
        StatusCode::NOT_FOUND,
        "only a GET for /metrics is answered here\n".to_owned(),
    );
    assert_eq!(status_and_text(response).await, expected);
    assert_eq!(metrics(&forebay).await.0, before);
    assert_eq!(log::lines().len(), logged);
}

#[tokio::test]
async fn a_request_whose_head_forebay_cannot_read_is_neither_logged_nor_counted() {
    let (_socket, upstream) = no_upstream();
    let forebay = start(&with_metrics(&route_to(upstream))).await;
    let before = metrics(&forebay).await.0;
    let logged = log::lines().len();
    let large = format!("GET / HTTP/1.1\r\n{}\r\n", "a: b\r\n".repeat(101));
    for (head, status) in [("GET\r\n\r\n", 400), (&large, 431)] {
        let mut client = TcpStream::connect(forebay.address()).await.unwrap();
        client.write_all(head.as_bytes()).await.unwrap();
        let mut start = [0; 12];
        in_time(client.read_exact(&mut start)).await.unwrap();
        assert_eq!(start, format!("HTTP/1.1 {status}").as_bytes());
    }
    assert_eq!(metrics(&forebay).await.0, before);
    assert_eq!(log::lines().len(), logged);
}

#[tokio::test]
async fn the_metrics_have_a_listener_only_where_the_configuration_says_so() {
    let (_socket, upstream) = no_upstream();
    let route = route_to(upstream);
    let forebay = start(&route).await;
    assert_eq!(forebay.server.metrics_address(), None);
    let response = send(&forebay, get("/metrics")).await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);

    let taken = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = taken.local_addr().unwrap();
    let dir = TempDir::new().unwrap();
    let listen = "127.0.0.1:0".parse().unwrap();
    let routes = format!("metrics = {{ listen = \"{address}\" }}\n{route}");
    let started = try_start(listen, dir.path(), &TestClock::new(), &routes).await;
    let error = started.err().expect("the start fails").to_string();
    let expected = format!("cannot listen on {address}: ");
    assert!(error.starts_with(&expected), "{error}");

    // A connection that waits on the socket of systemd is there for the next start.
    let socket = std::net::TcpListener::bind(listen).unwrap();
    let on_socket = Some(socket.try_clone().unwrap());
    let waiting = TcpStream::connect(socket.local_addr().unwrap()).await;
    let _waiting = waiting.unwrap();
    let started = try_start_on(on_socket, dir.path(), "", &routes).await;
    let error = started.err().expect("the start fails").to_string();
    assert!(error.starts_with(&expected), "{error}");
    assert!(socket.accept().is_ok(), "the start took the connection");
}

#[tokio::test]
async fn a_reload_with_other_metrics_is_refused_whole() {
    let mut origin = Origin::start().await;
    let route = route_to(origin.address());
    let other = "[[route]]\npath = \"/other\"\nupstream = \"192.0.2.10:80\"\n";
    let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let with = with_metrics("");
    let elsewhere = with.replace("127.0.0.1", "127.0.0.2");
    for (first, second) in [(&with[..], &elsewhere[..]), (&with, ""), ("", &with)] {
        let forebay = start(&format!("{first}\n{route}")).await;
        let text = config(
            listen,
            forebay.dir.path(),
            "20MB",
            &format!("{second}\n{other}"),
        );
        let error = forebay.reload_file(&text).unwrap_err().to_string();
        let expected = "`[metrics]` is not that of the start, and only a restart changes it";
        assert!(error.ends_with(expected), "{error}");
        let mut client = Client::connect(forebay.address()).await;
        let answer = Response::new(whole(""));
        let response = exchange(&mut client, &mut origin, passed("/"), answer).await;
        assert_eq!(response.status(), StatusCode::OK);
        forebay.reload(&format!("{first}\n{other}"));
    }
}

#[tokio::test]
async fn a_shutdown_stops_the_listener_of_the_metrics_at_once() {
    let mut origin = Origin::start().await;
    let forebay = start(&with_metrics(&route_to(origin.address()))).await;
    let address = forebay.server.metrics_address().unwrap();
    let mut idle = Client::connect(address).await;
    let mut half = TcpStream::connect(address).await.unwrap();
    half.write_all(b"GET /metr").await.unwrap();
    status_and_text(idle.send(get("/metrics")).await).await;
    let response = send(&forebay, passed("/"));
    let exchange = origin.request().await;
    let stopping = tokio::spawn(forebay.shutdown());
    idle.closed().await;
    // It may be reset, as forebay reads nothing more.
    let _ = in_time(half.read_to_end(&mut Vec::new())).await;
    in_time(async {
        while TcpStream::connect(address).await.is_ok() {
            yield_now().await;
        }
    })
    .await;
    assert!(!stopping.is_finished(), "a request is in progress");
    exchange.answer(Response::new(whole("")));
    status_and_text(response.await.unwrap()).await;
    in_time(stopping).await.unwrap();
}

#[tokio::test]
async fn each_request_to_an_address_is_counted_there() {
    let (_socket, refused) = no_upstream();
    let mut second = Origin::start().await;
    let mut third = Origin::start().await;
    let route = route_to_all(&[refused, second.address(), third.address()]);
    let forebay = start(&with_metrics(&route)).await;
    let to = |address: SocketAddr, result: &str| {
        format!("upstream_requests_total{{address=\"{address}\",result=\"{result}\"}}")
    };
    let times =
        |address: SocketAddr| format!("upstream_duration_seconds_count{{address=\"{address}\"}}");
    let up = |address: SocketAddr| format!("address_up{{address=\"{address}\"}}");
    let before = metrics(&forebay).await;
    for address in [refused, second.address(), third.address()] {
        assert_eq!(before.get(&to(address, "2xx")), Some(0.0));
        assert_eq!(before.get(&up(address)), Some(1.0));
    }
    assert_eq!(before.series(|name| name.contains("probe")).len(), 0);

    // It goes on after a connection that did not open, one that broke twice ends
    // it, and a 503 sends it on.
    let response = send(&forebay, passed("/"));
    second.request().await.answer(with_status(200, ""));
    assert_eq!(response.await.unwrap().status(), 200);
    let response = send(&forebay, passed("/"));
    for _ in 0..2 {
        drop(second.request().await);
    }
    assert_eq!(response.await.unwrap().status(), 502);
    let response = send(&forebay, get("/"));
    second.request().await.answer(with_status(503, ""));
    third.request().await.answer(with_status(404, ""));
    assert_eq!(response.await.unwrap().status(), 404);
    let response = send(&forebay, passed("/"));
    let exchange = second.request().await;
    pause();
    let response = bounded(response).await.unwrap();
    resume();
    assert_eq!(response.status(), 504);
    drop(exchange);

    let after = [
        (to(refused, "not_opened"), 1.0),
        (times(refused), 0.0),
        (up(refused), 0.0),
        (to(second.address(), "2xx"), 1.0),
        (to(second.address(), "broken"), 2.0),
        (to(second.address(), "5xx"), 1.0),
        (to(second.address(), "timeout"), 1.0),
        (times(second.address()), 2.0),
        (up(second.address()), 1.0),
        (to(third.address(), "4xx"), 1.0),
        (times(third.address()), 1.0),
    ];
    let after: Vec<_> = after
        .iter()
        .map(|(name, value)| (&name[..], *value))
        .collect();
    check(&forebay, &after).await;

    // What is counted of an address is not of the route that names it.
    let other = format!(
        "[[route]]\npath = \"/other\"\nupstream = \"{}\"\n",
        second.address()
    );
    forebay.reload(&with_metrics(&other));
    let metrics = metrics(&forebay).await;
    assert_eq!(metrics.get(&to(second.address(), "2xx")), Some(1.0));
    for address in [refused, third.address()] {
        let address = format!("\"{address}\"");
        let series = metrics.series(|series| series.contains(&address));
        assert_eq!(series.len(), 0, "{series:?}");
    }
}

/// Sends the head of a POST with this line and with a part of the body.
async fn post(forebay: &Forebay, line: &str, body: &str) -> TcpStream {
    let mut client = TcpStream::connect(forebay.address()).await.unwrap();
    let request = format!("POST / HTTP/1.1\r\nhost: www.example.com\r\n{line}\r\n\r\n{body}");
    client.write_all(request.as_bytes()).await.unwrap();
    client
}

/// The first line of the next response.
async fn status_line(client: &mut TcpStream) -> String {
    let mut line = String::new();
    let mut client = BufReader::new(client);
    bounded(client.read_line(&mut line)).await.unwrap();
    line.trim_end().to_owned()
}

#[tokio::test]
async fn a_body_that_the_client_does_not_send_is_no_failure_of_the_address() {
    const LENGTH: &str = "content-length: 1000";
    let mut origin = RawOrigin::start().await;
    let forebay = start(&with_metrics(&route_to(origin.address()))).await;
    let address = origin.address();
    let of_address = |series: &str| series.starts_with("forebay_upstream_requests_total");
    let status =
        |status: &str| format!("requests_total{{route=\"*\",cache=\"pass\",status=\"{status}\"}}");

    let client = post(&forebay, LENGTH, "abc").await;
    let _first = origin.request().await;
    drop(client);
    is_told(&forebay, &status("none"), 1.0).await;
    check(&forebay, &[(&status("5xx"), 0.0)]).await;
    // The last line of a request, by its status and its error.
    let check_logged = |status: &str, error: &str| {
        let logged = log::lines().pop().unwrap();
        assert!(logged.contains(&format!(" status={status} ")), "{logged}");
        assert!(logged.ends_with(&format!(" error=\"{error}\"")), "{logged}");
    };
    check_logged("\"none\"", "client-left");

    let mut client = post(&forebay, "transfer-encoding: chunked", "3\r\nabc\r\n").await;
    let _second = origin.request().await;
    client.write_all(b"x\r\n").await.unwrap();
    assert_eq!(status_line(&mut client).await, "HTTP/1.1 502 Bad Gateway");
    check_logged("502", "client-bad-body");
    check(&forebay, &[(&status("5xx"), 1.0)]).await;

    let mut client = post(&forebay, LENGTH, "abc").await;
    let _third = origin.request().await;
    pause();
    let line = status_line(&mut client).await;
    resume();
    assert_eq!(line, "HTTP/1.1 504 Gateway Timeout");
    check_logged("504", "client-timeout");
    check(&forebay, &[(&status("5xx"), 2.0), (&status("none"), 1.0)]).await;
    let metrics = metrics(&forebay).await;
    for series in metrics.series(of_address) {
        assert_eq!(metrics.0[series], 0.0, "{series}");
    }

    // The address fails while the client has more to send, and when it has sent all.
    let mut client = post(&forebay, LENGTH, "abc").await;
    origin.request().await.close().await;
    assert_eq!(status_line(&mut client).await, "HTTP/1.1 502 Bad Gateway");
    let mut client = post(&forebay, "content-length: 3", "abc").await;
    let _last = origin.request().await;
    pause();
    let line = status_line(&mut client).await;
    resume();
    assert_eq!(line, "HTTP/1.1 504 Gateway Timeout");
    let result = |result: &str| {
        format!("upstream_requests_total{{address=\"{address}\",result=\"{result}\"}}")
    };
    let expected = [
        (&result("broken")[..], 1.0),
        (&result("timeout"), 1.0),
        (&status("5xx"), 4.0),
    ];
    check(&forebay, &expected).await;
}

#[tokio::test]
async fn a_probe_is_told_for_each_address_and_upstream_and_is_no_request() {
    let mut first = RawOrigin::start().await;
    let (_socket, refused) = no_upstream();
    let address = first.address();
    let upstream = |name: &str, address: &str| {
        format!(
            "[upstream.{name}]\naddress = \"{address}\"\nbackup = \"{refused}\"\n\
             probe = \"/{name}\"\nprobe_host = \"www.example.com\"\n"
        )
    };
    let route = |path: &str, upstream: &str| {
        format!("[[route]]\npath = \"{path}\"\nupstream = \"{upstream}\"\n")
    };
    // Two routes share an upstream, and those of the last two have no probe. No
    // route names `unused`.
    let routes = [
        upstream("health", &address.to_string()),
        upstream("other", &address.to_string()),
        upstream("unused", "192.0.2.10:8080"),
        format!("[upstream.plain]\naddress = \"{refused}\"\n"),
        route("/a", "health"),
        route("/b", "health"),
        route("/c", "other"),
        route("/d", "plain"),
        route("/e", &refused.to_string()),
    ];
    let routes = with_metrics(&routes.concat());
    let forebay = start(&routes).await;
    let passes = |address: SocketAddr, upstream: &str| {
        format!("probe_passed{{address=\"{address}\",upstream=\"{upstream}\"}}")
    };
    let of_first = ["health", "other"].map(|upstream| passes(address, upstream));
    for upstream in ["health", "other"] {
        is_told(&forebay, &passes(refused, upstream), 0.0).await;
    }
    check(&forebay, &[(&of_first[0], 1.0), (&of_first[1], 1.0)]).await;
    for _ in 0..2 {
        for _ in 0..2 {
            let probe = first.request().await;
            let status = match probe.line.as_str() {
                "GET /health HTTP/1.1" => 200,
                "GET /other HTTP/1.1" => 503,
                line => panic!("the origin got {line}"),
            };
            probe.send(&format!("HTTP/1.1 {status} a\r\n\r\n")).await;
            probe.closed().await;
        }
        move_time(10).await;
    }
    is_told(&forebay, &of_first[1], 0.0).await;
    let metrics = metrics(&forebay).await;
    assert_eq!(metrics.get(&of_first[0]), Some(1.0));
    let up = format!("address_up{{address=\"{address}\"}}");
    assert_eq!(metrics.get(&up), Some(1.0));
    assert_eq!(metrics.series(|name| name.contains("probe")).len(), 4);
    let of_unused = metrics.series(|name| name.contains("unused") || name.contains("192.0.2.10"));
    assert!(of_unused.is_empty(), "{of_unused:?}");
    let requests = |series: &&str| series.starts_with("forebay_upstream_requests_total");
    let of_requests = metrics
        .0
        .iter()
        .filter(|(series, _)| requests(&series.as_str()));
    assert_eq!(of_requests.map(|(_, value)| value).sum::<f64>(), 0.0);
}

#[tokio::test]
async fn the_store_says_what_it_has_and_what_it_removed_for_room() {
    let mut origin = Origin::start().await;
    let forebay = start(&with_metrics(&route_to(origin.address()))).await;
    check(
        &forebay,
        &[
            ("store_objects", 0.0),
            ("store_bytes", 0.0),
            ("store_size_bytes", 20_000_000.0),
            ("store_evicted_objects_total", 0.0),
            ("store_refused_responses_total", 0.0),
            (r#"store_errors_total{kind="read"}"#, 0.0),
            (r#"store_errors_total{kind="write"}"#, 0.0),
        ],
    )
    .await;
    store(&forebay, &mut origin, fresh(&TEXT)).await;
    let mut client = Client::connect(forebay.address()).await;
    let other = exchange(&mut client, &mut origin, get("/other"), fresh(&TEXT)).await;
    status_and_text(other).await;
    forebay.no_fetch_runs().await;
    let files = object_files(forebay.dir.path());
    let sizes = files.iter().map(|file| file.metadata().unwrap().len());
    let size = sizes.sum::<u64>() as f64;
    check(&forebay, &[("store_objects", 2.0), ("store_bytes", size)]).await;

    // The next start has no room for either.
    let Forebay { server, clock, dir } = forebay;
    server.shutdown().await;
    let routes = with_metrics(&route_to(origin.address()));
    let listen = "127.0.0.1:0".parse().unwrap();
    let started = try_start_with_size(listen, dir.path(), &clock, "1kB", &routes).await;
    let server = started.unwrap();
    let forebay = Forebay { server, clock, dir };
    check(
        &forebay,
        &[
            ("store_objects", 0.0),
            ("store_bytes", 0.0),
            ("store_size_bytes", 1000.0),
            ("store_evicted_objects_total", 2.0),
        ],
    )
    .await;
}

/// Three routes to `origin`, for `/a`, `/b` and the rest, with these quotas, of which
/// the first two routes name the one of this name.
fn with_quota(quotas: &str, name: &str, origin: &Origin) -> String {
    let upstream = origin.address();
    let route = |path| format!("[[route]]\npath = \"{path}\"\nupstream = \"{upstream}\"\n");
    let quota = format!("quota = \"{name}\"\n");
    let (a, b, rest) = (route("/a"), route("/b"), route("/"));
    with_metrics(&format!("{quotas}{a}{quota}{b}{quota}{rest}"))
}

#[tokio::test]
async fn a_quota_is_told_with_what_counts_to_it_from_the_start() {
    let mut origin = Origin::start().await;
    let quotas = "[quota.spare]\nsize = \"1MB\"\n\
                  [quota.sites]\nsize = \"2MB\"\nmax_object = \"5kB\"\n";
    let forebay = start(&with_quota(quotas, "sites", &origin)).await;
    let bytes = r#"quota_bytes{quota="sites"}"#;
    let size = r#"quota_size_bytes{quota="sites"}"#;
    check(&forebay, &[(bytes, 0.0), (size, 2_000_000.0)]).await;
    let told = metrics(&forebay).await;
    let of_quotas = told.series(|series| series.contains("quota"));
    assert_eq!(of_quotas.len(), 2, "none of the one that no route names");

    let mut client = Client::connect(forebay.address()).await;
    let large: &'static str = "a".repeat(6000).leak();
    for (uri, body) in [("/a", "a"), ("/b", "b"), ("/c", "c"), ("/a/large", large)] {
        let sent = exchange(&mut client, &mut origin, get(uri), fresh(body)).await;
        assert_eq!(status_and_text(sent).await.1, body);
    }
    forebay.no_fetch_runs().await;
    let lengths = object_files(forebay.dir.path()).into_iter();
    let lengths = lengths.map(|file| file.metadata().unwrap().len());
    let (large, small): (Vec<_>, Vec<_>) = lengths.partition(|&length| length > 6000);
    // The three have a path of one length, and a body too.
    assert!(large.len() == 1 && small.len() == 3);
    let (large, small) = (large[0] as f64, small[0] as f64);
    check(&forebay, &[(bytes, 2.0 * small)]).await;

    // It holds at once for what is stored.
    let quotas = "[quota.sites]\nsize = \"1MB\"\n";
    forebay.reload(&with_quota(quotas, "sites", &origin));
    let expected = [(bytes, 2.0 * small + large), (size, 1_000_000.0)];
    check(&forebay, &expected).await;

    let quotas = "[quota.other]\nsize = \"1MB\"\n";
    let routes = with_quota(quotas, "other", &origin);
    forebay.reload(&routes);
    let of_other = r#"quota_bytes{quota="other"}"#;
    check(&forebay, &[(of_other, 0.0), ("store_objects", 4.0)]).await;
    assert_eq!(metrics(&forebay).await.get(bytes), None);
    let hit = client.send(get("/a")).await;
    status_and_text(hit).await;
    check(&forebay, &[(of_other, small)]).await;
    let forebay = forebay.restart(&routes).await;
    check(&forebay, &[(of_other, 2.0 * small + large)]).await;
}

#[tokio::test]
async fn quotas_that_are_too_large_are_scaled_down_which_the_log_says_each_time() {
    let origin = Origin::start().await;
    let quotas = |sites, other| {
        format!("[quota.sites]\nsize = \"{sites}\"\n[quota.other]\nsize = \"{other}\"\n")
    };
    let other = format!(
        "[[route]]\nhost = \"b.example.com\"\nupstream = \"{}\"\nquota = \"other\"\n",
        origin.address()
    );
    let config =
        |sites, other_size| with_quota(&quotas(sites, other_size), "sites", &origin) + &other;
    let said = || {
        let lines = log::lines().into_iter();
        let is_of_quotas = |line: &String| line.contains("the quotas are together");
        lines.filter(is_of_quotas).collect::<Vec<_>>()
    };
    let sites = r#"quota_size_bytes{quota="sites"}"#;
    let of_other = r#"quota_size_bytes{quota="other"}"#;
    let forebay = start(&config("30MB", "10MB")).await;
    let scaled = [(sites, 12_000_000.0), (of_other, 4_000_000.0)];
    check(&forebay, &scaled).await;
    let line = " WARN forebay::quota: the quotas are together larger than 80% of the cache, \
                and each is scaled down sum=40000000 most=16000000";
    assert_eq!(said().len(), 1);
    assert!(said()[0].ends_with(line), "{}", said()[0]);

    forebay.reload(&config("12MB", "4MB"));
    check(&forebay, &scaled).await;
    assert_eq!(said().len(), 1, "they fit");
    forebay.reload(&config("12MB", "12MB"));
    check(&forebay, &[(sites, 8_000_000.0), (of_other, 8_000_000.0)]).await;
    assert_eq!(said().len(), 2);
}

#[tokio::test]
async fn an_object_that_a_start_cannot_read_is_an_error_of_the_store() {
    let mut origin = Origin::start().await;
    let routes = with_metrics(&route_to(origin.address()));
    let forebay = start(&routes).await;
    store(&forebay, &mut origin, fresh("stored")).await;
    let file = object_files(forebay.dir.path()).remove(0);
    fs::set_permissions(&file, Permissions::from_mode(0o000)).unwrap();
    if File::open(&file).is_ok() {
        eprintln!("nothing is checked: this user may read every file");
        return;
    }
    let forebay = forebay.restart(&routes).await;
    let expected = [
        ("store_objects", 0.0),
        (r#"store_errors_total{kind="read"}"#, 1.0),
        (r#"store_errors_total{kind="write"}"#, 0.0),
    ];
    check(&forebay, &expected).await;
}

#[tokio::test]
async fn a_file_that_cannot_be_written_or_read_is_an_error_of_the_store() {
    let mut origin = Origin::start().await;
    let forebay = start(&with_metrics(&route_to(origin.address()))).await;
    store(&forebay, &mut origin, fresh("stored")).await;
    let read = r#"store_errors_total{kind="read"}"#;
    let write = r#"store_errors_total{kind="write"}"#;
    let mut client = Client::connect(forebay.address()).await;
    // The first who reads a damaged file removes it.
    fs::write(&object_files(forebay.dir.path())[0], "").unwrap();
    let sent = exchange(&mut client, &mut origin, get("/"), fresh("stored")).await;
    assert_eq!(status_and_text(sent).await.1, "stored");
    forebay.no_fetch_runs().await;
    check(&forebay, &[(read, 1.0), (write, 0.0)]).await;

    let tmp = forebay.dir.path().join("tmp");
    fs::remove_dir(&tmp).unwrap();
    let sent = exchange(&mut client, &mut origin, get("/other"), fresh("other")).await;
    assert_eq!(status_and_text(sent).await.1, "other");
    check(&forebay, &[(read, 1.0), (write, 1.0)]).await;

    fs::create_dir(tmp).unwrap();
    // A directory in the place of a file can be neither read nor replaced.
    let file = object_files(forebay.dir.path()).remove(0);
    fs::remove_file(&file).unwrap();
    fs::create_dir(&file).unwrap();
    let sent = exchange(&mut client, &mut origin, get("/"), fresh("new")).await;
    assert_eq!(status_and_text(sent).await.1, "new");
    forebay.no_fetch_runs().await;
    // The request looks for the object, and so does the fetch that it starts.
    check(&forebay, &[(read, 3.0), (write, 2.0)]).await;
}

#[tokio::test]
async fn a_fetch_is_told_while_it_runs_and_then_that_its_response_was_not_stored() {
    let mut origin = Origin::start().await;
    let routes = with_metrics(&route_to(origin.address()));
    let (_token, config) = with_token("made-up", &routes);
    let forebay = start(&config).await;
    let idle = [("fetches", 0.0), ("unstored_entries", 0.0)];
    check(&forebay, &idle).await;
    let [a, b] = ["/a", "/b"].map(|uri| send_all(&forebay, [get(uri)]));
    let waiting = [a.await.remove(0), b.await.remove(0)];
    let exchanges = [origin.request().await, origin.request().await];
    check(&forebay, &[("fetches", 2.0), ("unstored_entries", 0.0)]).await;
    for exchange in exchanges {
        exchange.answer(response(200, &[("cache-control", "no-store")], b"text"));
    }
    for waiting in waiting {
        let got = status_and_text(waiting.await.unwrap()).await;
        assert_eq!(got.1, "text");
    }
    forebay.no_fetch_runs().await;
    check(&forebay, &[("fetches", 0.0), ("unstored_entries", 2.0)]).await;
    for uri in ["/a", "/b"] {
        let purge = purge_with(uri, &["Bearer made-up"]);
        let purged = Client::connect(forebay.address()).await.send(purge).await;
        assert_eq!(purged.status(), StatusCode::NO_CONTENT);
    }
    check(&forebay, &idle).await;
}

#[tokio::test]
async fn a_websocket_is_told_until_it_is_closed() {
    let (listener, address) = listen().await;
    let forebay = start(&with_metrics(&route_to(address))).await;
    check(&forebay, &[("websockets", 0.0)]).await;
    let (client, origin) = joined(&forebay, &listener).await;
    check(&forebay, &[("websockets", 1.0)]).await;
    let _others = joined(&forebay, &listener).await;
    check(&forebay, &[("websockets", 2.0)]).await;
    drop(client);
    origin.closed().await;
    is_told(&forebay, "websockets", 1.0).await;
}

#[tokio::test]
async fn the_forms_that_are_made_and_those_that_cannot_be_are_told() {
    let mut origin = Origin::start().await;
    let forebay = start(&with_metrics(&route_to(origin.address()))).await;
    let identity = r#"forms_made_total{coding="identity"}"#;
    let brotli = r#"forms_made_total{coding="br"}"#;
    let nothing = [(identity, 0.0), (brotli, 0.0), ("forms_failed_total", 0.0)];
    check(&forebay, &nothing).await;
    let gzipped = [
        ("cache-control", "max-age=60"),
        ("content-type", "text/html"),
        ("content-encoding", "gzip"),
    ];
    let other = gzip(&TEXT.repeat(2));
    for (lines, body, expected) in [
        (&gzipped[..], gzip(&TEXT), [1.0, 1.0, 0.0]),
        (&gzipped[..2], TEXT.as_bytes().to_vec(), [1.0, 2.0, 0.0]),
        (&gzipped, b"no gzip".to_vec(), [1.0, 2.0, 1.0]),
        (&gzipped, other, [2.0, 3.0, 1.0]),
    ] {
        forebay.clock.advance(60);
        let mut client = Client::connect(forebay.address()).await;
        let answer = response(200, lines, &body);
        let stored = exchange(&mut client, &mut origin, asks(&[GZIP]), answer).await;
        assert_eq!(client::body(stored).await.unwrap(), body);
        forebay.no_fetch_runs().await;
        in_time(forebay.server.forms_are_made()).await;
        let [made, compressed, failed] = expected;
        let expected = [
            (identity, made),
            (brotli, compressed),
            ("forms_failed_total", failed),
            ("forms_queued", 0.0),
        ];
        check(&forebay, &expected).await;
    }
}
