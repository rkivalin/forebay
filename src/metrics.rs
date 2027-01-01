//! What forebay counts of its work, and the text that tells it.

use std::{
    collections::BTreeMap,
    fmt::{Display, Write},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use http_body_util::Full;
use hyper::{
    Method, Request, Response, StatusCode,
    body::Bytes,
    header::{self, HeaderValue},
};

use crate::{
    fetch::{Fetcher, NoResponse},
    forms::Queue,
    store::Store,
    upstream::Upstreams,
    websocket::WebSockets,
};

/// The path where the metrics are.
const PATH: &str = "/metrics";

/// The text format of Prometheus, with its version.
const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// The bounds of the buckets of every histogram, in milliseconds. A bound is in
/// its bucket.
const BOUNDS: [u64; 12] = [
    5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 15_000, 60_000,
];

/// The classes of a status.
const CLASSES: [&str; 5] = ["1xx", "2xx", "3xx", "4xx", "5xx"];

/// What a label says where the log says nothing.
const NONE: &str = "none";

/// What the cache did with a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheResult {
    Hit,
    Stale,
    Revalidated,
    Miss,
    Pass,
    Purged,
}

impl CacheResult {
    const ALL: [Self; 6] = [
        Self::Hit,
        Self::Stale,
        Self::Revalidated,
        Self::Miss,
        Self::Pass,
        Self::Purged,
    ];

    /// The name that it has in the log and in the metrics.
    pub fn name(self) -> &'static str {
        match self {
            Self::Hit => "hit",
            Self::Stale => "stale",
            Self::Revalidated => "revalidated",
            Self::Miss => "miss",
            Self::Pass => "pass",
            Self::Purged => "purged",
        }
    }
}

/// A number that only grows. Any number of threads can add to it at once.
#[derive(Default)]
pub struct Counter(AtomicU64);

impl Counter {
    pub fn add(&self, number: u64) {
        self.0.fetch_add(number, Ordering::Relaxed);
    }

    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// How often something took how long.
#[derive(Default)]
struct Histogram {
    /// One for each of [`BOUNDS`], with what is above the bound before it, and one
    /// for what is above the last.
    buckets: [Counter; BOUNDS.len() + 1],
    microseconds: Counter,
}

impl Histogram {
    fn count(&self, took: Duration) {
        let is_above = |&bound: &u64| took > Duration::from_millis(bound);
        self.buckets[BOUNDS.partition_point(is_above)].add(1);
        self.microseconds.add(took.as_micros() as u64);
    }
}

/// What is counted of the requests of a route.
#[derive(Default)]
pub struct RouteCounts {
    /// In the order of [`CacheResult`], and then those with which the cache did
    /// nothing.
    by_cache: [CacheCounts; CacheResult::ALL.len() + 1],
}

/// The same of those with which the cache did one thing.
#[derive(Default)]
struct CacheCounts {
    by_class: [Counter; CLASSES.len()],
    without_head: Counter,
    durations: Histogram,
    body_bytes: Counter,
}

impl CacheCounts {
    fn is_empty(&self) -> bool {
        let mut requests = self.by_class.iter().chain([&self.without_head]);
        requests.all(|requests| requests.get() == 0)
    }
}

impl RouteCounts {
    /// Counts a request whose response has this status, and has its head this long
    /// after that of the request came.
    pub fn count(&self, cache: Option<CacheResult>, status: StatusCode, took: Duration) {
        let counts = self.of(cache);
        counts.by_class[class(status)].add(1);
        counts.durations.count(took);
    }

    /// Counts a request whose client was gone before its response had a head.
    pub fn count_without_head(&self, cache: Option<CacheResult>) {
        self.of(cache).without_head.add(1);
    }

    /// Counts bytes of a body on their way to the client.
    pub fn count_body(&self, cache: Option<CacheResult>, bytes: usize) {
        self.of(cache).body_bytes.add(bytes as u64);
    }

    fn of(&self, cache: Option<CacheResult>) -> &CacheCounts {
        &self.by_cache[cache.map_or(CacheResult::ALL.len(), |cache| cache as usize)]
    }
}

/// The position of the class of a status in [`CLASSES`]. A status that is in none
/// counts as an error of the server, as RFC 9110 §15 has it.
fn class(status: StatusCode) -> usize {
    let class = usize::from(status.as_u16() / 100);
    class.min(CLASSES.len()) - 1
}

/// What is counted of each route. Those with the same label share it.
#[derive(Default)]
pub struct Routes(Vec<(String, Arc<RouteCounts>)>);

impl Routes {
    /// Routes with these labels. One whose label `known` has goes on with what is
    /// counted there.
    pub fn new(labels: impl IntoIterator<Item = String>, known: &Self) -> Self {
        let mut routes = Self::default();
        for label in labels {
            let counts = routes.find(&label).or_else(|| known.find(&label));
            routes.0.push((label, counts.unwrap_or_default()));
        }
        routes
    }

    fn find(&self, label: &str) -> Option<Arc<RouteCounts>> {
        let found = self.0.iter().find(|(known, _)| known == label);
        found.map(|(_, counts)| counts.clone())
    }

    /// What is counted of the route at this place.
    pub fn counts(&self, at: usize) -> &Arc<RouteCounts> {
        &self.0[at].1
    }
}

/// What is counted of the requests to an address.
#[derive(Default)]
pub struct AddressCounts {
    by_class: [Counter; CLASSES.len()],
    not_opened: Counter,
    timeout: Counter,
    broken: Counter,
    /// Those that got a response.
    durations: Histogram,
}

impl AddressCounts {
    /// Counts a request that was sent, or was to be, with the status of its response
    /// or why it got none. It took this long until that was known. One that got none
    /// as its client did not send the body says nothing of the address.
    pub fn count(&self, result: Result<StatusCode, NoResponse>, took: Duration) {
        let requests = match result {
            Ok(status) => {
                self.durations.count(took);
                &self.by_class[class(status)]
            }
            Err(NoResponse::NotOpened | NoResponse::NotOpenedInTime) => &self.not_opened,
            Err(NoResponse::NotInTime) => &self.timeout,
            Err(
                NoResponse::Broken
                | NoResponse::UnreadableHead
                | NoResponse::SwitchedProtocol
                | NoResponse::UnknownCoding,
            ) => &self.broken,
            Err(
                NoResponse::ClientLeft | NoResponse::UnreadableBody | NoResponse::ClientStoodStill,
            ) => return,
        };
        requests.add(1);
    }

    /// Each result by its name.
    fn results(&self) -> impl Iterator<Item = (&'static str, &Counter)> {
        CLASSES.into_iter().zip(&self.by_class).chain([
            ("not_opened", &self.not_opened),
            ("timeout", &self.timeout),
            ("broken", &self.broken),
        ])
    }
}

/// What a store has counted since it was opened.
#[derive(Default)]
pub struct StoreCounts {
    /// The objects that were removed to make room.
    pub evicted: Counter,
    /// The responses that were not stored for lack of room.
    pub refused: Counter,
    /// The times that an object could not be read.
    pub not_read: Counter,
    /// The times that a file could not be written or get its name, or an object
    /// could not be removed.
    pub not_written: Counter,
}

/// What the jobs that make forms have counted.
#[derive(Default)]
pub struct FormCounts {
    /// The identity forms that it made.
    pub identity: Counter,
    /// The Brotli forms that it made.
    pub brotli: Counter,
    /// The forms that could not be made.
    pub failed: Counter,
}

/// The metrics as text. Each method adds some of them.
#[derive(Default)]
pub struct Text(String);

impl Text {
    pub fn end(self) -> String {
        self.0
    }

    /// The requests of clients, with those that no route took in `unrouted`. There
    /// is nothing of a route and of what the cache did before the first such
    /// request.
    pub fn requests(mut self, routes: &Routes, unrouted: &RouteCounts) -> Self {
        let counts = routes.0.iter();
        let counts = counts.map(|(label, counts)| (label.as_str(), &**counts));
        let by_label: BTreeMap<_, _> = counts.chain([("", unrouted)]).collect();
        let all = || {
            by_label.iter().flat_map(|(&route, counts)| {
                let caches = CacheResult::ALL.map(CacheResult::name).into_iter();
                let counts = caches.chain([NONE]).zip(&counts.by_cache);
                let counts = counts.filter(|(_, counts)| !counts.is_empty());
                counts.map(move |(cache, counts)| ([("route", route), ("cache", cache)], counts))
            })
        };
        let mut family = self.family(
            "forebay_requests_total",
            "counter",
            "Requests of clients, by the class of the status of their response.",
        );
        for ([route, cache], counts) in all() {
            for (class, requests) in CLASSES.iter().zip(&counts.by_class) {
                family.sample(&[route, cache, ("status", class)], requests.get());
            }
            let without_head = counts.without_head.get();
            family.sample(&[route, cache, ("status", NONE)], without_head);
        }
        let mut family = self.family(
            "forebay_request_duration_seconds",
            "histogram",
            "Time from the head of a request to the head of its response.",
        );
        for (labels, counts) in all() {
            family.histogram(&labels, &counts.durations);
        }
        let mut family = self.family(
            "forebay_response_body_bytes_total",
            "counter",
            "Bytes of the bodies that were sent to clients.",
        );
        for (labels, counts) in all() {
            family.sample(&labels, counts.body_bytes.get());
        }
        self
    }

    /// The addresses of the upstreams, and what is found out about them.
    pub fn addresses(mut self, upstreams: &Upstreams) -> Self {
        let addresses = upstreams.addresses();
        let addresses: BTreeMap<_, _> = addresses
            .map(|address| (address.authority().as_str(), address))
            .collect();
        let mut family = self.family(
            "forebay_upstream_requests_total",
            "counter",
            "Requests to an address of an upstream, by what came of them.",
        );
        for (name, address) in &addresses {
            for (result, requests) in address.counts.results() {
                family.sample(&[("address", name), ("result", result)], requests.get());
            }
        }
        let mut family = self.family(
            "forebay_upstream_duration_seconds",
            "histogram",
            "Time from the begin of a request to an address to the head of its response.",
        );
        for (name, address) in &addresses {
            family.histogram(&[("address", name)], &address.counts.durations);
        }
        let mut family = self.family(
            "forebay_address_up",
            "gauge",
            "Whether an address is up: 0 while connections to it do not open.",
        );
        for (name, address) in &addresses {
            let is_up = address.period().is_some();
            family.sample(&[("address", name)], u8::from(is_up));
        }

        let probes = upstreams.probes();
        let probes: BTreeMap<_, _> = probes
            .map(|(address, upstream, is_passed)| {
                ((address.authority().as_str(), upstream), is_passed)
            })
            .collect();
        let mut family = self.family(
            "forebay_probe_passed",
            "gauge",
            "Whether the probe of an upstream lets its routes ask an address.",
        );
        for ((address, upstream), is_passed) in probes {
            let labels = [("address", address), ("upstream", upstream)];
            family.sample(&labels, u8::from(is_passed));
        }
        self
    }

    /// What the store has, and what it has counted.
    pub fn store(mut self, store: &Store) -> Self {
        let counts = store.counts();
        let (objects, bytes) = store.count_and_size();
        for (name, help, value) in [
            (
                "forebay_store_objects",
                "Objects in the store.",
                objects as u64,
            ),
            (
                "forebay_store_bytes",
                "Bytes of the files of these objects.",
                bytes,
            ),
            (
                "forebay_store_size_bytes",
                "Bytes that these files may have before room is made.",
                store.size(),
            ),
        ] {
            self.single(name, "gauge", help, value);
        }
        let mut quotas = store.quota_sizes();
        quotas.sort_unstable();
        let mut family = self.family(
            "forebay_quota_bytes",
            "gauge",
            "Bytes of the files that count to a quota.",
        );
        for (name, bytes, _) in &quotas {
            family.sample(&[("quota", name)], bytes);
        }
        let mut family = self.family(
            "forebay_quota_size_bytes",
            "gauge",
            "Bytes that the files of a quota may have before they compete for room.",
        );
        for (name, _, size) in &quotas {
            family.sample(&[("quota", name)], size);
        }
        self.single(
            "forebay_store_evicted_objects_total",
            "counter",
            "Objects that were removed to make room.",
            counts.evicted.get(),
        );
        self.single(
            "forebay_store_refused_responses_total",
            "counter",
            "Responses that were not stored for lack of room.",
            counts.refused.get(),
        );
        let mut family = self.family(
            "forebay_store_errors_total",
            "counter",
            "Failures to read an object, and to write a file or remove an object.",
        );
        family.sample(&[("kind", "read")], counts.not_read.get());
        family.sample(&[("kind", "write")], counts.not_written.get());
        self
    }

    /// What runs beside the requests, and what is remembered of the responses.
    pub fn in_work(mut self, fetcher: &Fetcher, websockets: &WebSockets) -> Self {
        for (name, help, value) in [
            ("forebay_fetches", "Fetches that run.", fetcher.running()),
            (
                "forebay_websockets",
                "Connections of clients that carry a WebSocket.",
                websockets.count(),
            ),
            (
                "forebay_unstored_entries",
                "Responses that were not stored and are remembered.",
                fetcher.remembered(),
            ),
        ] {
            self.single(name, "gauge", help, value as u64);
        }
        self
    }

    /// The forms that forebay makes itself.
    pub fn forms(mut self, queue: &Queue) -> Self {
        let counts = queue.counts();
        self.single(
            "forebay_forms_queued",
            "gauge",
            "Objects that wait for a form.",
            queue.count() as u64,
        );
        let mut family = self.family(
            "forebay_forms_made_total",
            "counter",
            "Forms that forebay made for the objects.",
        );
        family.sample(&[("coding", "identity")], counts.identity.get());
        family.sample(&[("coding", "br")], counts.brotli.get());
        self.single(
            "forebay_forms_failed_total",
            "counter",
            "Forms that could not be made.",
            counts.failed.get(),
        );
        self
    }

    /// The version of forebay.
    pub fn build_info(mut self, version: &str) -> Self {
        let name = "forebay_build_info";
        let mut family = self.family(name, "gauge", "The version of forebay. Always 1.");
        family.sample(&[("version", version)], 1);
        self
    }

    /// A metric without labels.
    fn single(&mut self, name: &'static str, kind: &str, help: &str, value: u64) {
        self.family(name, kind, help).sample(&[], value);
    }

    fn family(&mut self, name: &'static str, kind: &str, help: &str) -> Family<'_> {
        self.write(format_args!("# HELP {name} {help}\n# TYPE {name} {kind}\n"));
        Family { text: self, name }
    }

    fn write(&mut self, text: impl Display) {
        write!(self.0, "{text}").expect("a text takes everything");
    }
}

/// The metric whose series are written.
struct Family<'a> {
    text: &'a mut Text,
    name: &'static str,
}

/// A label with its value.
type Label<'a> = (&'static str, &'a str);

impl Family<'_> {
    fn sample(&mut self, labels: &[Label<'_>], value: impl Display) {
        self.write("", labels, None, value);
    }

    fn histogram(&mut self, labels: &[Label<'_>], histogram: &Histogram) {
        let mut count = 0;
        let bounds = BOUNDS.map(|bound| (bound as f64 / 1000.0).to_string());
        let bounds = bounds.iter().map(String::as_str).chain(["+Inf"]);
        for (bound, bucket) in bounds.zip(&histogram.buckets) {
            count += bucket.get();
            self.write("_bucket", labels, Some(("le", bound)), count);
        }
        let sum = histogram.microseconds.get() as f64 / 1e6;
        self.write("_sum", labels, None, sum);
        self.write("_count", labels, None, count);
    }

    fn write(
        &mut self,
        suffix: &str,
        labels: &[Label<'_>],
        last: Option<Label<'_>>,
        value: impl Display,
    ) {
        self.text.write(format_args!("{}{suffix}", self.name));
        let mut before = '{';
        for (name, value) in labels.iter().copied().chain(last) {
            let value = escaped(value);
            self.text.write(format_args!("{before}{name}=\"{value}\""));
            before = ',';
        }
        let end = if before == ',' { "}" } else { "" };
        self.text.write(format_args!("{end} {value}\n"));
    }
}

fn escaped(value: &str) -> String {
    let value = value.replace('\\', r"\\");
    value.replace('"', "\\\"").replace('\n', "\\n")
}

/// The response to a request on the listener of the metrics: what `metrics` gives
/// to a GET for them, and a 404 to any other.
pub fn respond<B>(request: &Request<B>, metrics: impl FnOnce() -> String) -> Response<Full<Bytes>> {
    let is_asked = request.method() == Method::GET && request.uri().path() == PATH;
    let (status, content_type, text) = if is_asked {
        (StatusCode::OK, CONTENT_TYPE, metrics())
    } else {
        let text = format!("only a GET for {PATH} is answered here\n");
        (StatusCode::NOT_FOUND, "text/plain; charset=utf-8", text)
    };
    let mut response = Response::new(text.into());
    *response.status_mut() = status;
    let content_type = HeaderValue::from_static(content_type);
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_TYPE, content_type);
    response
}

#[cfg(test)]
mod tests {
    use std::time::SystemTime;

    use hyper::HeaderMap;
    use tempfile::TempDir;

    use crate::{
        forms::next_form,
        index::QuotaGroup,
        policy::{Coding, Key, ObjectId, Times},
        store::Head,
    };

    use super::*;

    fn routes(labels: &[&str], known: &Routes) -> Routes {
        Routes::new(labels.iter().map(|&label| label.to_owned()), known)
    }

    #[test]
    fn the_requests_are_told_in_the_text_format() {
        let routes = routes(&["b", "/a\"b\\c\n"], &Routes::default());
        let (first, second) = (routes.counts(0), routes.counts(1));
        let ms = Duration::from_millis;
        let miss = Some(CacheResult::Miss);
        for took in [ms(5), ms(5) + Duration::from_micros(1), ms(60_000)] {
            first.count(miss, StatusCode::OK, took);
        }
        first.count(miss, StatusCode::BAD_GATEWAY, ms(60_001));
        first.count_body(miss, 7);
        first.count_body(miss, 5);
        second.count_without_head(None);
        let unrouted = RouteCounts::default();
        let text = Text::default().requests(&routes, &unrouted);
        let text = text.build_info("0.143").end();
        let expected = r#"# HELP forebay_requests_total Requests of clients, by the class of the status of their response.
# TYPE forebay_requests_total counter
forebay_requests_total{route="/a\"b\\c\n",cache="none",status="1xx"} 0
forebay_requests_total{route="/a\"b\\c\n",cache="none",status="2xx"} 0
forebay_requests_total{route="/a\"b\\c\n",cache="none",status="3xx"} 0
forebay_requests_total{route="/a\"b\\c\n",cache="none",status="4xx"} 0
forebay_requests_total{route="/a\"b\\c\n",cache="none",status="5xx"} 0
forebay_requests_total{route="/a\"b\\c\n",cache="none",status="none"} 1
forebay_requests_total{route="b",cache="miss",status="1xx"} 0
forebay_requests_total{route="b",cache="miss",status="2xx"} 3
forebay_requests_total{route="b",cache="miss",status="3xx"} 0
forebay_requests_total{route="b",cache="miss",status="4xx"} 0
forebay_requests_total{route="b",cache="miss",status="5xx"} 1
forebay_requests_total{route="b",cache="miss",status="none"} 0
# HELP forebay_request_duration_seconds Time from the head of a request to the head of its response.
# TYPE forebay_request_duration_seconds histogram
forebay_request_duration_seconds_bucket{route="/a\"b\\c\n",cache="none",le="0.005"} 0
forebay_request_duration_seconds_bucket{route="/a\"b\\c\n",cache="none",le="0.01"} 0
forebay_request_duration_seconds_bucket{route="/a\"b\\c\n",cache="none",le="0.025"} 0
forebay_request_duration_seconds_bucket{route="/a\"b\\c\n",cache="none",le="0.05"} 0
forebay_request_duration_seconds_bucket{route="/a\"b\\c\n",cache="none",le="0.1"} 0
forebay_request_duration_seconds_bucket{route="/a\"b\\c\n",cache="none",le="0.25"} 0
forebay_request_duration_seconds_bucket{route="/a\"b\\c\n",cache="none",le="0.5"} 0
forebay_request_duration_seconds_bucket{route="/a\"b\\c\n",cache="none",le="1"} 0
forebay_request_duration_seconds_bucket{route="/a\"b\\c\n",cache="none",le="2.5"} 0
forebay_request_duration_seconds_bucket{route="/a\"b\\c\n",cache="none",le="5"} 0
forebay_request_duration_seconds_bucket{route="/a\"b\\c\n",cache="none",le="15"} 0
forebay_request_duration_seconds_bucket{route="/a\"b\\c\n",cache="none",le="60"} 0
forebay_request_duration_seconds_bucket{route="/a\"b\\c\n",cache="none",le="+Inf"} 0
forebay_request_duration_seconds_sum{route="/a\"b\\c\n",cache="none"} 0
forebay_request_duration_seconds_count{route="/a\"b\\c\n",cache="none"} 0
forebay_request_duration_seconds_bucket{route="b",cache="miss",le="0.005"} 1
forebay_request_duration_seconds_bucket{route="b",cache="miss",le="0.01"} 2
forebay_request_duration_seconds_bucket{route="b",cache="miss",le="0.025"} 2
forebay_request_duration_seconds_bucket{route="b",cache="miss",le="0.05"} 2
forebay_request_duration_seconds_bucket{route="b",cache="miss",le="0.1"} 2
forebay_request_duration_seconds_bucket{route="b",cache="miss",le="0.25"} 2
forebay_request_duration_seconds_bucket{route="b",cache="miss",le="0.5"} 2
forebay_request_duration_seconds_bucket{route="b",cache="miss",le="1"} 2
forebay_request_duration_seconds_bucket{route="b",cache="miss",le="2.5"} 2
forebay_request_duration_seconds_bucket{route="b",cache="miss",le="5"} 2
forebay_request_duration_seconds_bucket{route="b",cache="miss",le="15"} 2
forebay_request_duration_seconds_bucket{route="b",cache="miss",le="60"} 3
forebay_request_duration_seconds_bucket{route="b",cache="miss",le="+Inf"} 4
forebay_request_duration_seconds_sum{route="b",cache="miss"} 120.011001
forebay_request_duration_seconds_count{route="b",cache="miss"} 4
# HELP forebay_response_body_bytes_total Bytes of the bodies that were sent to clients.
# TYPE forebay_response_body_bytes_total counter
forebay_response_body_bytes_total{route="/a\"b\\c\n",cache="none"} 0
forebay_response_body_bytes_total{route="b",cache="miss"} 12
# HELP forebay_build_info The version of forebay. Always 1.
# TYPE forebay_build_info gauge
forebay_build_info{version="0.143"} 1
"#;
        for (line, expected) in text.lines().zip(expected.lines()) {
            assert_eq!(line, expected);
        }
        assert_eq!(text, expected);
    }

    #[test]
    fn a_result_of_the_cache_is_counted_under_its_own_name() {
        for (at, cache) in CacheResult::ALL.into_iter().enumerate() {
            assert_eq!(cache as usize, at, "{cache:?}");
        }
    }

    #[test]
    fn a_status_is_of_one_of_five_classes() {
        for (status, expected) in [
            (100, "1xx"),
            (101, "1xx"),
            (200, "2xx"),
            (399, "3xx"),
            (404, "4xx"),
            (503, "5xx"),
            (600, "5xx"),
            (999, "5xx"),
        ] {
            let status = StatusCode::from_u16(status).unwrap();
            assert_eq!(CLASSES[class(status)], expected, "{status}");
        }
    }

    #[test]
    fn routes_with_the_same_label_share_what_is_counted() {
        let known = routes(&["a", "b", "a"], &Routes::default());
        assert!(Arc::ptr_eq(known.counts(0), known.counts(2)));
        assert!(!Arc::ptr_eq(known.counts(0), known.counts(1)));
        let changed = routes(&["c", "a"], &known);
        assert!(Arc::ptr_eq(changed.counts(1), known.counts(0)));
        let again = routes(&["b"], &changed);
        assert!(!Arc::ptr_eq(again.counts(0), known.counts(1)));
    }

    #[test]
    fn only_a_get_for_the_metrics_gets_them() {
        for (method, uri, status) in [
            (Method::GET, "/metrics", 200),
            (Method::GET, "/metrics?a=b", 200),
            (Method::GET, "http://www.example.com/metrics", 200),
            (Method::GET, "/", 404),
            (Method::GET, "/metrics/", 404),
            (Method::GET, "/a/metrics", 404),
            (Method::HEAD, "/metrics", 404),
            (Method::POST, "/metrics", 404),
        ] {
            let request = Request::builder().method(method).uri(uri);
            let request = request.body(()).unwrap();
            let response = respond(&request, || "the metrics".to_owned());
            assert_eq!(response.status(), status, "{request:?}");
            let content_type = &response.headers()[header::CONTENT_TYPE];
            assert_eq!(content_type == CONTENT_TYPE, status == 200);
        }
    }

    #[test]
    fn a_request_to_an_address_is_counted_by_what_came_of_it() {
        let counts = AddressCounts::default();
        for result in [
            Ok(StatusCode::SWITCHING_PROTOCOLS),
            Ok(StatusCode::OK),
            Ok(StatusCode::NOT_FOUND),
            Err(NoResponse::NotOpened),
            Err(NoResponse::NotOpenedInTime),
            Err(NoResponse::Broken),
            Err(NoResponse::UnreadableHead),
            Err(NoResponse::NotInTime),
            Err(NoResponse::SwitchedProtocol),
            Err(NoResponse::UnknownCoding),
        ] {
            counts.count(result, Duration::from_secs(1));
        }
        let results = counts
            .results()
            .map(|(name, requests)| (name, requests.get()));
        let expected = [
            ("1xx", 1),
            ("2xx", 1),
            ("3xx", 0),
            ("4xx", 1),
            ("5xx", 0),
            ("not_opened", 2),
            ("timeout", 1),
            ("broken", 4),
        ];
        assert_eq!(results.collect::<Vec<_>>(), expected);
        let with_time = counts.durations.buckets.iter().map(Counter::get);
        assert_eq!(with_time.sum::<u64>(), 3, "only a response has a time");
    }

    #[tokio::test]
    async fn the_objects_that_wait_for_a_form_are_told_while_they_do() {
        let dir = TempDir::new().unwrap();
        let (now, coding) = (SystemTime::now(), |_: &Head| Some(Coding::Identity));
        let opened = Store::open(dir.path(), u64::MAX, now, &[], |_| None, coding, next_form);
        let (store, _) = opened.unwrap();
        // No job takes them from here.
        let queue = Queue::default();
        let html = (header::CONTENT_TYPE, HeaderValue::from_static("text/html"));
        let later = now + Duration::from_secs(60);
        for path in ["/a", "/b"] {
            let head = Head {
                times: Times {
                    born: now,
                    fresh: later,
                    while_revalidate: later,
                    if_error: later,
                    keep: later,
                },
                status: StatusCode::OK,
                headers: HeaderMap::from_iter([html.clone()]),
            };
            let id = ObjectId::without_names(Key::new("www.example.com", path));
            let mut writer = store.write(&id, head, Coding::Identity).await.unwrap();
            writer.write(vec![b'a'; 1000].into()).await.unwrap();
            writer.end(now, QuotaGroup::default).await.unwrap();
            queue.add(&id, &store.read(&id).await.unwrap().unwrap());
        }
        let expected = r#"# HELP forebay_forms_queued Objects that wait for a form.
# TYPE forebay_forms_queued gauge
forebay_forms_queued 2
# HELP forebay_forms_made_total Forms that forebay made for the objects.
# TYPE forebay_forms_made_total counter
forebay_forms_made_total{coding="identity"} 0
forebay_forms_made_total{coding="br"} 0
# HELP forebay_forms_failed_total Forms that could not be made.
# TYPE forebay_forms_failed_total counter
forebay_forms_failed_total 0
"#;
        assert_eq!(Text::default().forms(&queue).end(), expected);
    }
}
