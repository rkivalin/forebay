//! The probes: what forebay asks an address by itself, to learn whether the server
//! there answers well.

use std::{
    io, mem,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use http_body_util::Empty;
use hyper::{
    Request, StatusCode,
    body::Bytes,
    client::conn::http1,
    header::{self, HeaderValue},
    http::uri::{Authority, PathAndQuery},
};
use hyper_util::rt::TokioIo;
use tokio::{
    net::TcpStream,
    sync::watch,
    task::JoinHandle,
    time::{Instant, sleep_until, timeout_at},
};

use crate::upstream::Address;

/// How often a probe is sent where the route does not say.
pub const INTERVAL: Duration = Duration::from_secs(10);

/// How often a probe is sent while the address fails it, where the interval is not
/// shorter.
const INTERVAL_WHILE_FAILING: Duration = Duration::from_secs(2);

/// How long the head of a response has to arrive, from when forebay begins to
/// connect.
const TIMEOUT: Duration = Duration::from_secs(5);

/// How many probes in a row that are not good make an address fail.
const IN_A_ROW: u32 = 2;

/// What a route says of its probe.
pub struct RouteProbe<'a> {
    pub target: &'a PathAndQuery,
    /// What every address gets as `Host`, or `None` where each gets its own.
    pub host: Option<HeaderValue>,
    pub interval: Duration,
}

/// What makes two probes the same one.
#[derive(PartialEq, Eq, Hash)]
pub struct ProbeId {
    address: Authority,
    /// In lower case.
    host: Vec<u8>,
    target: PathAndQuery,
}

impl ProbeId {
    pub fn new(address: &Authority, host: &HeaderValue, target: &PathAndQuery) -> Self {
        Self {
            address: address.clone(),
            host: host.as_bytes().to_ascii_lowercase(),
            target: target.clone(),
        }
    }
}

/// A probe of one address, and whether the address fails it.
pub struct Probe {
    address: Arc<Address>,
    host: HeaderValue,
    target: PathAndQuery,
    interval: watch::Sender<Duration>,
    /// The number of the period of the address in which it does not fail. 0 is
    /// none.
    passed_in: AtomicU64,
}

impl Probe {
    /// A probe that has not been sent. The address does not fail it, unless it is
    /// down: it needs a good one then when it is back.
    pub fn new(address: Arc<Address>, host: &HeaderValue, target: &PathAndQuery) -> Self {
        Self {
            passed_in: AtomicU64::new(address.period().unwrap_or(0)),
            address,
            host: host.clone(),
            target: target.clone(),
            interval: watch::Sender::new(INTERVAL),
        }
    }

    /// Whether the address does not fail it in this [period](Address::period).
    pub fn is_passed_in(&self, period: u64) -> bool {
        self.passed_in.load(Ordering::Acquire) == period
    }

    /// Has the address not fail it in this period, and in no other.
    pub fn pass(&self, period: u64) {
        self.passed_in.store(period, Ordering::Release);
    }

    /// Has the address fail it.
    pub fn fail(&self) {
        self.passed_in.store(0, Ordering::Release);
    }

    /// Has it sent, the first time at once, until what this gives is dropped.
    pub fn start(self: Arc<Self>) -> Probing {
        let probe = self.clone();
        Probing {
            probe: self,
            _task: AbortOnDrop(tokio::spawn(async move { probe.go_on().await })),
        }
    }

    /// Changes how often it is sent. The next one goes by it too.
    pub fn set_interval(&self, interval: Duration) {
        self.interval
            .send_if_modified(|current| mem::replace(current, interval) != interval);
    }

    #[cfg(test)]
    pub fn interval(&self) -> Duration {
        *self.interval.borrow()
    }

    /// Sends one after the other while the address is up.
    async fn go_on(&self) {
        let mut so_far = SoFar::default();
        loop {
            let period = self.address.is_up().await;
            let begin = Instant::now();
            let result = tokio::select! {
                result = self.send(self.address.look_up()) => result,
                () = self.address.is_down_since(period) => continue,
            };
            // It may have taken the address down itself.
            if self.address.period() != Some(period) {
                continue;
            }
            self.judge(result, period, &mut so_far);
            tokio::select! {
                () = self.is_due(begin, period) => {}
                () = self.address.is_down_since(period) => {}
            }
        }
    }

    /// Takes note of what became of one that was sent in this period, and logs what
    /// is new in that.
    fn judge(&self, sent: Sent, period: u64, so_far: &mut SoFar) {
        let address = self.address.authority();
        match sent {
            Sent::Good => {
                so_far.not_good = 0;
                so_far.is_told_unsent = false;
                self.pass(period);
                if mem::take(&mut so_far.told_in) == period {
                    tracing::info!("{address} is back by its probe for {}", self.what());
                }
            }
            Sent::NotGood(why) => {
                so_far.not_good += 1;
                so_far.is_told_unsent = false;
                if so_far.not_good >= IN_A_ROW || !self.is_passed_in(period) {
                    self.fail();
                    if mem::replace(&mut so_far.told_in, period) != period {
                        tracing::warn!("{address} fails its probe for {}: {why}", self.what());
                    }
                }
            }
            Sent::Not(why) => {
                if !mem::replace(&mut so_far.is_told_unsent, true) {
                    tracing::warn!("{address} gets no probe for {}: {why}", self.what());
                }
            }
        }
    }

    /// Returns when the next one is to be sent after the one that began then, in
    /// this period.
    async fn is_due(&self, begin: Instant, period: u64) {
        let longest = if self.is_passed_in(period) {
            Duration::MAX
        } else {
            INTERVAL_WHILE_FAILING
        };
        let mut interval = self.interval.subscribe();
        loop {
            let next = begin + longest.min(*interval.borrow_and_update());
            tokio::select! {
                () = sleep_until(next) => return,
                _ = interval.changed() => {}
            }
        }
    }

    /// Sends one to an address that `look_up` gives.
    async fn send(&self, look_up: impl Future<Output = io::Result<Vec<SocketAddr>>>) -> Sent {
        let deadline = Instant::now() + TIMEOUT;
        let found = match timeout_at(deadline, look_up).await {
            Ok(Ok(found)) => found,
            Ok(Err(error)) => return Sent::Not(format!("cannot look up its name: {error}")),
            Err(_) => return Sent::Not(format!("its name was not looked up in {TIMEOUT:?}")),
        };
        // A connection that does not open is to have all of its own time, or the
        // address would not go down.
        let stream = match self.address.connect(&found).await {
            Ok(stream) => stream,
            Err(error) => return Sent::Not(format!("cannot connect: {error}")),
        };
        match timeout_at(deadline, self.status(stream)).await {
            Ok(Ok(status)) if is_good(status) => Sent::Good,
            Ok(Ok(status)) => Sent::NotGood(status.to_string()),
            Ok(Err(error)) => Sent::NotGood(error.to_string()),
            Err(_) => Sent::NotGood(format!("no response came in {TIMEOUT:?}")),
        }
    }

    /// Asks for the path on this connection, and gives the status of the response.
    async fn status(&self, stream: TcpStream) -> hyper::Result<StatusCode> {
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await?;
        // A task of its own, so that a server that sends without end does not hold
        // up the deadline.
        let _connection = AbortOnDrop(tokio::spawn(connection));
        let response = sender.send_request(self.request()).await?;
        Ok(response.status())
    }

    fn request(&self) -> Request<Empty<Bytes>> {
        Request::get(self.target.clone())
            .header(header::HOST, self.host.clone())
            .header(header::USER_AGENT, "forebay")
            .header(header::CONNECTION, "close")
            .body(Empty::new())
            .expect("a path makes a request")
    }

    /// The `Host` and the path, as the log names them. The query may hold a
    /// secret.
    fn what(&self) -> String {
        let host = self.host.to_str().unwrap_or_default();
        format!("{host}{}", self.target.path())
    }
}

fn is_good(status: StatusCode) -> bool {
    status.is_success() || status.is_redirection()
}

/// What the probes of an address gave so far.
#[derive(Default)]
struct SoFar {
    /// How many in a row were not good. Those that were not sent do not count.
    not_good: u32,
    /// The period of the address in which the log says that it fails the probe. 0
    /// is none.
    told_in: u64,
    /// Whether it says that the last one was not sent.
    is_told_unsent: bool,
}

/// What became of one probe.
enum Sent {
    Good,
    /// Why it was not good.
    NotGood(String),
    /// Why it was not sent. That says nothing of how the server answers.
    Not(String),
}

/// Has a probe sent until it is dropped.
pub struct Probing {
    probe: Arc<Probe>,
    _task: AbortOnDrop<()>,
}

impl Probing {
    pub fn probe(&self) -> &Arc<Probe> {
        &self.probe
    }
}

/// A task that ends when this is dropped.
struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(test)]
mod tests {
    use std::future::ready;

    use tokio::{net::TcpSocket, time::sleep};

    use crate::{
        config::UpstreamOrder,
        upstream::{RouteAddresses, Upstreams},
    };

    use super::*;

    /// A probe of this address, which nothing sends.
    fn probe_of(address: &'static str) -> Probe {
        let address = [Authority::from_static(address)];
        let route = RouteAddresses {
            upstream: &address,
            order: UpstreamOrder::List,
            backup: &[],
            probe: None,
        };
        let upstreams = Upstreams::new([route], &Upstreams::default());
        let listed = upstreams.of_route(0).for_request().next();
        let address = listed.unwrap().address.clone();
        let target = PathAndQuery::from_static("/health");
        Probe::new(address, &HeaderValue::from_static("a"), &target)
    }

    #[test]
    fn one_that_was_not_sent_counts_neither_way() {
        let good = || Sent::Good;
        let bad = || Sent::NotGood(String::new());
        let not = || Sent::Not(String::new());
        for (all, passes) in [
            (vec![not(), not(), not()], true),
            (vec![bad(), not(), not()], true),
            (vec![bad(), not(), bad()], false),
            (vec![bad(), bad(), not()], false),
            (vec![bad(), bad(), not(), good()], true),
            (vec![bad(), good(), not(), bad()], true),
        ] {
            let count = all.len();
            let probe = probe_of("192.0.2.10:80");
            let mut so_far = SoFar::default();
            for sent in all {
                probe.judge(sent, 1, &mut so_far);
            }
            assert_eq!(probe.is_passed_in(1), passes, "{count} probes");
        }
    }

    /// Sends one with this lookup. Gives what became of it, and after how long.
    async fn send_with(
        look_up: impl Future<Output = io::Result<Vec<SocketAddr>>>,
    ) -> (Sent, Duration) {
        let start = Instant::now();
        let sent = probe_of("origin.example.com:80").send(look_up).await;
        (sent, start.elapsed())
    }

    /// Whether a paused time is this one, but for the grain of the timers.
    fn is_about(elapsed: Duration, seconds: u64) -> bool {
        let expected = Duration::from_secs(seconds);
        (expected..expected + Duration::from_millis(10)).contains(&elapsed)
    }

    #[tokio::test(start_paused = true)]
    async fn the_5_seconds_begin_before_the_lookup_and_the_connection() {
        let listen = |backlog| {
            let socket = TcpSocket::new_v4().unwrap();
            socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let listener = socket.listen(backlog).unwrap();
            let address = listener.local_addr().unwrap();
            (listener, address)
        };
        // Its one place is taken, so it leaves every other connection without an
        // answer.
        let (_full, silent) = listen(0);
        let _first = TcpStream::connect(silent).await.unwrap();
        // It opens connections, and nobody answers on them.
        let (_open, open) = listen(16);
        let look_up = async {
            sleep(Duration::from_secs(1)).await;
            Ok(vec![silent, open])
        };
        // The second address is tried after half the time that a connection has.
        let (sent, elapsed) = send_with(look_up).await;
        assert!(matches!(sent, Sent::NotGood(why) if why == "no response came in 5s"));
        assert!(is_about(elapsed, 5), "{elapsed:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_lookup_has_5_seconds_and_its_failure_is_no_probe() {
        let hangs = async {
            sleep(Duration::from_secs(60)).await;
            Ok(Vec::new())
        };
        let (sent, elapsed) = send_with(hangs).await;
        assert!(matches!(sent, Sent::Not(why) if why == "its name was not looked up in 5s"));
        assert!(is_about(elapsed, 5), "{elapsed:?}");
        let (sent, _) = send_with(ready(Err(io::Error::other("no such name")))).await;
        assert!(matches!(sent, Sent::Not(why) if why == "cannot look up its name: no such name"));
    }

    #[test]
    fn a_status_from_200_to_399_is_good() {
        for (status, expected) in [
            (101, false),
            (199, false),
            (200, true),
            (204, true),
            (299, true),
            (300, true),
            (302, true),
            (399, true),
            (400, false),
            (404, false),
            (500, false),
            (503, false),
            (600, false),
        ] {
            let status = StatusCode::from_u16(status).unwrap();
            assert_eq!(is_good(status), expected, "{status}");
        }
    }
}
