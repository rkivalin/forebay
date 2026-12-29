//! The probes: what forebay asks an address by itself, to learn whether the server
//! there answers well.

use std::{
    future::pending,
    mem,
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
    sync::watch,
    task::JoinHandle,
    time::{Instant, sleep_until, timeout_at},
};

use crate::upstream::Address;

/// How often a probe is sent where the route does not say.
pub const INTERVAL: Duration = Duration::from_secs(10);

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
            task: tokio::spawn(async move { probe.go_on().await }),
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
        let address = self.address.authority();
        let mut not_good = 0;
        let mut is_told = false;
        loop {
            let period = self.address.is_up().await;
            let begin = Instant::now();
            let result = tokio::select! {
                result = self.send() => result,
                () = self.address.is_down_since(period) => continue,
            };
            // It may have taken the address down itself.
            if self.address.period() != Some(period) {
                continue;
            }
            match result {
                Ok(()) => {
                    not_good = 0;
                    self.pass(period);
                    if mem::take(&mut is_told) {
                        tracing::info!("{address} is back by its probe for {}", self.what());
                    }
                }
                Err(why) => {
                    not_good += 1;
                    if not_good >= IN_A_ROW || !self.is_passed_in(period) {
                        self.fail();
                        if !mem::replace(&mut is_told, true) {
                            tracing::warn!("{address} fails its probe for {}: {why}", self.what());
                        }
                    }
                }
            }
            tokio::select! {
                () = self.is_due(begin) => {}
                () = self.address.is_down_since(period) => {}
            }
        }
    }

    /// Returns when the next one is to be sent after the one that began then.
    async fn is_due(&self, begin: Instant) {
        let mut interval = self.interval.subscribe();
        loop {
            let next = begin + *interval.borrow_and_update();
            tokio::select! {
                () = sleep_until(next) => return,
                _ = interval.changed() => {}
            }
        }
    }

    /// Sends one. Gives why it is not good.
    async fn send(&self) -> Result<(), String> {
        let deadline = Instant::now() + TIMEOUT;
        let found = timeout_at(deadline, self.address.look_up())
            .await
            .map_err(|_| format!("its name was not looked up in {TIMEOUT:?}"))?
            .map_err(|error| format!("cannot look up its name: {error}"))?;
        // A connection that does not open is to have all of its own time, or the
        // address would not go down.
        let connected = self.address.connect(&found).await;
        let stream = connected.map_err(|error| format!("cannot connect: {error}"))?;
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|error| error.to_string())?;
        let connection = async {
            let _ = connection.await;
            // What became of the response is told where that is waited for.
            pending().await
        };
        let response = timeout_at(deadline, sender.send_request(self.request()));
        let response = tokio::select! {
            response = response => response,
            never = connection => never,
        };
        let status = response
            .map_err(|_| format!("no response came in {TIMEOUT:?}"))?
            .map_err(|error| error.to_string())?
            .status();
        if is_good(status) {
            Ok(())
        } else {
            Err(status.to_string())
        }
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

/// Has a probe sent until it is dropped.
pub struct Probing {
    probe: Arc<Probe>,
    task: JoinHandle<()>,
}

impl Probing {
    pub fn probe(&self) -> &Arc<Probe> {
        &self.probe
    }
}

impl Drop for Probing {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
