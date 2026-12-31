//! The lookup of the name of an address, and what is known of the name since.

use std::{
    io, mem,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use hyper::http::uri::Authority;
use tokio::{
    net::lookup_host,
    sync::watch,
    time::{Instant, timeout_at},
};

use crate::upstream::CONNECT_TIMEOUT;

/// How long a lookup has before it is late, and the addresses that the name had
/// last are used.
const LATE_AFTER: Duration = Duration::from_secs(2);

/// How long a name without earlier addresses is left alone after its lookup
/// failed.
const PAUSE: Duration = Duration::from_secs(2);

/// What a lookup gave: at least one address, or why it gave none.
type Given = Result<Arc<[SocketAddr]>, Arc<str>>;

type Lookup = Pin<Box<dyn Future<Output = io::Result<Vec<SocketAddr>>> + Send>>;

/// Looks names up. By default it asks the system.
#[derive(Clone)]
pub struct Resolver(Arc<dyn Fn(&Authority) -> Lookup + Send + Sync>);

impl Default for Resolver {
    fn default() -> Self {
        Self::new(|authority| {
            let authority = authority.clone();
            Box::pin(async move { Ok(lookup_host(authority.as_str()).await?.collect()) })
        })
    }
}

impl Resolver {
    fn new(look_up: impl Fn(&Authority) -> Lookup + Send + Sync + 'static) -> Self {
        Self(Arc::new(look_up))
    }
}

/// The name of an address, with its port.
pub struct Name {
    authority: Authority,
    resolver: Resolver,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// What the last lookup that did not fail gave. Empty before the first.
    last: Arc<[SocketAddr]>,
    running: Option<Running>,
    /// Until when a name without earlier addresses is not looked up, and why.
    paused: Option<(Instant, Arc<str>)>,
    /// Whether the log says that the name cannot be looked up.
    is_told: bool,
}

impl State {
    /// How long a lookup is waited for.
    fn longest(&self) -> Duration {
        if self.last.is_empty() {
            CONNECT_TIMEOUT
        } else {
            LATE_AFTER
        }
    }
}

/// A lookup that goes on until the resolver answers, whoever waits for it.
#[derive(Clone)]
struct Running {
    /// From when on nobody waits for it.
    late_at: Instant,
    /// Has what it gave once it has ended, or why it gave nothing.
    ended: watch::Receiver<Option<Given>>,
}

/// The IP addresses to connect to.
#[derive(Debug)]
pub struct Found {
    /// There is at least one.
    pub addresses: Arc<[SocketAddr]>,
    /// Whether the lookup left most of the [`CONNECT_TIMEOUT`] for the connection.
    pub is_in_time: bool,
}

impl Name {
    pub fn new(authority: Authority, resolver: Resolver) -> Self {
        Self {
            authority,
            resolver,
            state: Mutex::default(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Looks the name up, or waits for the lookup that runs. Gives the addresses
    /// that it had last when the lookup fails or is late, and an error where there
    /// are none, at the latest after the [`CONNECT_TIMEOUT`]. That one is
    /// [`TimedOut`](io::ErrorKind::TimedOut) only for who has waited until then.
    pub async fn look_up(self: &Arc<Self>) -> io::Result<Found> {
        let begin = Instant::now();
        let (mut running, last) = self.join(begin)?;
        let ended = running.ended.wait_for(Option::is_some);
        let error = match timeout_at(running.late_at, ended).await {
            Ok(ended) => match ended.ok().and_then(|given| given.clone()) {
                Some(Ok(addresses)) => {
                    return Ok(Found {
                        addresses,
                        is_in_time: begin.elapsed() <= LATE_AFTER,
                    });
                }
                Some(Err(why)) => io::Error::other(why.to_string()),
                // Only when forebay stops.
                None => io::Error::other("the lookup of its name was given up"),
            },
            Err(_) => {
                self.is_late();
                io::Error::new(io::ErrorKind::TimedOut, not_in_time())
            }
        };
        if last.is_empty() {
            return Err(error);
        }
        Ok(Found {
            addresses: last,
            is_in_time: true,
        })
    }

    /// The lookup that runs, which this begins where there is none, and the
    /// addresses from before it. An error where the name is left alone.
    fn join(self: &Arc<Self>, now: Instant) -> io::Result<(Running, Arc<[SocketAddr]>)> {
        let mut state = self.state();
        let last = state.last.clone();
        if let Some(running) = &mut state.running {
            if last.is_empty() && now >= running.late_at {
                if now < running.late_at + PAUSE {
                    return Err(io::Error::other(not_in_time()));
                }
                running.late_at = now + CONNECT_TIMEOUT;
            }
            return Ok((running.clone(), last));
        }
        if let Some((until, why)) = &state.paused
            && now < *until
        {
            return Err(io::Error::other(why.to_string()));
        }
        let look_up = (self.resolver.0)(&self.authority);
        let (sender, ended) = watch::channel(None);
        let running = Running {
            late_at: now + state.longest(),
            ended,
        };
        state.running = Some(running.clone());
        let name = self.clone();
        tokio::spawn(async move {
            // In a task of its own for its panic, as when tokio gets no thread for
            // it: without an end no other lookup would begin.
            let given = tokio::spawn(look_up).await;
            let given = given.unwrap_or_else(|_| Err(io::Error::other("the lookup panicked")));
            let result = name.end(given);
            sender.send_replace(Some(result));
        });
        Ok((running, last))
    }

    /// Keeps what a lookup gave.
    fn end(&self, given: io::Result<Vec<SocketAddr>>) -> Given {
        let given = given.and_then(|addresses| match addresses.is_empty() {
            true => Err(io::Error::other("the name has no address")),
            false => Ok(addresses),
        });
        let now = Instant::now();
        let mut state = self.state();
        let running = state.running.take();
        match given {
            Ok(addresses) => {
                state.last = addresses.into();
                state.paused = None;
                // One that is late each time is not told of each time.
                if running.is_some_and(|running| now <= running.late_at)
                    && mem::take(&mut state.is_told)
                {
                    tracing::info!("the name of {} can be looked up again", self.authority);
                }
                Ok(state.last.clone())
            }
            Err(error) => {
                self.tell(&mut state, &error.to_string());
                let why: Arc<str> = format!("cannot look up its name: {error}").into();
                if state.last.is_empty() {
                    state.paused = Some((now + PAUSE, why.clone()));
                }
                Err(why)
            }
        }
    }

    /// Takes note that somebody no longer waits for the lookup.
    fn is_late(&self) {
        let mut state = self.state();
        // It may have ended just now.
        if state.running.is_some() {
            let longest = state.longest();
            self.tell(&mut state, &format!("no answer came in {longest:?}"));
        }
    }

    fn tell(&self, state: &mut State, why: &str) {
        if mem::replace(&mut state.is_told, true) {
            return;
        }
        let instead = if state.last.is_empty() {
            "it has no earlier addresses"
        } else {
            "its last addresses are used"
        };
        let authority = &self.authority;
        tracing::warn!("cannot look up the name of {authority}, {instead}: {why}");
    }
}

fn not_in_time() -> String {
    format!("its name was not looked up in {CONNECT_TIMEOUT:?}")
}

/// A resolver that a test scripts, and servers for the names that it gives.
#[cfg(test)]
pub mod script {
    use std::{cell::RefCell, collections::HashMap, io::Write, sync::Once};

    use tokio::{
        net::{TcpListener, TcpSocket, TcpStream},
        time::sleep,
    };

    use super::*;

    /// What a lookup gives, and after how many seconds.
    pub type Answer = (u64, Result<Vec<SocketAddr>, &'static str>);

    /// So long that nobody waits for it.
    pub const HANGS: Answer = (1000, Err("no answer"));
    pub const FAILS: Answer = (0, Err("no such name"));

    pub fn gives(addresses: &[SocketAddr]) -> Answer {
        (0, Ok(addresses.to_vec()))
    }

    /// The answers for each name, one for each lookup.
    #[derive(Clone, Default)]
    pub struct Script(Arc<Mutex<HashMap<String, Vec<Answer>>>>);

    impl Script {
        /// Has the next lookups of this name give these.
        pub fn set(&self, host: &str, answers: impl IntoIterator<Item = Answer>) {
            let mut answers: Vec<_> = answers.into_iter().collect();
            answers.reverse();
            self.0.lock().unwrap().insert(host.to_owned(), answers);
        }

        /// How many of the answers for this name have not been asked for.
        pub fn left(&self, host: &str) -> usize {
            self.0.lock().unwrap()[host].len()
        }

        pub fn resolver(&self) -> Resolver {
            let script = self.clone();
            Resolver::new(move |authority| {
                let mut names = script.0.lock().unwrap();
                let answers = names.get_mut(authority.host());
                let answer = answers.and_then(Vec::pop);
                let (seconds, answer) = answer.expect("the test has a lookup for this");
                Box::pin(async move {
                    sleep(Duration::from_secs(seconds)).await;
                    answer.map_err(io::Error::other)
                })
            })
        }
    }

    /// Whether a paused time is this one, but for the grain of the timers.
    pub fn is_about(elapsed: Duration, seconds: u64) -> bool {
        let expected = Duration::from_secs(seconds);
        (expected..expected + Duration::from_millis(20)).contains(&elapsed)
    }

    /// A server at this address that leaves every connection without an answer as
    /// long as the sockets are there. Port 0 is any.
    pub async fn silent(address: &str) -> ((TcpListener, TcpStream), SocketAddr) {
        let address: SocketAddr = address.parse().unwrap();
        let socket = match address.is_ipv4() {
            true => TcpSocket::new_v4().unwrap(),
            false => TcpSocket::new_v6().unwrap(),
        };
        socket.bind(address).unwrap();
        // The first connection takes the one place.
        let listener = socket.listen(0).unwrap();
        let address = listener.local_addr().unwrap();
        let first = TcpStream::connect(address).await.unwrap();
        ((listener, first), address)
    }

    thread_local! {
        static LOG: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    }

    /// Collects what is logged on this thread from here on, for [`log_lines`].
    pub fn collect_log() {
        // One for all threads: with one for each, tracing may take a line as wanted
        // by none when another thread is the first to come to it.
        static ONCE: Once = Once::new();
        ONCE.call_once(|| tracing_subscriber::fmt().with_writer(|| OfThread).init());
        LOG.take();
    }

    /// The lines of this module, each from its level on.
    pub fn log_lines() -> Vec<String> {
        let log = LOG.with_borrow(|log| String::from_utf8(log.clone()).unwrap());
        let lines = log.lines().filter_map(|line| {
            let (level, text) = line.split_once(" forebay::resolver: ")?;
            let level = level.split_whitespace().next_back()?;
            Some(format!("{level} {text}"))
        });
        lines.collect()
    }

    struct OfThread;

    impl Write for OfThread {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            LOG.with_borrow_mut(|log| log.write(bytes))
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::time::sleep;

    use super::{
        script::{Answer, FAILS, HANGS, Script, collect_log, gives, is_about, log_lines},
        *,
    };

    const HOST: &str = "origin.example.com";

    fn address(last: u8) -> SocketAddr {
        ([192, 0, 2, last], 80).into()
    }

    fn name(answers: impl IntoIterator<Item = Answer>) -> (Arc<Name>, Script) {
        let script = Script::default();
        script.set(HOST, answers);
        let authority = Authority::from_static("origin.example.com:80");
        (Arc::new(Name::new(authority, script.resolver())), script)
    }

    /// Checks what a lookup gives, and after how many seconds. An error is told by
    /// whether it took the whole time.
    async fn check(name: &Arc<Name>, seconds: u64, expected: Result<SocketAddr, bool>) {
        let start = Instant::now();
        let given = name.look_up().await;
        let elapsed = start.elapsed();
        assert!(is_about(elapsed, seconds), "{elapsed:?}, not {seconds} s");
        let given = given.map(|found| found.addresses.to_vec());
        let given = given.map_err(|error| error.kind() == io::ErrorKind::TimedOut);
        assert_eq!(given, expected.map(|address| vec![address]));
    }

    async fn pass(seconds: u64) {
        sleep(Duration::from_secs(seconds)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn each_lookup_asks_and_the_last_addresses_stand_in_for_one_that_fails() {
        let (one, two) = (address(1), address(2));
        let (name, script) = name([gives(&[one]), FAILS, FAILS, gives(&[two]), FAILS]);
        for expected in [one, one, one, two, two] {
            check(&name, 0, Ok(expected)).await;
        }
        assert_eq!(script.left(HOST), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn the_last_addresses_stand_in_for_a_lookup_that_is_late() {
        let (one, two) = (address(1), address(2));
        let (name, script) = name([gives(&[one]), (4, Ok(vec![two])), FAILS]);
        check(&name, 0, Ok(one)).await;
        check(&name, 2, Ok(one)).await;
        pass(1).await;
        // The lookup has been late for a second, and nobody waits for it again.
        check(&name, 0, Ok(one)).await;
        assert_eq!(script.left(HOST), 1);
        pass(2).await;
        check(&name, 0, Ok(two)).await;
        assert_eq!(script.left(HOST), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_name_that_fails_without_addresses_is_left_alone_for_2_seconds() {
        let one = address(1);
        let (name, script) = name([FAILS, FAILS, gives(&[one])]);
        for left in [2, 1] {
            for seconds in [0, 1] {
                pass(seconds).await;
                check(&name, 0, Err(false)).await;
                assert_eq!(script.left(HOST), left);
            }
            pass(1).await;
        }
        check(&name, 0, Ok(one)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_lookup_that_panics_is_one_that_failed() {
        collect_log();
        let one = address(1);
        let script = Script::default();
        script.set(HOST, [FAILS, gives(&[one]), FAILS, gives(&[one])]);
        let scripted = script.resolver();
        let resolver = Resolver::new(move |authority| {
            let look_up = (scripted.0)(authority);
            Box::pin(async move { Ok(look_up.await.expect("no thread")) })
        });
        let authority = Authority::from_static("origin.example.com:80");
        let name = Arc::new(Name::new(authority, resolver));
        check(&name, 0, Err(false)).await;
        let lines = log_lines();
        assert_eq!(lines.len(), 1);
        assert!(lines[0].ends_with(": the lookup panicked"), "{lines:?}");
        pass(2).await;
        for left in [2, 1, 0] {
            check(&name, 0, Ok(one)).await;
            assert_eq!(script.left(HOST), left);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_first_lookup_has_5_seconds_and_is_not_begun_twice() {
        let one = address(1);
        let (name, script) = name([(16, Ok(vec![one])), gives(&[one])]);
        check(&name, 5, Err(true)).await;
        check(&name, 0, Err(false)).await;
        pass(1).await;
        check(&name, 0, Err(false)).await;
        pass(1).await;
        // It is waited for again.
        check(&name, 5, Err(true)).await;
        pass(2).await;
        check(&name, 2, Ok(one)).await;
        assert_eq!(script.left(HOST), 1);
        check(&name, 0, Ok(one)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn who_looks_a_name_up_at_the_same_time_shares_the_lookup() {
        let one = address(1);
        let (name, script) = name([(3, Ok(vec![one])), HANGS]);
        let later = async {
            pass(1).await;
            check(&name, 2, Ok(one)).await;
        };
        tokio::join!(check(&name, 3, Ok(one)), check(&name, 3, Ok(one)), later);
        assert_eq!(script.left(HOST), 1);
        let later = async {
            pass(1).await;
            check(&name, 1, Ok(one)).await;
        };
        tokio::join!(check(&name, 2, Ok(one)), later);
    }

    #[tokio::test(start_paused = true)]
    async fn a_lookup_goes_on_when_nobody_waits_for_it() {
        let one = address(1);
        let (name, _) = name([(3, Ok(vec![one])), FAILS]);
        tokio::select! {
            _ = name.look_up() => panic!("it takes 3 seconds"),
            () = pass(1) => {}
        }
        pass(3).await;
        check(&name, 0, Ok(one)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_lookup_that_took_long_says_so_and_the_last_addresses_do_not() {
        let one = address(1);
        let (name, _) = name([(1, Ok(vec![one])), HANGS]);
        for _ in 0..2 {
            assert!(name.look_up().await.unwrap().is_in_time);
        }
        let (name, _) = super::tests::name([(3, Ok(vec![one]))]);
        assert!(!name.look_up().await.unwrap().is_in_time);
    }

    #[tokio::test(start_paused = true)]
    async fn the_log_says_once_that_a_name_cannot_be_looked_up_and_once_that_it_can() {
        const AGAIN: &str = "INFO the name of origin.example.com:80 can be looked up again";
        collect_log();
        let one = address(1);
        let ok = || gives(&[one]);
        let late = || (3, Ok(vec![one]));
        let (name, _) = name([
            FAILS,
            FAILS,
            ok(),
            ok(),
            FAILS,
            FAILS,
            late(),
            late(),
            ok(),
            late(),
        ]);
        let mut expected = Vec::new();
        for (line, seconds) in [
            (
                "WARN cannot look up the name of origin.example.com:80, it has no earlier \
                 addresses: no such name",
                2,
            ),
            ("", 2),
            (AGAIN, 0),
            ("", 0),
            (
                "WARN cannot look up the name of origin.example.com:80, its last addresses are \
                 used: no such name",
                0,
            ),
            ("", 0),
            ("", 2),
            ("", 2),
            (AGAIN, 0),
            (
                "WARN cannot look up the name of origin.example.com:80, its last addresses are \
                 used: no answer came in 2s",
                0,
            ),
        ] {
            let _ = name.look_up().await;
            expected.extend((!line.is_empty()).then(|| line.to_owned()));
            assert_eq!(log_lines(), expected);
            pass(seconds).await;
        }
    }
}
