//! The addresses of the upstreams, in which order a request asks them, and which
//! of them are down.

use std::{
    collections::HashMap,
    error::Error,
    io, iter,
    sync::{
        Arc, Mutex, PoisonError, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use hyper::{header::HeaderValue, http::uri::Authority};
use tokio::{
    net::{TcpStream, lookup_host},
    time::{sleep, timeout},
};

use crate::config::UpstreamOrder;

/// How long a connection to an address has to open.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long forebay waits before each connection of its own to an address that
/// is down.
const PAUSE: Duration = Duration::from_secs(2);

/// What an address does when no connection to it opens. Every other kind of
/// error may be a shortage of forebay's own.
const FAULTS: [io::ErrorKind; 5] = [
    io::ErrorKind::ConnectionRefused,
    io::ErrorKind::HostUnreachable,
    io::ErrorKind::NetworkUnreachable,
    io::ErrorKind::ConnectionReset,
    io::ErrorKind::TimedOut,
];

/// The addresses that the requests of a route go to. A clone shares them, and
/// their turns.
#[derive(Clone)]
pub struct Upstream(Arc<Lists>);

struct Lists {
    /// There is at least one.
    addresses: Vec<Listed>,
    /// Those that a request asks after the others. They have no turns.
    backups: Vec<Listed>,
    /// The position where the last request began. `None` where the addresses
    /// have no turns.
    last_turn: Option<Mutex<usize>>,
}

/// What a route says of its addresses.
#[derive(Clone, Copy)]
pub struct RouteAddresses<'a> {
    /// There is at least one.
    pub upstream: &'a [Authority],
    pub order: UpstreamOrder,
    pub backup: &'a [Authority],
}

/// An address as the list of a route has it.
pub struct Listed {
    pub address: Arc<Address>,
    /// What the address gets as `Host` where that is to be its own: its name as
    /// this list writes it, or its IP address, with the port unless that is 80.
    pub host: HeaderValue,
}

impl Listed {
    fn is_up(&self) -> bool {
        !self.address.is_down.load(Ordering::Acquire)
    }
}

impl Upstream {
    /// An upstream for each of `routes`, whose turns begin at the first address.
    /// An address is the same one in each route that names it, and the one that
    /// `known` has, if one of those does. Any other is up.
    pub fn for_each<'a>(
        routes: impl IntoIterator<Item = RouteAddresses<'a>>,
        known: &[Self],
    ) -> Vec<Self> {
        let mut known: HashMap<_, _> = known
            .iter()
            .flat_map(|upstream| upstream.0.addresses.iter().chain(&upstream.0.backups))
            .map(|listed| (listed.address.authority.clone(), listed.address.clone()))
            .collect();
        let mut address = |authority: &Authority| {
            let address = known
                .entry(authority.clone())
                .or_insert_with(|| Arc::new(Address::new(authority.clone())));
            Listed {
                address: address.clone(),
                host: own_host(authority),
            }
        };
        routes
            .into_iter()
            .map(|route| {
                let last_turn = match route.order {
                    UpstreamOrder::List => None,
                    UpstreamOrder::Turns => Some(Mutex::new(route.upstream.len() - 1)),
                };
                Self(Arc::new(Lists {
                    addresses: route.upstream.iter().map(&mut address).collect(),
                    backups: route.backup.iter().map(&mut address).collect(),
                    last_turn,
                }))
            })
            .collect()
    }

    /// The addresses that are up, in the order in which one request asks them.
    /// The backups come last. Each is looked at only when the request comes to it.
    /// Where the addresses have turns, each call takes one.
    pub fn for_request(&self) -> impl Iterator<Item = &Listed> {
        let begin = self.take_turn().unwrap_or(0);
        let (before, from) = self.0.addresses.split_at(begin);
        let all = from.iter().chain(before).chain(&self.0.backups);
        all.filter(|listed| listed.is_up())
    }

    /// The position where a request begins. `None` where the addresses have no
    /// turns or none is up.
    fn take_turn(&self) -> Option<usize> {
        let Lists {
            addresses,
            last_turn,
            ..
        } = &*self.0;
        let mut last = last_turn
            .as_ref()?
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let turn = (*last + 1..addresses.len())
            .chain(0..=*last)
            .find(|&at| addresses[at].is_up())?;
        *last = turn;
        Some(turn)
    }
}

/// One address of the upstreams.
pub struct Address {
    authority: Authority,
    is_down: AtomicBool,
}

impl Address {
    fn new(authority: Authority) -> Self {
        Self {
            authority,
            is_down: AtomicBool::new(false),
        }
    }

    /// The host and the port.
    pub fn authority(&self) -> &Authority {
        &self.authority
    }

    /// Takes note that a connection to it did not open. `error` is that of the
    /// client. When it tells what the address did, the address is down from here
    /// on, until a connection that forebay tries by itself opens. Any other
    /// error changes nothing.
    pub fn did_not_open(self: &Arc<Self>, error: &(dyn Error + 'static)) {
        let Some(fault) = fault(error) else {
            return;
        };
        if self.is_down.swap(true, Ordering::AcqRel) {
            return;
        }
        if fault.kind() == io::ErrorKind::TimedOut && fault.raw_os_error().is_none() {
            let authority = &self.authority;
            tracing::warn!("{authority} is down: no connection opened in {CONNECT_TIMEOUT:?}");
        } else {
            tracing::warn!("{} is down: {fault}", self.authority);
        }
        tokio::spawn(put_back(Arc::downgrade(self)));
    }

    /// Whether a connection opens. It is closed at once. Where a name has
    /// several IP addresses, they share the time that it has.
    async fn opens(&self) -> bool {
        let Ok(found) = lookup_host(self.authority.as_str()).await else {
            return false;
        };
        let found: Vec<_> = found.collect();
        for &address in &found {
            let share = CONNECT_TIMEOUT / found.len() as u32;
            if let Ok(Ok(_)) = timeout(share, TcpStream::connect(address)).await {
                return true;
            }
        }
        false
    }
}

fn own_host(authority: &Authority) -> HeaderValue {
    let host = match authority.port_u16() {
        Some(80) => authority.host(),
        _ => authority.as_str(),
    };
    HeaderValue::from_str(host).expect("a host is visible ASCII")
}

/// What the address did, when a connection did not open with this error, or
/// `None` when the error does not tell.
fn fault<'a>(error: &'a (dyn Error + 'static)) -> Option<&'a io::Error> {
    // hyper-util says only with this text that the system was asked to connect.
    // A lookup of a name may fail with an error of the same kind.
    let connecting = iter::successors(Some(error), |&error| error.source())
        .find(|error| error.to_string() == "tcp connect error")?;
    let error = connecting.source()?.downcast_ref::<io::Error>()?;
    FAULTS.contains(&error.kind()).then_some(error)
}

/// Puts an address that is down back once a connection to it opens. Ends too
/// when nothing else has the address any more.
async fn put_back(address: Weak<Address>) {
    loop {
        sleep(PAUSE).await;
        let Some(address) = address.upgrade() else {
            return;
        };
        if address.opens().await {
            tracing::info!("{} is back", address.authority);
            address.is_down.store(false, Ordering::Release);
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fmt::{self, Display, Formatter},
        sync::Barrier,
        thread,
    };

    use super::*;

    /// An error as a layer of the client wraps it.
    #[derive(Debug)]
    struct Layer(&'static str, Box<dyn Error>);

    impl Display for Layer {
        fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
            f.write_str(self.0)
        }
    }

    impl Error for Layer {
        fn source(&self) -> Option<&(dyn Error + 'static)> {
            Some(&*self.1)
        }
    }

    #[test]
    fn the_own_host_of_an_address_has_its_port_unless_that_is_80() {
        for (address, expected) in [
            ("mirror.example.net:80", "mirror.example.net"),
            ("Mirror.example.net:80", "Mirror.example.net"),
            ("mirror.example.net:8080", "mirror.example.net:8080"),
            ("mirror.example.net:443", "mirror.example.net:443"),
            ("192.0.2.10:80", "192.0.2.10"),
            ("192.0.2.10:8080", "192.0.2.10:8080"),
            ("[2001:db8::10]:80", "[2001:db8::10]"),
            ("[2001:db8::10]:8080", "[2001:db8::10]:8080"),
        ] {
            assert_eq!(own_host(&Authority::from_static(address)), expected);
        }
    }

    /// The addresses of a route, their order and its backups.
    type Route = (
        &'static [&'static str],
        UpstreamOrder,
        &'static [&'static str],
    );

    fn upstreams<const N: usize>(routes: [Route; N], known: &[Upstream]) -> [Upstream; N] {
        let list = |names: &[&'static str]| -> Vec<_> {
            let names = names.iter().map(|&name| Authority::from_static(name));
            names.collect()
        };
        let routes = routes.map(|(upstream, order, backup)| (list(upstream), order, list(backup)));
        let routes = routes
            .iter()
            .map(|(upstream, order, backup)| RouteAddresses {
                upstream,
                order: *order,
                backup,
            });
        let upstreams = Upstream::for_each(routes, known);
        upstreams.try_into().ok().unwrap()
    }

    /// What the next request asks if it goes on after each address.
    fn next(upstream: &Upstream) -> Vec<&str> {
        let asked = upstream.for_request();
        asked.map(|listed| listed.host.to_str().unwrap()).collect()
    }

    fn set_down(upstream: &Upstream, host: &str, is_down: bool) {
        let Lists {
            addresses, backups, ..
        } = &*upstream.0;
        let mut listed = addresses.iter().chain(backups);
        let listed = listed.find(|listed| listed.host == host).unwrap();
        listed.address.is_down.store(is_down, Ordering::Release);
    }

    const THREE: &[&str] = &["a:80", "b:80", "c:80"];

    #[test]
    fn by_the_list_each_request_begins_at_the_first_address_that_is_up() {
        let [upstream] = upstreams([(THREE, UpstreamOrder::List, &[])], &[]);
        assert_eq!(next(&upstream), ["a", "b", "c"]);
        assert_eq!(next(&upstream), ["a", "b", "c"]);
        set_down(&upstream, "a", true);
        assert_eq!(next(&upstream), ["b", "c"]);
        assert_eq!(next(&upstream), ["b", "c"]);
        set_down(&upstream, "a", false);
        assert_eq!(next(&upstream), ["a", "b", "c"]);
    }

    #[test]
    fn in_turn_each_request_begins_after_the_one_before() {
        let [upstream] = upstreams([(THREE, UpstreamOrder::Turns, &[])], &[]);
        for expected in [["a", "b", "c"], ["b", "c", "a"], ["c", "a", "b"]].repeat(2) {
            assert_eq!(next(&upstream), expected);
        }
        let [alone] = upstreams([(&["a:80"], UpstreamOrder::Turns, &[])], &[]);
        assert_eq!(next(&alone), ["a"]);
        assert_eq!(next(&alone), ["a"]);
    }

    #[test]
    fn requests_at_the_same_moment_take_a_turn_each() {
        const THREADS: usize = 4;
        const REQUESTS: usize = 30_000;
        let [upstream] = upstreams([(THREE, UpstreamOrder::Turns, &[])], &[]);
        let ready = Barrier::new(THREADS);
        let requests = || {
            let mut begun = [0; THREE.len()];
            ready.wait();
            for _ in 0..REQUESTS {
                let first = upstream.for_request().next().unwrap();
                let mut listed = upstream.0.addresses.iter();
                begun[listed.position(|listed| listed.host == first.host).unwrap()] += 1;
            }
            begun
        };
        let begun = thread::scope(|scope| {
            let threads = [(); THREADS].map(|()| scope.spawn(requests));
            threads.map(|thread| thread.join().unwrap())
        });
        let begun = [0, 1, 2].map(|at| begun.iter().map(|begun| begun[at]).sum::<usize>());
        assert_eq!(
            begun,
            [THREADS * REQUESTS / THREE.len(); 3],
            "the requests that began at each address"
        );
    }

    #[test]
    fn an_address_that_is_down_has_no_turn() {
        let [upstream] = upstreams([(THREE, UpstreamOrder::Turns, &[])], &[]);
        set_down(&upstream, "b", true);
        assert_eq!(next(&upstream), ["a", "c"]);
        assert_eq!(next(&upstream), ["c", "a"]);
        assert_eq!(next(&upstream), ["a", "c"]);
        set_down(&upstream, "b", false);
        assert_eq!(next(&upstream), ["b", "c", "a"]);

        set_down(&upstream, "a", true);
        set_down(&upstream, "c", true);
        assert_eq!(next(&upstream), ["b"]);
        assert_eq!(next(&upstream), ["b"]);
        set_down(&upstream, "b", true);
        assert_eq!(next(&upstream), [""; 0]);
        for host in ["a", "b", "c"] {
            set_down(&upstream, host, false);
        }
        assert_eq!(next(&upstream), ["c", "a", "b"], "no turn was taken");
    }

    #[test]
    fn backups_come_after_the_others_and_in_their_order() {
        let backups = &["y:80", "x:80"];
        let routes = [
            (THREE, UpstreamOrder::List, &backups[..]),
            (THREE, UpstreamOrder::Turns, backups),
        ];
        let [by_list, in_turn] = upstreams(routes, &[]);
        for expected in [["a", "b", "c"], ["b", "c", "a"], ["c", "a", "b"]] {
            assert_eq!(next(&by_list), ["a", "b", "c", "y", "x"]);
            assert_eq!(next(&in_turn), [&expected[..], &["y", "x"]].concat());
        }
        for host in ["a", "c", "y"] {
            set_down(&by_list, host, true);
        }
        for upstream in [&by_list, &in_turn] {
            assert_eq!(next(upstream), ["b", "x"]);
        }
        set_down(&by_list, "b", true);
        set_down(&by_list, "y", false);
        for upstream in [&by_list, &in_turn, &by_list, &in_turn] {
            assert_eq!(next(upstream), ["y", "x"]);
        }
    }

    #[test]
    fn a_backup_is_the_same_address_wherever_it_is_named() {
        let routes: [Route; 2] = [
            (&["a:80"], UpstreamOrder::List, &["b:80"]),
            (&["b:80"], UpstreamOrder::List, &["a:80"]),
        ];
        let known = upstreams(routes, &[]);
        set_down(&known[0], "b", true);
        assert_eq!(next(&known[1]), ["a"]);
        let [upstream] = upstreams([(&["a:80", "b:80"], UpstreamOrder::List, &[])], &known[..1]);
        assert_eq!(next(&upstream), ["a"]);
    }

    #[test]
    fn a_request_looks_at_an_address_when_it_comes_to_it() {
        for order in [UpstreamOrder::List, UpstreamOrder::Turns] {
            let [upstream] = upstreams([(THREE, order, &[])], &[]);
            set_down(&upstream, "c", true);
            let mut asked = upstream.for_request();
            assert_eq!(asked.next().unwrap().host, "a");
            set_down(&upstream, "b", true);
            set_down(&upstream, "c", false);
            assert_eq!(asked.next().unwrap().host, "c");
            assert!(asked.next().is_none());
        }
    }

    #[test]
    fn the_turns_are_of_a_route_and_begin_anew_with_its_upstream() {
        let routes: [Route; 2] = [(THREE, UpstreamOrder::Turns, &[]); 2];
        let known = upstreams(routes, &[]);
        assert_eq!(next(&known[0]), ["a", "b", "c"]);
        assert_eq!(next(&known[0].clone()), ["b", "c", "a"]);
        assert_eq!(next(&known[1]), ["a", "b", "c"]);
        set_down(&known[1], "c", true);
        assert_eq!(next(&known[0]), ["a", "b"]);
        let [upstream, _] = upstreams(routes, &known);
        assert_eq!(next(&upstream), ["a", "b"]);
        assert_eq!(next(&known[0]), ["b", "a"]);
    }

    #[test]
    fn an_address_that_two_lists_write_otherwise_is_one_with_a_host_for_each() {
        let routes: [Route; 2] = [
            (&["mirror.example.net:80"], UpstreamOrder::List, &[]),
            (&["Mirror.Example.net:80"], UpstreamOrder::List, &[]),
        ];
        let upstreams = upstreams(routes, &[]);
        let [first, second] = [0, 1].map(|at| upstreams[at].for_request().next().unwrap());
        assert!(Arc::ptr_eq(&first.address, &second.address));
        assert_eq!(first.host, "mirror.example.net");
        assert_eq!(second.host, "Mirror.Example.net");
    }

    #[test]
    fn only_what_the_address_did_takes_it_down() {
        const CONNECT: &str = "tcp connect error";
        const OPEN: &str = "tcp open error";
        const LOOKUP: &str = "dns error";
        let system = io::Error::from_raw_os_error;
        let not_in_time = || io::Error::new(io::ErrorKind::TimedOut, "deadline has elapsed");
        let no_name = || io::Error::other("failed to lookup address information");
        for (what, layer, error, expected) in [
            ("refused", CONNECT, system(111), true),
            ("no route to the host", CONNECT, system(113), true),
            ("network unreachable", CONNECT, system(101), true),
            ("reset", CONNECT, system(104), true),
            ("timed out by the system", CONNECT, system(110), true),
            ("not open in 5 seconds", CONNECT, not_in_time(), true),
            ("no local port", CONNECT, system(99), false),
            ("not permitted", CONNECT, system(1), false),
            ("permission denied", CONNECT, system(13), false),
            ("invalid argument", CONNECT, system(22), false),
            ("network down", CONNECT, system(100), false),
            ("no memory to connect", CONNECT, system(12), false),
            ("no buffer to connect", CONNECT, system(105), false),
            ("no descriptor in the process", OPEN, system(24), false),
            ("no descriptor in the system", OPEN, system(23), false),
            ("no memory for a socket", OPEN, system(12), false),
            ("no buffer for a socket", OPEN, system(105), false),
            ("no such address family", OPEN, system(97), false),
            ("no such name", LOOKUP, no_name(), false),
            ("no descriptor to look up", LOOKUP, system(24), false),
            ("lookup refused", LOOKUP, system(111), false),
            ("lookup timed out", LOOKUP, system(110), false),
        ] {
            let error = Layer("client error (Connect)", Layer(layer, error.into()).into());
            assert_eq!(fault(&error).is_some(), expected, "{what}: {error:?}");
        }
        assert!(fault(&system(111)).is_none(), "no layer says what it was");
    }
}
