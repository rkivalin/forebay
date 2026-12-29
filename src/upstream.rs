//! The addresses of the upstreams, in which order a request asks them, and which
//! of them are down.

use std::{
    collections::HashMap,
    error::Error,
    io, iter, mem,
    net::SocketAddr,
    sync::{Arc, Mutex, PoisonError, Weak},
    time::Duration,
};

use hyper::{header::HeaderValue, http::uri::Authority};
use tokio::{
    net::{TcpStream, lookup_host},
    sync::watch,
    time::{sleep, timeout},
};

use crate::{
    config::UpstreamOrder,
    metrics::AddressCounts,
    probe::{Probe, ProbeId, Probing, RouteProbe},
};

/// How long a connection to an address has to open.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long forebay waits before each connection of its own to an address that
/// is down.
const PAUSE: Duration = Duration::from_secs(2);

/// Why there is always something that says whether an address is up.
const HAS_SENDER: &str = "the address has the sender";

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

impl Lists {
    fn all(&self) -> impl Iterator<Item = &Listed> {
        self.addresses.iter().chain(&self.backups)
    }
}

/// What a route says of its addresses.
pub struct RouteAddresses<'a> {
    /// There is at least one.
    pub upstream: &'a [Authority],
    pub order: UpstreamOrder,
    pub backup: &'a [Authority],
    /// What probes each address of the two lists, if anything does.
    pub probe: Option<RouteProbe<'a>>,
}

/// An address as the list of a route has it.
pub struct Listed {
    pub address: Arc<Address>,
    /// What the address gets as `Host` where that is to be its own: its name as
    /// this list writes it, or its IP address, with the port unless that is 80.
    pub host: HeaderValue,
    probe: Option<Arc<Probe>>,
}

impl Listed {
    /// Whether the address is up for the route: it is not down, and does not fail
    /// the probe of the route.
    fn is_up(&self) -> bool {
        self.address.period().is_some_and(|period| {
            let probe = self.probe.as_ref();
            probe.is_none_or(|probe| probe.is_passed_in(period))
        })
    }
}

/// The upstreams of the routes, and the probes of their addresses, which go on
/// until this is dropped.
#[derive(Default)]
pub struct Upstreams {
    /// In the order of the routes.
    of_routes: Vec<Upstream>,
    probing: HashMap<ProbeId, Arc<Probing>>,
}

impl Upstreams {
    /// An upstream for each of `routes`, whose turns begin at the first address.
    /// An address is the same one in each route that names it, and the one that
    /// `known` has, if that does. Any other is up. Likewise for a probe: one of
    /// `known` goes on, also when that is dropped, and the first of any other goes
    /// out at once. A probe has the shortest of the intervals that its routes give.
    pub fn new<'a>(routes: impl IntoIterator<Item = RouteAddresses<'a>>, known: &Self) -> Self {
        let mut named = Named::new(known);
        let of_routes = routes.into_iter().map(|route| {
            let last_turn = match route.order {
                UpstreamOrder::List => None,
                UpstreamOrder::Turns => Some(Mutex::new(route.upstream.len() - 1)),
            };
            let probe = route.probe.as_ref();
            Upstream(Arc::new(Lists {
                addresses: named.list(route.upstream, probe),
                backups: named.list(route.backup, probe),
                last_turn,
            }))
        });
        let of_routes = of_routes.collect();
        let probing = named.probes.into_iter().map(|(id, (probe, interval))| {
            probe.set_interval(interval);
            let known = known.probing.get(&id).cloned();
            (id, known.unwrap_or_else(|| Arc::new(probe.start())))
        });
        Self {
            of_routes,
            probing: probing.collect(),
        }
    }

    /// That of the route at this place.
    pub fn of_route(&self, at: usize) -> &Upstream {
        &self.of_routes[at]
    }

    /// The addresses of all routes. One is there as often as they name it.
    pub fn addresses(&self) -> impl Iterator<Item = &Address> {
        let listed = self.of_routes.iter().flat_map(|upstream| upstream.0.all());
        listed.map(|listed| &*listed.address)
    }

    /// The addresses of those routes that have a probe, each with the place of the
    /// route and with whether the address is up for it.
    pub fn probes(&self) -> impl Iterator<Item = (usize, &Address, bool)> {
        let routes = self.of_routes.iter().enumerate();
        let listed = routes.flat_map(|(at, upstream)| {
            let listed = upstream.0.all().filter(|listed| listed.probe.is_some());
            listed.map(move |listed| (at, listed))
        });
        listed.map(|(at, listed)| (at, &*listed.address, listed.is_up()))
    }
}

/// The addresses and the probes that the routes name, each once.
struct Named<'a> {
    known: &'a Upstreams,
    /// Those of `known` too.
    addresses: HashMap<Authority, Arc<Address>>,
    /// Each with the shortest interval so far.
    probes: HashMap<ProbeId, (Arc<Probe>, Duration)>,
}

impl<'a> Named<'a> {
    fn new(known: &'a Upstreams) -> Self {
        let listed = known.of_routes.iter().flat_map(|upstream| upstream.0.all());
        let addresses = listed.map(|listed| listed.address.clone());
        Self {
            known,
            addresses: addresses
                .map(|address| (address.authority.clone(), address))
                .collect(),
            probes: HashMap::new(),
        }
    }

    fn list(&mut self, addresses: &[Authority], of_route: Option<&RouteProbe<'_>>) -> Vec<Listed> {
        let listed = |authority: &Authority| {
            let known = self.addresses.entry(authority.clone());
            let address = known.or_insert_with(|| Arc::new(Address::new(authority.clone())));
            let (address, host) = (address.clone(), own_host(authority));
            let probe = of_route.map(|of_route| self.probe(&address, &host, of_route));
            Listed {
                address,
                host,
                probe,
            }
        };
        addresses.iter().map(listed).collect()
    }

    fn probe(
        &mut self,
        address: &Arc<Address>,
        own_host: &HeaderValue,
        of_route: &RouteProbe<'_>,
    ) -> Arc<Probe> {
        let host = of_route.host.as_ref().unwrap_or(own_host);
        let id = ProbeId::new(&address.authority, host, of_route.target);
        let (probe, shortest) = self.probes.entry(id).or_insert_with_key(|id| {
            let probe = match self.known.probing.get(id) {
                Some(probing) => probing.probe().clone(),
                None => Arc::new(Probe::new(address.clone(), host, of_route.target)),
            };
            (probe, of_route.interval)
        });
        *shortest = of_route.interval.min(*shortest);
        probe.clone()
    }
}

impl Upstream {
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
    reach: watch::Sender<Reach>,
    /// What is counted of the requests to it. A probe is none.
    pub counts: AddressCounts,
}

/// Whether connections to an address open.
#[derive(Clone, Copy)]
struct Reach {
    is_down: bool,
    /// Which one it is of the periods from when the address is up until it is up
    /// again. The first is 1.
    period: u64,
}

impl Address {
    fn new(authority: Authority) -> Self {
        let reach = Reach {
            is_down: false,
            period: 1,
        };
        Self {
            authority,
            reach: watch::Sender::new(reach),
            counts: AddressCounts::default(),
        }
    }

    /// The host and the port.
    pub fn authority(&self) -> &Authority {
        &self.authority
    }

    /// The number of the period in which the address is up, or `None` while it is
    /// down. It has another number each time that it is back, and none is 0.
    pub fn period(&self) -> Option<u64> {
        let reach = *self.reach.borrow();
        (!reach.is_down).then_some(reach.period)
    }

    /// Returns when the address is up, with the number of the period.
    pub async fn is_up(&self) -> u64 {
        let mut reach = self.reach.subscribe();
        let up = reach.wait_for(|reach| !reach.is_down).await;
        up.expect(HAS_SENDER).period
    }

    /// Returns when the address has gone down since this period.
    pub async fn is_down_since(&self, period: u64) {
        let mut reach = self.reach.subscribe();
        let down = reach.wait_for(|reach| reach.is_down || reach.period != period);
        down.await.expect(HAS_SENDER);
    }

    /// Takes note that a connection to it did not open. `error` is that of the
    /// client. When it tells what the address did, the address is down from here
    /// on, until a connection that forebay tries by itself opens. Any other
    /// error changes nothing.
    pub fn did_not_open(self: &Arc<Self>, error: &(dyn Error + 'static)) {
        if let Some(fault) = fault(error) {
            self.goes_down(fault);
        }
    }

    fn goes_down(self: &Arc<Self>, fault: &io::Error) {
        let has_gone_down = self
            .reach
            .send_if_modified(|reach| !mem::replace(&mut reach.is_down, true));
        if !has_gone_down {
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

    fn comes_back(&self) {
        self.reach.send_modify(|reach| {
            *reach = Reach {
                is_down: false,
                period: reach.period + 1,
            }
        });
    }

    /// The IP addresses to connect to.
    pub async fn look_up(&self) -> io::Result<Vec<SocketAddr>> {
        Ok(lookup_host(self.authority.as_str()).await?.collect())
    }

    /// Opens a connection of forebay's own, to one of the IP addresses that
    /// [`look_up`](Self::look_up) gave. They share the time that it has. When none
    /// opens, the address is down from here on, if the last error tells what the
    /// address did.
    pub async fn connect(self: &Arc<Self>, found: &[SocketAddr]) -> io::Result<TcpStream> {
        let mut last = io::Error::other("the name has no address");
        for &address in found {
            let share = CONNECT_TIMEOUT / found.len() as u32;
            match timeout(share, TcpStream::connect(address)).await {
                Ok(Ok(stream)) => return Ok(stream),
                Ok(Err(error)) => last = error,
                Err(late) => last = late.into(),
            }
        }
        if FAULTS.contains(&last.kind()) {
            self.goes_down(&last);
        }
        Err(last)
    }

    /// Whether a connection opens. It is closed at once.
    async fn opens(self: &Arc<Self>) -> bool {
        match self.look_up().await {
            Ok(found) => self.connect(&found).await.is_ok(),
            Err(_) => false,
        }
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
            address.comes_back();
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

    use hyper::http::uri::PathAndQuery;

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
                probe: None,
            });
        let known = Upstreams {
            of_routes: known.to_vec(),
            ..Upstreams::default()
        };
        let upstreams = Upstreams::new(routes, &known);
        upstreams.of_routes.try_into().ok().unwrap()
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
        if is_down {
            listed
                .address
                .reach
                .send_modify(|reach| reach.is_down = true);
        } else {
            listed.address.comes_back();
        }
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

    /// What a route with this probe says of the addresses `a` and `b`, and of the
    /// backup `c`.
    fn with_probe<'a>(
        lists: &'a [Vec<Authority>; 2],
        order: UpstreamOrder,
        target: &'a PathAndQuery,
        host: Option<&'static str>,
        seconds: u64,
    ) -> RouteAddresses<'a> {
        RouteAddresses {
            upstream: &lists[0],
            order,
            backup: &lists[1],
            probe: Some(RouteProbe {
                target,
                host: host.map(HeaderValue::from_static),
                interval: Duration::from_secs(seconds),
            }),
        }
    }

    fn lists() -> [Vec<Authority>; 2] {
        [&["a:80", "b:80"][..], &["c:80"]].map(|names| {
            let names = names.iter().map(|&name| Authority::from_static(name));
            names.collect()
        })
    }

    /// The probe that the route has for its address with this host.
    fn probe_of<'a>(upstream: &'a Upstream, host: &str) -> &'a Arc<Probe> {
        let mut listed = upstream.0.addresses.iter().chain(&upstream.0.backups);
        let listed = listed.find(|listed| listed.host == host).unwrap();
        listed.probe.as_ref().unwrap()
    }

    // None of the probes below is sent, as the test never waits.

    #[tokio::test]
    async fn an_address_that_fails_the_probe_of_a_route_is_not_up_for_it() {
        let lists = lists();
        let (health, other) = (
            PathAndQuery::from_static("/health"),
            PathAndQuery::from_static("/other"),
        );
        let host = Some("www.example.com");
        for order in [UpstreamOrder::List, UpstreamOrder::Turns] {
            let of_other = with_probe(&lists, order, &other, host, 10);
            let without = RouteAddresses {
                probe: None,
                ..with_probe(&lists, order, &other, host, 10)
            };
            let routes = [
                with_probe(&lists, order, &health, host, 10),
                of_other,
                without,
            ];
            let upstreams = Upstreams::new(routes, &Upstreams::default());
            let [upstream, others @ ..] = &upstreams.of_routes[..] else {
                unreachable!()
            };
            assert_eq!(next(upstream), ["a", "b", "c"]);
            probe_of(upstream, "a").fail();
            assert_eq!(next(upstream), ["b", "c"]);
            assert_eq!(next(upstream), ["b", "c"]);
            for other in others {
                assert_eq!(next(other), ["a", "b", "c"]);
            }
            probe_of(upstream, "b").fail();
            assert_eq!(next(upstream), ["c"]);
            probe_of(upstream, "c").fail();
            assert_eq!(next(upstream), [""; 0]);
            probe_of(upstream, "b").pass(1);
            assert_eq!(next(upstream), ["b"]);
        }
    }

    #[tokio::test]
    async fn an_address_that_was_down_needs_a_good_probe_of_that_time() {
        let lists = lists();
        let health = PathAndQuery::from_static("/health");
        let route = || with_probe(&lists, UpstreamOrder::List, &health, None, 10);
        let upstreams = Upstreams::new([route()], &Upstreams::default());
        let upstream = upstreams.of_route(0);
        let [before, probe] = ["b", "a"].map(|host| probe_of(upstream, host));
        assert!(before.is_passed_in(1));
        set_down(upstream, "a", true);
        probe.pass(1);
        assert_eq!(next(upstream), ["b", "c"]);
        set_down(upstream, "a", false);
        assert_eq!(next(upstream), ["b", "c"]);
        probe.pass(1);
        assert_eq!(next(upstream), ["b", "c"], "the probe is of before");
        probe.pass(2);
        assert_eq!(next(upstream), ["a", "b", "c"]);

        // A probe that is new while the address is down needs a good one too.
        set_down(upstream, "b", true);
        let other = PathAndQuery::from_static("/other");
        let of_other = with_probe(&lists, UpstreamOrder::List, &other, None, 10);
        let upstreams = Upstreams::new([of_other], &upstreams);
        let upstream = upstreams.of_route(0);
        assert_eq!(next(upstream), ["a", "c"]);
        set_down(upstream, "b", false);
        assert_eq!(next(upstream), ["a", "c"]);
    }

    #[tokio::test]
    async fn routes_share_a_probe_with_the_same_address_host_and_path() {
        let lists = lists();
        let health = PathAndQuery::from_static("/health");
        let with_query = PathAndQuery::from_static("/health?all");
        let order = UpstreamOrder::List;
        let host = Some("www.example.com");
        let routes = [
            with_probe(&lists, order, &health, host, 30),
            with_probe(&lists, order, &health, Some("WWW.example.com"), 20),
            with_probe(&lists, order, &health, host, 40),
            with_probe(&lists, order, &health, Some("files.example.com"), 10),
            with_probe(&lists, order, &with_query, host, 10),
            with_probe(&lists, order, &health, None, 10),
        ];
        let known = Upstreams::new(routes, &Upstreams::default());
        assert_eq!(known.probing.len(), 4 * 3);
        let probe = |upstreams: &Upstreams, at| probe_of(upstreams.of_route(at), "a").clone();
        let first = probe(&known, 0);
        assert_eq!(first.interval(), Duration::from_secs(20));
        for (at, is_same) in [(1, true), (2, true), (3, false), (4, false), (5, false)] {
            assert_eq!(Arc::ptr_eq(&probe(&known, at), &first), is_same, "{at}");
        }

        // The next configuration keeps it, and what it found.
        first.fail();
        let routes = [
            with_probe(&lists, order, &with_query, Some("files.example.com"), 10),
            with_probe(&lists, order, &health, host, 60),
        ];
        let upstreams = Upstreams::new(routes, &known);
        assert_eq!(upstreams.probing.len(), 2 * 3);
        assert!(Arc::ptr_eq(&probe(&upstreams, 1), &first));
        assert_eq!(first.interval(), Duration::from_secs(60));
        assert_eq!(next(upstreams.of_route(0)), ["a", "b", "c"]);
        assert_eq!(next(upstreams.of_route(1)), ["b", "c"]);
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
