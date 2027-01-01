//! The addresses of the upstreams, in which order a request asks them, and which
//! of them are down.

use std::{
    collections::HashMap,
    error::Error,
    fmt::{self, Display, Formatter},
    future::{Ready, ready},
    io, iter, mem,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex, PoisonError, Weak},
    task::{Context, Poll},
    time::Duration,
    vec,
};

use hyper::{Uri, header::HeaderValue, http::uri::Authority};
use hyper_util::{
    client::legacy::connect::{HttpConnector, dns},
    rt::TokioIo,
};
use tokio::{
    net::TcpStream,
    sync::watch,
    task_local,
    time::{Instant, sleep, timeout, timeout_at},
};
use tower_service::Service;

use crate::{
    config::{self, UpstreamOrder},
    fetch::LONGEST,
    metrics::AddressCounts,
    probe::{INTERVAL, Probe, ProbeId, Probing},
    resolver::{Found, Name, Resolver},
};

/// How long a connection to an address has to open, with the lookup of its name.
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

/// The addresses that the requests of one route or of several go to. A clone
/// shares them, and their turns.
#[derive(Clone)]
pub struct Upstream(Arc<Lists>);

struct Lists {
    /// `None` where a route has the addresses for itself.
    name: Option<String>,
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

/// An address as the list of an upstream has it.
pub struct Listed {
    pub address: Arc<Address>,
    /// What the address gets as `Host` where that is to be its own: its name as
    /// this list writes it, or its IP address, with the port unless that is 80.
    pub host: HeaderValue,
    probe: Option<Arc<Probe>>,
}

impl Listed {
    /// Whether the address is up for the upstream: it is not down, and does not
    /// fail the probe of the upstream.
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
    /// In the order of the routes. Those that name the same one share it.
    of_routes: Vec<Upstream>,
    probing: HashMap<ProbeId, Arc<Probing>>,
    resolver: Resolver,
}

impl Upstreams {
    /// None yet. Those that are made with these as the known ones look names up with
    /// this.
    #[cfg(test)]
    pub fn with_resolver(resolver: Resolver) -> Self {
        Self {
            resolver,
            ..Self::default()
        }
    }

    /// The upstreams of the routes, in the order of the routes. Those with the same
    /// name are one, and one without a name is of its route alone. The turns begin
    /// at the first address. An address is the same one in each upstream that has
    /// it, and the one that `known` has, if that does. Any other is up. Likewise for
    /// a probe: one of `known` goes on, also when that is dropped, and the first of
    /// any other goes out at once. A probe has the shortest of the intervals that
    /// its upstreams give.
    pub fn new<'a>(
        of_routes: impl IntoIterator<Item = &'a config::Upstream>,
        known: &Self,
    ) -> Self {
        let mut shared = Shared::new(known);
        let mut by_name = HashMap::new();
        let of_routes = of_routes.into_iter().map(|upstream| {
            let Some(name) = &upstream.name else {
                return shared.upstream(upstream);
            };
            let named = by_name.entry(name);
            named.or_insert_with(|| shared.upstream(upstream)).clone()
        });
        let of_routes = of_routes.collect();
        let probing = shared.probes.into_iter().map(|(id, (probe, interval))| {
            probe.set_interval(interval);
            let known = known.probing.get(&id).cloned();
            (id, known.unwrap_or_else(|| Arc::new(probe.start())))
        });
        Self {
            of_routes,
            probing: probing.collect(),
            resolver: known.resolver.clone(),
        }
    }

    /// That of the route at this place.
    pub fn of_route(&self, at: usize) -> &Upstream {
        &self.of_routes[at]
    }

    /// The addresses of the upstreams of all routes. One may be there more than
    /// once.
    pub fn addresses(&self) -> impl Iterator<Item = &Address> {
        let listed = self.of_routes.iter().flat_map(|upstream| upstream.0.all());
        listed.map(|listed| &*listed.address)
    }

    /// The addresses of the named upstreams that have a probe, each with the name
    /// of the upstream and with whether the address is up for it. An upstream is
    /// there for each of its routes.
    pub fn probes(&self) -> impl Iterator<Item = (&Address, &str, bool)> {
        let named = self.of_routes.iter().filter_map(|upstream| {
            let name = upstream.0.name.as_deref()?;
            Some((name, &upstream.0))
        });
        named.flat_map(|(name, lists)| {
            let probed = lists.all().filter(|listed| listed.probe.is_some());
            probed.map(move |listed| (&*listed.address, name, listed.is_up()))
        })
    }
}

/// What the upstreams have in common: their addresses and their probes, each
/// once.
struct Shared<'a> {
    known: &'a Upstreams,
    /// Those of `known` too.
    addresses: HashMap<Authority, Arc<Address>>,
    /// Each with the shortest interval so far.
    probes: HashMap<ProbeId, (Arc<Probe>, Duration)>,
}

impl<'a> Shared<'a> {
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

    fn upstream(&mut self, upstream: &config::Upstream) -> Upstream {
        let probe = upstream.probe.as_ref();
        Upstream(Arc::new(Lists {
            name: upstream.name.clone(),
            addresses: self.list(&upstream.addresses, probe),
            backups: self.list(&upstream.backups, probe),
            last_turn: match upstream.order {
                UpstreamOrder::List => None,
                UpstreamOrder::Turns => Some(Mutex::new(upstream.addresses.len() - 1)),
            },
        }))
    }

    fn list(&mut self, addresses: &[Authority], probe: Option<&config::Probe>) -> Vec<Listed> {
        let listed = |authority: &Authority| {
            let known = self.addresses.entry(authority.clone());
            let resolver = &self.known.resolver;
            let address =
                known.or_insert_with(|| Arc::new(Address::new(authority.clone(), resolver)));
            let (address, host) = (address.clone(), own_host(authority));
            let probe = probe.map(|probe| self.probe(&address, &host, probe));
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
        config: &config::Probe,
    ) -> Arc<Probe> {
        let host = config.host.as_ref().unwrap_or(own_host);
        let interval = config.interval.unwrap_or(INTERVAL).min(LONGEST);
        let id = ProbeId::new(&address.authority, host, &config.target);
        let (probe, shortest) = self.probes.entry(id).or_insert_with_key(|id| {
            let probe = match self.known.probing.get(id) {
                Some(probing) => probing.probe().clone(),
                None => Arc::new(Probe::new(address.clone(), host, &config.target)),
            };
            (probe, interval)
        });
        *shortest = interval.min(*shortest);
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
    host: Host,
    reach: watch::Sender<Reach>,
    /// What is counted of the requests to it. A probe is none.
    pub counts: AddressCounts,
}

enum Host {
    Ip(SocketAddr),
    Name(Arc<Name>),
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
    fn new(authority: Authority, resolver: &Resolver) -> Self {
        let host = match authority.as_str().parse() {
            Ok(address) => Host::Ip(address),
            Err(_) => Host::Name(Arc::new(Name::new(authority.clone(), resolver.clone()))),
        };
        let reach = Reach {
            is_down: false,
            period: 1,
        };
        Self {
            authority,
            host,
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

    /// Runs what asks a client with a [`Connector`] for a connection to this
    /// address.
    pub fn connecting<F: Future>(self: &Arc<Self>, client: F) -> impl Future<Output = F::Output> {
        CONNECTING_TO.scope(self.clone(), client)
    }

    /// Opens a connection of forebay's own. The lookup of the name and the IP
    /// addresses that it gives share the [`CONNECT_TIMEOUT`]. When none opens, the
    /// address is down from here on, if the last error tells what the address did.
    /// An error says why there is no connection.
    pub async fn connect(self: &Arc<Self>) -> Result<TcpStream, String> {
        let deadline = Instant::now() + CONNECT_TIMEOUT;
        let found = match &self.host {
            Host::Ip(address) => Found {
                addresses: [*address].into(),
                is_in_time: true,
            },
            Host::Name(name) => name.look_up().await.map_err(|error| error.to_string())?,
        };
        let share = deadline.saturating_duration_since(Instant::now());
        let share = share / found.addresses.len() as u32;
        let mut last = None;
        for &address in &*found.addresses {
            match timeout(share, TcpStream::connect(address)).await {
                Ok(Ok(stream)) => return Ok(stream),
                Ok(Err(error)) => last = Some(error),
                Err(late) => last = Some(late.into()),
            }
        }
        let last = last.expect("a lookup gives an address");
        if FAULTS.contains(&last.kind()) && had_its_time(&last, &found) {
            self.goes_down(&last);
        }
        Err(format!("cannot connect: {last}"))
    }

    /// Whether a connection opens. It is closed at once.
    async fn opens(self: &Arc<Self>) -> bool {
        self.connect().await.is_ok()
    }
}

fn own_host(authority: &Authority) -> HeaderValue {
    let host = match authority.port_u16() {
        Some(80) => authority.host(),
        _ => authority.as_str(),
    };
    HeaderValue::from_str(host).expect("a host is visible ASCII")
}

task_local! {
    /// The address that a [`Connector`] is asked to connect to. It gets only a URI.
    static CONNECTING_TO: Arc<Address>;
}

/// Opens the connections of a client whose requests run in
/// [`Address::connecting`], within the [`CONNECT_TIMEOUT`].
#[derive(Clone)]
pub struct Connector {
    /// For an IP address.
    http: HttpConnector,
}

impl Connector {
    pub fn new() -> Self {
        Self {
            http: with_settings(HttpConnector::new(), CONNECT_TIMEOUT),
        }
    }
}

impl Service<Uri> for Connector {
    type Response = TokioIo<TcpStream>;
    type Error = Box<dyn Error + Send + Sync>;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        match &CONNECTING_TO.get().host {
            Host::Ip(_) => {
                let connecting = self.http.call(uri);
                Box::pin(async { Ok(connecting.await?) })
            }
            Host::Name(name) => Box::pin(connect_to_name(name.clone(), uri)),
        }
    }
}

async fn connect_to_name(
    name: Arc<Name>,
    uri: Uri,
) -> Result<TokioIo<TcpStream>, Box<dyn Error + Send + Sync>> {
    let deadline = Instant::now() + CONNECT_TIMEOUT;
    let found = name.look_up().await?;
    let given = HttpConnector::new_with_resolver(Given(found.addresses.to_vec()));
    let mut http = with_settings(given, deadline.saturating_duration_since(Instant::now()));
    // The addresses of the second family begin later, and end later too.
    let error: Box<dyn Error + Send + Sync> = match timeout_at(deadline, http.call(uri)).await {
        Ok(Ok(stream)) => return Ok(stream),
        Ok(Err(error)) => error.into(),
        Err(late) => NotOpenedInTime(late.into()).into(),
    };
    match fault(&*error) {
        Some(fault) if !had_its_time(fault, &found) => {
            let why = "the lookup of the name left the connection too little time";
            Err(io::Error::new(io::ErrorKind::TimedOut, why).into())
        }
        _ => Err(error),
    }
}

/// Whether this error tells what the address did: one that did not answer had most
/// of the [`CONNECT_TIMEOUT`] for that.
fn had_its_time(error: &io::Error, found: &Found) -> bool {
    error.kind() != io::ErrorKind::TimedOut || found.is_in_time
}

fn with_settings<R>(mut http: HttpConnector<R>, connect_timeout: Duration) -> HttpConnector<R> {
    http.set_connect_timeout(Some(connect_timeout));
    http.set_nodelay(true);
    http
}

/// Gives the addresses that a lookup found.
#[derive(Clone)]
struct Given(Vec<SocketAddr>);

impl Service<dns::Name> for Given {
    type Response = vec::IntoIter<SocketAddr>;
    type Error = io::Error;
    type Future = Ready<io::Result<Self::Response>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _: dns::Name) -> Self::Future {
        ready(Ok(self.0.clone().into_iter()))
    }
}

/// None of the IP addresses of a name opened a connection in the time that all
/// have together.
#[derive(Debug)]
struct NotOpenedInTime(io::Error);

impl Display for NotOpenedInTime {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("no connection opened in time")
    }
}

impl Error for NotOpenedInTime {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.0)
    }
}

/// What the address did, when a connection did not open with this error, or
/// `None` when the error does not tell.
fn fault<'a>(error: &'a (dyn Error + 'static)) -> Option<&'a io::Error> {
    // hyper-util says only with this text that the system was asked to connect.
    let connecting = iter::successors(Some(error), |&error| error.source())
        .find(|error| error.is::<NotOpenedInTime>() || error.to_string() == "tcp connect error")?;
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
    use std::{sync::Barrier, thread};

    use hyper::http::uri::PathAndQuery;
    use tokio::net::TcpListener;

    use crate::resolver::script::{Answer, FAILS, HANGS, Script, gives, is_about, silent};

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

    /// The addresses of an upstream, their order and its backups.
    type Given = (
        &'static [&'static str],
        UpstreamOrder,
        &'static [&'static str],
    );

    fn upstreams<const N: usize>(given: [Given; N], known: &[Upstream]) -> [Upstream; N] {
        let list = |names: &[&'static str]| -> Vec<_> {
            let names = names.iter().map(|&name| Authority::from_static(name));
            names.collect()
        };
        let given = given.map(|(addresses, order, backups)| config::Upstream {
            order,
            backups: list(backups),
            ..config::Upstream::of_addresses(list(addresses))
        });
        let known = Upstreams {
            of_routes: known.to_vec(),
            ..Upstreams::default()
        };
        let upstreams = Upstreams::new(&given, &known);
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
        let given = [
            (THREE, UpstreamOrder::List, &backups[..]),
            (THREE, UpstreamOrder::Turns, backups),
        ];
        let [by_list, in_turn] = upstreams(given, &[]);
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
        let given: [Given; 2] = [
            (&["a:80"], UpstreamOrder::List, &["b:80"]),
            (&["b:80"], UpstreamOrder::List, &["a:80"]),
        ];
        let known = upstreams(given, &[]);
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

    /// An upstream with the addresses `a` and `b`, the backup `c` and this probe.
    fn with_probe(
        name: &str,
        order: UpstreamOrder,
        target: &'static str,
        host: Option<&'static str>,
        seconds: u64,
    ) -> config::Upstream {
        let addresses = ["a:80", "b:80"].map(Authority::from_static);
        config::Upstream {
            name: Some(name.to_owned()),
            order,
            backups: vec![Authority::from_static("c:80")],
            probe: Some(config::Probe {
                target: PathAndQuery::from_static(target),
                host: host.map(HeaderValue::from_static),
                interval: Some(Duration::from_secs(seconds)),
            }),
            ..config::Upstream::of_addresses(addresses.into())
        }
    }

    /// The probe that the upstream has for its address with this host.
    fn probe_of<'a>(upstream: &'a Upstream, host: &str) -> &'a Arc<Probe> {
        let mut listed = upstream.0.addresses.iter().chain(&upstream.0.backups);
        let listed = listed.find(|listed| listed.host == host).unwrap();
        listed.probe.as_ref().unwrap()
    }

    // None of the probes below is sent, as the test never waits.

    #[tokio::test]
    async fn an_address_that_fails_the_probe_of_an_upstream_is_not_up_for_it() {
        let host = Some("www.example.com");
        for order in [UpstreamOrder::List, UpstreamOrder::Turns] {
            let given = [
                with_probe("health", order, "/health", host, 10),
                with_probe("other", order, "/other", host, 10),
                config::Upstream {
                    probe: None,
                    ..with_probe("without", order, "/health", host, 10)
                },
            ];
            let upstreams = Upstreams::new(&given, &Upstreams::default());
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
        let of_health = with_probe("a", UpstreamOrder::List, "/health", None, 10);
        let upstreams = Upstreams::new([&of_health], &Upstreams::default());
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
        let of_other = with_probe("a", UpstreamOrder::List, "/other", None, 10);
        let upstreams = Upstreams::new([&of_other], &upstreams);
        let upstream = upstreams.of_route(0);
        assert_eq!(next(upstream), ["a", "c"]);
        set_down(upstream, "b", false);
        assert_eq!(next(upstream), ["a", "c"]);
    }

    #[tokio::test]
    async fn upstreams_share_a_probe_with_the_same_address_host_and_path() {
        let order = UpstreamOrder::List;
        let (host, files) = (Some("www.example.com"), Some("files.example.com"));
        let given = [
            with_probe("first", order, "/health", host, 30),
            with_probe("upper", order, "/health", Some("WWW.example.com"), 20),
            with_probe("slow", order, "/health", host, 40),
            with_probe("files", order, "/health", files, 10),
            with_probe("query", order, "/health?all", host, 10),
            with_probe("own", order, "/health", None, 10),
        ];
        let known = Upstreams::new(&given, &Upstreams::default());
        assert_eq!(known.probing.len(), 4 * 3);
        let probe = |upstreams: &Upstreams, at| probe_of(upstreams.of_route(at), "a").clone();
        let first = probe(&known, 0);
        assert_eq!(first.interval(), Duration::from_secs(20));
        for (at, is_same) in [(1, true), (2, true), (3, false), (4, false), (5, false)] {
            assert_eq!(Arc::ptr_eq(&probe(&known, at), &first), is_same, "{at}");
        }

        // The next configuration keeps it, and what it found.
        first.fail();
        let given = [
            with_probe("first", order, "/health?all", files, 10),
            with_probe("other", order, "/health", host, 60),
        ];
        let upstreams = Upstreams::new(&given, &known);
        assert_eq!(upstreams.probing.len(), 2 * 3);
        assert!(Arc::ptr_eq(&probe(&upstreams, 1), &first));
        assert_eq!(first.interval(), Duration::from_secs(60));
        assert_eq!(next(upstreams.of_route(0)), ["a", "b", "c"]);
        assert_eq!(next(upstreams.of_route(1)), ["b", "c"]);
    }

    #[test]
    fn routes_share_an_upstream_by_its_name_and_none_without_one() {
        let of_addresses = || {
            let addresses = THREE.iter().map(|&name| Authority::from_static(name));
            config::Upstream {
                order: UpstreamOrder::Turns,
                ..config::Upstream::of_addresses(addresses.collect())
            }
        };
        let named = |name: &str| config::Upstream {
            name: Some(name.to_owned()),
            ..of_addresses()
        };
        let given = [
            named("a"),
            named("b"),
            of_addresses(),
            named("a"),
            of_addresses(),
        ];
        let upstreams = Upstreams::new(&given, &Upstreams::default());
        let begins = [0, 3, 0, 1, 2, 4].map(|at| next(upstreams.of_route(at))[0]);
        assert_eq!(begins, ["a", "b", "c", "a", "a", "a"]);
    }

    #[test]
    fn the_turns_begin_anew_with_the_upstream_of_a_route() {
        let given: [Given; 2] = [(THREE, UpstreamOrder::Turns, &[]); 2];
        let known = upstreams(given, &[]);
        assert_eq!(next(&known[0]), ["a", "b", "c"]);
        assert_eq!(next(&known[0].clone()), ["b", "c", "a"]);
        assert_eq!(next(&known[1]), ["a", "b", "c"]);
        set_down(&known[1], "c", true);
        assert_eq!(next(&known[0]), ["a", "b"]);
        let [upstream, _] = upstreams(given, &known);
        assert_eq!(next(&upstream), ["a", "b"]);
        assert_eq!(next(&known[0]), ["b", "a"]);
    }

    #[test]
    fn an_address_that_two_lists_write_otherwise_is_one_with_a_host_for_each() {
        let given: [Given; 2] = [
            (&["mirror.example.net:80"], UpstreamOrder::List, &[]),
            (&["Mirror.Example.net:80"], UpstreamOrder::List, &[]),
        ];
        let upstreams = upstreams(given, &[]);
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

    /// The address with the name `origin.example.com` and this port, and the script
    /// for it.
    fn named(port: u16) -> (Arc<Address>, Script) {
        let script = Script::default();
        let authority = format!("origin.example.com:{port}").parse().unwrap();
        let address = Address::new(authority, &script.resolver());
        (Arc::new(address), script)
    }

    /// Opens a connection as a request does, whose error the address gets, or as
    /// forebay does by itself. Gives whether it opened, whether that is a matter of
    /// the time, and after how long.
    async fn open(address: &Arc<Address>, is_own: bool) -> (Result<(), bool>, Duration) {
        let start = Instant::now();
        let result = if is_own {
            let result = address.connect().await;
            result.map(drop).map_err(|why| !why.contains("refused"))
        } else {
            let uri = format!("http://{}/", address.authority);
            let connecting = async { Connector::new().call(uri.parse().unwrap()).await };
            let result = address.connecting(connecting).await;
            result.map(drop).map_err(|error| {
                address.did_not_open(&*error);
                let first: &(dyn Error + 'static) = &*error;
                let mut chain = iter::successors(Some(first), |&error| error.source());
                chain.any(|error| {
                    let error = error.downcast_ref::<io::Error>();
                    error.is_some_and(|error| error.kind() == io::ErrorKind::TimedOut)
                })
            })
        };
        (result, start.elapsed())
    }

    /// Checks that a connection to a name with these answers fails after 5 seconds,
    /// and whether the address is down then.
    async fn check_silent(port: u16, cases: &[(Answer, bool)]) {
        for is_own in [true, false] {
            for (answer, is_down) in cases {
                let (address, script) = named(port);
                script.set("origin.example.com", [answer.clone()]);
                let (result, elapsed) = open(&address, is_own).await;
                let what = format!("{answer:?}, by itself: {is_own}");
                assert_eq!(result, Err(true), "{what}");
                assert!(is_about(elapsed, 5), "{elapsed:?} for {what}");
                assert_eq!(address.period().is_none(), *is_down, "{what}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_lookup_and_the_connection_have_5_seconds_together() {
        let (_first, first) = silent("127.0.0.1:0").await;
        let (_second, second) = silent(&format!("127.0.0.2:{}", first.port())).await;
        // A connection that had most of the time tells of the address.
        let cases = [
            ((0, Ok(vec![first])), true),
            ((1, Ok(vec![first])), true),
            ((0, Ok(vec![first, second])), true),
            ((1, Ok(vec![first, second])), true),
            ((3, Ok(vec![first])), false),
            ((3, Ok(vec![first, second])), false),
            (HANGS, false),
        ];
        check_silent(first.port(), &cases).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_addresses_of_both_families_have_5_seconds_together() {
        // A system may have no IPv6.
        if std::net::TcpListener::bind("[::1]:0").is_err() {
            return;
        }
        let (_first, first) = silent("127.0.0.1:0").await;
        let (_second, second) = silent(&format!("[::1]:{}", first.port())).await;
        let cases = [
            ((1, Ok(vec![second, first])), true),
            ((3, Ok(vec![second, first])), false),
        ];
        check_silent(first.port(), &cases).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_addresses_of_a_name_share_the_time_that_the_lookup_left() {
        let (_silent, silent) = silent("127.0.0.1:0").await;
        let opening = TcpListener::bind(("127.0.0.2", silent.port())).await;
        let opening = opening.unwrap();
        for is_own in [true, false] {
            let (address, script) = named(silent.port());
            let found = vec![silent, opening.local_addr().unwrap()];
            script.set("origin.example.com", [(3, Ok(found))]);
            let (result, elapsed) = open(&address, is_own).await;
            assert_eq!(result, Ok(()));
            assert!(is_about(elapsed, 4), "{elapsed:?}, by itself: {is_own}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_last_addresses_say_of_the_address_what_those_of_a_lookup_do() {
        let (_silent, silent) = silent("127.0.0.1:0").await;
        let port = silent.port();
        let refusing = SocketAddr::from(([127, 0, 0, 2], port));
        let opening = TcpListener::bind(("127.0.0.3", port)).await.unwrap();
        let opening = opening.local_addr().unwrap();
        for is_own in [true, false] {
            for (last, answer, result, seconds) in [
                (opening, FAILS, Ok(()), 0),
                (opening, HANGS, Ok(()), 2),
                (refusing, FAILS, Err(false), 0),
                (refusing, HANGS, Err(false), 2),
                (silent, FAILS, Err(true), 5),
                (silent, HANGS, Err(true), 5),
            ] {
                let (address, script) = named(port);
                script.set("origin.example.com", [gives(&[last]), answer.clone()]);
                let Host::Name(name) = &address.host else {
                    unreachable!()
                };
                name.look_up().await.unwrap();
                let what = format!("{last} and {answer:?}, by itself: {is_own}");
                let (given, elapsed) = open(&address, is_own).await;
                assert_eq!(given, result, "{what}");
                assert!(is_about(elapsed, seconds), "{elapsed:?} for {what}");
                assert_eq!(address.period().is_none(), result.is_err(), "{what}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_address_is_put_back_by_new_and_by_last_addresses_of_its_name() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let opening = listener.local_addr().unwrap();
        let refusing = SocketAddr::from(([127, 0, 0, 2], opening.port()));
        let late: Answer = (3, Ok(vec![opening]));
        for (answers, seconds) in [
            (vec![gives(&[refusing]), gives(&[opening])], 2),
            // The first try is refused after 2 seconds, and the second one has what
            // the lookup of the first gave.
            (vec![gives(&[refusing]), late, HANGS], 2 + 2 + 2 + 2),
        ] {
            let (address, script) = named(opening.port());
            script.set("origin.example.com", answers);
            assert_eq!(open(&address, false).await.0, Err(false));
            assert_eq!(address.period(), None);
            let start = Instant::now();
            let is_up = timeout(Duration::from_secs(60), address.is_up());
            assert_eq!(is_up.await.expect("it is put back"), 2);
            let elapsed = start.elapsed();
            assert!(is_about(elapsed, seconds), "{elapsed:?}, not {seconds} s");
        }
    }

    #[tokio::test]
    async fn a_reload_keeps_what_is_known_of_a_name() {
        let script = Script::default();
        let address: SocketAddr = ([192, 0, 2, 10], 80).into();
        script.set("a.example.com", [gives(&[address]), FAILS]);
        script.set("b.example.com", [gives(&[address])]);
        let mut known = Upstreams::with_resolver(script.resolver());
        for names in [
            &["a.example.com:80"][..],
            &["a.example.com:80", "b.example.com:80"],
        ] {
            let named = names.iter().map(|&a| Authority::from_static(a)).collect();
            let upstream = config::Upstream::of_addresses(named);
            known = Upstreams::new([&upstream], &known);
            for address_of_route in known.addresses() {
                let Host::Name(name) = &address_of_route.host else {
                    unreachable!()
                };
                assert_eq!(*name.look_up().await.unwrap().addresses, [address]);
            }
        }
    }
}
