//! The addresses of the upstreams, and which of them are down.

use std::{
    collections::HashMap,
    error::Error,
    io, iter,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use hyper::{header::HeaderValue, http::uri::Authority};
use tokio::{
    net::{TcpStream, lookup_host},
    time::{sleep, timeout},
};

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

/// The addresses that the requests of a route go to. A clone shares them.
#[derive(Clone)]
pub struct Upstream(Arc<[Listed]>);

/// An address as the list of a route has it.
pub struct Listed {
    pub address: Arc<Address>,
    /// What the address gets as `Host` where that is to be its own: its name as
    /// this list writes it, or its IP address, with the port unless that is 80.
    pub host: HeaderValue,
}

impl Upstream {
    /// An upstream for each of `lists`, with its addresses in their order. An
    /// address is the same one in each list that names it, and the one that
    /// `known` has, if one of those does. Any other is up.
    pub fn for_each<'a>(
        lists: impl IntoIterator<Item = &'a [Authority]>,
        known: &[Self],
    ) -> Vec<Self> {
        let mut known: HashMap<_, _> = known
            .iter()
            .flat_map(|upstream| upstream.0.iter())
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
        lists
            .into_iter()
            .map(|list| Self(list.iter().map(&mut address).collect()))
            .collect()
    }

    /// The addresses that are up, in the order in which they are asked. Each is
    /// looked at only when its turn comes.
    pub fn up(&self) -> impl Iterator<Item = &Listed> {
        self.0
            .iter()
            .filter(|listed| !listed.address.is_down.load(Ordering::Acquire))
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
    use std::fmt::{self, Display, Formatter};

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

    #[test]
    fn an_address_that_two_lists_write_otherwise_is_one_with_a_host_for_each() {
        let lists = ["mirror.example.net:80", "Mirror.Example.net:80"];
        let lists = lists.map(|address| [Authority::from_static(address)]);
        let upstreams = Upstream::for_each(lists.iter().map(|list| &list[..]), &[]);
        let [first, second] = [0, 1].map(|at| upstreams[at].up().next().unwrap());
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
