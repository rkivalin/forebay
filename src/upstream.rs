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

use hyper::http::uri::Authority;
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
pub struct Upstream(Arc<[Arc<Address>]>);

impl Upstream {
    /// An upstream for each of `lists`, with its addresses in their order. An
    /// address is the same one in each list that names it. All are up.
    pub fn for_each<'a>(lists: impl IntoIterator<Item = &'a [Authority]>) -> Vec<Self> {
        let mut known = HashMap::new();
        let mut address = |authority: &Authority| {
            let address = known
                .entry(authority.clone())
                .or_insert_with(|| Arc::new(Address::new(authority.clone())));
            address.clone()
        };
        lists
            .into_iter()
            .map(|list| Self(list.iter().map(&mut address).collect()))
            .collect()
    }

    /// The addresses that are up, in the order in which they are asked. Each is
    /// looked at only when its turn comes.
    pub fn up(&self) -> impl Iterator<Item = &Arc<Address>> {
        self.0
            .iter()
            .filter(|address| !address.is_down.load(Ordering::Acquire))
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
