//! The addresses of the upstreams, and which of them are down.

use std::{
    collections::HashMap,
    fmt::Display,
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

    /// Takes note that a connection to it did not open, for the reason `why`.
    /// It is down from here on, until a connection that forebay tries by itself
    /// opens.
    pub fn did_not_open(self: &Arc<Self>, why: &dyn Display) {
        if !self.is_down.swap(true, Ordering::AcqRel) {
            tracing::warn!("{} is down: {why}", self.authority);
            tokio::spawn(put_back(Arc::downgrade(self)));
        }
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
