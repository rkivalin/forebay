//! The configuration, which is one TOML file.

use std::{
    collections::BTreeMap,
    fmt, fs, io,
    net::{Ipv6Addr, SocketAddr},
    path::{Path, PathBuf},
    str::FromStr,
    time::Duration,
};

use hyper::{
    header::HeaderValue,
    http::uri::{Authority, PathAndQuery},
};
use serde::{
    Deserialize, Deserializer,
    de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor},
};

use crate::upstream::CONNECT_TIMEOUT;

/// What is left free on the disk where the file does not say: 500 MB.
const MIN_FREE: u64 = 500_000_000;

/// What an error says to one who has left the port out.
const NEEDS_PORT: &str = "an address needs a port, as in \"192.0.2.10:8080\"";

/// What the configuration file says. Its `FromStr` reads the text of one.
#[derive(Clone, Debug, PartialEq)]
pub struct Config {
    /// The address that forebay listens on. `None` where systemd hands it a
    /// socket.
    pub listen: Option<SocketAddr>,
    pub cache: Cache,
    /// Without it nothing can be purged.
    pub purge: Option<Purge>,
    /// Without it forebay tells no metrics.
    pub metrics: Option<Metrics>,
    /// The quotas by their names.
    pub quotas: BTreeMap<String, Quota>,
    /// The routes in the order of the file. There is at least one.
    pub routes: Vec<Route>,
}

/// The file as it is written. A route may name an upstream or a quota there that
/// the file does not have.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    listen: Option<SocketAddr>,
    cache: Cache,
    purge: Option<Purge>,
    metrics: Option<Metrics>,
    #[serde(default, rename = "quota", deserialize_with = "quotas")]
    quotas: BTreeMap<String, Quota>,
    #[serde(default, rename = "upstream", deserialize_with = "upstreams")]
    upstreams: BTreeMap<String, Upstream>,
    #[serde(rename = "route", deserialize_with = "routes")]
    routes: Vec<Route<UpstreamOfRoute>>,
}

/// Where objects are stored, and how much of them.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Cache {
    #[serde(deserialize_with = "dir")]
    pub dir: PathBuf,
    /// The bound of the sizes of the object files together, in bytes.
    #[serde(deserialize_with = "size")]
    pub size: u64,
    /// How many bytes are left free on the file system that has the directory. Zero
    /// is no floor.
    #[serde(default = "default_min_free", deserialize_with = "min_free")]
    pub min_free: u64,
}

/// What a purge asks for.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Purge {
    /// The file that holds the token.
    #[serde(deserialize_with = "token_file")]
    pub token_file: PathBuf,
}

/// Where the metrics are told.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Metrics {
    /// The address of their listener. It is another than that of the requests,
    /// unless the port is 0.
    pub listen: SocketAddr,
}

/// Space of the cache that the objects of some routes are sure of.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(
    deny_unknown_fields,
    expecting = "a table with a name, as in `[quota.NAME]`"
)]
pub struct Quota {
    /// The sizes of their files together that it has room for, in bytes. It is
    /// above zero.
    #[serde(deserialize_with = "size")]
    pub size: u64,
    /// The size of the largest file that counts to it, in bytes. It is above zero.
    /// `None` has files of every size count.
    #[serde(default, deserialize_with = "max_object")]
    pub max_object: Option<u64>,
}

/// Which requests go to an upstream, and by what rules.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Route<U = Upstream> {
    /// The host that a request must be for, without a port. `None` takes
    /// every host.
    #[serde(default, deserialize_with = "host")]
    pub host: Option<String>,
    /// What the path of a request must begin with. `None` takes every path.
    #[serde(default, deserialize_with = "path")]
    pub path: Option<String>,
    /// The path of a request must end with one of these, of which there is at
    /// least one. `None` takes every path.
    #[serde(default, deserialize_with = "suffix")]
    pub suffix: Option<Vec<String>>,
    pub upstream: U,
    /// How long a 200 is fresh that does not say so itself. `None` leaves such
    /// a response out of the cache.
    #[serde(default, deserialize_with = "lifetime")]
    pub lifetime: Option<Duration>,
    /// For how long a response may be served stale while it is revalidated,
    /// when it does not say so itself. `None` is the same as zero.
    #[serde(default, deserialize_with = "stale_while_revalidate")]
    pub stale_while_revalidate: Option<Duration>,
    /// For how long a response may be served stale when a fetch fails or is
    /// late, when it does not say so itself. `None` is the same as zero.
    #[serde(default, deserialize_with = "stale_if_error")]
    pub stale_if_error: Option<Duration>,
    /// How long the head of a response has to arrive, if not as long as by
    /// default. It is longer than a connection has to open.
    #[serde(default, deserialize_with = "head_timeout")]
    pub head_timeout: Option<Duration>,
    /// How long the body of a response may stand still, if not as long as by
    /// default. It is above zero.
    #[serde(default, deserialize_with = "body_timeout")]
    pub body_timeout: Option<Duration>,
    /// When a fetch is late, counted from its start, if not when it is by
    /// default. It is above zero.
    #[serde(default, deserialize_with = "late_after")]
    pub late_after: Option<Duration>,
    /// The name of the quota that its objects count to, if any. The configuration
    /// has it.
    #[serde(default, deserialize_with = "quota")]
    pub quota: Option<String>,
}

impl<U> Route<U> {
    /// The same route with another upstream.
    fn with_upstream<V>(self, upstream: V) -> Route<V> {
        Route {
            host: self.host,
            path: self.path,
            suffix: self.suffix,
            upstream,
            lifetime: self.lifetime,
            stale_while_revalidate: self.stale_while_revalidate,
            stale_if_error: self.stale_if_error,
            head_timeout: self.head_timeout,
            body_timeout: self.body_timeout,
            late_after: self.late_after,
            quota: self.quota,
        }
    }
}

/// What a route says of its upstream.
enum UpstreamOfRoute {
    /// The name of an `[upstream.NAME]`.
    Name(String),
    /// At least one, and none twice.
    Addresses(Vec<Authority>),
}

/// The addresses that a route sends its requests to, and how it does so.
#[derive(Clone, Debug, PartialEq)]
pub struct Upstream {
    /// The routes whose upstreams have the same name share one upstream. `None`
    /// where the route has its addresses written out: it shares it with no other.
    pub name: Option<String>,
    /// The addresses of the origin, each a host and a port. There is at least
    /// one, and none is there twice.
    pub addresses: Vec<Authority>,
    pub order: UpstreamOrder,
    /// The addresses that are asked after the others, in their order, if there are
    /// any. None is there twice or in `addresses` too.
    pub backups: Vec<Authority>,
    pub host: UpstreamHost,
    /// What forebay asks each address for by itself, to learn whether it is well.
    /// `None` has it ask nothing.
    pub probe: Option<Probe>,
}

/// What forebay asks an address for by itself, and how often.
#[derive(Clone, Debug, PartialEq)]
pub struct Probe {
    pub target: PathAndQuery,
    /// What every address gets as `Host`. `None` where each gets its own, for a
    /// probe as for a request.
    pub host: Option<HeaderValue>,
    /// How often it is sent, if not as often as by default. It is above zero.
    pub interval: Option<Duration>,
}

/// At which address of its upstream a request begins. It goes on by the list
/// from there.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum UpstreamOrder {
    /// At the first one that is up.
    #[default]
    List,
    /// At each one that is up in turn.
    Turns,
}

/// What the upstream gets as `Host`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum UpstreamHost {
    /// The host of the request.
    #[default]
    Request,
    /// For each address its own host.
    Address,
}

impl Upstream {
    /// One that a route has for itself, with these addresses and the default of
    /// everything else.
    pub fn of_addresses(addresses: Vec<Authority>) -> Self {
        Self {
            name: None,
            addresses,
            order: UpstreamOrder::default(),
            backups: Vec::new(),
            host: UpstreamHost::default(),
            probe: None,
        }
    }
}

/// An `[upstream.NAME]` as it is written.
#[derive(Deserialize)]
#[serde(
    deny_unknown_fields,
    expecting = "a table with a name, as in `[upstream.NAME]`"
)]
struct UpstreamBlock {
    #[serde(deserialize_with = "address")]
    address: Vec<Authority>,
    #[serde(default, deserialize_with = "order")]
    order: UpstreamOrder,
    #[serde(default, deserialize_with = "backup")]
    backup: Vec<Authority>,
    #[serde(default, deserialize_with = "upstream_host")]
    host: UpstreamHost,
    #[serde(default, deserialize_with = "probe")]
    probe: Option<PathAndQuery>,
    #[serde(default, deserialize_with = "probe_interval")]
    probe_interval: Option<Duration>,
    #[serde(default, deserialize_with = "probe_host")]
    probe_host: Option<HeaderValue>,
}

impl UpstreamBlock {
    /// The upstream that it describes, or what is wrong with the keys together.
    fn named(self, name: &str) -> Result<Upstream, String> {
        let mut backups = self.backup.iter();
        if let Some(address) = backups.find(|address| self.address.contains(address)) {
            return Err(format!(
                "`backup` of the upstream {name:?} names \"{address}\", which its \
                 `address` names too: an address may be there once"
            ));
        }
        for (key, is_there) in [
            ("probe_interval", self.probe_interval.is_some()),
            ("probe_host", self.probe_host.is_some()),
        ] {
            if is_there && self.probe.is_none() {
                return Err(format!(
                    "the upstream {name:?} has a `{key}` and no `probe`"
                ));
            }
        }
        match (self.host, &self.probe_host) {
            (UpstreamHost::Address, Some(_)) => {
                return Err(format!(
                    "the upstream {name:?} has a `probe_host` and `host = \"address\"`, by \
                     which a probe gets the host of each address: only one of them may be there"
                ));
            }
            (UpstreamHost::Request, None) if self.probe.is_some() => {
                return Err(format!(
                    "the upstream {name:?} has a `probe` and no `probe_host` to send with it: \
                     it needs one, or `host = \"address\"`"
                ));
            }
            _ => {}
        }
        Ok(Upstream {
            name: Some(name.to_owned()),
            addresses: self.address,
            order: self.order,
            backups: self.backup,
            host: self.host,
            probe: self.probe.map(|target| Probe {
                target,
                host: self.probe_host,
                interval: self.probe_interval,
            }),
        })
    }
}

impl Config {
    /// Reads the configuration file at `path`.
    pub fn load(path: &Path) -> Result<Self, Error> {
        fs::read_to_string(path)
            .map_err(Cause::Read)
            .and_then(|text| text.parse().map_err(Cause::Parse))
            .map_err(|cause| Error {
                path: path.to_owned(),
                cause,
            })
    }
}

impl FromStr for Config {
    type Err = toml::de::Error;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let file: File = toml::from_str(text)?;
        if let Some(Metrics { listen }) = file.metrics
            && listen.port() != 0
            && file.listen == Some(listen)
        {
            return Err(de::Error::custom(format!(
                "`listen` of `[metrics]` is {listen}, which is `listen` of the requests \
                 too: each needs an address of its own"
            )));
        }
        let mut routes = Vec::new();
        for route in file.routes {
            let number = routes.len() + 1;
            if let Some(quota) = &route.quota
                && !file.quotas.contains_key(quota)
            {
                return Err(de::Error::custom(format!(
                    "`quota` of route {number} is {quota:?}, and the file has no \
                     `[quota.{quota}]`"
                )));
            }
            let upstream = match &route.upstream {
                UpstreamOfRoute::Addresses(addresses) => Upstream::of_addresses(addresses.clone()),
                UpstreamOfRoute::Name(name) => {
                    let named = file.upstreams.get(name).cloned();
                    named.ok_or_else(|| {
                        de::Error::custom(format!(
                            "`upstream` of route {number} is {name:?}, and the file has no \
                             `[upstream.{name}]`: a text without a colon is the name of an \
                             upstream, and {NEEDS_PORT}"
                        ))
                    })?
                }
            };
            routes.push(route.with_upstream(upstream));
        }
        Ok(Self {
            listen: file.listen,
            cache: file.cache,
            purge: file.purge,
            metrics: file.metrics,
            quotas: file.quotas,
            routes,
        })
    }
}

/// Why a configuration file cannot be used. It names the file, and the key
/// where one is wrong.
#[derive(Debug)]
pub struct Error {
    path: PathBuf,
    cause: Cause,
}

#[derive(Debug)]
enum Cause {
    Read(io::Error),
    Parse(toml::de::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: ", self.path.display())?;
        match &self.cause {
            Cause::Read(error) => error.fmt(f),
            Cause::Parse(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for Error {}

fn routes<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<Route<UpstreamOfRoute>>, D::Error> {
    let routes = Vec::deserialize(deserializer)?;
    if routes.is_empty() {
        return Err(de::Error::custom(
            "`route` is empty: at least one is needed",
        ));
    }
    Ok(routes)
}

fn upstreams<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, Upstream>, D::Error> {
    deserializer.deserialize_map(Blocks {
        key: "upstream",
        one: "an upstream",
        read: |name, block: UpstreamBlock| block.named(name),
    })
}

fn quotas<'de, D: Deserializer<'de>>(deserializer: D) -> Result<BTreeMap<String, Quota>, D::Error> {
    deserializer.deserialize_map(Blocks {
        key: "quota",
        one: "a quota",
        read: |_, quota| Ok(quota),
    })
}

/// Reads all blocks `[KEY.NAME]` of one key, each of which is written as a `B` and
/// gives a `T`.
struct Blocks<B, T> {
    key: &'static str,
    /// What an error calls that which a block describes.
    one: &'static str,
    /// What a block with this name describes, or what is wrong with its keys
    /// together.
    read: fn(&str, B) -> Result<T, String>,
}

impl<'de, B: Deserialize<'de>, T> Visitor<'de> for Blocks<B, T> {
    type Value = BTreeMap<String, T>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let key = self.key;
        write!(f, "a table for each {key}, as in `[{key}.NAME]`")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut blocks: A) -> Result<Self::Value, A::Error> {
        let mut named = BTreeMap::new();
        while let Some(name) = blocks.next_key::<String>()? {
            let block = Block {
                name: &name,
                of: &self,
            };
            let value = blocks.next_value_seed(block)?;
            named.insert(name, value);
        }
        Ok(named)
    }
}

/// Reads the block that has this name, so that an error is at the block.
struct Block<'a, B, T> {
    name: &'a str,
    of: &'a Blocks<B, T>,
}

impl<'de, B: Deserialize<'de>, T> DeserializeSeed<'de> for Block<'_, B, T> {
    type Value = T;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<T, D::Error> {
        let Self { name, of } = self;
        if !is_name(name) {
            return Err(de::Error::custom(format!(
                "{name:?} is no name of {}: {NAME_HAS}",
                of.one
            )));
        }
        (of.read)(name, B::deserialize(deserializer)?).map_err(de::Error::custom)
    }
}

/// What an error says that the name of an upstream or a quota has.
const NAME_HAS: &str = "a name has one or more ASCII letters, digits, \"-\" and \"_\", \
                        and nothing else";

fn is_name(name: &str) -> bool {
    let is_in_name = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_');
    !name.is_empty() && name.bytes().all(is_in_name)
}

fn dir<'de, D: Deserializer<'de>>(deserializer: D) -> Result<PathBuf, D::Error> {
    file_path("dir", deserializer)
}

fn token_file<'de, D: Deserializer<'de>>(deserializer: D) -> Result<PathBuf, D::Error> {
    file_path("token_file", deserializer)
}

fn file_path<'de, D: Deserializer<'de>>(key: &str, deserializer: D) -> Result<PathBuf, D::Error> {
    let path = PathBuf::deserialize(deserializer)?;
    if path.as_os_str().is_empty() {
        return Err(de::Error::custom(format!(
            "`{key}` is empty: it must be a path"
        )));
    }
    Ok(path)
}

fn default_min_free() -> u64 {
    MIN_FREE
}

fn min_free<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    let size = String::deserialize(deserializer)?;
    if size == "0" {
        return Ok(0);
    }
    parse_size(&size).ok_or_else(|| {
        de::Error::custom(format!(
            "`min_free` is {size:?}: it must be \"0\" or a whole number with a \
             unit, one of kB, MB, GB, TB, KiB, MiB, GiB and TiB, as in \"500MB\""
        ))
    })
}

fn quota<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    let name = String::deserialize(deserializer)?;
    if !is_name(&name) {
        return Err(de::Error::custom(format!(
            "`quota` is {name:?}: {NAME_HAS}"
        )));
    }
    Ok(Some(name))
}

fn max_object<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    size_above_zero("max_object", deserializer).map(Some)
}

fn size<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    size_above_zero("size", deserializer)
}

fn size_above_zero<'de, D: Deserializer<'de>>(key: &str, deserializer: D) -> Result<u64, D::Error> {
    let size = String::deserialize(deserializer)?;
    let parsed = parse_size(&size).filter(|&size| size > 0);
    parsed.ok_or_else(|| {
        de::Error::custom(format!(
            "`{key}` is {size:?}: it must be a whole number above zero with a \
             unit, one of kB, MB, GB, TB, KiB, MiB, GiB and TiB, as in \"5GB\""
        ))
    })
}

fn parse_size(size: &str) -> Option<u64> {
    let (number, unit) = number_and_unit(size)?;
    let unit: u64 = match unit {
        "kB" => 1000,
        "MB" => 1000_u64.pow(2),
        "GB" => 1000_u64.pow(3),
        "TB" => 1000_u64.pow(4),
        "KiB" => 1024,
        "MiB" => 1024_u64.pow(2),
        "GiB" => 1024_u64.pow(3),
        "TiB" => 1024_u64.pow(4),
        _ => return None,
    };
    number.checked_mul(unit)
}

fn lifetime<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Duration>, D::Error> {
    duration("lifetime", deserializer)
}

fn stale_while_revalidate<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Duration>, D::Error> {
    duration("stale_while_revalidate", deserializer)
}

fn stale_if_error<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Duration>, D::Error> {
    duration("stale_if_error", deserializer)
}

fn head_timeout<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Duration>, D::Error> {
    let timeout = duration("head_timeout", deserializer)?;
    if timeout.is_some_and(|timeout| timeout <= CONNECT_TIMEOUT) {
        return Err(de::Error::custom(format!(
            "`head_timeout` is too short: it must be longer than the \
             {CONNECT_TIMEOUT:?} that a connection has to open"
        )));
    }
    Ok(timeout)
}

fn body_timeout<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Duration>, D::Error> {
    duration_above_zero("body_timeout", deserializer)
}

fn late_after<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Duration>, D::Error> {
    duration_above_zero("late_after", deserializer)
}

fn duration_above_zero<'de, D: Deserializer<'de>>(
    key: &str,
    deserializer: D,
) -> Result<Option<Duration>, D::Error> {
    let duration = duration(key, deserializer)?;
    if duration == Some(Duration::ZERO) {
        return Err(de::Error::custom(format!(
            "`{key}` is zero: it must be at least one second"
        )));
    }
    Ok(duration)
}

fn duration<'de, D: Deserializer<'de>>(
    key: &str,
    deserializer: D,
) -> Result<Option<Duration>, D::Error> {
    let duration = String::deserialize(deserializer)?;
    let parsed = parse_duration(&duration).ok_or_else(|| {
        de::Error::custom(format!(
            "`{key}` is {duration:?}: it must be a whole number with a unit, \
             one of s, m, h and d, as in \"12h\""
        ))
    })?;
    Ok(Some(parsed))
}

fn parse_duration(duration: &str) -> Option<Duration> {
    let (number, unit) = number_and_unit(duration)?;
    let unit = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 60 * 60,
        "d" => 24 * 60 * 60,
        _ => return None,
    };
    number.checked_mul(unit).map(Duration::from_secs)
}

/// Splits a whole number from the unit that follows it. `None` when there is
/// no number, no unit or a number that is too large to count.
fn number_and_unit(text: &str) -> Option<(u64, &str)> {
    let (number, unit) = text.split_at(text.find(|c: char| !c.is_ascii_digit())?);
    Some((number.parse().ok()?, unit))
}

fn host<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    host_without_port("host", deserializer).map(Some)
}

fn host_without_port<'de, D: Deserializer<'de>>(
    key: &str,
    deserializer: D,
) -> Result<String, D::Error> {
    let host = String::deserialize(deserializer)?;
    if !is_host(&host) {
        return Err(de::Error::custom(format!(
            "`{key}` is {host:?}: it must be one name or address, without a port"
        )));
    }
    Ok(host)
}

fn path<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    let path = String::deserialize(deserializer)?;
    if !path.starts_with('/') || path.contains(is_in_no_path) {
        return Err(de::Error::custom(format!(
            "`path` is {path:?}: it must begin with \"/\" and have no \"?\", \
             no \"#\" and no white space"
        )));
    }
    Ok(Some(path))
}

fn suffix<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Vec<String>>, D::Error> {
    let suffixes = deserializer.deserialize_any(OneOrList("a text or a list of texts"))?;
    if suffixes.is_empty() {
        return Err(de::Error::custom(
            "`suffix` is empty: at least one text is needed",
        ));
    }
    for suffix in &suffixes {
        if suffix.is_empty() || suffix.contains(is_in_no_path) {
            return Err(de::Error::custom(format!(
                "`suffix` is {suffix:?}: it must not be empty, and it must \
                 have no \"?\", no \"#\" and no white space"
            )));
        }
    }
    Ok(Some(suffixes))
}

/// Whether the path of a request never has this character.
fn is_in_no_path(c: char) -> bool {
    c == '?' || c == '#' || c.is_whitespace()
}

impl<'de> Deserialize<'de> for UpstreamOfRoute {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(NameOrAddresses)
    }
}

struct NameOrAddresses;

impl<'de> Visitor<'de> for NameOrAddresses {
    type Value = UpstreamOfRoute;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the name of an upstream, an address or a list of addresses")
    }

    fn visit_str<E: de::Error>(self, text: &str) -> Result<Self::Value, E> {
        if text.contains(':') {
            return addresses("upstream", vec![text.to_owned()]).map(UpstreamOfRoute::Addresses);
        }
        if !is_name(text) {
            return Err(E::custom(format!(
                "`upstream` is {text:?}: a text without a colon is the name of an upstream, \
                 but {NAME_HAS}; {NEEDS_PORT}"
            )));
        }
        Ok(UpstreamOfRoute::Name(text.to_owned()))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, list: A) -> Result<Self::Value, A::Error> {
        let list = OneOrList("a list of addresses").visit_seq(list)?;
        if let Some(text) = list.iter().find(|text| !text.contains(':')) {
            return Err(de::Error::custom(format!(
                "`upstream` is a list that has {text:?}: a list has addresses and no name of \
                 an upstream, and {NEEDS_PORT}"
            )));
        }
        addresses("upstream", list).map(UpstreamOfRoute::Addresses)
    }
}

fn address<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<Authority>, D::Error> {
    addresses("address", one_or_list_of_addresses(deserializer)?)
}

fn backup<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<Authority>, D::Error> {
    addresses("backup", one_or_list_of_addresses(deserializer)?)
}

fn one_or_list_of_addresses<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<String>, D::Error> {
    deserializer.deserialize_any(OneOrList("an address or a list of addresses"))
}

fn addresses<E: de::Error>(key: &str, list: Vec<String>) -> Result<Vec<Authority>, E> {
    if list.is_empty() {
        return Err(E::custom(format!(
            "`{key}` is empty: at least one address is needed"
        )));
    }
    let mut addresses = Vec::new();
    for text in list {
        let address = parse_address(&text).ok_or_else(|| {
            E::custom(format!(
                "`{key}` is {text:?}: it must be a name or an address with a \
                 port, as in \"192.0.2.10:8080\""
            ))
        })?;
        if addresses.contains(&address) {
            return Err(E::custom(format!(
                "`{key}` names {text:?} twice: an address may be there once"
            )));
        }
        addresses.push(address);
    }
    Ok(addresses)
}

fn order<'de, D: Deserializer<'de>>(deserializer: D) -> Result<UpstreamOrder, D::Error> {
    let order = String::deserialize(deserializer)?;
    match order.as_str() {
        "list" => Ok(UpstreamOrder::List),
        "turns" => Ok(UpstreamOrder::Turns),
        _ => Err(de::Error::custom(format!(
            "`order` is {order:?}: it must be \"list\" or \"turns\""
        ))),
    }
}

fn upstream_host<'de, D: Deserializer<'de>>(deserializer: D) -> Result<UpstreamHost, D::Error> {
    let host = String::deserialize(deserializer)?;
    match host.as_str() {
        "request" => Ok(UpstreamHost::Request),
        "address" => Ok(UpstreamHost::Address),
        _ => Err(de::Error::custom(format!(
            "`host` is {host:?}: it must be \"request\" or \"address\""
        ))),
    }
}

fn probe<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<PathAndQuery>, D::Error> {
    let probe = String::deserialize(deserializer)?;
    let parsed = parse_target(&probe).ok_or_else(|| {
        de::Error::custom(format!(
            "`probe` is {probe:?}: it must be a path that begins with \"/\", with a \
             query if it needs one, and have no \"#\", no white space and nothing \
             that has to be percent-encoded"
        ))
    })?;
    Ok(Some(parsed))
}

fn parse_target(target: &str) -> Option<PathAndQuery> {
    let is_sent_as_written =
        target.starts_with('/') && target.bytes().all(|b| b.is_ascii_graphic() && b != b'#');
    is_sent_as_written.then(|| target.parse().ok())?
}

fn probe_interval<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Duration>, D::Error> {
    duration_above_zero("probe_interval", deserializer)
}

fn probe_host<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<HeaderValue>, D::Error> {
    let host = host_without_port("probe_host", deserializer)?;
    let host = HeaderValue::from_str(&host).expect("a host is visible ASCII");
    Ok(Some(host))
}

/// Takes one text or a list of them, which may be empty. It holds what an
/// error says that it takes.
struct OneOrList(&'static str);

impl<'de> Visitor<'de> for OneOrList {
    type Value = Vec<String>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }

    fn visit_str<E: de::Error>(self, text: &str) -> Result<Self::Value, E> {
        Ok(vec![text.to_owned()])
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut list: A) -> Result<Self::Value, A::Error> {
        let mut texts = Vec::new();
        while let Some(text) = list.next_element()? {
            texts.push(text);
        }
        Ok(texts)
    }
}

/// The same address gives the same value, however its port and an IPv6
/// address are written. An `Authority` has no regard to case.
fn parse_address(address: &str) -> Option<Authority> {
    let (host, port) = address.rsplit_once(':')?;
    if !is_host(host) || !port.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let port = port.parse::<u16>().ok().filter(|&port| port != 0)?;
    match in_brackets(host) {
        Some(host) => format!("[{host}]:{port}").parse().ok(),
        None => format!("{host}:{port}").parse().ok(),
    }
}

fn in_brackets(host: &str) -> Option<Ipv6Addr> {
    host.strip_prefix('[')?.strip_suffix(']')?.parse().ok()
}

fn is_host(host: &str) -> bool {
    let is_name = !host.is_empty()
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_'));
    is_name || in_brackets(host).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str = r#"
listen = "127.0.0.1:6081"

[cache]
dir = "/var/cache/forebay"
size = "5GB"

[quota.sites]
size = "1GB"
max_object = "20MB"

[purge]
token_file = "/etc/forebay/purge-token"

[metrics]
listen = "127.0.0.1:6082"

[upstream.www]
address = ["192.0.2.10:8080", "192.0.2.20:8080"]
order = "turns"
backup = "192.0.2.30:8080"
probe = "/health"
probe_interval = "5s"
probe_host = "www.example.com"

[upstream.mirrors]
address = ["mirror.example.net:80", "mirror.example.org:80"]
host = "address"
probe = "/health"
probe_interval = "60s"

[[route]]
host = "www.example.com"
upstream = "www"
quota = "sites"

[[route]]
host = "files.example.com"
path = "/pub/"
upstream = "192.0.2.11:8080"
quota = "sites"

[[route]]
host = "mirror.example.com"
suffix = [".tar.zst", ".tar.zst.sig"]
upstream = "mirrors"
lifetime = "365d"

[[route]]
host = "mirror.example.com"
upstream = "mirrors"
lifetime = "0s"
stale_if_error = "1d"
late_after = "8s"
"#;

    #[test]
    fn the_example_of_the_design_is_read() {
        let config: Config = EXAMPLE.parse().unwrap();
        let mirrors = || Upstream {
            name: Some("mirrors".to_owned()),
            addresses: vec![
                Authority::from_static("mirror.example.net:80"),
                Authority::from_static("mirror.example.org:80"),
            ],
            order: UpstreamOrder::List,
            backups: Vec::new(),
            host: UpstreamHost::Address,
            probe: Some(Probe {
                target: PathAndQuery::from_static("/health"),
                host: None,
                interval: Some(Duration::from_secs(60)),
            }),
        };
        assert_eq!(
            config,
            Config {
                listen: Some("127.0.0.1:6081".parse().unwrap()),
                cache: Cache {
                    dir: "/var/cache/forebay".into(),
                    size: 5_000_000_000,
                    min_free: 500_000_000,
                },
                purge: Some(Purge {
                    token_file: "/etc/forebay/purge-token".into(),
                }),
                metrics: Some(Metrics {
                    listen: "127.0.0.1:6082".parse().unwrap(),
                }),
                quotas: BTreeMap::from([(
                    "sites".to_owned(),
                    Quota {
                        size: 1_000_000_000,
                        max_object: Some(20_000_000),
                    },
                )]),
                routes: vec![
                    Route {
                        host: Some("www.example.com".to_owned()),
                        path: None,
                        suffix: None,
                        upstream: Upstream {
                            name: Some("www".to_owned()),
                            addresses: vec![
                                Authority::from_static("192.0.2.10:8080"),
                                Authority::from_static("192.0.2.20:8080"),
                            ],
                            order: UpstreamOrder::Turns,
                            backups: vec![Authority::from_static("192.0.2.30:8080")],
                            host: UpstreamHost::Request,
                            probe: Some(Probe {
                                target: PathAndQuery::from_static("/health"),
                                host: Some(HeaderValue::from_static("www.example.com")),
                                interval: Some(Duration::from_secs(5)),
                            }),
                        },
                        lifetime: None,
                        stale_while_revalidate: None,
                        stale_if_error: None,
                        head_timeout: None,
                        body_timeout: None,
                        late_after: None,
                        quota: Some("sites".to_owned()),
                    },
                    Route {
                        host: Some("files.example.com".to_owned()),
                        path: Some("/pub/".to_owned()),
                        suffix: None,
                        upstream: Upstream {
                            name: None,
                            addresses: vec![Authority::from_static("192.0.2.11:8080")],
                            order: UpstreamOrder::List,
                            backups: Vec::new(),
                            host: UpstreamHost::Request,
                            probe: None,
                        },
                        lifetime: None,
                        stale_while_revalidate: None,
                        stale_if_error: None,
                        head_timeout: None,
                        body_timeout: None,
                        late_after: None,
                        quota: Some("sites".to_owned()),
                    },
                    Route {
                        host: Some("mirror.example.com".to_owned()),
                        path: None,
                        suffix: Some(vec![".tar.zst".to_owned(), ".tar.zst.sig".to_owned()]),
                        upstream: mirrors(),
                        lifetime: Some(Duration::from_secs(31_536_000)),
                        stale_while_revalidate: None,
                        stale_if_error: None,
                        head_timeout: None,
                        body_timeout: None,
                        late_after: None,
                        quota: None,
                    },
                    Route {
                        host: Some("mirror.example.com".to_owned()),
                        path: None,
                        suffix: None,
                        upstream: mirrors(),
                        lifetime: Some(Duration::ZERO),
                        stale_while_revalidate: None,
                        stale_if_error: Some(Duration::from_secs(86_400)),
                        head_timeout: None,
                        body_timeout: None,
                        late_after: Some(Duration::from_secs(8)),
                        quota: None,
                    },
                ],
            }
        );
    }

    #[test]
    fn what_may_be_left_out_can_be() {
        let config: Config = r#"
            cache = { dir = "/var/cache/forebay", size = "1GiB" }
            route = [{ upstream = "origin.example.com:80" }]
        "#
        .parse()
        .unwrap();
        assert_eq!(config.listen, None);
        assert_eq!(config.purge, None);
        assert_eq!(config.metrics, None);
        assert_eq!(config.routes[0].host, None);
        assert_eq!(config.routes[0].path, None);
        assert_eq!(config.routes[0].suffix, None);
        assert_eq!(config.routes[0].lifetime, None);
        assert_eq!(config.routes[0].stale_while_revalidate, None);
        assert_eq!(config.routes[0].stale_if_error, None);
        assert_eq!(config.routes[0].head_timeout, None);
        assert_eq!(config.routes[0].body_timeout, None);
        assert_eq!(config.routes[0].late_after, None);
        assert_eq!(config.routes[0].quota, None);
    }

    #[test]
    fn the_metrics_may_share_a_port_only_where_each_listener_gets_its_own() {
        for (requests, metrics) in [
            (r#"listen = "127.0.0.1:0""#, "127.0.0.1:0"),
            (r#"listen = "127.0.0.1:6081""#, "192.0.2.1:6081"),
            ("", "127.0.0.1:6081"),
        ] {
            let text = format!(
                r#"
                {requests}
                cache = {{ dir = "/var/cache/forebay", size = "1GiB" }}
                metrics = {{ listen = "{metrics}" }}
                route = [{{ upstream = "origin.example.com:80" }}]
                "#
            );
            let config: Config = text.parse().unwrap();
            assert_eq!(config.metrics.unwrap().listen.to_string(), metrics);
        }
    }

    #[test]
    fn sizes() {
        for (size, bytes) in [
            ("1kB", Some(1000)),
            ("20MB", Some(20_000_000)),
            ("5GB", Some(5_000_000_000)),
            ("2TB", Some(2_000_000_000_000)),
            ("1KiB", Some(1024)),
            ("16MiB", Some(16_777_216)),
            ("1GiB", Some(1_073_741_824)),
            ("1TiB", Some(1_099_511_627_776)),
            ("", None),
            ("5", None),
            ("GB", None),
            ("0GB", Some(0)),
            ("+5GB", None),
            ("5gb", None),
            ("5KB", None),
            ("1.5GB", None),
            ("-5GB", None),
            ("99999999999TB", None),
        ] {
            assert_eq!(parse_size(size), bytes, "{size:?}");
        }
    }

    #[test]
    fn the_free_space_is_a_size_or_zero_and_has_a_default() {
        let min_free = |line: &str| {
            let text = EXAMPLE.replace("size = \"5GB\"", &format!("size = \"5GB\"\n{line}"));
            let config = text.parse::<Config>();
            config.map(|config| config.cache.min_free)
        };
        for (line, expected) in [
            ("", 500_000_000),
            ("min_free = \"2GiB\"", 2_147_483_648),
            ("min_free = \"0\"", 0),
            ("min_free = \"0GB\"", 0),
        ] {
            assert_eq!(min_free(line), Ok(expected), "{line}");
        }
        for (line, expected) in [
            (
                "min_free = \"5\"",
                "`min_free` is \"5\": it must be \"0\" or",
            ),
            ("min_free = 0", "expected a string"),
        ] {
            let error = min_free(line).unwrap_err().to_string();
            assert!(error.contains(expected), "{error}");
        }
    }

    #[test]
    fn durations() {
        for (duration, seconds) in [
            ("0s", Some(0)),
            ("90s", Some(90)),
            ("15m", Some(900)),
            ("12h", Some(43_200)),
            ("365d", Some(31_536_000)),
            ("0d", Some(0)),
            ("18446744073709551615s", Some(u64::MAX)),
            ("18446744073709551616s", None),
            ("307445734561825861m", None),
            ("", None),
            ("5", None),
            ("s", None),
            ("+5s", None),
            ("-5s", None),
            ("1.5h", None),
            ("5 s", None),
            (" 5s", None),
            ("5s ", None),
            ("5S", None),
            ("5M", None),
            ("5ms", None),
            ("5w", None),
            ("1h30m", None),
        ] {
            let expected = seconds.map(Duration::from_secs);
            assert_eq!(parse_duration(duration), expected, "{duration:?}");
        }
    }

    #[test]
    fn a_route_has_times_with_a_unit() {
        let too_short = "is too short: it must be longer than the 5s that a \
                         connection has to open";
        let zero = "is zero: it must be at least one second";
        for (position, (key, least, why)) in [
            ("lifetime", 0, ""),
            ("stale_while_revalidate", 0, ""),
            ("stale_if_error", 0, ""),
            ("head_timeout", 6, too_short),
            ("body_timeout", 1, zero),
            ("late_after", 1, zero),
        ]
        .into_iter()
        .enumerate()
        {
            for (duration, seconds) in [
                ("15m", 900),
                ("6s", 6),
                ("5s", 5),
                ("1s", 1),
                ("18446744073709551615s", u64::MAX),
                ("0s", 0),
                ("0d", 0),
            ] {
                let config = with_key(&format!("{key} = {duration:?}"));
                if seconds < least {
                    let Err(error) = config else {
                        panic!("{key} = {duration:?} is not refused");
                    };
                    let error = error.to_string();
                    let expected = format!("`{key}` {why}");
                    assert!(error.contains(&expected), "{expected:?} is not in: {error}");
                    continue;
                }
                let config = config.unwrap();
                let route = &config.routes[1];
                let mut expected = [None; 6];
                expected[position] = Some(Duration::from_secs(seconds));
                let times = [
                    route.lifetime,
                    route.stale_while_revalidate,
                    route.stale_if_error,
                    route.head_timeout,
                    route.body_timeout,
                    route.late_after,
                ];
                assert_eq!(times, expected, "{key} = {duration:?}");
            }
            let needs = "it must be a whole number with a unit, one of \
                         s, m, h and d, as in \"12h\"";
            let without_unit = format!("`{key}` is \"15\": {needs}");
            let too_large = format!("`{key}` is \"18446744073709551616s\": {needs}");
            for (duration, expected) in [
                (r#""15""#, &without_unit[..]),
                (r#""18446744073709551616s""#, &too_large),
                ("15", "invalid type: integer `15`, expected a string"),
            ] {
                let error = with_key(&format!("{key} = {duration}"));
                let error = error.unwrap_err().to_string();
                assert!(error.contains(expected), "{expected:?} is not in: {error}");
                assert!(error.contains(key), "{key} is not in: {error}");
            }
        }
    }

    #[test]
    fn a_quota_has_a_size_and_may_have_a_largest_object() {
        let with_quotas = |quotas: &str| {
            let from = "[quota.sites]\nsize = \"1GB\"\nmax_object = \"20MB\"";
            assert!(EXAMPLE.contains(from));
            EXAMPLE.replacen(from, quotas, 1).parse::<Config>()
        };
        let text = r#"
            [quota.sites]
            size = "2TB"
            [quota.A-b_9]
            size = "1kB"
            max_object = "1KiB"
        "#;
        let (a, sites) = ((1000, Some(1024)), (2_000_000_000_000, None));
        let quota = |(size, max_object)| Quota { size, max_object };
        let expected = [("A-b_9", quota(a)), ("sites", quota(sites))];
        let expected = expected.map(|(name, quota)| (name.to_owned(), quota));
        assert_eq!(with_quotas(text).unwrap().quotas, expected.into());

        let sites = "[quota.sites]\nsize = \"1GB\"\n";
        let needs = "it must be a whole number above zero with a unit";
        let name = "a name has one or more ASCII letters, digits, \"-\" and \"_\", and \
                    nothing else";
        for (quotas, expected) in [
            (
                String::new(),
                "`quota` of route 1 is \"sites\", and the file has no `[quota.sites]`".to_owned(),
            ),
            (
                "[quota.Sites]\nsize = \"1GB\"".to_owned(),
                "`quota` of route 1 is \"sites\", and the file has no".to_owned(),
            ),
            (
                "[quota.sites]".to_owned(),
                "missing field `size`".to_owned(),
            ),
            (
                "[quota.sites]\nsize = \"0GB\"".to_owned(),
                format!("`size` is \"0GB\": {needs}"),
            ),
            (
                "[quota.sites]\nsize = 5".to_owned(),
                "invalid type: integer `5`, expected a string".to_owned(),
            ),
            (
                format!("{sites}max_object = \"0MB\""),
                format!("`max_object` is \"0MB\": {needs}"),
            ),
            (
                format!("{sites}max_object = \"5\""),
                format!("`max_object` is \"5\": {needs}"),
            ),
            (
                format!("{sites}max = \"5MB\""),
                "unknown field `max`".to_owned(),
            ),
            (
                format!("{sites}[quota.\"a b\"]\nsize = \"1GB\""),
                format!("\"a b\" is no name of a quota: {name}"),
            ),
            (
                format!("{sites}[quota.\"\"]\nsize = \"1GB\""),
                format!("\"\" is no name of a quota: {name}"),
            ),
            (
                format!("{sites}[quota.\u{22}ä\u{22}]\nsize = \"1GB\""),
                format!("\"ä\" is no name of a quota: {name}"),
            ),
            (
                "[quota]\nsize = \"1GB\"".to_owned(),
                "expected a table with a name, as in `[quota.NAME]`".to_owned(),
            ),
            (
                format!("{sites}[quota.other]"),
                "| [quota.other]\n".to_owned(),
            ),
        ] {
            let error = with_quotas(&quotas).unwrap_err().to_string();
            assert!(error.contains(&expected), "{expected:?} is not in: {error}");
        }
    }

    /// The upstream of a route that names an `[upstream.www]` with these keys.
    fn named(keys: &str) -> Result<Upstream, toml::de::Error> {
        let text = format!(
            "cache = {{ dir = \"/a\", size = \"1GB\" }}\n[upstream.www]\n{keys}\n\
             [[route]]\nupstream = \"www\""
        );
        let config = text.parse::<Config>();
        config.map(|config| config.routes[0].upstream.clone())
    }

    /// The same with an address before the keys.
    fn named_with(keys: &str) -> Result<Upstream, toml::de::Error> {
        named(&format!("address = \"192.0.2.11:8080\"\n{keys}"))
    }

    #[track_caller]
    fn check_refused<T: fmt::Debug>(result: Result<T, toml::de::Error>, expected: &str) {
        let error = result.expect_err(expected).to_string();
        assert!(error.contains(expected), "{expected:?} is not in: {error}");
    }

    #[test]
    fn a_route_names_one_quota_that_the_file_has() {
        let config = with_key("quota = \"sites\"");
        assert!(config.unwrap_err().to_string().contains("duplicate key"));
        let second = |quota: &str| {
            let text = EXAMPLE.replace("quota = \"sites\"", "");
            let path = "path = \"/pub/\"";
            text.replacen(path, &format!("quota = {quota}"), 1)
                .parse::<Config>()
        };
        let routes = second("\"sites\"").unwrap().routes;
        let quotas = routes.iter().map(|route| route.quota.as_deref());
        assert!(quotas.eq([None, Some("sites"), None, None]));
        for (quota, expected) in [
            (
                "\"other\"",
                "`quota` of route 2 is \"other\", and the file has no `[quota.other]`",
            ),
            (
                "\"\"",
                "`quota` is \"\": a name has one or more ASCII letters",
            ),
            ("\"a b\"", "`quota` is \"a b\": a name has one or more"),
            ("[\"sites\"]", "invalid type: sequence, expected a string"),
        ] {
            let error = second(quota).unwrap_err().to_string();
            assert!(error.contains(expected), "{expected:?} is not in: {error}");
        }
    }

    #[test]
    fn an_upstream_needs_only_an_address() {
        let expected = Upstream {
            name: Some("www".to_owned()),
            addresses: vec![Authority::from_static("192.0.2.11:8080")],
            order: UpstreamOrder::List,
            backups: Vec::new(),
            host: UpstreamHost::Request,
            probe: None,
        };
        assert_eq!(named_with(""), Ok(expected));
        check_refused(named("order = \"turns\""), "missing field `address`");
        check_refused(
            named_with("upstream = \"192.0.2.10:8080\""),
            "unknown field `upstream`",
        );
    }

    #[test]
    fn an_order_is_the_list_or_turns() {
        for (value, expected) in [
            ("list", UpstreamOrder::List),
            ("turns", UpstreamOrder::Turns),
        ] {
            let upstream = named_with(&format!("order = {value:?}")).unwrap();
            assert_eq!(upstream.order, expected);
        }
        for (value, expected) in [
            (
                r#""Turns""#,
                "`order` is \"Turns\": it must be \"list\" or \"turns\"",
            ),
            (r#""""#, "`order` is \"\": it must be"),
            ("true", "invalid type: boolean `true`, expected a string"),
            (r#"["turns"]"#, "invalid type: sequence, expected a string"),
        ] {
            check_refused(named_with(&format!("order = {value}")), expected);
        }
    }

    #[test]
    fn the_host_of_an_upstream_is_that_of_the_request_or_of_the_address() {
        for (value, expected) in [
            ("request", UpstreamHost::Request),
            ("address", UpstreamHost::Address),
        ] {
            let upstream = named_with(&format!("host = {value:?}")).unwrap();
            assert_eq!(upstream.host, expected);
        }
        for (value, expected) in [
            (
                r#""Address""#,
                "`host` is \"Address\": it must be \"request\" or \"address\"",
            ),
            (r#""""#, "`host` is \"\": it must be"),
            ("true", "invalid type: boolean `true`, expected a string"),
            ("{ address = {} }", "invalid type: map, expected a string"),
        ] {
            check_refused(named_with(&format!("host = {value}")), expected);
        }
    }

    /// The upstream with `host = "address"` and these keys.
    fn with_own_host(keys: &str) -> Result<Upstream, toml::de::Error> {
        named_with(&format!("host = \"address\"\n{keys}"))
    }

    #[test]
    fn a_probe_is_a_path_with_a_query_if_it_needs_one() {
        for probe in ["/", "/health", "/health?of=all&b", "//a/%20/b"] {
            let upstream = with_own_host(&format!("probe = {probe:?}")).unwrap();
            let expected = Probe {
                target: PathAndQuery::from_static(probe),
                host: None,
                interval: None,
            };
            assert_eq!(upstream.probe, Some(expected));
        }
        for probe in [
            "",
            "health",
            "?a",
            "*",
            "http://192.0.2.10/",
            "/a#b",
            "/a b",
            "/a\t",
            "/ä",
            "/a<b",
        ] {
            let expected = format!("`probe` is {probe:?}: it must be a path that begins with");
            check_refused(with_own_host(&format!("probe = {probe:?}")), &expected);
        }
        let expected = "invalid type: integer `5`, expected a string";
        check_refused(with_own_host("probe = 5"), expected);
    }

    #[test]
    fn a_probe_has_an_interval_of_a_second_or_more() {
        for (interval, seconds) in [("1s", 1), ("2m", 120), ("18446744073709551615s", u64::MAX)] {
            let keys = format!("probe = \"/\"\nprobe_interval = {interval:?}");
            let probe = with_own_host(&keys).unwrap().probe.unwrap();
            assert_eq!(probe.interval, Some(Duration::from_secs(seconds)));
        }
        for (keys, expected) in [
            (
                "probe = \"/\"\nprobe_interval = \"0s\"",
                "`probe_interval` is zero: it must be at least one second",
            ),
            (
                "probe = \"/\"\nprobe_interval = \"10\"",
                "`probe_interval` is \"10\": it must be a whole number with a unit",
            ),
            (
                "probe_interval = \"10s\"",
                "the upstream \"www\" has a `probe_interval` and no `probe`",
            ),
        ] {
            check_refused(with_own_host(keys), expected);
        }
    }

    #[test]
    fn a_probe_has_a_host_unless_it_gets_that_of_each_address() {
        for host in ["www.example.com", "192.0.2.10", "[2001:db8::10]"] {
            let keys = format!("probe = \"/\"\nprobe_host = {host:?}");
            let probe = named_with(&keys).unwrap().probe.unwrap();
            assert_eq!(probe.host.unwrap(), host);
        }
        let needs_one = "the upstream \"www\" has a `probe` and no `probe_host` to send with \
                         it: it needs one, or `host = \"address\"`";
        let without_probe = "the upstream \"www\" has a `probe_host` and no `probe`";
        let with_both = "the upstream \"www\" has a `probe_host` and `host = \"address\"`, by \
                         which a probe gets the host of each address";
        for (keys, expected) in [
            ("probe = \"/\"", needs_one),
            ("probe = \"/\"\nhost = \"request\"", needs_one),
            ("probe_host = \"a\"", without_probe),
            ("probe_host = \"a\"\nhost = \"address\"", without_probe),
            (
                "probe = \"/\"\nprobe_host = \"a\"\nhost = \"address\"",
                with_both,
            ),
            (
                "probe = \"/\"\nprobe_host = \"a:80\"",
                "`probe_host` is \"a:80\": it must be one name or address, without a port",
            ),
            (
                "probe = \"/\"\nprobe_host = \"\"",
                "`probe_host` is \"\": it must be one name or address, without a port",
            ),
        ] {
            check_refused(named_with(keys), expected);
        }
    }

    #[test]
    fn addresses() {
        for (address, valid) in [
            ("192.0.2.10:8080", true),
            ("[2001:db8::10]:8080", true),
            ("origin.example.com:80", true),
            ("origin.example.com", false),
            ("origin.example.com:", false),
            ("origin.example.com:0", false),
            ("origin.example.com:65536", false),
            ("192.0.2.10:+80", false),
            (":8080", false),
            ("http://192.0.2.10:8080", false),
            ("user@192.0.2.10:8080", false),
            ("192.0.2.10:8080/path", false),
            ("2001:db8::10:8080", false),
        ] {
            assert_eq!(parse_address(address).is_some(), valid, "{address:?}");
        }
    }

    /// The upstream of a route that has this as its `upstream`, in a file that has
    /// an `[upstream.www]` and an `[upstream.Www_2-a]`.
    fn with_upstream(upstream: &str) -> Result<Upstream, toml::de::Error> {
        let text = format!(
            r#"
            cache = {{ dir = "/a", size = "1GB" }}
            upstream.www = {{ address = "192.0.2.1:80" }}
            upstream.Www_2-a = {{ address = "192.0.2.2:80" }}
            route = [{{ upstream = "192.0.2.3:80" }}, {{ upstream = {upstream} }}]
            "#
        );
        let config = text.parse::<Config>();
        config.map(|config| config.routes[1].upstream.clone())
    }

    #[test]
    fn a_route_names_an_upstream_or_has_an_address_or_a_list_of_them() {
        for (upstream, name, expected) in [
            (r#""www""#, Some("www"), &["192.0.2.1:80"][..]),
            (r#""Www_2-a""#, Some("Www_2-a"), &["192.0.2.2:80"]),
            (r#""www:80""#, None, &["www:80"]),
            (r#""192.0.2.10:8080""#, None, &["192.0.2.10:8080"]),
            (r#"["192.0.2.10:8080"]"#, None, &["192.0.2.10:8080"]),
            (
                r#"["b.example.com:80", "a.example.com:80", "b.example.com:81"]"#,
                None,
                &["b.example.com:80", "a.example.com:80", "b.example.com:81"],
            ),
        ] {
            let addresses = expected.iter().map(|&a| Authority::from_static(a));
            let expected = Upstream {
                name: name.map(str::to_owned),
                ..Upstream::of_addresses(addresses.collect())
            };
            assert_eq!(with_upstream(upstream), Ok(expected), "{upstream}");
        }
    }

    #[test]
    fn a_route_that_names_no_upstream_of_the_file_is_refused() {
        for name in ["mirrors", "WWW", "localhost"] {
            let expected = format!(
                "`upstream` of route 2 is {name:?}, and the file has no `[upstream.{name}]`: a \
                 text without a colon is the name of an upstream, and an address needs a port, \
                 as in \"192.0.2.10:8080\""
            );
            check_refused(with_upstream(&format!("{name:?}")), &expected);
        }
        for text in ["", "192.0.2.10", "a b", "ä"] {
            let expected = format!(
                "`upstream` is {text:?}: a text without a colon is the name of an upstream, but \
                 a name has one or more ASCII letters, digits, \"-\" and \"_\", and nothing \
                 else; an address needs a port"
            );
            check_refused(with_upstream(&format!("{text:?}")), &expected);
        }
        for list in [r#"["www"]"#, r#"["192.0.2.10:8080", "www"]"#] {
            let expected = "`upstream` is a list that has \"www\": a list has addresses and no \
                            name of an upstream, and an address needs a port";
            check_refused(with_upstream(list), expected);
        }
    }

    #[test]
    fn an_upstream_is_checked_also_when_no_route_names_it() {
        let with_block = |name: &str, keys: &str| {
            let text = format!("{EXAMPLE}\n[upstream.{name}]\n{keys}");
            text.parse::<Config>()
        };
        let address = "address = \"192.0.2.40:8080\"";
        let example: Config = EXAMPLE.parse().unwrap();
        for name in ["other", "0", "-", "_", "a-B_9"] {
            assert_eq!(with_block(name, address).as_ref(), Ok(&example), "{name}");
        }
        for (name, text) in [
            (r#""""#, r#""""#),
            (r#""a.b""#, r#""a.b""#),
            (r#""a:80""#, r#""a:80""#),
            (r#""a b""#, r#""a b""#),
            (r#""ä""#, r#""ä""#),
        ] {
            let expected = format!("{text} is no name of an upstream: a name has one or more");
            check_refused(with_block(name, address), &expected);
        }
        let probe = format!("{address}\nprobe = \"/\"");
        check_refused(
            with_block("other", &probe),
            "the upstream \"other\" has a `probe` and no `probe_host`",
        );
        check_refused(with_block("other", ""), "missing field `address`");
        check_refused(
            format!("{EXAMPLE}\n[upstream]\n{address}").parse::<Config>(),
            "expected a table with a name, as in `[upstream.NAME]`",
        );
    }

    #[test]
    fn an_error_of_an_upstream_is_at_its_block() {
        let text =
            format!("{EXAMPLE}\n[upstream.other]\naddress = \"192.0.2.40:8080\"\nprobe = \"/\"");
        check_refused(text.parse::<Config>(), "| [upstream.other]\n");
    }

    #[test]
    fn a_list_that_is_empty_or_names_an_address_twice_is_refused() {
        for (list, expected) in [
            ("[]", "is empty: at least one address is needed"),
            (
                r#"["192.0.2.10:8080", "192.0.2.20:8080", "192.0.2.10:8080"]"#,
                "names \"192.0.2.10:8080\" twice",
            ),
            (
                r#"["origin.example.com:80", "Origin.Example.com:80"]"#,
                "names \"Origin.Example.com:80\" twice",
            ),
            (
                r#"["192.0.2.10:80", "192.0.2.10:080"]"#,
                "names \"192.0.2.10:080\" twice",
            ),
            (
                r#"["[2001:db8::a]:80", "[2001:DB8:0::A]:80"]"#,
                "names \"[2001:DB8:0::A]:80\" twice",
            ),
            (
                r#"["192.0.2.10:8080", "192.0.2.20:"]"#,
                "is \"192.0.2.20:\": it must be a name or an address",
            ),
        ] {
            check_refused(with_upstream(list), &format!("`upstream` {expected}"));
            let in_block = named(&format!("address = {list}"));
            check_refused(in_block, &format!("`address` {expected}"));
            let as_backup = named_with(&format!("backup = {list}"));
            check_refused(as_backup, &format!("`backup` {expected}"));
        }
        let expected = "expected the name of an upstream, an address or a list of addresses";
        check_refused(with_upstream("8080"), expected);
        let expected = "expected an address or a list of addresses";
        check_refused(named("address = 8080"), expected);
        check_refused(named_with("backup = 8080"), expected);
    }

    #[test]
    fn the_address_and_the_backup_of_an_upstream_are_one_or_a_list() {
        for (list, expected) in [
            (r#""192.0.2.10:8080""#, &["192.0.2.10:8080"][..]),
            (
                r#"["b.example.com:80", "a.example.com:80", "192.0.2.11:80"]"#,
                &["b.example.com:80", "a.example.com:80", "192.0.2.11:80"],
            ),
        ] {
            let upstream = named(&format!("address = {list}")).unwrap();
            assert_eq!(upstream.addresses, expected, "{list}");
            let upstream = named_with(&format!("backup = {list}")).unwrap();
            assert_eq!(upstream.backups, expected, "{list}");
        }
        for key in ["address", "backup"] {
            let keys = format!("{key} = \"192.0.2.10\"");
            let result = match key {
                "address" => named(&keys),
                _ => named_with(&keys),
            };
            let expected = format!("`{key}` is \"192.0.2.10\": it must be a name or an address");
            check_refused(result, &expected);
        }
        check_refused(
            named_with(r#"backup = ["192.0.2.10:8080", "192.0.2.11:08080"]"#),
            "`backup` of the upstream \"www\" names \"192.0.2.11:8080\", which its `address` \
             names too",
        );
    }

    /// The configuration of the example with this in place of the `path` of its
    /// second route.
    fn with_key(key: &str) -> Result<Config, toml::de::Error> {
        let path = r#"path = "/pub/""#;
        assert!(EXAMPLE.contains(path));
        EXAMPLE.replacen(path, key, 1).parse()
    }

    #[test]
    fn a_suffix_is_a_text_or_a_list_of_them() {
        for (suffix, expected) in [
            (r#"".zip""#, &[".zip"][..]),
            (r#"[".zip"]"#, &[".zip"]),
            (r#"[".zip.sig", ".ZIP", "/"]"#, &[".zip.sig", ".ZIP", "/"]),
        ] {
            let config = with_key(&format!("suffix = {suffix}")).unwrap();
            let expected = expected.iter().map(|&text| text.to_owned()).collect();
            assert_eq!(config.routes[1].suffix, Some(expected), "{suffix}");
        }
    }

    #[test]
    fn a_suffix_that_ends_no_path_is_refused() {
        for (suffix, expected) in [
            ("[]", "`suffix` is empty: at least one text is needed"),
            (r#""""#, "`suffix` is \"\": it must not be empty,"),
            (r#"[".zip", ""]"#, "`suffix` is \"\": it must not be empty,"),
            (r#"".zip?a""#, "`suffix` is \".zip?a\": it must not be"),
            (
                r#"[".zip", ".a#b"]"#,
                "`suffix` is \".a#b\": it must not be",
            ),
            (r#"".a b""#, "`suffix` is \".a b\": it must not be"),
            ("5", "expected a text or a list of texts"),
            ("[5]", "expected a string"),
        ] {
            let error = with_key(&format!("suffix = {suffix}"));
            let error = error.unwrap_err().to_string();
            assert!(error.contains(expected), "{expected:?} is not in: {error}");
        }
    }

    #[test]
    fn an_error_names_the_key_and_what_is_wrong_with_it() {
        for (from, to, expected) in [
            ("listen = ", "listne = ", "unknown field `listne`"),
            ("dir = ", "path = ", "unknown field `path`"),
            ("token_file = ", "token = ", "unknown field `token`"),
            ("path = ", "prefix = ", "unknown field `prefix`"),
            ("listen = \"127.0.0.1:6082\"", "", "missing field `listen`"),
            (
                "listen = \"127.0.0.1:6082\"",
                "listen = \"127.0.0.1:6082\"\ntoken = \"a\"",
                "unknown field `token`",
            ),
            (
                "127.0.0.1:6082",
                "localhost:6082",
                "listen = \"localhost:6082\"",
            ),
            (
                "127.0.0.1:6082",
                "127.0.0.1:6081",
                "`listen` of `[metrics]` is 127.0.0.1:6081, which is `listen` of the \
                 requests too",
            ),
            ("size = \"5GB\"", "", "missing field `size`"),
            (
                "upstream = \"192.0.2.11:8080\"",
                "",
                "missing field `upstream`",
            ),
            ("127.0.0.1:6081", "127.0.0.1", "listen = \"127.0.0.1\""),
            ("/var/cache/forebay", "", "`dir` is empty"),
            ("/etc/forebay/purge-token", "", "`token_file` is empty"),
            (
                "5GB",
                "0GB",
                "`size` is \"0GB\": it must be a whole number above zero",
            ),
            ("5GB", "5", "`size` is \"5\": it must be a whole number"),
            ("\"5GB\"", "5", "size = 5"),
            (
                "host = \"www.example.com\"\nupstream",
                "host = \"www.example.com:80\"\nupstream",
                "`host` is \"www.example.com:80\": it must be one name",
            ),
            (
                "host = \"www.example.com\"\nupstream",
                "host = \"*.example.com\"\nupstream",
                "`host` is \"*.example.com\": it must be one name",
            ),
            (
                "/pub/",
                "pub/",
                "`path` is \"pub/\": it must begin with \"/\"",
            ),
            (
                "/pub/",
                "/pub?a",
                "`path` is \"/pub?a\": it must begin with \"/\" and have no",
            ),
            (
                "/pub/",
                "/pub#a",
                "`path` is \"/pub#a\": it must begin with \"/\" and have no",
            ),
            (
                "/pub/",
                "/pub a",
                "`path` is \"/pub a\": it must begin with \"/\" and have no",
            ),
            (
                "192.0.2.11:8080",
                "192.0.2.11:+80",
                "`upstream` is \"192.0.2.11:+80\": it must be",
            ),
            (
                "192.0.2.11:8080",
                "192.0.2.11",
                "`upstream` is \"192.0.2.11\": a text without a colon is the name",
            ),
        ] {
            assert!(EXAMPLE.contains(from), "{from:?} is not in the example");
            let error = EXAMPLE
                .replacen(from, to, 1)
                .parse::<Config>()
                .expect_err(expected)
                .to_string();
            assert!(error.contains(expected), "{expected:?} is not in: {error}");
        }
    }

    #[test]
    fn what_is_of_an_upstream_is_no_key_of_a_route() {
        for (key, value) in [
            ("upstream_order", "turns"),
            ("upstream_backup", "192.0.2.10:8080"),
            ("upstream_host", "address"),
            ("probe", "/health"),
            ("probe_interval", "5s"),
            ("probe_host", "www.example.com"),
        ] {
            let result = with_key(&format!("{key} = {value:?}"));
            check_refused(result, &format!("unknown field `{key}`"));
        }
    }

    #[test]
    fn a_configuration_has_a_route() {
        let without = EXAMPLE.split("[[route]]").next().unwrap();
        for (config, expected) in [
            (without.to_owned(), "missing field `route`"),
            (format!("route = []\n{without}"), "`route` is empty"),
        ] {
            let error = config.parse::<Config>().unwrap_err().to_string();
            assert!(error.contains(expected), "{expected:?} is not in: {error}");
        }
    }

    #[test]
    fn a_file_that_cannot_be_read_is_named() {
        let error = Config::load(Path::new("/nonexistent/forebay.toml")).unwrap_err();
        assert!(
            error.to_string().starts_with("/nonexistent/forebay.toml: "),
            "{error}"
        );
    }
}
