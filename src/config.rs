//! The configuration, which is one TOML file.

use std::{
    fmt, fs, io,
    net::{Ipv6Addr, SocketAddr},
    path::{Path, PathBuf},
    str::FromStr,
    time::Duration,
};

use hyper::http::uri::{Authority, PathAndQuery};
use serde::{
    Deserialize, Deserializer,
    de::{self, SeqAccess, Visitor},
};

use crate::upstream::CONNECT_TIMEOUT;

/// What is left free on the disk where the file does not say: 500 MB.
const MIN_FREE: u64 = 500_000_000;

/// What the configuration file says. Its `FromStr` reads the text of one.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The address that forebay listens on. `None` where systemd hands it a
    /// socket.
    pub listen: Option<SocketAddr>,
    pub cache: Cache,
    /// Without it nothing can be purged.
    pub purge: Option<Purge>,
    /// Without it forebay tells no metrics.
    pub metrics: Option<Metrics>,
    /// The routes in the order of the file. There is at least one.
    #[serde(rename = "route", deserialize_with = "routes")]
    pub routes: Vec<Route>,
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

/// Which requests go to an upstream.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Route {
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
    /// The addresses of the origin, each a host and a port. There is at least
    /// one, and none is there twice.
    #[serde(deserialize_with = "upstream")]
    pub upstream: Vec<Authority>,
    #[serde(default, deserialize_with = "upstream_order")]
    pub upstream_order: UpstreamOrder,
    /// The addresses that are asked after those of `upstream`, in their order,
    /// if there are any. None is there twice or in `upstream` too.
    #[serde(default, deserialize_with = "upstream_backup")]
    pub upstream_backup: Vec<Authority>,
    #[serde(default, deserialize_with = "upstream_host")]
    pub upstream_host: UpstreamHost,
    /// What forebay asks each address for by itself, to learn whether it is well.
    /// `None` has it ask nothing. A route with one has a `host` too, unless each
    /// address gets its own as `Host`.
    #[serde(default, deserialize_with = "probe")]
    pub probe: Option<PathAndQuery>,
    /// How often it does so, if not as often as by default. It is above zero, and
    /// there only with a `probe`.
    #[serde(default, deserialize_with = "probe_interval")]
    pub probe_interval: Option<Duration>,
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
    /// Whose objects go first when room is needed: those of the route with the
    /// lowest number.
    #[serde(default, deserialize_with = "eviction_order")]
    pub eviction_order: i32,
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
        let config: Self = toml::from_str(text)?;
        if let Some(Metrics { listen }) = config.metrics
            && listen.port() != 0
            && config.listen == Some(listen)
        {
            return Err(de::Error::custom(format!(
                "`listen` of `[metrics]` is {listen}, which is `listen` of the requests \
                 too: each needs an address of its own"
            )));
        }
        Ok(config)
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

fn routes<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<Route>, D::Error> {
    let routes: Vec<Route> = Vec::deserialize(deserializer)?;
    if routes.is_empty() {
        return Err(de::Error::custom(
            "`route` is empty: at least one is needed",
        ));
    }
    for (at, route) in routes.iter().enumerate() {
        let mut backups = route.upstream_backup.iter();
        if let Some(address) = backups.find(|address| route.upstream.contains(address)) {
            return Err(de::Error::custom(format!(
                "`upstream_backup` of route {} names \"{address}\", which its \
                 `upstream` names too: an address may be there once",
                at + 1
            )));
        }
        if route.probe.is_none() && route.probe_interval.is_some() {
            return Err(de::Error::custom(format!(
                "route {} has a `probe_interval` and no `probe`",
                at + 1
            )));
        }
        let has_host = route.host.is_some() || route.upstream_host == UpstreamHost::Address;
        if route.probe.is_some() && !has_host {
            return Err(de::Error::custom(format!(
                "route {} has a `probe` and no `host` to send with it: it needs one, \
                 or `upstream_host = \"address\"`",
                at + 1
            )));
        }
    }
    Ok(routes)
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

fn size<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    let size = String::deserialize(deserializer)?;
    let parsed = parse_size(&size).filter(|&size| size > 0);
    parsed.ok_or_else(|| {
        de::Error::custom(format!(
            "`size` is {size:?}: it must be a whole number above zero with a \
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
    let host = String::deserialize(deserializer)?;
    if !is_host(&host) {
        return Err(de::Error::custom(format!(
            "`host` is {host:?}: it must be one name or address, without a port"
        )));
    }
    Ok(Some(host))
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

fn upstream<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<Authority>, D::Error> {
    addresses("upstream", deserializer)
}

fn upstream_backup<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<Authority>, D::Error> {
    addresses("upstream_backup", deserializer)
}

fn addresses<'de, D: Deserializer<'de>>(
    key: &str,
    deserializer: D,
) -> Result<Vec<Authority>, D::Error> {
    let list = deserializer.deserialize_any(OneOrList("an address or a list of addresses"))?;
    if list.is_empty() {
        return Err(de::Error::custom(format!(
            "`{key}` is empty: at least one address is needed"
        )));
    }
    let mut addresses = Vec::new();
    for text in list {
        let address = parse_address(&text).ok_or_else(|| {
            de::Error::custom(format!(
                "`{key}` is {text:?}: it must be a name or an address with a \
                 port, as in \"192.0.2.10:8080\""
            ))
        })?;
        if addresses.contains(&address) {
            return Err(de::Error::custom(format!(
                "`{key}` names {text:?} twice: an address may be there once"
            )));
        }
        addresses.push(address);
    }
    Ok(addresses)
}

fn upstream_order<'de, D: Deserializer<'de>>(deserializer: D) -> Result<UpstreamOrder, D::Error> {
    let order = String::deserialize(deserializer)?;
    match order.as_str() {
        "list" => Ok(UpstreamOrder::List),
        "turns" => Ok(UpstreamOrder::Turns),
        _ => Err(de::Error::custom(format!(
            "`upstream_order` is {order:?}: it must be \"list\" or \"turns\""
        ))),
    }
}

fn upstream_host<'de, D: Deserializer<'de>>(deserializer: D) -> Result<UpstreamHost, D::Error> {
    let host = String::deserialize(deserializer)?;
    match host.as_str() {
        "request" => Ok(UpstreamHost::Request),
        "address" => Ok(UpstreamHost::Address),
        _ => Err(de::Error::custom(format!(
            "`upstream_host` is {host:?}: it must be \"request\" or \"address\""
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

fn eviction_order<'de, D: Deserializer<'de>>(deserializer: D) -> Result<i32, D::Error> {
    deserializer.deserialize_any(EvictionOrder)
}

struct EvictionOrder;

impl Visitor<'_> for EvictionOrder {
    type Value = i32;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "a whole number from {} to {}", i32::MIN, i32::MAX)
    }

    fn visit_i64<E: de::Error>(self, order: i64) -> Result<i32, E> {
        i32::try_from(order).map_err(|_| {
            E::custom(format!(
                "`eviction_order` is {order}: it must be a whole number from {} to {}",
                i32::MIN,
                i32::MAX
            ))
        })
    }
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

[purge]
token_file = "/etc/forebay/purge-token"

[metrics]
listen = "127.0.0.1:6082"

[[route]]
host = "www.example.com"
upstream = ["192.0.2.10:8080", "192.0.2.20:8080"]
upstream_order = "turns"
upstream_backup = "192.0.2.30:8080"
probe = "/health"
probe_interval = "5s"

[[route]]
host = "files.example.com"
path = "/pub/"
upstream = "192.0.2.11:8080"

[[route]]
host = "mirror.example.com"
suffix = [".tar.zst", ".tar.zst.sig"]
upstream = ["mirror.example.net:80", "mirror.example.org:80"]
upstream_host = "address"
lifetime = "365d"
eviction_order = -1

[[route]]
host = "mirror.example.com"
upstream = ["mirror.example.net:80", "mirror.example.org:80"]
upstream_host = "address"
lifetime = "0s"
stale_if_error = "1d"
late_after = "8s"
"#;

    #[test]
    fn the_example_of_the_design_is_read() {
        let config: Config = EXAMPLE.parse().unwrap();
        let mirrors = || {
            vec![
                Authority::from_static("mirror.example.net:80"),
                Authority::from_static("mirror.example.org:80"),
            ]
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
                routes: vec![
                    Route {
                        host: Some("www.example.com".to_owned()),
                        path: None,
                        suffix: None,
                        upstream: vec![
                            Authority::from_static("192.0.2.10:8080"),
                            Authority::from_static("192.0.2.20:8080"),
                        ],
                        upstream_order: UpstreamOrder::Turns,
                        upstream_backup: vec![Authority::from_static("192.0.2.30:8080")],
                        upstream_host: UpstreamHost::Request,
                        probe: Some(PathAndQuery::from_static("/health")),
                        probe_interval: Some(Duration::from_secs(5)),
                        lifetime: None,
                        stale_while_revalidate: None,
                        stale_if_error: None,
                        head_timeout: None,
                        body_timeout: None,
                        late_after: None,
                        eviction_order: 0,
                    },
                    Route {
                        host: Some("files.example.com".to_owned()),
                        path: Some("/pub/".to_owned()),
                        suffix: None,
                        upstream: vec![Authority::from_static("192.0.2.11:8080")],
                        upstream_order: UpstreamOrder::List,
                        upstream_backup: Vec::new(),
                        upstream_host: UpstreamHost::Request,
                        probe: None,
                        probe_interval: None,
                        lifetime: None,
                        stale_while_revalidate: None,
                        stale_if_error: None,
                        head_timeout: None,
                        body_timeout: None,
                        late_after: None,
                        eviction_order: 0,
                    },
                    Route {
                        host: Some("mirror.example.com".to_owned()),
                        path: None,
                        suffix: Some(vec![".tar.zst".to_owned(), ".tar.zst.sig".to_owned()]),
                        upstream: mirrors(),
                        upstream_order: UpstreamOrder::List,
                        upstream_backup: Vec::new(),
                        upstream_host: UpstreamHost::Address,
                        probe: None,
                        probe_interval: None,
                        lifetime: Some(Duration::from_secs(31_536_000)),
                        stale_while_revalidate: None,
                        stale_if_error: None,
                        head_timeout: None,
                        body_timeout: None,
                        late_after: None,
                        eviction_order: -1,
                    },
                    Route {
                        host: Some("mirror.example.com".to_owned()),
                        path: None,
                        suffix: None,
                        upstream: mirrors(),
                        upstream_order: UpstreamOrder::List,
                        upstream_backup: Vec::new(),
                        upstream_host: UpstreamHost::Address,
                        probe: None,
                        probe_interval: None,
                        lifetime: Some(Duration::ZERO),
                        stale_while_revalidate: None,
                        stale_if_error: Some(Duration::from_secs(86_400)),
                        head_timeout: None,
                        body_timeout: None,
                        late_after: Some(Duration::from_secs(8)),
                        eviction_order: 0,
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
        assert_eq!(config.routes[0].upstream_order, UpstreamOrder::List);
        assert_eq!(config.routes[0].upstream_backup, [""; 0]);
        assert_eq!(config.routes[0].upstream_host, UpstreamHost::Request);
        assert_eq!(config.routes[0].probe, None);
        assert_eq!(config.routes[0].probe_interval, None);
        assert_eq!(config.routes[0].lifetime, None);
        assert_eq!(config.routes[0].stale_while_revalidate, None);
        assert_eq!(config.routes[0].stale_if_error, None);
        assert_eq!(config.routes[0].head_timeout, None);
        assert_eq!(config.routes[0].body_timeout, None);
        assert_eq!(config.routes[0].late_after, None);
        assert_eq!(config.routes[0].eviction_order, 0);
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
    fn an_eviction_order_is_a_whole_number_of_32_bits() {
        for order in [0, 7, -7, i32::MIN, i32::MAX] {
            let config = with_key(&format!("eviction_order = {order}")).unwrap();
            assert_eq!(config.routes[1].eviction_order, order);
        }
        let range = "a whole number from -2147483648 to 2147483647";
        for (value, expected) in [
            ("2147483648", "`eviction_order` is 2147483648: it must be"),
            ("-2147483649", "`eviction_order` is -2147483649: it must be"),
            ("\"1\"", "invalid type: string \"1\", expected"),
            ("1.0", "invalid type: floating point `1.0`, expected"),
            ("[1]", "invalid type: sequence, expected"),
        ] {
            let error = with_key(&format!("eviction_order = {value}"));
            let error = error.unwrap_err().to_string();
            let expected = format!("{expected} {range}");
            assert!(error.contains(&expected), "{expected:?} is not in: {error}");
            assert!(error.contains("eviction_order"), "{error}");
        }
    }

    #[test]
    fn an_upstream_order_is_the_list_or_turns() {
        for (value, expected) in [
            ("list", UpstreamOrder::List),
            ("turns", UpstreamOrder::Turns),
        ] {
            let config = with_key(&format!("upstream_order = {value:?}")).unwrap();
            assert_eq!(config.routes[1].upstream_order, expected);
        }
        for (value, expected) in [
            (
                r#""Turns""#,
                "`upstream_order` is \"Turns\": it must be \"list\" or \"turns\"",
            ),
            (r#""""#, "`upstream_order` is \"\": it must be"),
            ("true", "invalid type: boolean `true`, expected a string"),
            (r#"["turns"]"#, "invalid type: sequence, expected a string"),
        ] {
            let error = with_key(&format!("upstream_order = {value}"));
            let error = error.unwrap_err().to_string();
            assert!(error.contains(expected), "{expected:?} is not in: {error}");
        }
    }

    #[test]
    fn an_upstream_host_is_that_of_the_request_or_of_the_address() {
        for (value, expected) in [
            ("request", UpstreamHost::Request),
            ("address", UpstreamHost::Address),
        ] {
            let config = with_key(&format!("upstream_host = {value:?}")).unwrap();
            assert_eq!(config.routes[1].upstream_host, expected);
        }
        for (value, expected) in [
            (
                r#""Address""#,
                "`upstream_host` is \"Address\": it must be \"request\" or \"address\"",
            ),
            (r#""""#, "`upstream_host` is \"\": it must be"),
            ("true", "invalid type: boolean `true`, expected a string"),
            ("{ address = {} }", "invalid type: map, expected a string"),
        ] {
            let error = with_key(&format!("upstream_host = {value}"));
            let error = error.unwrap_err().to_string();
            assert!(error.contains(expected), "{expected:?} is not in: {error}");
        }
    }

    #[test]
    fn a_probe_is_a_path_with_a_query_if_it_needs_one() {
        for probe in ["/", "/health", "/health?of=all&b", "//a/%20/b"] {
            let config = with_key(&format!("probe = {probe:?}")).unwrap();
            let route = &config.routes[1];
            assert_eq!(route.probe.as_ref().unwrap().as_str(), probe);
            assert_eq!(route.probe_interval, None);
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
            let error = with_key(&format!("probe = {probe:?}")).unwrap_err();
            let error = error.to_string();
            let expected = format!("`probe` is {probe:?}: it must be a path that begins with");
            assert!(error.contains(&expected), "{expected:?} is not in: {error}");
        }
        let error = with_key("probe = 5").unwrap_err().to_string();
        let expected = "invalid type: integer `5`, expected a string";
        assert!(error.contains(expected), "{expected:?} is not in: {error}");
    }

    #[test]
    fn a_probe_has_an_interval_of_a_second_or_more() {
        for (interval, seconds) in [("1s", 1), ("2m", 120), ("18446744073709551615s", u64::MAX)] {
            let keys = format!("probe = \"/\"\nprobe_interval = {interval:?}");
            let config = with_key(&keys).unwrap();
            let expected = Some(Duration::from_secs(seconds));
            assert_eq!(config.routes[1].probe_interval, expected);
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
                "route 2 has a `probe_interval` and no `probe`",
            ),
        ] {
            let error = with_key(keys).unwrap_err().to_string();
            assert!(error.contains(expected), "{expected:?} is not in: {error}");
        }
    }

    #[test]
    fn a_probe_needs_a_host_to_send() {
        let with_probe = |keys: &str| {
            let route = format!("{{ upstream = \"192.0.2.10:8080\", probe = \"/\"{keys} }}");
            let text = format!("cache = {{ dir = \"/a\", size = \"1GB\" }}\nroute = [{route}]");
            text.parse::<Config>()
        };
        with_probe(", host = \"www.example.com\"").unwrap();
        with_probe(", upstream_host = \"address\"").unwrap();
        for keys in ["", ", upstream_host = \"request\"", ", path = \"/a\""] {
            let error = with_probe(keys).unwrap_err().to_string();
            let expected = "route 1 has a `probe` and no `host` to send with it: it needs one, \
                            or `upstream_host = \"address\"`";
            assert!(error.contains(expected), "{expected:?} is not in: {error}");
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

    /// The configuration of the example with this as its first `upstream`.
    fn with_upstream(upstream: &str) -> Result<Config, toml::de::Error> {
        let list = r#"["192.0.2.10:8080", "192.0.2.20:8080"]"#;
        assert!(EXAMPLE.contains(list));
        EXAMPLE.replacen(list, upstream, 1).parse()
    }

    #[test]
    fn an_upstream_is_an_address_or_a_list_of_them() {
        for (upstream, expected) in [
            (r#""192.0.2.10:8080""#, &["192.0.2.10:8080"][..]),
            (r#"["192.0.2.10:8080"]"#, &["192.0.2.10:8080"]),
            (
                r#"["b.example.com:80", "a.example.com:80", "b.example.com:81"]"#,
                &["b.example.com:80", "a.example.com:80", "b.example.com:81"],
            ),
        ] {
            let config = with_upstream(upstream).unwrap();
            assert_eq!(config.routes[0].upstream, expected, "{upstream}");
        }
    }

    #[test]
    fn a_list_that_is_empty_or_names_an_address_twice_is_refused() {
        for (upstream, expected) in [
            ("[]", "`upstream` is empty: at least one address is needed"),
            (
                r#"["192.0.2.10:8080", "192.0.2.20:8080", "192.0.2.10:8080"]"#,
                "`upstream` names \"192.0.2.10:8080\" twice",
            ),
            (
                r#"["origin.example.com:80", "Origin.Example.com:80"]"#,
                "`upstream` names \"Origin.Example.com:80\" twice",
            ),
            (
                r#"["192.0.2.10:80", "192.0.2.10:080"]"#,
                "`upstream` names \"192.0.2.10:080\" twice",
            ),
            (
                r#"["[2001:db8::a]:80", "[2001:DB8:0::A]:80"]"#,
                "`upstream` names \"[2001:DB8:0::A]:80\" twice",
            ),
            (
                r#"["192.0.2.10:8080", "192.0.2.20"]"#,
                "`upstream` is \"192.0.2.20\": it must be a name or an address",
            ),
            ("8080", "expected an address or a list of addresses"),
        ] {
            let error = with_upstream(upstream).unwrap_err().to_string();
            assert!(error.contains(expected), "{expected:?} is not in: {error}");
        }
    }

    #[test]
    fn a_backup_is_an_address_or_a_list_of_them_that_the_upstream_has_not() {
        for (backup, expected) in [
            (r#""192.0.2.10:8080""#, &["192.0.2.10:8080"][..]),
            (
                r#"["b.example.com:80", "a.example.com:80", "192.0.2.11:80"]"#,
                &["b.example.com:80", "a.example.com:80", "192.0.2.11:80"],
            ),
        ] {
            let config = with_key(&format!("upstream_backup = {backup}")).unwrap();
            assert_eq!(config.routes[1].upstream_backup, expected, "{backup}");
        }
        for (backup, expected) in [
            (
                "[]",
                "`upstream_backup` is empty: at least one address is needed",
            ),
            (
                r#"["origin.example.com:80", "Origin.Example.com:080"]"#,
                "`upstream_backup` names \"Origin.Example.com:080\" twice",
            ),
            (
                r#""192.0.2.10""#,
                "`upstream_backup` is \"192.0.2.10\": it must be a name or an address",
            ),
            (
                r#"["192.0.2.10:8080", "192.0.2.11:08080"]"#,
                "`upstream_backup` of route 2 names \"192.0.2.11:8080\", which its \
                 `upstream` names too",
            ),
            ("8080", "expected an address or a list of addresses"),
        ] {
            let error = with_key(&format!("upstream_backup = {backup}"));
            let error = error.unwrap_err().to_string();
            assert!(error.contains(expected), "{expected:?} is not in: {error}");
        }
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
                "www.example.com",
                "www.example.com:80",
                "`host` is \"www.example.com:80\": it must be one name",
            ),
            (
                "www.example.com",
                "*.example.com",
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
                "`upstream` is \"192.0.2.11\": it must be a name or an address",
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
