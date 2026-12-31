//! The rules of RFC 9111 as functions: no I/O, and the time is an argument.

use std::{
    ops::RangeInclusive,
    sync::Arc,
    time::{Duration, SystemTime},
};

use hyper::{
    HeaderMap, Method, StatusCode, Uri, Version,
    header::{self, HeaderName, HeaderValue},
};

/// The headers that concern one connection and not the message, next to
/// those that `Connection` names. `Host` never does.
pub const CONNECTION_HEADERS: [HeaderName; 9] = [
    header::CONNECTION,
    HeaderName::from_static("keep-alive"),
    header::TE,
    header::TRAILER,
    header::TRANSFER_ENCODING,
    header::UPGRADE,
    HeaderName::from_static("proxy-connection"),
    header::PROXY_AUTHENTICATE,
    header::PROXY_AUTHORIZATION,
];

/// The headers of a client's request that ask for less than the response. A
/// fetch takes them away.
pub const CONDITIONS: [HeaderName; 6] = [
    header::IF_MATCH,
    header::IF_NONE_MATCH,
    header::IF_MODIFIED_SINCE,
    header::IF_UNMODIFIED_SINCE,
    header::IF_RANGE,
    header::RANGE,
];

/// The headers that make no variant when a `Vary` names them: the forms answer
/// the one, and the other is in the key.
const NO_VARIANT: [HeaderName; 2] = [header::ACCEPT_ENCODING, header::HOST];

/// The most variants that a key has.
pub const MAX_VARIANTS: usize = 32;

/// The statuses of the responses that may be stored.
const STORED_STATUSES: [StatusCode; 5] = [
    StatusCode::OK,
    StatusCode::MOVED_PERMANENTLY,
    StatusCode::PERMANENT_REDIRECT,
    StatusCode::NOT_FOUND,
    StatusCode::GONE,
];

/// The statuses of the responses that say that the origin failed.
const FAILED_STATUSES: [StatusCode; 4] = [
    StatusCode::INTERNAL_SERVER_ERROR,
    StatusCode::BAD_GATEWAY,
    StatusCode::SERVICE_UNAVAILABLE,
    StatusCode::GATEWAY_TIMEOUT,
];

/// The statuses of the responses that say that this server cannot answer now,
/// and nothing about the other addresses of its upstream.
const UNAVAILABLE_STATUSES: [StatusCode; 3] = [
    StatusCode::BAD_GATEWAY,
    StatusCode::SERVICE_UNAVAILABLE,
    StatusCode::GATEWAY_TIMEOUT,
];

/// The directives that forbid a stale response.
const NEVER_STALE: [&str; 4] = [
    "must-revalidate",
    "proxy-revalidate",
    "s-maxage",
    "no-cache",
];

/// The headers that describe the body that came with them. A 304 has no body,
/// and changes none of them.
const BODY_HEADERS: [HeaderName; 3] = [
    header::CONTENT_LENGTH,
    header::CONTENT_ENCODING,
    header::CONTENT_RANGE,
];

/// The headers of a 200 that a 304 to a client has in its place. `Cache-Status`
/// holds what the caches before this one said. An object has no `Set-Cookie`,
/// and a client that lost that of another response could lose its session.
const NOT_MODIFIED_HEADERS: [HeaderName; 10] = [
    header::AGE,
    header::CACHE_CONTROL,
    header::CACHE_STATUS,
    header::CONTENT_LOCATION,
    header::DATE,
    header::ETAG,
    header::EXPIRES,
    header::LAST_MODIFIED,
    header::SET_COOKIE,
    header::VARY,
];

/// The headers that hold a digest of the body that came with them.
const DIGEST_HEADERS: [HeaderName; 4] = [
    HeaderName::from_static("content-md5"),
    HeaderName::from_static("content-digest"),
    HeaderName::from_static("repr-digest"),
    HeaderName::from_static("digest"),
];

/// The types that forebay compresses, next to any `text/*` and any type that
/// has one of the `COMPRESSED_SUFFIXES`.
const COMPRESSED_TYPES: [&str; 7] = [
    "application/javascript",
    "application/x-javascript",
    "application/json",
    "application/xml",
    "application/wasm",
    "font/ttf",
    "font/otf",
];

/// The ends of the subtypes that forebay compresses.
const COMPRESSED_SUFFIXES: [&str; 2] = ["+json", "+xml"];

/// The lengths of an identity form that gets a Brotli form: 1 kB to 100 MB.
const COMPRESSED_LENGTHS: RangeInclusive<u64> = 1000..=100_000_000;

/// The length of the longest identity form that forebay makes in a cache of any
/// size: 100 MB.
const LONGEST_MADE_IDENTITY: u64 = 100_000_000;

/// The largest number of seconds that a header or a route may give. A larger
/// one counts as this one.
const MAX_SECONDS: u64 = 1 << 31;

/// How long an object with a validator is kept once it may not be served
/// without a revalidation.
const KEEP_FOR_REVALIDATION: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// How long no fetch starts after one that failed, while the object may be
/// served in place of an error.
const PAUSE_AFTER_FAILURE: Duration = Duration::from_secs(10);

/// How long a response that was not stored is remembered before a fetch asks
/// again.
const REMEMBERED_FOR: Duration = Duration::from_secs(60);

/// How far beyond what a file has a part of its body may begin for a client to
/// wait for it there: 8 MB.
const NEAR: u64 = 8_000_000;

/// What a request must share with an object to be answered by it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Key(String);

impl Key {
    /// The key of a request for `host`, with its port if it has one, and for
    /// `path_and_query`, as it came.
    pub fn new(host: &str, path_and_query: &str) -> Self {
        let mut key = host.to_ascii_lowercase();
        if path_and_query.is_empty() || path_and_query.starts_with('?') {
            key.push('/');
        }
        key.push_str(path_and_query);
        Self(key)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The key that has this text, or `None` when no key has it.
    pub fn of_text(text: &str) -> Option<Self> {
        Self::host_and_path(text).map(|_| Self(text.to_owned()))
    }

    /// The key of a request for `uri`. `host` is the one that its route was
    /// found for, with its port if it has one.
    pub fn of_request(host: &str, uri: &Uri) -> Self {
        let path_and_query = uri.path_and_query().map_or("", |path| path.as_str());
        Self::new(host, path_and_query)
    }

    /// The host, with its port if it has one, and the path of the text of a key,
    /// or `None` when no key has this text.
    pub fn host_and_path(text: &str) -> Option<(&str, &str)> {
        let (host, path_and_query) = text.split_at(text.find('/')?);
        let path = path_and_query.split_once('?');
        let path = path.map_or(path_and_query, |(path, _)| path);
        (!host.is_empty()).then_some((host, path))
    }

    /// The host and the path, for the log, which has no query.
    pub fn without_query(&self) -> &str {
        self.0.split_once('?').map_or(&self.0, |(start, _)| start)
    }
}

/// The names of a variant: a list of request headers, in lower case, each once
/// and sorted. By default it is empty, which is the list of an object without
/// names. `*` and the headers that make no variant or keep a response out are in
/// no list.
///
/// A clone is the same list and costs little.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Names(Arc<[HeaderName]>);

impl Names {
    /// The names that the `Vary` of a response gives, from all its lines, but for
    /// `Accept-Encoding` and `Host`. An empty list means that the response is an
    /// object without names, as one without a `Vary` is.
    ///
    /// It is `None` for a `Vary` that keeps the response out: it has `*`, one of
    /// the [`CONDITIONS`], which a fetch takes away, one of the
    /// [`CONNECTION_HEADERS`], or something that is no name of a header.
    ///
    /// `headers` are those that came from the upstream, before the headers of
    /// the connection are removed.
    pub fn of_vary(headers: &HeaderMap) -> Option<Self> {
        let mut names = Vec::new();
        for member in members(headers, header::VARY) {
            let name = HeaderName::from_bytes(member).ok()?;
            if keeps_out(&name) {
                return None;
            }
            if !NO_VARIANT.contains(&name) {
                names.push(name);
            }
        }
        names.sort_unstable_by(|one, other| one.as_str().cmp(other.as_str()));
        names.dedup();
        Some(Self(names.into()))
    }

    /// The list that has these names in this order, or `None` where that is not a
    /// list as [`of_vary`](Self::of_vary) gives it.
    fn of_list<'a>(names: impl Iterator<Item = &'a [u8]>) -> Option<Self> {
        let names: Option<Vec<_>> = names
            .map(|text| {
                HeaderName::from_bytes(text).ok().filter(|name| {
                    name.as_str().as_bytes() == text
                        && !keeps_out(name)
                        && !NO_VARIANT.contains(name)
                })
            })
            .collect();
        let names = names.filter(|names| names.is_sorted_by(|a, b| a.as_str() < b.as_str()))?;
        Some(Self(names.into()))
    }

    /// Whether it is the list of an object without names.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn iter(&self) -> impl Iterator<Item = &HeaderName> {
        self.0.iter()
    }
}

/// Whether a response is not stored whose `Vary` has this name.
fn keeps_out(name: &HeaderName) -> bool {
    name.as_str() == "*" || CONDITIONS.contains(name) || CONNECTION_HEADERS.contains(name)
}

/// Which of the objects of a key is meant: a variant, by its [`Names`] and by a
/// value for each of them, or the object without names, which it is by default.
///
/// A value is `None` where the request did not have the header, which is another
/// value than an empty one. Two are equal when their names and all their values
/// are. A clone costs little.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Variant {
    names: Names,
    /// One for each of the names, in their order.
    values: Arc<[Option<Box<[u8]>>]>,
}

impl Variant {
    /// The variant by these names for the values that a request has, or the
    /// object without names where the list is empty. The value of a header is its
    /// lines in their order, joined with a comma and a space, without the space
    /// around the whole. Nothing else is changed, and case counts.
    ///
    /// `request` are the headers that the client sent, before a fetch or a pass
    /// changes any of them.
    pub fn of_request(names: &Names, request: &HeaderMap) -> Self {
        let value = |name| {
            let lines = request.get_all(name).iter().map(HeaderValue::as_bytes);
            let lines: Vec<_> = lines.collect();
            (!lines.is_empty()).then(|| lines.join(&b", "[..]).trim_ascii().into())
        };
        Self {
            names: names.clone(),
            values: names.iter().map(value).collect(),
        }
    }

    /// The variant with these names, each with its value, or `None` where the
    /// names are not a list as [`Names::of_vary`] gives it. It is for one who has
    /// written what [`iter`](Self::iter) gives and reads it back.
    pub fn of_parts(parts: &[(&[u8], Option<&[u8]>)]) -> Option<Self> {
        Some(Self {
            names: Names::of_list(parts.iter().map(|(name, _)| *name))?,
            values: parts
                .iter()
                .map(|(_, value)| value.map(Box::from))
                .collect(),
        })
    }

    /// Its names. They are empty for the object without names.
    pub fn names(&self) -> &Names {
        &self.names
    }

    /// Each of its names with its value, in the order of the names.
    pub fn iter(&self) -> impl Iterator<Item = (&HeaderName, Option<&[u8]>)> {
        self.names
            .iter()
            .zip(self.values.iter().map(Option::as_deref))
    }
}

/// Says which object is meant: that of a key which has no names, or one of the
/// variants of the key.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ObjectId {
    pub key: Key,
    pub variant: Variant,
}

impl ObjectId {
    /// The object without names of a key.
    pub fn without_names(key: Key) -> Self {
        Self {
            key,
            variant: Variant::default(),
        }
    }

    /// The object of a request, whether it is there or not: the variant for the
    /// values of the request where its key has variants, by these names, and the
    /// object without names where it has none and the list is empty.
    ///
    /// `names` is the list that the request goes by: that of the store or that of
    /// the head of a response that is stored. `request` are the headers that the
    /// client sent, as [`Variant::of_request`] has them.
    pub fn of_request(key: Key, names: &Names, request: &HeaderMap) -> Self {
        Self {
            key,
            variant: Variant::of_request(names, request),
        }
    }
}

/// The bytes that an object is named by: those of its key alone for the object
/// without names, and for a variant its key, its names and its values. `key` is
/// the text of a [`Key`], and then no two objects have the same bytes.
pub fn name_bytes(key: &[u8], variant: &Variant) -> Vec<u8> {
    fn add(bytes: &mut Vec<u8>, part: &[u8]) {
        bytes.extend((part.len() as u64).to_le_bytes());
        bytes.extend(part);
    }
    if variant.names.is_empty() {
        return key.to_vec();
    }
    // No text in UTF-8 has this byte, and so no key begins with it.
    let mut bytes = vec![0xff];
    add(&mut bytes, key);
    for (name, value) in variant.iter() {
        add(&mut bytes, name.as_ref());
        bytes.push(value.is_some().into());
        add(&mut bytes, value.unwrap_or_default());
    }
    bytes
}

/// Why a request that no object answered needs the upstream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Miss {
    /// The list of names is empty, and the object without names is absent.
    Uri,
    /// The list has names, and no variant is for the values of the request.
    Vary,
    /// The object of the request is there and stale.
    Stale,
}

impl Miss {
    /// The reason as a token of `Cache-Status`.
    pub fn token(self) -> &'static str {
        match self {
            Self::Uri => "uri-miss",
            Self::Vary => "vary-miss",
            Self::Stale => "stale",
        }
    }
}

/// Says why a request that is a miss needs the upstream. `names` is the list that
/// the request goes by, as [`ObjectId::of_request`] has it, and `is_absent` says
/// whether the object of the request by this list is absent or counts as absent.
/// So one that the store has by another list counts as absent, and is never
/// [`Stale`](Miss::Stale).
///
/// It is not for a request that no form of its object answers.
pub fn decide_miss(names: &Names, is_absent: bool) -> Miss {
    match (is_absent, names.is_empty()) {
        (false, _) => Miss::Stale,
        (true, true) => Miss::Uri,
        (true, false) => Miss::Vary,
    }
}

/// The content coding of a form, which is the body of an object in that coding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Coding {
    /// The body as it is.
    Identity,
    Gzip,
    Brotli,
}

impl Coding {
    /// Its name in `Content-Encoding` and `Accept-Encoding`, or `None` for the
    /// identity form, which has no `Content-Encoding`.
    pub fn name(self) -> Option<&'static str> {
        match self {
            Self::Identity => None,
            Self::Gzip => Some("gzip"),
            Self::Brotli => Some("br"),
        }
    }

    /// The coding of the body that came with these headers, or `None` where
    /// that is none of these: `Content-Encoding` has more than one line, or one
    /// that is not the [`name`](Self::name) of a coding, in any case of letters.
    /// For the headers of an object it is the coding of the origin's form.
    pub fn of_body(headers: &HeaderMap) -> Option<Self> {
        if !headers.contains_key(header::CONTENT_ENCODING) {
            return Some(Self::Identity);
        }
        let line = only_line(headers, header::CONTENT_ENCODING)?;
        [Self::Gzip, Self::Brotli].into_iter().find(|coding| {
            coding
                .name()
                .is_some_and(|name| line.eq_ignore_ascii_case(name.as_bytes()))
        })
    }
}

/// The codings that a fetch asks the upstream for, next to the identity form,
/// which it takes in any case. By default there are none.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AskedCodings {
    pub brotli: bool,
    pub gzip: bool,
}

impl AskedCodings {
    /// All that forebay stores.
    const ALL: Self = Self {
        brotli: true,
        gzip: true,
    };

    /// The `Accept-Encoding` that asks for them.
    pub fn accept_encoding(self) -> &'static str {
        match (self.brotli, self.gzip) {
            (true, true) => "br, gzip",
            (true, false) => "br",
            (false, true) => "gzip",
            (false, false) => "identity",
        }
    }

    fn has(self, coding: Coding) -> bool {
        match coding {
            Coding::Identity => true,
            Coding::Gzip => self.gzip,
            Coding::Brotli => self.brotli,
        }
    }
}

/// Says which codings a fetch asks for that this request starts: each one in
/// which a form would [answer](decide_form) the request.
pub fn decide_asked_codings(request: &HeaderMap) -> AskedCodings {
    AskedCodings {
        brotli: is_answered_by(request, Coding::Brotli),
        gzip: is_answered_by(request, Coding::Gzip),
    }
}

/// The codings that the `Accept-Encoding` of a request accepts, whatever its
/// `Range` is. For the headers of a fetch they are those that it asks for.
pub fn accepted_codings(request: &HeaderMap) -> AskedCodings {
    AskedCodings {
        brotli: accepts(request, Coding::Brotli),
        gzip: accepts(request, Coding::Gzip),
    }
}

/// The body of an object in one content coding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Form {
    pub coding: Coding,
    /// Its length in bytes, or `None` while a response is written whose body has
    /// not ended.
    pub length: Option<u64>,
}

/// When an object was born, and until when it may be used in which way.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Times {
    /// When the origin made it, as far as its headers tell.
    pub born: SystemTime,
    /// Until then it is served as it is.
    pub fresh: SystemTime,
    /// Until then it is served stale and revalidated in the background.
    pub while_revalidate: SystemTime,
    /// Until then it is served stale when a fetch fails or is late.
    pub if_error: SystemTime,
    /// Until then its file stays.
    pub keep: SystemTime,
}

impl Times {
    /// The age at `now` in whole seconds, as the `Age` header has it.
    pub fn age(&self, now: SystemTime) -> u64 {
        since(self.born, now).as_secs()
    }

    /// How long it stays fresh from `now` in whole seconds, as the `ttl` of
    /// `Cache-Status` has it. It is rounded down, and below zero for an
    /// object that is stale.
    pub fn ttl(&self, now: SystemTime) -> i64 {
        match self.fresh.duration_since(now) {
            Ok(left) => left.as_secs() as i64,
            Err(error) => {
                let past = error.duration();
                -(past.as_secs() as i64) - i64::from(past.subsec_nanos() > 0)
            }
        }
    }

    /// Whether an object is used for less long with these times than with `others`,
    /// in one way or another.
    pub fn end_before(&self, others: &Self) -> bool {
        self.fresh < others.fresh
            || self.while_revalidate < others.while_revalidate
            || self.if_error < others.if_error
            || self.keep < others.keep
    }

    /// Whether it is served at `now` as it is.
    fn is_fresh(&self, now: SystemTime) -> bool {
        now < self.fresh
    }

    /// Whether it is served in place of what a fetch gives that is known at
    /// `now` to have failed or to be late.
    pub fn is_served_on_failure(&self, now: SystemTime) -> bool {
        now < self.if_error
    }
}

/// What decides how an object is used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectState {
    pub times: Times,
    /// When the last fetch for it failed. `None` when none did since the
    /// object was stored.
    pub failed: Option<SystemTime>,
}

/// What an object is to a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObjectDecision {
    /// It is fresh, and is served.
    Fresh,
    /// It is stale, and is served.
    Stale {
        reason: StaleReason,
        /// Whether a fetch is to run in the background.
        needs_fetch: bool,
    },
    /// It is stale, and a fetch says what is served.
    NeedsFetch,
}

/// Why a stale object is served.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StaleReason {
    /// Its while-revalidate time has not passed.
    WhileRevalidate,
    /// A fetch failed or is late, and its if-error time has not passed.
    IfError,
}

impl StaleReason {
    /// The reason as a token of `Cache-Status`.
    pub fn token(self) -> &'static str {
        match self {
            Self::WhileRevalidate => "stale-while-revalidate",
            Self::IfError => "stale-if-error",
        }
    }
}

/// Says what an object is at `now` to a request that is looked up.
pub fn decide_object(object: &ObjectState, now: SystemTime) -> ObjectDecision {
    let ObjectState { times, failed } = object;
    if times.is_fresh(now) {
        return ObjectDecision::Fresh;
    }
    let has_just_failed = failed.is_some_and(|failed| {
        now.duration_since(failed)
            .is_ok_and(|since| since < PAUSE_AFTER_FAILURE)
    });
    let is_paused = has_just_failed && times.is_served_on_failure(now);
    if now < times.while_revalidate {
        return ObjectDecision::Stale {
            reason: StaleReason::WhileRevalidate,
            needs_fetch: !is_paused,
        };
    }
    if is_paused {
        return ObjectDecision::Stale {
            reason: StaleReason::IfError,
            needs_fetch: false,
        };
    }
    ObjectDecision::NeedsFetch
}

/// What happens to a request that finds an object of which no form
/// [answers](decide_form) it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnansweredDecision {
    /// It is passed.
    Pass {
        /// Whether a fetch is to run in the background.
        needs_fetch: bool,
    },
    /// It gets what a request gets that finds no object.
    AsIfAbsent,
}

/// Says what happens to a request that no form of an object answers. `object` is
/// what the object is to it otherwise.
///
/// It is passed where it would get the object, but not while a failure holds
/// back the next fetch: the object counts as absent for it then.
pub fn decide_unanswered(object: ObjectDecision) -> UnansweredDecision {
    match object {
        ObjectDecision::Fresh => UnansweredDecision::Pass { needs_fetch: false },
        ObjectDecision::Stale {
            needs_fetch: true, ..
        } => UnansweredDecision::Pass { needs_fetch: true },
        ObjectDecision::Stale {
            needs_fetch: false, ..
        }
        | ObjectDecision::NeedsFetch => UnansweredDecision::AsIfAbsent,
    }
}

/// What happens to a request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RequestDecision {
    /// It is passed.
    Pass(PassReason),
    /// An object with this key may answer it.
    LookUp(Key),
}

/// Why a request is passed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PassReason {
    /// Its method is not GET or HEAD.
    Method,
    /// It has an `Authorization` header.
    Authorization,
    /// It has a body.
    Body,
    /// Its `Connection` names a header that it has, other than `Host` and
    /// the `CONNECTION_HEADERS`. The upstream would not get that header.
    Connection,
    /// It is a GET with a `Range` and an `If-Match` or an
    /// `If-Unmodified-Since`. Only the origin knows whether they hold.
    Precondition,
    /// It was looked up and found no object for itself, and what is remembered
    /// says that its response is not stored.
    Remembered,
    /// It asks for a WebSocket.
    WebSocket,
}

/// Says whether a request is looked up or passed.
///
/// `host` is the one that the route was found for, with its port if it has
/// one. `headers` are those that came from the client, before the headers of
/// the connection are removed.
pub fn decide_request(
    method: &Method,
    version: Version,
    host: &str,
    uri: &Uri,
    headers: &HeaderMap,
) -> RequestDecision {
    if asks_for_websocket(method, version, headers) {
        return RequestDecision::Pass(PassReason::WebSocket);
    }
    if !is_get_or_head(method) {
        return RequestDecision::Pass(PassReason::Method);
    }
    if headers.contains_key(header::AUTHORIZATION) {
        return RequestDecision::Pass(PassReason::Authorization);
    }
    if has_body(headers) {
        return RequestDecision::Pass(PassReason::Body);
    }
    if loses_a_header(headers) {
        return RequestDecision::Pass(PassReason::Connection);
    }
    let has_precondition =
        headers.contains_key(header::IF_MATCH) || headers.contains_key(header::IF_UNMODIFIED_SINCE);
    if method == Method::GET && headers.contains_key(header::RANGE) && has_precondition {
        return RequestDecision::Pass(PassReason::Precondition);
    }
    RequestDecision::LookUp(Key::of_request(host, uri))
}

/// Whether a request asks for a WebSocket: it is a GET over HTTP/1.1 without a
/// body, whose `Connection` names `upgrade` and whose `Upgrade` is `websocket`.
///
/// `headers` are those that came from the client, before the headers of the
/// connection are removed.
pub fn asks_for_websocket(method: &Method, version: Version, headers: &HeaderMap) -> bool {
    method == Method::GET
        && version == Version::HTTP_11
        && !has_body(headers)
        && members(headers, header::CONNECTION).any(|name| name.eq_ignore_ascii_case(b"upgrade"))
        && upgrades_to_websocket(headers)
}

/// Whether the `Upgrade` of a message is `websocket` and nothing else, in any
/// case.
pub fn upgrades_to_websocket(headers: &HeaderMap) -> bool {
    only_line(headers, header::UPGRADE)
        .is_some_and(|protocol| protocol.trim_ascii().eq_ignore_ascii_case(b"websocket"))
}

/// What a request that was looked up and is passed asks the upstream for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LookedUpPass {
    /// What it came for: it goes as it came.
    AsItCame,
    /// A part of the identity form: it goes with its `Range` and its `If-Range`,
    /// and with `Accept-Encoding: identity`.
    PartOfIdentity,
    /// The whole: it goes without its `Range` and its `If-Range`, and as it came
    /// otherwise.
    Whole,
}

/// Says what a request that was looked up asks the upstream for when it is
/// passed. A GET with a `Range` counts its bytes in the identity form. Where it
/// may hold bytes of another form, nothing but one strong tag in its `If-Range`
/// tells them apart, and it gets the whole with anything else there. What cannot
/// be read here may still be a date to the origin.
pub fn decide_looked_up_pass(method: &Method, headers: &HeaderMap) -> LookedUpPass {
    if method != Method::GET || !headers.contains_key(header::RANGE) {
        return LookedUpPass::AsItCame;
    }
    let is_of_any_form = headers.contains_key(header::IF_RANGE)
        && !only_line(headers, header::IF_RANGE).is_some_and(is_strong_tag);
    if is_of_any_form && accepts_some_coding(headers) {
        return LookedUpPass::Whole;
    }
    LookedUpPass::PartOfIdentity
}

/// Whether a request may reach the upstream twice: it is a GET or a HEAD
/// without a body.
///
/// `headers` are those that came from the client, before the headers of the
/// connection are removed.
pub fn is_repeatable(method: &Method, headers: &HeaderMap) -> bool {
    is_get_or_head(method) && !has_body(headers)
}

/// Whether a request that may reach the upstream twice goes on to the next
/// address when one answers it with this status.
pub fn is_unavailable(status: StatusCode) -> bool {
    UNAVAILABLE_STATUSES.contains(&status)
}

fn is_get_or_head(method: &Method) -> bool {
    method == Method::GET || method == Method::HEAD
}

fn has_body(headers: &HeaderMap) -> bool {
    headers.contains_key(header::TRANSFER_ENCODING)
        || headers
            .get_all(header::CONTENT_LENGTH)
            .iter()
            .any(|length| length != "0")
}

/// Whether `Connection` names a header of the request itself.
fn loses_a_header(headers: &HeaderMap) -> bool {
    members(headers, header::CONNECTION)
        .filter_map(|name| HeaderName::from_bytes(name).ok())
        .filter(|name| *name != header::HOST && !CONNECTION_HEADERS.contains(name))
        .any(|name| headers.contains_key(name))
}

/// What happens to a response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResponseDecision {
    /// It is stored with these times, and its body is the form with this coding.
    Stored {
        times: Times,
        coding: Coding,
        /// Those of the variant that it is, for the values that the request had
        /// which started the fetch. They are empty where it is an object without
        /// names.
        names: Names,
    },
    NotStored(NotStoredReason),
}

/// Why a response is not stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotStoredReason {
    /// Responses with its status are not stored.
    Status,
    /// It has a `Cache-Control` that is not a list of directives by the
    /// grammar of RFC 9110 and RFC 9111.
    UnreadableCacheControl,
    /// Its `Cache-Control` has `no-store`.
    NoStore,
    /// Its `Cache-Control` has `private`.
    Private,
    /// It has a `Set-Cookie`.
    SetCookie,
    /// It has a `Content-Encoding` that is not one coding that the fetch asked
    /// for.
    ContentEncoding,
    /// Its `Vary` [keeps it out](Names::of_vary).
    Vary,
    /// It does not say how long it is fresh, and gets no lifetime from its
    /// route.
    NoLifetime,
    /// It could not be used again: its keep time would not be after the time
    /// when its head arrived. For a variant that is so, too, where only a
    /// revalidation could let it be used.
    NotReusable,
    /// Its body is longer than the [`largest_body`].
    TooLarge,
}

impl NotStoredReason {
    /// The reason as a token of `Cache-Status`.
    pub fn token(self) -> &'static str {
        match self {
            Self::Status => "status",
            Self::UnreadableCacheControl => "unreadable-cache-control",
            Self::NoStore => "no-store",
            Self::Private => "private",
            Self::SetCookie => "set-cookie",
            Self::ContentEncoding => "content-encoding",
            Self::Vary => "vary",
            Self::NoLifetime => "no-lifetime",
            Self::NotReusable => "not-reusable",
            Self::TooLarge => "too-large",
        }
    }
}

/// The length of the largest body that is stored in a cache of this size, in
/// bytes like the size.
pub fn largest_body(size: u64) -> u64 {
    size / 10
}

/// The length of the longest identity form that forebay makes, in bytes.
/// `largest_body` is the [`largest_body`] of the cache.
pub fn longest_made_identity(largest_body: u64) -> u64 {
    largest_body.min(LONGEST_MADE_IDENTITY)
}

/// What a route says of the times of a response that does not say so itself.
/// By default it says nothing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RouteTimes {
    /// How long a 200 is fresh. With `None` one that does not say so is not
    /// stored.
    pub lifetime: Option<Duration>,
    /// For how long a response of any status may be served stale while it is
    /// revalidated.
    pub stale_while_revalidate: Option<Duration>,
    /// For how long a response of any status may be served stale when a fetch
    /// fails or is late.
    pub stale_if_error: Option<Duration>,
}

/// Says whether the response to a fetch is stored, with which times and by which
/// names. A variant is stored only if it can be served without asking the
/// origin: its fresh time or one of its two times to serve stale is after
/// `arrived`. A validator alone does not keep it.
///
/// `sent` is when the request of the fetch was sent, and `arrived` when the
/// head of the response came. `headers` are those that came from the
/// upstream, before the headers of the connection are removed: a response
/// whose `Connection` names its `Cache-Control` would lose a `private` with
/// it. `asked` are the codings that the fetch asked for. `route` is what the
/// route of the request says. `largest_body` is the [`largest_body`] of the
/// cache. A body whose length the headers do not say may still turn out to be
/// larger.
pub fn decide_response(
    sent: SystemTime,
    arrived: SystemTime,
    status: StatusCode,
    headers: &HeaderMap,
    asked: AskedCodings,
    route: RouteTimes,
    largest_body: u64,
) -> ResponseDecision {
    let names = Names::of_vary(headers);
    match judge(sent, arrived, status, headers, names, asked, route) {
        Ok(_) if content_length(headers).is_some_and(|length| length > largest_body) => {
            ResponseDecision::NotStored(NotStoredReason::TooLarge)
        }
        Ok((times, coding, names)) => ResponseDecision::Stored {
            times,
            coding,
            names,
        },
        Err(reason) => ResponseDecision::NotStored(reason),
    }
}

/// The length that `Content-Length` says, or `None` when there is none that
/// can be read.
pub fn content_length(headers: &HeaderMap) -> Option<u64> {
    let length = headers.get(header::CONTENT_LENGTH)?;
    length.to_str().ok()?.parse().ok()
}

/// What a response means to a fetch, and to the object that is there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FetchDecision {
    /// It is stored with these times, and its body is the form with this coding.
    /// It takes the place of the object that it is by these names, which may be
    /// another than the one that the fetch was started for, and of all that the
    /// key has by another list.
    Stored {
        times: Times,
        coding: Coding,
        /// As [`ResponseDecision::Stored`] has them.
        names: Names,
    },
    /// It is a 304, and the object gets the [`refreshed_headers`] and these times.
    Refreshed(Times),
    /// It is a 304, and the object is removed all the same, unless it has another body
    /// by now.
    NotRefreshed,
    /// It is not stored, and the object is removed.
    NotStored(NotStoredReason),
    /// The origin failed, and the object stays.
    Failed,
}

/// An object that a fetch asks the upstream about.
#[derive(Clone, Copy, Debug)]
pub struct Revalidated<'a> {
    pub headers: &'a HeaderMap,
    /// Those that the store has it by.
    pub names: &'a Names,
    /// That of the origin's form. `None` while it is written.
    pub body_length: Option<u64>,
}

/// What a fetch asked the upstream for.
#[derive(Clone, Copy, Debug, Default)]
pub struct Asked<'a> {
    /// Those of its `Accept-Encoding`.
    pub codings: AskedCodings,
    /// The object that it asked about with the [`revalidation_conditions`], or
    /// `None` when it had none.
    pub revalidated: Option<Revalidated<'a>>,
}

/// Says what a response means to a fetch that asked for `asked`. The other
/// arguments are those of [`decide_response`].
pub fn decide_fetch(
    sent: SystemTime,
    arrived: SystemTime,
    status: StatusCode,
    headers: &HeaderMap,
    asked: Asked,
    route: RouteTimes,
    largest_body: u64,
) -> FetchDecision {
    if FAILED_STATUSES.contains(&status) {
        return FetchDecision::Failed;
    }
    if status == StatusCode::NOT_MODIFIED
        && let Some(object) = asked.revalidated
    {
        return decide_refresh(sent, arrived, object, headers, route, largest_body)
            .map_or(FetchDecision::NotRefreshed, FetchDecision::Refreshed);
    }
    let codings = asked.codings;
    match decide_response(sent, arrived, status, headers, codings, route, largest_body) {
        ResponseDecision::Stored {
            times,
            coding,
            names,
        } => FetchDecision::Stored {
            times,
            coding,
            names,
        },
        ResponseDecision::NotStored(reason) => FetchDecision::NotStored(reason),
    }
}

/// What the response to a fetch means to what is remembered of the responses that
/// were not stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemoryDecision {
    /// What is remembered of the request that started the fetch is forgotten.
    Forgotten,
    /// The response takes the place of that, for the values that
    /// [`remembered_variant`] gives.
    Remembered,
    /// Everything stays as it is.
    Unchanged,
}

/// Says what a response with this decision means to what is remembered. One that
/// may be stored is not remembered, whatever becomes of it, and a failure and a
/// 304 that does not refresh the object say nothing of the next response.
pub fn decide_memory(decision: &FetchDecision) -> MemoryDecision {
    match decision {
        FetchDecision::Stored { .. } | FetchDecision::Refreshed(_) => MemoryDecision::Forgotten,
        FetchDecision::NotStored(_) => MemoryDecision::Remembered,
        FetchDecision::NotRefreshed | FetchDecision::Failed => MemoryDecision::Unchanged,
    }
}

/// What a response that is not stored is remembered for: the values of the request
/// for the names in its `Vary`, or for those of the object that the fetch was
/// for, which is `object`, where the response gives none.
///
/// `vary` is what [`Names::of_vary`] gives for the response, and `request` are
/// the headers of the request that started the fetch, as the client sent them.
pub fn remembered_variant(vary: Option<&Names>, object: &Variant, request: &HeaderMap) -> Variant {
    match vary {
        Some(names) if !names.is_empty() => Variant::of_request(names, request),
        _ => object.clone(),
    }
}

/// Whether the time is over at `now` for which a response is remembered that was
/// not stored at `since`, so that a fetch is to show whether the next one is.
pub fn is_asked_again(since: SystemTime, now: SystemTime) -> bool {
    now.duration_since(since)
        .map_or(true, |passed| passed >= REMEMBERED_FOR)
}

/// Whether the response to a request that was passed for what is remembered shows
/// that this does not hold any more: it is a 200 that a fetch could have stored.
pub fn ends_the_memory(status: StatusCode, decision: &FetchDecision) -> bool {
    status == StatusCode::OK && matches!(decision, FetchDecision::Stored { .. })
}

/// The conditions that ask an upstream whether an object still stands, for a
/// request to have them. There are none for an object that is not revalidated:
/// one that is not a 200 or has no validator.
pub fn revalidation_conditions(status: StatusCode, headers: &HeaderMap) -> HeaderMap {
    let mut conditions = HeaderMap::new();
    if status != StatusCode::OK {
        return conditions;
    }
    for (validator, condition) in [
        (header::ETAG, header::IF_NONE_MATCH),
        (header::LAST_MODIFIED, header::IF_MODIFIED_SINCE),
    ] {
        if let Some(value) = headers.get(validator) {
            conditions.insert(condition, value.clone());
        }
    }
    conditions
}

/// Says with which times a 304 refreshes the object that it was asked about,
/// or gives `None` when the object is not to be used any more: the 304 is
/// about another one, or the result may not be stored. It is about another one
/// where it has an `ETag` that is not the object's own or a `Vary` that gives
/// another list of names. One without a `Vary` leaves the stored one.
///
/// The arguments but for `object` are those of [`decide_response`], for the
/// 304. The object may have another coding than the fetch asked for.
fn decide_refresh(
    sent: SystemTime,
    arrived: SystemTime,
    object: Revalidated,
    headers: &HeaderMap,
    route: RouteTimes,
    largest_body: u64,
) -> Option<Times> {
    if object
        .body_length
        .is_some_and(|length| length > largest_body)
    {
        return None;
    }
    let names = object.names;
    if headers.contains_key(header::VARY) && Names::of_vary(headers).as_ref() != Some(names) {
        return None;
    }
    let object = object.headers;
    let own = object
        .get(header::ETAG)
        .map(|etag| without_weakness(etag.as_bytes()));
    let is_of_another = headers
        .get_all(header::ETAG)
        .iter()
        .any(|etag| Some(without_weakness(etag.as_bytes())) != own);
    if is_of_another {
        return None;
    }
    let headers = refreshed_headers(object, headers);
    let (status, names) = (StatusCode::OK, Some(names.clone()));
    let codings = AskedCodings::ALL;
    let judged = judge(sent, arrived, status, &headers, names, codings, route);
    judged.ok().map(|(times, ..)| times)
}

/// The headers of an object once a 304 has refreshed it: those of the 304
/// laid over its own, but for the `ETag` and those that describe the body or
/// hold a digest of it. The object's own `Date` and `Age` go in any case, as
/// they are not about the 304.
pub fn refreshed_headers(object: &HeaderMap, headers: &HeaderMap) -> HeaderMap {
    let mut refreshed = object.clone();
    refreshed.remove(header::DATE);
    refreshed.remove(header::AGE);
    let laid_over = || {
        headers.iter().filter(|(name, _)| {
            *name != header::ETAG && !BODY_HEADERS.contains(name) && !DIGEST_HEADERS.contains(name)
        })
    };
    for (name, _) in laid_over() {
        refreshed.remove(name);
    }
    for (name, value) in laid_over() {
        refreshed.append(name, value.clone());
    }
    refreshed
}

/// Whether forebay compresses an object with this status and these headers,
/// whatever its size: it is a 200 of a type that is worth it and has no
/// `no-transform`. One whose type or whose `Cache-Control` cannot be read is
/// not compressed.
pub fn compresses(status: StatusCode, headers: &HeaderMap) -> bool {
    status == StatusCode::OK && has_compressed_type(headers) && !forbids_forms(headers)
}

/// Whether an object with this status and these headers may have a form with
/// this coding that forebay made. The size of the object says nothing here: a
/// form that is made or that is there already fits it.
pub fn may_have_made(status: StatusCode, headers: &HeaderMap, coding: Coding) -> bool {
    match coding {
        Coding::Identity => !forbids_forms(headers),
        Coding::Gzip => false,
        Coding::Brotli => compresses(status, headers),
    }
}

/// Says which form forebay makes next for an object, by its coding, or gives
/// `None` where the object lacks none that it is to have. `status` and `headers`
/// are those of the object, and `forms` are the forms that it has, the origin's
/// first. An object whose body is still written gets none.
///
/// The identity form goes first, as the Brotli form is made from it. An origin's
/// form may turn out to give none, or one that is longer than the
/// [`longest_made_identity`].
pub fn decide_next_form(status: StatusCode, headers: &HeaderMap, forms: &[Form]) -> Option<Coding> {
    if forms.iter().any(|form| form.length.is_none()) {
        return None;
    }
    let next = match length_of_form(forms, Coding::Identity) {
        None => Coding::Identity,
        Some(length)
            if COMPRESSED_LENGTHS.contains(&length)
                && forms.iter().all(|form| form.coding != Coding::Brotli) =>
        {
            Coding::Brotli
        }
        Some(_) => return None,
    };
    may_have_made(status, headers, next).then_some(next)
}

/// Says which forms an object keeps that a 304 has refreshed, by their codings.
/// `status` is that of the object, `headers` are its [`refreshed_headers`], and
/// `forms` are the forms that it had, the origin's first.
pub fn decide_kept_forms(status: StatusCode, headers: &HeaderMap, forms: &[Form]) -> Vec<Coding> {
    forms
        .iter()
        .enumerate()
        .filter(|&(at, form)| at == 0 || may_have_made(status, headers, form.coding))
        .map(|(_, form)| form.coding)
        .collect()
}

/// Says which form of an object a request gets, by its coding, or gives `None`
/// where no form answers it. The identity form answers every request, and one
/// with a coding a request that accepts the coding and has no `Range`. The
/// request gets the smallest of those that answer it, and the identity form
/// where none is smaller than that.
///
/// `forms` are the forms that the object has. One whose length is not known is
/// the only one.
pub fn decide_form(request: &HeaderMap, forms: &[Form]) -> Option<Coding> {
    forms
        .iter()
        .filter(|form| is_answered_by(request, form.coding))
        .min_by_key(|form| (form.length, form.coding != Coding::Identity))
        .map(|form| form.coding)
}

/// The headers that a form of an object is sent with, whole or in part.
/// `status` and `object` are the status and the headers of the object, and
/// `is_made` is whether forebay made the form, and not the origin.
///
/// `Content-Length` is the one that the object has, which is that of the
/// origin's form, if any.
pub fn form_headers(
    status: StatusCode,
    object: &HeaderMap,
    coding: Coding,
    is_made: bool,
) -> HeaderMap {
    let mut headers = object.clone();
    if is_made {
        headers.remove(header::CONTENT_ENCODING);
        if let Some(name) = coding.name() {
            headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static(name));
        }
        for name in DIGEST_HEADERS {
            headers.remove(name);
        }
        if let Some(etag) = object.get(header::ETAG) {
            headers.insert(header::ETAG, weak(etag));
        }
    }
    if compresses(status, object) || object.contains_key(header::CONTENT_ENCODING) {
        headers.insert(header::VARY, vary_on_encoding(object));
    }
    headers.remove(header::ACCEPT_RANGES);
    if status == StatusCode::OK && coding == Coding::Identity {
        headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    }
    headers
}

/// Says whether a client that asks with conditions has the object already,
/// and gets a 304. Only a 200 answers them. `status` and `object` are the
/// status and the headers of the object, or of a response that is not stored,
/// which answers them by the same rule.
pub fn is_not_modified(request: &HeaderMap, status: StatusCode, object: &HeaderMap) -> bool {
    if status != StatusCode::OK {
        return false;
    }
    if request.contains_key(header::IF_NONE_MATCH) {
        let etag = object
            .get(header::ETAG)
            .map(|etag| without_weakness(etag.as_bytes()));
        let tags: Vec<_> = entity_tags(request, header::IF_NONE_MATCH).collect();
        return tags == [b"*"] || tags.iter().any(|tag| Some(without_weakness(tag)) == etag);
    }
    if request.get_all(header::IF_MODIFIED_SINCE).iter().count() != 1 {
        return false;
    }
    let modified = if object.contains_key(header::LAST_MODIFIED) {
        header::LAST_MODIFIED
    } else {
        header::DATE
    };
    let since = http_date(request, header::IF_MODIFIED_SINCE);
    let modified = http_date(object, modified);
    since
        .zip(modified)
        .is_some_and(|(since, modified)| modified <= since)
}

/// The headers that a 304 to a client has of `whole`, the headers of the 200
/// that the request would have got without its conditions and its `Range`. For
/// a form with the [`form_headers`] the `ETag` and the `Vary` are those of that
/// form.
pub fn not_modified_headers(whole: &HeaderMap) -> HeaderMap {
    let mut headers = whole.clone();
    for name in whole.keys() {
        if !NOT_MODIFIED_HEADERS.contains(name) {
            headers.remove(name);
        }
    }
    headers
}

/// The part of a body that a request asks for, before the length of the body is
/// known.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AskedPart {
    /// It begins at the byte `first`, and ends with the byte `last`, or with
    /// the body.
    From { first: u64, last: Option<u64> },
    /// So many bytes at the end of the body.
    End(u64),
}

impl AskedPart {
    /// Whether it is known without the length of the body to begin near its
    /// start, as [`is_near`] has it for a file that has nothing yet.
    pub fn is_near_the_start(self) -> bool {
        matches!(self, Self::From { first, .. } if is_near(first, 0))
    }
}

/// A part of a body, which has at least one byte.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Part {
    /// The position of its first byte.
    pub first: u64,
    /// The position of its last byte, which the body has.
    pub last: u64,
}

impl Part {
    /// How many bytes it has.
    pub fn length(self) -> u64 {
        self.last - self.first + 1
    }
}

/// How much of a body answers a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartDecision {
    /// All of it.
    Whole,
    /// This part of it, with a 206. `length` is that of the whole body.
    Part { part: Part, length: u64 },
    /// Nothing, with a 416: no byte of the body is in the part that the
    /// request asks for. `length` is that of the whole body.
    Outside { length: u64 },
}

/// The part of the body that a request asks for with `Range`, or `None` when
/// it gets the whole: it is not a GET, or its `Range` is not one range of
/// bytes.
pub fn asked_part(method: &Method, headers: &HeaderMap) -> Option<AskedPart> {
    if method != Method::GET {
        return None;
    }
    let range = only_line(headers, header::RANGE)?;
    let equals = range.iter().position(|&b| b == b'=')?;
    let (unit, range) = (&range[..equals], &range[equals + 1..]);
    if !unit.eq_ignore_ascii_case(b"bytes") {
        return None;
    }
    let dash = range.iter().position(|&b| b == b'-')?;
    match (&range[..dash], &range[dash + 1..]) {
        (b"", count) => Some(AskedPart::End(number(count)?)),
        (first, b"") => Some(AskedPart::From {
            first: number(first)?,
            last: None,
        }),
        (first, last) => {
            let (first, last) = (number(first)?, number(last)?);
            (first <= last).then_some(AskedPart::From {
                first,
                last: Some(last),
            })
        }
    }
}

/// Says how much of the identity form of an object answers a request. Only a
/// 200 is given in parts. `status` and `object` are the status and the headers
/// of the object, and `length` is the length of that form, or `None` when it is
/// not known.
///
/// It doesn't look at the conditions that [`is_not_modified`] is for, which go
/// before it.
pub fn decide_part(
    method: &Method,
    request: &HeaderMap,
    status: StatusCode,
    object: &HeaderMap,
    length: Option<u64>,
) -> PartDecision {
    let asked = asked_part(method, request)
        .filter(|_| status == StatusCode::OK && if_range_holds(request, object));
    let (Some(asked), Some(length @ 1..)) = (asked, length) else {
        return PartDecision::Whole;
    };
    let end = length - 1;
    let (first, last) = match asked {
        AskedPart::From { first, last } => (first, last.map_or(end, |last| last.min(end))),
        AskedPart::End(count) => (length.saturating_sub(count), end),
    };
    if first > end {
        return PartDecision::Outside { length };
    }
    let part = Part { first, last };
    PartDecision::Part { part, length }
}

/// Says how much of the body of a response that is not stored answers a
/// request, by the rules of [`decide_part`]. One with a `Content-Encoding` is
/// given whole. The arguments are those of [`decide_part`], for the response.
pub fn decide_part_of_not_stored(
    method: &Method,
    request: &HeaderMap,
    status: StatusCode,
    response: &HeaderMap,
    length: Option<u64>,
) -> PartDecision {
    if response.contains_key(header::CONTENT_ENCODING) {
        return PartDecision::Whole;
    }
    decide_part(method, request, status, response, length)
}

/// Whether a client waits for a part of a body that begins at the byte `first`
/// where a file has the first `written` bytes. Otherwise the upstream is asked
/// for the part.
pub fn is_near(first: u64, written: u64) -> bool {
    first <= written.saturating_add(NEAR)
}

/// Whether the part that a request asks for is one of the identity form of the
/// object with these headers, by the `If-Range` of the request. It is without
/// one. Nothing holds where forebay made that form, and a date only for a client
/// that accepts no coding: every form has the same `Last-Modified`, and another
/// client may hold bytes of a form with a coding.
fn if_range_holds(request: &HeaderMap, object: &HeaderMap) -> bool {
    if !request.contains_key(header::IF_RANGE) {
        return true;
    }
    if object.contains_key(header::CONTENT_ENCODING) {
        return false;
    }
    let Some(validator) = only_line(request, header::IF_RANGE) else {
        return false;
    };
    if is_strong_tag(validator) {
        return object
            .get(header::ETAG)
            .is_some_and(|etag| etag == validator);
    }
    if accepts_some_coding(request) {
        return false;
    }
    let (Some(asked), Some(modified), Some(date)) = (
        http_date(request, header::IF_RANGE),
        http_date(object, header::LAST_MODIFIED),
        http_date(object, header::DATE),
    ) else {
        return false;
    };
    asked == modified && since(modified, date) >= Duration::from_secs(1)
}

/// Whether the headers of an object keep forebay from making a form of it. A
/// `Cache-Control` that cannot be read does.
fn forbids_forms(headers: &HeaderMap) -> bool {
    CacheControl::of(headers).is_none_or(|directives| directives.has("no-transform"))
}

/// Whether the `Content-Type` is one that forebay compresses.
fn has_compressed_type(headers: &HeaderMap) -> bool {
    let line = only_line(headers, header::CONTENT_TYPE);
    let Some((kind, subtype)) = line.and_then(media_type) else {
        return false;
    };
    let full = format!("{kind}/{subtype}");
    kind == "text"
        || COMPRESSED_TYPES.contains(&full.as_str())
        || COMPRESSED_SUFFIXES.iter().any(|end| subtype.ends_with(end))
}

/// The type and the subtype of a `Content-Type`, in lower case and without its
/// parameters, or `None` when it begins with none.
fn media_type(value: &[u8]) -> Option<(String, String)> {
    let (kind, rest) = split_token(value)?;
    let (subtype, rest) = split_token(rest.strip_prefix(b"/")?)?;
    let rest = rest.trim_ascii_start();
    let lower = |token: &[u8]| String::from_utf8_lossy(token).to_ascii_lowercase();
    (rest.is_empty() || rest.starts_with(b";")).then(|| (lower(kind), lower(subtype)))
}

/// The length of the form with this coding, or `None` when there is none or
/// its length is not known.
fn length_of_form(forms: &[Form], coding: Coding) -> Option<u64> {
    forms.iter().find(|form| form.coding == coding)?.length
}

/// Whether a form with this coding answers a request.
fn is_answered_by(request: &HeaderMap, coding: Coding) -> bool {
    coding == Coding::Identity || (!request.contains_key(header::RANGE) && accepts(request, coding))
}

/// Whether a request accepts a form with a coding: its `Accept-Encoding` names
/// the coding, or else has `*`, and gives it a weight above zero each time.
fn accepts(request: &HeaderMap, coding: Coding) -> bool {
    let names: &[&str] = match coding {
        Coding::Identity => return false,
        Coding::Gzip => &["gzip", "x-gzip"],
        Coding::Brotli => &["br"],
    };
    let is_accepted_as = |names: &[&str]| {
        members(request, header::ACCEPT_ENCODING)
            .filter_map(accepted_coding)
            .filter(|(found, _)| {
                names
                    .iter()
                    .any(|name| found.eq_ignore_ascii_case(name.as_bytes()))
            })
            .map(|(_, is_above_zero)| is_above_zero)
            .reduce(|one, other| one && other)
    };
    is_accepted_as(names)
        .or_else(|| is_accepted_as(&["*"]))
        .unwrap_or(false)
}

/// Whether the `Accept-Encoding` of a request gives a weight above zero to
/// anything but `identity`, be it a coding that forebay doesn't know or `*`.
fn accepts_some_coding(request: &HeaderMap) -> bool {
    members(request, header::ACCEPT_ENCODING)
        .filter_map(accepted_coding)
        .any(|(coding, is_above_zero)| is_above_zero && !coding.eq_ignore_ascii_case(b"identity"))
}

/// The coding that a member of `Accept-Encoding` names, and whether its weight
/// is above zero, or `None` when the coding cannot be read. A weight that
/// cannot be read counts as zero.
fn accepted_coding(member: &[u8]) -> Option<(&[u8], bool)> {
    let end = member.iter().position(|&b| b == b';');
    let (coding, weight) = member.split_at(end.unwrap_or(member.len()));
    let (coding, rest) = split_token(coding.trim_ascii())?;
    if !rest.is_empty() {
        return None;
    }
    let is_above_zero = match weight.strip_prefix(b";").map(<[u8]>::trim_ascii_start) {
        None => true,
        Some([b'q' | b'Q', b'=', weight @ ..]) => is_above_zero(weight).unwrap_or(false),
        Some(_) => false,
    };
    Some((coding, is_above_zero))
}

/// Whether a weight by RFC 9110 §12.4.2 is above zero, or `None` when it is no
/// weight.
fn is_above_zero(weight: &[u8]) -> Option<bool> {
    let (first, decimals) = match weight {
        [first] => (first, &[][..]),
        [first, b'.', decimals @ ..] => (first, decimals),
        _ => return None,
    };
    if decimals.len() > 3 || !decimals.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let is_whole = decimals.iter().all(|&b| b == b'0');
    match first {
        b'0' => Some(!is_whole),
        b'1' if is_whole => Some(true),
        _ => None,
    }
}

/// This entity tag as a weak one.
fn weak(etag: &HeaderValue) -> HeaderValue {
    if is_weak(etag.as_bytes()) {
        return etag.clone();
    }
    let weak = [b"W/", etag.as_bytes()].concat();
    HeaderValue::from_bytes(&weak).expect("it was a value without the prefix")
}

/// The names of the `Vary` of an object in one line, with `Accept-Encoding`
/// added unless it is one of them.
fn vary_on_encoding(object: &HeaderMap) -> HeaderValue {
    let mut names: Vec<_> = members(object, header::VARY).collect();
    if !names
        .iter()
        .any(|name| name.eq_ignore_ascii_case(header::ACCEPT_ENCODING.as_ref()))
    {
        names.push(b"Accept-Encoding");
    }
    HeaderValue::from_bytes(&names.join(&b", "[..])).expect("the names were in values")
}

/// The value of a header that has one line, or `None` when it has none or
/// more.
fn only_line(headers: &HeaderMap, name: HeaderName) -> Option<&[u8]> {
    let mut lines = headers.get_all(name).iter();
    match (lines.next(), lines.next()) {
        (Some(line), None) => Some(line.as_bytes()),
        _ => None,
    }
}

/// The entity tags of a header that is a list of them, from all its lines. A
/// comma in quotes ends none.
fn entity_tags(headers: &HeaderMap, name: HeaderName) -> impl Iterator<Item = &[u8]> {
    headers
        .get_all(name)
        .iter()
        .flat_map(|line| {
            let mut is_quoted = false;
            line.as_bytes().split(move |&b| {
                is_quoted ^= b == b'"';
                b == b',' && !is_quoted
            })
        })
        .map(<[u8]>::trim_ascii)
        .filter(|tag| !tag.is_empty())
}

/// What the weak comparison of RFC 9110 §8.8.3.2 compares of an entity tag.
fn without_weakness(tag: &[u8]) -> &[u8] {
    tag.strip_prefix(b"W/").unwrap_or(tag)
}

/// Whether `value` is one entity tag that is not weak.
fn is_strong_tag(value: &[u8]) -> bool {
    let quoted = value
        .strip_prefix(b"\"")
        .and_then(|value| value.strip_suffix(b"\""));
    quoted.is_some_and(|tag| !tag.contains(&b'"'))
}

/// Whether an entity tag is weak.
fn is_weak(tag: &[u8]) -> bool {
    tag.starts_with(b"W/")
}

/// The times, the coding and the names of a response that may be stored as far as
/// its body is not too large, or why it may not. `names` are those that its
/// `Vary` gives, or `None` where that keeps it out. The other arguments are those
/// of [`decide_response`].
fn judge(
    sent: SystemTime,
    arrived: SystemTime,
    status: StatusCode,
    headers: &HeaderMap,
    names: Option<Names>,
    asked: AskedCodings,
    route: RouteTimes,
) -> Result<(Times, Coding, Names), NotStoredReason> {
    if !STORED_STATUSES.contains(&status) {
        return Err(NotStoredReason::Status);
    }
    let cache_control = CacheControl::of(headers).ok_or(NotStoredReason::UnreadableCacheControl)?;
    if cache_control.has("no-store") {
        return Err(NotStoredReason::NoStore);
    }
    if cache_control.has("private") {
        return Err(NotStoredReason::Private);
    }
    if headers.contains_key(header::SET_COOKIE) {
        return Err(NotStoredReason::SetCookie);
    }
    let coding = Coding::of_body(headers)
        .filter(|&coding| asked.has(coding))
        .ok_or(NotStoredReason::ContentEncoding)?;
    let names = names.ok_or(NotStoredReason::Vary)?;

    let date = http_date(headers, header::DATE).unwrap_or(arrived);
    let bounded = |of_route: Duration| of_route.min(Duration::from_secs(MAX_SECONDS));
    let lifetime_of_route = route.lifetime.filter(|_| status == StatusCode::OK);
    let lifetime = lifetime(&cache_control, headers, date)
        .or(lifetime_of_route.map(bounded))
        .ok_or(NotStoredReason::NoLifetime)?;
    let born = arrived - age_at_arrival(sent, arrived, date, headers);
    let fresh = born + lifetime;
    let never_stale = NEVER_STALE.iter().any(|name| cache_control.has(name));
    let stale_until = |name, of_route: Option<Duration>| {
        if never_stale {
            return fresh;
        }
        let of_response = cache_control.argument(name).map(seconds);
        fresh + of_response.or(of_route.map(bounded)).unwrap_or_default()
    };
    let while_revalidate = stale_until("stale-while-revalidate", route.stale_while_revalidate);
    let if_error = stale_until("stale-if-error", route.stale_if_error);

    let last_use = while_revalidate.max(if_error);
    let has_validator =
        headers.contains_key(header::ETAG) || headers.contains_key(header::LAST_MODIFIED);
    let keep = if has_validator {
        last_use + KEEP_FOR_REVALIDATION
    } else {
        last_use
    };
    let reusable_until = if names.is_empty() { keep } else { last_use };
    if reusable_until <= arrived {
        return Err(NotStoredReason::NotReusable);
    }
    let times = Times {
        born,
        fresh,
        while_revalidate,
        if_error,
        keep,
    };
    Ok((times, coding, names))
}

/// How long a response is fresh from when it was born, or `None` when it
/// does not say.
fn lifetime(
    cache_control: &CacheControl,
    headers: &HeaderMap,
    date: SystemTime,
) -> Option<Duration> {
    if cache_control.has("no-cache") {
        return Some(Duration::ZERO);
    }
    let max_age = cache_control
        .argument("s-maxage")
        .or_else(|| cache_control.argument("max-age"));
    if let Some(max_age) = max_age {
        return Some(seconds(max_age));
    }
    headers.contains_key(header::EXPIRES).then(|| {
        http_date(headers, header::EXPIRES)
            .map(|expires| since(date, expires))
            .unwrap_or_default()
    })
}

/// The age of a response when it arrives, by RFC 9111 §4.2.3.
fn age_at_arrival(
    sent: SystemTime,
    arrived: SystemTime,
    date: SystemTime,
    headers: &HeaderMap,
) -> Duration {
    let apparent = since(date, arrived);
    let age = members(headers, header::AGE).next().map(seconds);
    let corrected = age.unwrap_or_default() + since(sent, arrived);
    apparent.max(corrected)
}

/// The time from `start` to `end`, or zero when `end` is before `start`.
fn since(start: SystemTime, end: SystemTime) -> Duration {
    end.duration_since(start).unwrap_or_default()
}

/// The directives of all `Cache-Control` headers, each with its argument.
/// The argument is empty when there is none.
struct CacheControl<'a>(Vec<(&'a [u8], Vec<u8>)>);

impl<'a> CacheControl<'a> {
    /// `None` when a line is not a list of directives.
    fn of(headers: &'a HeaderMap) -> Option<Self> {
        let mut directives = Vec::new();
        for line in headers.get_all(header::CACHE_CONTROL) {
            let mut rest = line.as_bytes().trim_ascii_start();
            while !rest.is_empty() {
                if !rest.starts_with(b",") {
                    let (name, argument, after) = split_directive(rest)?;
                    directives.push((name, argument));
                    rest = after.trim_ascii_start();
                }
                if !rest.is_empty() {
                    rest = rest.strip_prefix(b",")?.trim_ascii_start();
                }
            }
        }
        Some(Self(directives))
    }

    /// The argument of the first directive with this name.
    fn argument(&self, name: &str) -> Option<&[u8]> {
        self.0
            .iter()
            .find(|(found, _)| found.eq_ignore_ascii_case(name.as_bytes()))
            .map(|(_, argument)| argument.as_slice())
    }

    fn has(&self, name: &str) -> bool {
        self.argument(name).is_some()
    }
}

/// Splits off the directive that `line` begins with: its name, its argument
/// and what follows. `None` when it begins with none.
fn split_directive(line: &[u8]) -> Option<(&[u8], Vec<u8>, &[u8])> {
    let (name, rest) = split_token(line)?;
    let Some(rest) = rest.strip_prefix(b"=") else {
        return Some((name, Vec::new(), rest));
    };
    let (argument, rest) = match rest.strip_prefix(b"\"") {
        Some(quoted) => split_quoted(quoted)?,
        None => {
            let (token, rest) = split_token(rest)?;
            (token.to_vec(), rest)
        }
    };
    Some((name, argument, rest))
}

fn split_token(line: &[u8]) -> Option<(&[u8], &[u8])> {
    let end = line.iter().position(|&b| !is_token_byte(b));
    let (token, rest) = line.split_at(end.unwrap_or(line.len()));
    (!token.is_empty()).then_some((token, rest))
}

/// Splits a quoted string, from after its opening quote, into what it holds
/// and what follows it.
fn split_quoted(line: &[u8]) -> Option<(Vec<u8>, &[u8])> {
    let mut content = Vec::new();
    let mut rest = line.iter();
    loop {
        match rest.next()? {
            b'"' => return Some((content, rest.as_slice())),
            b'\\' => content.push(*rest.next()?),
            &b => content.push(b),
        }
    }
}

fn is_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}

/// The members of a header that is a list of tokens, from all its lines.
fn members(headers: &HeaderMap, name: HeaderName) -> impl Iterator<Item = &[u8]> {
    headers
        .get_all(name)
        .iter()
        .flat_map(|line| line.as_bytes().split(|&b| b == b','))
        .map(<[u8]>::trim_ascii)
        .filter(|member| !member.is_empty())
}

/// A number of seconds, or zero when `digits` has anything but digits.
fn seconds(digits: &[u8]) -> Duration {
    if !digits.iter().all(u8::is_ascii_digit) {
        return Duration::ZERO;
    }
    let number = digits.iter().fold(0, |number, digit| {
        (number * 10 + u64::from(digit - b'0')).min(MAX_SECONDS)
    });
    Duration::from_secs(number)
}

/// The number that `digits` is, or `None` when it is empty or has anything but
/// digits. One that is too large counts as the largest.
fn number(digits: &[u8]) -> Option<u64> {
    let is_number = !digits.is_empty() && digits.iter().all(u8::is_ascii_digit);
    is_number.then(|| {
        digits.iter().fold(0, |number: u64, digit| {
            number
                .saturating_mul(10)
                .saturating_add(u64::from(digit - b'0'))
        })
    })
}

/// The date that a header holds, in any case, or `None` when it holds none.
fn http_date(headers: &HeaderMap, name: HeaderName) -> Option<SystemTime> {
    let value = headers.get(name)?.to_str().ok()?;
    let mut is_in_word = false;
    let capitalized: String = value
        .chars()
        .map(|c| {
            let is_first = !is_in_word;
            is_in_word = c.is_ascii_alphabetic();
            if is_first {
                c.to_ascii_uppercase()
            } else {
                c.to_ascii_lowercase()
            }
        })
        .collect();
    httpdate::parse_http_date(&capitalized.replace("Gmt", "GMT")).ok()
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, iter, sync::LazyLock, time::UNIX_EPOCH};

    use hyper::header::{HeaderName, HeaderValue};

    use super::*;

    /// The headers that `lines` have, each as `name: value`. A character of
    /// a value is one byte.
    fn headers(lines: &[&'static str]) -> HeaderMap {
        lines
            .iter()
            .map(|line| {
                let (name, value) = line.split_once(':').expect("a line has a colon");
                let value = value.trim_ascii().chars().map(|c| c as u8);
                (
                    HeaderName::from_static(name),
                    HeaderValue::from_bytes(&value.collect::<Vec<_>>()).unwrap(),
                )
            })
            .collect()
    }

    #[test]
    fn a_key_is_the_host_in_lower_case_the_path_and_the_query() {
        let cases = [
            ("www.example.com", "/", "www.example.com/"),
            ("WWW.Example.com", "/A/b?C=d", "www.example.com/A/b?C=d"),
            ("www.example.com:8080", "/a", "www.example.com:8080/a"),
            ("[2001:DB8::1]:8080", "/a", "[2001:db8::1]:8080/a"),
            (
                "www.example.com",
                "/%7Ea//b/../c",
                "www.example.com/%7Ea//b/../c",
            ),
            ("www.example.com", "/a?", "www.example.com/a?"),
            ("www.example.com", "", "www.example.com/"),
            ("www.example.com", "?a=b", "www.example.com/?a=b"),
        ];
        for (host, path_and_query, expected) in cases {
            let key = Key::new(host, path_and_query);
            assert_eq!(key.as_str(), expected, "{host:?} {path_and_query:?}");
            let without_query = expected.split('?').next().unwrap();
            assert_eq!(key.without_query(), without_query);
            assert_eq!(Key::of_text(expected), Some(key));
        }
        for text in ["", "www.example.com", "/a"] {
            assert_eq!(Key::of_text(text), None, "{text:?}");
        }
    }

    #[test]
    fn a_vary_gives_a_sorted_list_of_names() {
        let cases: &[(&[&str], &[&str])] = &[
            (&[], &[]),
            (&["vary:"], &[]),
            (&["vary: ,, ,"], &[]),
            (&["vary: Accept-Encoding"], &[]),
            (&["vary: Host"], &[]),
            (&["vary: HOST, accept-encoding"], &[]),
            (&["vary: Host", "vary: Accept-Encoding", "vary:"], &[]),
            (&["vary: Cookie"], &["cookie"]),
            (&["vary: Cookie, Origin"], &["cookie", "origin"]),
            (&["vary: origin", "vary: COOKIE"], &["cookie", "origin"]),
            (&["vary: Origin,Cookie,origin"], &["cookie", "origin"]),
            (&["vary: Cookie", "vary: cookie"], &["cookie"]),
            (
                &["vary: X-B, Accept-Encoding, x-a", "vary: Host, Origin"],
                &["origin", "x-a", "x-b"],
            ),
            (
                &["vary: x-ab, x-a, x, x-a-b"],
                &["x", "x-a", "x-a-b", "x-ab"],
            ),
            (&["vary: Authorization, If"], &["authorization", "if"]),
            (&["cookie: a", "x-vary: b"], &[]),
        ];
        for &(lines, expected) in cases {
            let names = Names::of_vary(&headers(lines)).unwrap();
            let found: Vec<_> = names.iter().map(HeaderName::as_str).collect();
            assert_eq!(found, expected, "{lines:?}");
            assert_eq!(names.len(), expected.len(), "{lines:?}");
            assert_eq!(names.is_empty(), expected.is_empty(), "{lines:?}");
        }
        assert_eq!(names("Cookie, Origin"), names("origin,COOKIE"));
        assert_ne!(names("Cookie, Origin"), names("Cookie"));
        assert_eq!(names(""), Names::default());
    }

    /// The names in a `Vary` that keep a response out.
    const KEPT_OUT: [&str; 16] = [
        "*",
        "Range",
        "If-Range",
        "If-Match",
        "If-None-Match",
        "If-Modified-Since",
        "If-Unmodified-Since",
        "Connection",
        "Keep-Alive",
        "TE",
        "Trailer",
        "Transfer-Encoding",
        "Upgrade",
        "Proxy-Connection",
        "Proxy-Authenticate",
        "Proxy-Authorization",
    ];

    #[test]
    fn a_vary_keeps_a_response_out_wherever_one_of_these_names_is() {
        // The last two are no names of a header.
        for name in KEPT_OUT.into_iter().chain(["Cookie Origin", "\"Cookie\""]) {
            for lines in [
                vec![name.to_owned()],
                vec![name.to_ascii_lowercase()],
                vec![format!("Cookie, {name}")],
                vec![format!("{name}, Accept-Encoding")],
                vec!["Origin".to_owned(), name.to_owned()],
                vec![name.to_owned(), "Accept-Encoding".to_owned()],
            ] {
                let vary = lines
                    .iter()
                    .map(|line| (header::VARY, line.parse().unwrap()));
                let found = Names::of_vary(&vary.collect());
                assert_eq!(found, None, "{lines:?}");
            }
        }
    }

    #[test]
    fn the_values_of_a_variant_are_those_that_the_client_sent() {
        type Values = [(&'static str, Option<&'static [u8]>)];
        let cases: &[(&str, &[&str], &Values)] = &[
            ("", &["cookie: a"], &[]),
            ("Cookie", &[], &[("cookie", None)]),
            ("Cookie", &["cookie:"], &[("cookie", Some(b""))]),
            (
                "Cookie",
                &["cookie: a=B; c"],
                &[("cookie", Some(b"a=B; c"))],
            ),
            ("Cookie", &["origin: a"], &[("cookie", None)]),
            (
                "X-A",
                &["x-a: b", "x-b: c", "x-a: a", "x-a: b"],
                &[("x-a", Some(b"b, a, b"))],
            ),
            ("X-A", &["x-a: a", "x-a:"], &[("x-a", Some(b"a,"))]),
            ("X-A", &["x-a:", "x-a: a"], &[("x-a", Some(b", a"))]),
            ("X-A", &["x-a:", "x-a:"], &[("x-a", Some(b","))]),
            // What is within a line stays, and so does the order of a list.
            ("X-A", &["x-a: b ,  a,b"], &[("x-a", Some(b"b ,  a,b"))]),
            ("X-A", &["x-a: caf\u{e9}"], &[("x-a", Some(b"caf\xe9"))]),
            (
                "Origin, Cookie, X-A",
                &["x-a: 1", "cookie:"],
                &[("cookie", Some(b"")), ("origin", None), ("x-a", Some(b"1"))],
            ),
        ];
        for &(vary, request, expected) in cases {
            let names = names(vary);
            let variant = Variant::of_request(&names, &headers(request));
            let found: Vec<_> = variant.iter().map(|(n, v)| (n.as_str(), v)).collect();
            assert_eq!(found, expected, "{vary} {request:?}");
            assert_eq!(*variant.names(), names);
        }
        // A header map may have spaces around a value, whoever filled it.
        let spaced = HeaderValue::from_static(" \ta \t");
        let request = HeaderMap::from_iter([(header::COOKIE, spaced)]);
        let variant = Variant::of_request(&names("Cookie"), &request);
        assert_eq!(variant.iter().next().unwrap().1, Some(&b"a"[..]));
    }

    #[test]
    fn a_request_with_the_same_values_has_the_same_variant() {
        let of = |lines: &[&'static str]| Variant::of_request(&names("X-A"), &headers(lines));
        assert_eq!(of(&["x-a: a", "x-a: b"]), of(&["x-a: a, b", "x-b: c"]));
        for other in [&[][..], &["x-a:"], &["x-a: A"], &["x-a: a,b"], &["x-b: a"]] {
            assert_ne!(of(&["x-a: a"]), of(other), "{other:?}");
        }
        assert_ne!(of(&[]), of(&["x-a:"]));
        assert_ne!(of(&["x-a: a, b"]), of(&["x-a: a,b"]));
    }

    #[test]
    fn the_object_of_a_request_goes_by_the_list_of_names() {
        let key = Key::new("www.example.com", "/");
        let request = headers(&["cookie: a", "origin: b"]);
        let object = |vary| ObjectId::of_request(key.clone(), &names(vary), &request);
        let without_names = ObjectId::without_names(key.clone());
        assert_eq!(object(""), without_names);
        assert!(without_names.variant.names().is_empty());
        assert_eq!(object("Cookie").key, key);
        let by_cookie = Variant::of_request(&names("Cookie"), &headers(&["cookie: a"]));
        assert_eq!(object("Cookie").variant, by_cookie);
        assert_ne!(object("Cookie"), object("Origin"));
        assert_ne!(object("Cookie"), object("Cookie, Origin"));
        assert_ne!(object("Cookie"), without_names);
    }

    #[test]
    fn a_variant_is_read_back_only_with_a_list_of_names_as_a_vary_gives_it() {
        let written = Variant::of_request(
            &names("X-A, Cookie, Origin"),
            &headers(&["cookie:", "x-a: B"]),
        );
        let parts: Vec<_> = written.iter().map(|(n, v)| (n.as_ref(), v)).collect();
        assert_eq!(Variant::of_parts(&parts), Some(written.clone()));
        assert_eq!(Variant::of_parts(&[]), Some(Variant::default()));
        let kept_out = KEPT_OUT.map(str::to_ascii_lowercase);
        let kept_out = kept_out.iter().map(|name| vec![name.as_str()]);
        for names in [
            vec!["origin", "cookie"],
            vec!["cookie", "cookie"],
            vec!["Cookie"],
            vec!["cookie", "x-A"],
            vec!["host"],
            vec!["accept-encoding", "cookie"],
            vec![""],
            vec!["a b"],
            vec!["cookie", "x-\u{e9}"],
        ]
        .into_iter()
        .chain(kept_out)
        {
            let parts: Vec<_> = names.iter().map(|name| (name.as_bytes(), None)).collect();
            assert_eq!(Variant::of_parts(&parts), None, "{names:?}");
        }
    }

    #[test]
    fn an_object_without_names_is_named_by_its_key_alone() {
        for path in ["/", "/a?b=c", "/caf\u{e9}"] {
            let key = Key::new("www.example.com", path);
            let bytes = name_bytes(key.as_str().as_bytes(), &Variant::default());
            assert_eq!(bytes, key.as_str().as_bytes());
        }
    }

    #[test]
    fn a_variant_is_named_by_its_key_its_names_and_its_values() {
        let variant =
            Variant::of_request(&names("X-A, Cookie, X-B"), &headers(&["x-a: b", "x-b:"]));
        let expected = [
            &b"\xff\x02\0\0\0\0\0\0\0a/"[..],
            b"\x06\0\0\0\0\0\0\0cookie\0\0\0\0\0\0\0\0\0",
            b"\x03\0\0\0\0\0\0\0x-a\x01\x01\0\0\0\0\0\0\0b",
            b"\x03\0\0\0\0\0\0\0x-b\x01\0\0\0\0\0\0\0\0",
        ];
        assert_eq!(name_bytes(b"a/", &variant), expected.concat());
    }

    #[test]
    fn no_two_objects_are_named_by_the_same_bytes() {
        let values = [None, Some(&b""[..]), Some(b"a"), Some(b"ab"), Some(b"x-a")];
        let mut variants = vec![Variant::default()];
        for value in values {
            for name in ["a", "x", "x-a", "x-ab"] {
                variants.push(Variant::of_parts(&[(name.as_bytes(), value)]).unwrap());
            }
            for other in values {
                for names in [["a", "x-a"], ["a", "x-ab"], ["a", "b"], ["x", "x-a"]] {
                    let parts = iter::zip(names.map(str::as_bytes), [value, other]);
                    variants.push(Variant::of_parts(&parts.collect::<Vec<_>>()).unwrap());
                }
            }
        }
        let mut named = HashMap::new();
        for path in ["/", "/a", "/x-a", "/a\0"] {
            for variant in &variants {
                let object = ObjectId {
                    key: Key::new("a", path),
                    variant: variant.clone(),
                };
                let bytes = name_bytes(object.key.as_str().as_bytes(), variant);
                if let Some(other) = named.insert(bytes, object.clone()) {
                    panic!("{object:?} and {other:?} are named by the same bytes");
                }
            }
        }
        assert_eq!(named.len(), 4 * (1 + 5 * 4 + 25 * 4));
        // The bytes of a variant are never those of a key.
        let is_text = |bytes: &Vec<u8>| str::from_utf8(bytes).is_ok();
        assert_eq!(named.keys().filter(|bytes| is_text(bytes)).count(), 4);
    }

    #[test]
    fn a_miss_says_whether_the_list_has_names_and_a_stale_object_is_there() {
        for (vary, is_absent, expected, token) in [
            ("", true, Miss::Uri, "uri-miss"),
            ("", false, Miss::Stale, "stale"),
            ("Cookie", true, Miss::Vary, "vary-miss"),
            ("Cookie", false, Miss::Stale, "stale"),
        ] {
            let miss = decide_miss(&names(vary), is_absent);
            assert_eq!(miss, expected, "{vary:?} {is_absent}");
            assert_eq!(miss.token(), token);
        }
    }

    #[test]
    fn a_get_and_a_head_without_a_body_are_looked_up() {
        let cases: &[(&str, &str, &[&str], &str)] = &[
            ("GET", "/a?b=c", &[], "www.example.com/a?b=c"),
            ("HEAD", "/a?b=c", &[], "www.example.com/a?b=c"),
            (
                "GET",
                "http://other.example.com/a",
                &[],
                "www.example.com/a",
            ),
            ("GET", "http://www.example.com", &[], "www.example.com/"),
            ("GET", "http://www.example.com?a", &[], "www.example.com/?a"),
            ("GET", "/", &["content-length: 0"], "www.example.com/"),
            ("GET", "/", &["cache-control: no-cache"], "www.example.com/"),
            ("GET", "/", &["cache-control: no-store"], "www.example.com/"),
            (
                "GET",
                "/",
                &["cache-control: max-age=0"],
                "www.example.com/",
            ),
            ("GET", "/", &["pragma: no-cache"], "www.example.com/"),
            ("GET", "/", &["range: bytes=0-4"], "www.example.com/"),
            ("GET", "/", &["if-match: \"a\""], "www.example.com/"),
            ("GET", "/", &["if-unmodified-since: x"], "www.example.com/"),
            (
                "GET",
                "/",
                &["range: bytes=0-4", "if-range: \"a\"", "if-none-match: *"],
                "www.example.com/",
            ),
            (
                "HEAD",
                "/",
                &["range: bytes=0-4", "if-match: \"a\""],
                "www.example.com/",
            ),
            ("GET", "/", &["connection: close"], "www.example.com/"),
            (
                "GET",
                "/",
                &["connection: X-Forwarded-For"],
                "www.example.com/",
            ),
            (
                "GET",
                "/",
                &["connection: close", "cookie: a=b"],
                "www.example.com/",
            ),
            (
                "GET",
                "/",
                &["connection: Host", "host: www.example.com"],
                "www.example.com/",
            ),
            (
                "GET",
                "/",
                &["connection: \"cookie\"", "cookie: a=b"],
                "www.example.com/",
            ),
            ("GET", "/", &["connection: connection"], "www.example.com/"),
            (
                "GET",
                "/",
                &["connection: Keep-Alive", "keep-alive: timeout=5"],
                "www.example.com/",
            ),
            (
                "GET",
                "/",
                &["connection: TE", "te: trailers"],
                "www.example.com/",
            ),
            (
                "GET",
                "/",
                &["connection: trailer", "trailer: x"],
                "www.example.com/",
            ),
            (
                "GET",
                "/",
                &["connection: upgrade", "upgrade: x"],
                "www.example.com/",
            ),
            (
                "GET",
                "/",
                &["connection: proxy-connection", "proxy-connection: x"],
                "www.example.com/",
            ),
            (
                "GET",
                "/",
                &["connection: proxy-authenticate", "proxy-authenticate: x"],
                "www.example.com/",
            ),
            (
                "GET",
                "/",
                &["connection: proxy-authorization", "proxy-authorization: x"],
                "www.example.com/",
            ),
        ];
        for &(method, uri, lines, key) in cases {
            let decision = decide_request(
                &method.parse().unwrap(),
                Version::HTTP_11,
                "www.example.com",
                &uri.parse().unwrap(),
                &headers(lines),
            );
            let RequestDecision::LookUp(found) = decision else {
                panic!("{method} {uri} {lines:?} is {decision:?}");
            };
            assert_eq!(found.as_str(), key, "{method} {uri} {lines:?}");
        }
    }

    #[test]
    fn a_get_whose_connection_is_to_be_upgraded_to_a_websocket_is_passed() {
        let asking = ["connection: upgrade", "upgrade: websocket"];
        let http_1_1 = Version::HTTP_11;
        let cases: &[(&str, Version, &[&str], bool)] = &[
            ("GET", http_1_1, &asking, true),
            (
                "GET",
                http_1_1,
                &["connection: keep-alive,UPGRADE ", "upgrade: WebSocket "],
                true,
            ),
            (
                "GET",
                http_1_1,
                &[
                    "connection: keep-alive",
                    "connection: Upgrade",
                    "upgrade: websocket",
                    "content-length: 0",
                    "authorization: Basic YTpi",
                ],
                true,
            ),
            ("GET", Version::HTTP_10, &asking, false),
            ("HEAD", http_1_1, &asking, false),
            ("POST", http_1_1, &asking, false),
            ("GET", http_1_1, &["upgrade: websocket"], false),
            ("GET", http_1_1, &["connection: upgrade"], false),
            (
                "GET",
                http_1_1,
                &["connection: upgrades", "upgrade: websocket"],
                false,
            ),
        ];
        let ends_otherwise = [
            &["upgrade: h2c"][..],
            &["upgrade: websocket, h2c"],
            &["upgrade: websocket", "upgrade: h2c"],
            &["upgrade: websocket/13"],
            &["upgrade:"],
            &["upgrade: websocket", "content-length: 1"],
            &["upgrade: websocket", "transfer-encoding: chunked"],
        ]
        .map(|lines| [&["connection: upgrade"], lines].concat());
        let ends_otherwise = ends_otherwise
            .iter()
            .map(|lines| ("GET", http_1_1, &lines[..], false));
        for (method, version, lines, expected) in cases.iter().copied().chain(ends_otherwise) {
            let decision = decide_request(
                &method.parse().unwrap(),
                version,
                "www.example.com",
                &"/".parse().unwrap(),
                &headers(lines),
            );
            let is_passed_so = decision == RequestDecision::Pass(PassReason::WebSocket);
            assert_eq!(is_passed_so, expected, "{method} {version:?} {lines:?}");
        }
    }

    #[test]
    fn a_get_and_a_head_without_a_body_may_be_repeated() {
        let cases: &[(&str, &[&str], bool)] = &[
            ("GET", &[], true),
            ("HEAD", &[], true),
            ("GET", &["content-length: 0"], true),
            ("GET", &["authorization: Basic YTpi"], true),
            ("GET", &["connection: cookie", "cookie: a=b"], true),
            ("GET", &["content-length: 1"], false),
            ("HEAD", &["content-length: 1"], false),
            ("GET", &["transfer-encoding: chunked"], false),
            ("HEAD", &["transfer-encoding: chunked"], false),
            (
                "GET",
                &["connection: content-length", "content-length: 1"],
                false,
            ),
            ("POST", &[], false),
            ("PUT", &[], false),
            ("DELETE", &[], false),
            ("OPTIONS", &[], false),
            ("get", &[], false),
        ];
        for &(method, lines, expected) in cases {
            let is_repeatable = is_repeatable(&method.parse().unwrap(), &headers(lines));
            assert_eq!(is_repeatable, expected, "{method} {lines:?}");
        }
    }

    #[test]
    fn three_statuses_send_a_request_on() {
        let sent_on: Vec<u16> = (100..600)
            .filter(|&status| is_unavailable(StatusCode::from_u16(status).unwrap()))
            .collect();
        assert_eq!(sent_on, [502, 503, 504]);
    }

    #[test]
    fn every_other_request_is_passed() {
        let cases: &[(&str, &[&str], PassReason)] = &[
            ("POST", &[], PassReason::Method),
            ("PUT", &[], PassReason::Method),
            ("DELETE", &[], PassReason::Method),
            ("OPTIONS", &[], PassReason::Method),
            ("PURGE", &[], PassReason::Method),
            ("get", &[], PassReason::Method),
            (
                "GET",
                &["authorization: Basic YTpi"],
                PassReason::Authorization,
            ),
            (
                "HEAD",
                &["authorization: Basic YTpi"],
                PassReason::Authorization,
            ),
            ("GET", &["authorization:"], PassReason::Authorization),
            ("GET", &["transfer-encoding: chunked"], PassReason::Body),
            ("HEAD", &["transfer-encoding: chunked"], PassReason::Body),
            ("GET", &["content-length: 1"], PassReason::Body),
            ("GET", &["content-length: 10"], PassReason::Body),
            (
                "GET",
                &["content-length: 0", "content-length: 1"],
                PassReason::Body,
            ),
            (
                "GET",
                &["connection: X-Forwarded-For", "x-forwarded-for: 192.0.2.1"],
                PassReason::Connection,
            ),
            (
                "HEAD",
                &["connection: X-Forwarded-For", "x-forwarded-for: 192.0.2.1"],
                PassReason::Connection,
            ),
            (
                "GET",
                &["connection: close, Cookie", "cookie: a=b"],
                PassReason::Connection,
            ),
            (
                "GET",
                &["connection: CLOSE,COOKIE", "cookie: a=b"],
                PassReason::Connection,
            ),
            (
                "GET",
                &["connection: cookie", "cookie: a=b"],
                PassReason::Connection,
            ),
            (
                "GET",
                &["connection: close", "connection: Cookie", "cookie: a=b"],
                PassReason::Connection,
            ),
            (
                "GET",
                &["connection: Host, TE, Cookie", "te: trailers", "cookie:"],
                PassReason::Connection,
            ),
            (
                "POST",
                &["connection: cookie", "cookie: a=b"],
                PassReason::Method,
            ),
            (
                "POST",
                &["authorization: Basic YTpi", "content-length: 1"],
                PassReason::Method,
            ),
            (
                "GET",
                &["authorization: Basic YTpi", "content-length: 1"],
                PassReason::Authorization,
            ),
            (
                "GET",
                &["connection: authorization", "authorization: Basic YTpi"],
                PassReason::Authorization,
            ),
            (
                "GET",
                &["connection: content-length", "content-length: 1"],
                PassReason::Body,
            ),
            (
                "GET",
                &[
                    "connection: transfer-encoding",
                    "transfer-encoding: chunked",
                ],
                PassReason::Body,
            ),
            (
                "GET",
                &["range: bytes=0-4", "if-match: \"a\""],
                PassReason::Precondition,
            ),
            (
                "GET",
                &[
                    "range: bytes=0-4",
                    "if-unmodified-since: Tue, 14 Nov 2023 22:13:20 GMT",
                ],
                PassReason::Precondition,
            ),
            ("GET", &["range:", "if-match:"], PassReason::Precondition),
            (
                "GET",
                &["range: lines=0-4", "if-unmodified-since: x"],
                PassReason::Precondition,
            ),
            (
                "GET",
                &[
                    "authorization: Basic YTpi",
                    "range: bytes=0-4",
                    "if-match: \"a\"",
                ],
                PassReason::Authorization,
            ),
            (
                "GET",
                &["connection: range", "range: bytes=0-4", "if-match: \"a\""],
                PassReason::Connection,
            ),
        ];
        for &(method, lines, reason) in cases {
            let decision = decide_request(
                &method.parse().unwrap(),
                Version::HTTP_11,
                "www.example.com",
                &Uri::from_static("/"),
                &headers(lines),
            );
            assert_eq!(
                decision,
                RequestDecision::Pass(reason),
                "{method} {lines:?}"
            );
        }
    }

    const DAY: i64 = 24 * 60 * 60;
    const MAX: i64 = 1 << 31;

    /// The time that many seconds after Tue, 14 Nov 2023 22:13:20 GMT, which
    /// is when the head of a response arrives.
    fn at(seconds: i64) -> SystemTime {
        let arrived = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let distance = Duration::from_secs(seconds.unsigned_abs());
        if seconds < 0 {
            arrived - distance
        } else {
            arrived + distance
        }
    }

    /// Times from their distances to `at(0)` in seconds.
    fn times([born, fresh, while_revalidate, if_error, keep]: [i64; 5]) -> Times {
        Times {
            born: at(born),
            fresh: at(fresh),
            while_revalidate: at(while_revalidate),
            if_error: at(if_error),
            keep: at(keep),
        }
    }

    /// The length of the largest body that is stored in these tests.
    const LARGEST_BODY: u64 = 1000;

    static NO_NAMES: LazyLock<Names> = LazyLock::new(Names::default);

    /// The list of names that a `Vary` with this value gives.
    fn names(vary: &'static str) -> Names {
        let vary = HeaderMap::from_iter([(header::VARY, HeaderValue::from_static(vary))]);
        Names::of_vary(&vary).unwrap()
    }

    /// An object without names that has these headers and the largest body.
    fn whole(headers: &HeaderMap) -> Revalidated<'_> {
        whole_by(&NO_NAMES, headers)
    }

    /// An object by these names that has these headers and the largest body.
    fn whole_by<'a>(names: &'a Names, headers: &'a HeaderMap) -> Revalidated<'a> {
        Revalidated {
            headers,
            names,
            body_length: Some(LARGEST_BODY),
        }
    }

    /// The decision that stores a response without a coding as an object without
    /// names, with these [`times`].
    fn stored(distances: [i64; 5]) -> ResponseDecision {
        ResponseDecision::Stored {
            times: times(distances),
            coding: Coding::Identity,
            names: Names::default(),
        }
    }

    /// What a fetch without codings asked for.
    fn asked(revalidated: Option<Revalidated>) -> Asked {
        Asked {
            revalidated,
            ..Asked::default()
        }
    }

    /// Decides on a 200 that arrived in no time.
    fn decide(lines: &[&'static str]) -> ResponseDecision {
        decide_response(
            at(0),
            at(0),
            StatusCode::OK,
            &headers(lines),
            AskedCodings::default(),
            RouteTimes::default(),
            LARGEST_BODY,
        )
    }

    #[track_caller]
    fn check_stored(cases: &[(&[&'static str], [i64; 5])]) {
        for &(lines, expected) in cases {
            let expected = stored(expected);
            assert_eq!(decide(lines), expected, "{lines:?}");
        }
    }

    #[track_caller]
    fn check_not_stored(cases: &[(&[&'static str], NotStoredReason)]) {
        for &(lines, reason) in cases {
            let expected = ResponseDecision::NotStored(reason);
            assert_eq!(decide(lines), expected, "{lines:?}");
        }
    }

    #[test]
    fn a_response_whose_length_is_above_the_largest_body_is_not_stored() {
        let max_age = "cache-control: max-age=60";
        let stored = [0, 60, 60, 60, 60];
        check_stored(&[
            (&[max_age], stored),
            (&[max_age, "content-length: 0"], stored),
            (&[max_age, "content-length: 1000"], stored),
            (&[max_age, "content-length: "], stored),
            (&[max_age, "content-length: a"], stored),
            (&[max_age, "content-length: -1001"], stored),
            (&[max_age, "content-length: 1001a"], stored),
            (&[max_age, "content-length: 99999999999999999999"], stored),
        ]);
        let length = "content-length: 1001";
        check_not_stored(&[
            (&[max_age, length], NotStoredReason::TooLarge),
            (
                &[max_age, "content-length: 18446744073709551615"],
                NotStoredReason::TooLarge,
            ),
            // The other reasons come first.
            (&[length], NotStoredReason::NoLifetime),
            (
                &["cache-control: max-age=0", length],
                NotStoredReason::NotReusable,
            ),
        ]);
    }

    #[test]
    fn a_304_does_not_refresh_an_object_whose_body_is_too_large() {
        let kept = 60 + 7 * DAY;
        let refreshed = FetchDecision::Refreshed(times([0, 60, 60, 60, kept]));
        // The headers of an object need not say its length, and those of the
        // 304 say nothing of it.
        for lines in [&[][..], &["content-length: 5"], &["content-length: 1001"]] {
            for (body_length, expected) in [
                (LARGEST_BODY, &refreshed),
                (LARGEST_BODY + 1, &FetchDecision::NotRefreshed),
            ] {
                let object = headers(&["cache-control: max-age=60", "etag: \"a\""]);
                let object = Revalidated {
                    body_length: Some(body_length),
                    ..whole(&object)
                };
                let (status, headers) = (StatusCode::NOT_MODIFIED, headers(lines));
                let decision = decide_fetch(
                    at(0),
                    at(0),
                    status,
                    &headers,
                    asked(Some(object)),
                    RouteTimes::default(),
                    LARGEST_BODY,
                );
                assert_eq!(decision, *expected, "{body_length} {lines:?}");
            }
        }
    }

    #[test]
    fn the_largest_body_is_a_tenth_of_the_size_rounded_down() {
        for (size, expected) in [
            (0, 0),
            (9, 0),
            (10, 1),
            (19, 1),
            (5_000_000_000, 500_000_000),
        ] {
            assert_eq!(largest_body(size), expected, "{size}");
        }
    }

    #[test]
    fn a_response_replaces_the_object_or_removes_it_or_is_a_failure() {
        let stored = FetchDecision::Stored {
            times: times([0, 60, 60, 60, 60]),
            coding: Coding::Identity,
            names: Names::default(),
        };
        let not_stored = FetchDecision::NotStored;
        let cases = [
            (200, "max-age=60", stored.clone()),
            (404, "max-age=60", stored),
            (200, "no-store", not_stored(NotStoredReason::NoStore)),
            (206, "max-age=60", not_stored(NotStoredReason::Status)),
            (403, "max-age=60", not_stored(NotStoredReason::Status)),
            (500, "max-age=60", FetchDecision::Failed),
            (501, "max-age=60", not_stored(NotStoredReason::Status)),
            (502, "max-age=60", FetchDecision::Failed),
            (503, "no-store", FetchDecision::Failed),
            (504, "max-age=60", FetchDecision::Failed),
            (505, "max-age=60", not_stored(NotStoredReason::Status)),
        ];
        for (status, cache_control, expected) in cases {
            let mut headers = HeaderMap::new();
            headers.insert(header::CACHE_CONTROL, cache_control.parse().unwrap());
            let status = StatusCode::from_u16(status).unwrap();
            for revalidated in [None, Some(whole(&HeaderMap::new()))] {
                let decision = decide_fetch(
                    at(0),
                    at(0),
                    status,
                    &headers,
                    asked(revalidated),
                    RouteTimes::default(),
                    LARGEST_BODY,
                );
                assert_eq!(decision, expected, "{status} {cache_control}");
            }
        }
    }

    #[test]
    fn a_304_refreshes_the_object_or_removes_it_only_when_it_was_asked_about_one() {
        let object = headers(&["cache-control: max-age=60", "etag: \"a\""]);
        let kept = 60 + 7 * DAY;
        let refreshed = FetchDecision::Refreshed(times([0, 60, 60, 60, kept]));
        let not_stored = FetchDecision::NotStored(NotStoredReason::Status);
        for (revalidated, lines, expected) in [
            (Some(whole(&object)), &["etag: \"a\""][..], refreshed),
            (
                Some(whole(&object)),
                &["etag: \"b\""],
                FetchDecision::NotRefreshed,
            ),
            (
                Some(whole(&object)),
                &["cache-control: no-store"],
                FetchDecision::NotRefreshed,
            ),
            (
                None,
                &["etag: \"a\"", "cache-control: max-age=60"],
                not_stored,
            ),
        ] {
            let headers = headers(lines);
            let status = StatusCode::NOT_MODIFIED;
            let decision = decide_fetch(
                at(0),
                at(0),
                status,
                &headers,
                asked(revalidated),
                RouteTimes::default(),
                LARGEST_BODY,
            );
            assert_eq!(decision, expected, "{revalidated:?} {lines:?}");
        }
    }

    #[test]
    fn a_response_that_may_be_stored_ends_what_is_remembered_and_a_failure_changes_nothing() {
        let stored = FetchDecision::Stored {
            times: times([0; 5]),
            coding: Coding::Identity,
            names: Names::default(),
        };
        for (decision, expected) in [
            (stored, MemoryDecision::Forgotten),
            (
                FetchDecision::Refreshed(times([0; 5])),
                MemoryDecision::Forgotten,
            ),
            (
                FetchDecision::NotStored(NotStoredReason::Private),
                MemoryDecision::Remembered,
            ),
            (
                FetchDecision::NotStored(NotStoredReason::TooLarge),
                MemoryDecision::Remembered,
            ),
            (FetchDecision::NotRefreshed, MemoryDecision::Unchanged),
            (FetchDecision::Failed, MemoryDecision::Unchanged),
        ] {
            assert_eq!(decide_memory(&decision), expected, "{decision:?}");
        }
    }

    #[test]
    fn a_response_is_remembered_by_its_own_names_or_those_of_the_object() {
        let request = headers(&["cookie: a", "origin: o"]);
        let of = |vary| Variant::of_request(&names(vary), &request);
        let by_origin = of("origin");
        for (vary, object, expected) in [
            (Some("cookie"), &by_origin, of("cookie")),
            (Some("accept-encoding"), &by_origin, by_origin.clone()),
            (None, &by_origin, by_origin.clone()),
            (None, &Variant::default(), Variant::default()),
        ] {
            let vary = vary.map(names);
            let got = remembered_variant(vary.as_ref(), object, &request);
            assert_eq!(got, expected, "{vary:?} {object:?}");
        }
    }

    #[test]
    fn a_response_is_remembered_for_60_seconds() {
        for (seconds, expected) in [(0, false), (59, false), (60, true), (1000, true)] {
            assert_eq!(is_asked_again(at(0), at(seconds)), expected, "{seconds}");
        }
        assert!(is_asked_again(at(1), at(0)), "the clock was set back");
    }

    #[test]
    fn only_a_200_that_could_have_been_stored_shows_that_the_next_may_be() {
        let stored = || FetchDecision::Stored {
            times: times([0; 5]),
            coding: Coding::Identity,
            names: Names::default(),
        };
        let not_stored = FetchDecision::NotStored(NotStoredReason::NoStore);
        for (status, decision, expected) in [
            (200, stored(), true),
            (200, not_stored, false),
            (404, stored(), false),
            (301, stored(), false),
            (503, FetchDecision::Failed, false),
        ] {
            let got = ends_the_memory(StatusCode::from_u16(status).unwrap(), &decision);
            assert_eq!(got, expected, "{status} {decision:?}");
        }
    }

    #[test]
    fn an_age_is_in_whole_seconds_and_never_below_zero() {
        let times = times([0, 60, 60, 60, 60]);
        let cases = [
            (at(-10), 0),
            (at(0), 0),
            (at(0) + Duration::from_millis(1999), 1),
            (at(2), 2),
            (at(31 * DAY), 31 * DAY as u64),
        ];
        for (now, age) in cases {
            assert_eq!(times.age(now), age, "{now:?}");
        }
    }

    #[test]
    fn an_object_is_fresh_before_its_fresh_time() {
        let times = times([0, 60, 120, 180, 240]);
        let cases = [
            (at(-1), true),
            (at(0), true),
            (at(60) - Duration::from_millis(1), true),
            (at(60), false),
            (at(61), false),
        ];
        for (now, is_fresh) in cases {
            assert_eq!(times.is_fresh(now), is_fresh, "{now:?}");
        }
    }

    #[test]
    fn a_ttl_is_in_whole_seconds_and_below_zero_past_the_fresh_time() {
        let times = times([0, 60, 60, 60, 60]);
        let moment = Duration::from_nanos(1);
        let cases = [
            (at(0), 60),
            (at(0) + moment, 59),
            (at(59) + moment, 0),
            (at(60), 0),
            (at(60) + moment, -1),
            (at(61), -1),
            (at(61) + moment, -2),
            (at(60 + 31 * DAY), -31 * DAY),
        ];
        for (now, ttl) in cases {
            assert_eq!(times.ttl(now), ttl, "{now:?}");
        }
    }

    #[test]
    fn the_times_and_the_last_failure_say_what_an_object_is() {
        use ObjectDecision::{Fresh, NeedsFetch, Stale};
        let stale = |reason, needs_fetch| Stale {
            reason,
            needs_fetch,
        };
        let revalidated = stale(StaleReason::WhileRevalidate, true);
        let revalidated_later = stale(StaleReason::WhileRevalidate, false);
        let in_place_of_an_error = stale(StaleReason::IfError, false);

        let only_fresh = [0, 60, 60, 60, 1000];
        let while_revalidate = [0, 60, 120, 60, 1000];
        let if_error = [0, 60, 60, 120, 1000];
        let both = [0, 60, 90, 120, 1000];
        let cases = [
            (only_fresh, None, 59, Fresh),
            (only_fresh, None, 60, NeedsFetch),
            (only_fresh, Some(60), 61, NeedsFetch),
            (while_revalidate, None, 59, Fresh),
            (while_revalidate, None, 60, revalidated),
            (while_revalidate, None, 119, revalidated),
            (while_revalidate, None, 120, NeedsFetch),
            // It could not be served in place of an error.
            (while_revalidate, Some(60), 61, revalidated),
            (if_error, None, 60, NeedsFetch),
            (if_error, Some(59), 59, Fresh),
            (if_error, Some(60), 60, in_place_of_an_error),
            (if_error, Some(60), 69, in_place_of_an_error),
            (if_error, Some(60), 70, NeedsFetch),
            (if_error, Some(115), 119, in_place_of_an_error),
            (if_error, Some(115), 120, NeedsFetch),
            // The clock was set back.
            (if_error, Some(80), 79, NeedsFetch),
            (both, None, 60, revalidated),
            (both, Some(80), 89, revalidated_later),
            (both, Some(85), 90, in_place_of_an_error),
            (both, Some(70), 80, revalidated),
            (both, Some(85), 95, NeedsFetch),
            (both, None, 119, NeedsFetch),
        ];
        for (distances, failed, now, expected) in cases {
            let object = ObjectState {
                times: times(distances),
                failed: failed.map(at),
            };
            let decision = decide_object(&object, at(now));
            assert_eq!(decision, expected, "{distances:?} {failed:?} at {now}");
        }
    }

    #[test]
    fn a_request_that_no_form_answers_is_passed_unless_a_failure_holds_back_a_fetch() {
        // Fresh until 60, revalidated in the background until 80, and served on
        // a failure until 100.
        let times = times([0, 60, 80, 100, 200]);
        let pass = |needs_fetch| UnansweredDecision::Pass { needs_fetch };
        for (now, failed, expected) in [
            (59, None, pass(false)),
            (59, Some(55), pass(false)),
            (60, None, pass(true)),
            (79, Some(69), pass(true)),
            (79, Some(70), UnansweredDecision::AsIfAbsent),
            (80, Some(71), UnansweredDecision::AsIfAbsent),
            (80, None, UnansweredDecision::AsIfAbsent),
            (100, Some(99), UnansweredDecision::AsIfAbsent),
        ] {
            let failed = failed.map(at);
            let object = decide_object(&ObjectState { times, failed }, at(now));
            assert_eq!(decide_unanswered(object), expected, "{now} {failed:?}");
        }
    }

    #[test]
    fn an_object_is_served_on_a_failure_before_its_if_error_time() {
        let times = times([0, 60, 180, 120, 1000]);
        for (now, is_served) in [(59, true), (60, true), (119, true), (120, false)] {
            assert_eq!(times.is_served_on_failure(at(now)), is_served, "at {now}");
        }
    }

    #[test]
    fn a_response_is_stored_by_its_status() {
        let headers = headers(&["cache-control: max-age=60"]);
        for code in 100..600 {
            let status = StatusCode::from_u16(code).unwrap();
            let expected = if [200, 301, 308, 404, 410].contains(&code) {
                stored([0, 60, 60, 60, 60])
            } else {
                ResponseDecision::NotStored(NotStoredReason::Status)
            };
            let decision = decide_response(
                at(0),
                at(0),
                status,
                &headers,
                AskedCodings::default(),
                RouteTimes::default(),
                LARGEST_BODY,
            );
            assert_eq!(decision, expected, "{status}");
        }
    }

    #[test]
    fn an_object_is_revalidated_by_its_validators_as_they_are() {
        let modified = "last-modified: Tue, 14 Nov 2023 00:00:00 GMT";
        let since = "if-modified-since: Tue, 14 Nov 2023 00:00:00 GMT";
        let cases: &[(u16, &[&str], &[&str])] = &[
            (200, &["etag: \"a\""], &["if-none-match: \"a\""]),
            (200, &["etag: W/\"a\""], &["if-none-match: W/\"a\""]),
            (200, &["etag: a b"], &["if-none-match: a b"]),
            (200, &[modified], &[since]),
            (200, &["last-modified: x"], &["if-modified-since: x"]),
            (
                200,
                &["etag: \"a\"", modified],
                &["if-none-match: \"a\"", since],
            ),
            (200, &["date: Tue, 14 Nov 2023 00:00:00 GMT"], &[]),
            (404, &["etag: \"a\"", modified], &[]),
            (301, &["etag: \"a\"", modified], &[]),
        ];
        for &(status, lines, conditions) in cases {
            let status = StatusCode::from_u16(status).unwrap();
            assert_eq!(
                revalidation_conditions(status, &headers(lines)),
                headers(conditions),
                "{status} {lines:?}"
            );
        }
    }

    #[test]
    fn the_headers_of_a_304_are_laid_over_those_of_the_object() {
        let object = headers(&[
            "date: Tue, 14 Nov 2023 00:00:00 GMT",
            "age: 5",
            "etag: \"a\"",
            "x-a: 1",
            "x-a: 2",
            "x-b: 1",
            "content-length: 9",
            "content-type: text/plain",
            "content-md5: a",
            "content-digest: sha-256=:YQ==:",
        ]);
        let cases: &[(&[&str], &[&str])] = &[
            (
                &[],
                &[
                    "etag: \"a\"",
                    "x-a: 1",
                    "x-a: 2",
                    "x-b: 1",
                    "content-length: 9",
                    "content-type: text/plain",
                    "content-md5: a",
                    "content-digest: sha-256=:YQ==:",
                ],
            ),
            (
                &[
                    "date: Tue, 14 Nov 2023 22:13:20 GMT",
                    "age: 7",
                    "etag: W/\"a\"",
                    "x-a: 3",
                    "x-b: 4",
                    "x-b: 5",
                    "x-c: 6",
                    "content-length: 0",
                    "content-encoding: br",
                    "content-range: bytes 0-1/9",
                    "content-type: text/html",
                    "content-md5: b",
                    "content-digest: sha-256=:Yg==:",
                    "repr-digest: sha-256=:Yg==:",
                    "digest: sha-256=Yg==",
                ],
                &[
                    "date: Tue, 14 Nov 2023 22:13:20 GMT",
                    "age: 7",
                    "etag: \"a\"",
                    "x-a: 3",
                    "x-b: 4",
                    "x-b: 5",
                    "x-c: 6",
                    "content-length: 9",
                    "content-type: text/html",
                    "content-md5: a",
                    "content-digest: sha-256=:YQ==:",
                ],
            ),
        ];
        for &(lines, expected) in cases {
            let refreshed = refreshed_headers(&object, &headers(lines));
            assert_eq!(refreshed, headers(expected), "{lines:?}");
        }
    }

    #[test]
    fn a_304_gives_an_object_new_times() {
        let object = &[
            "date: Mon, 13 Nov 2023 22:13:20 GMT",
            "age: 5",
            "cache-control: max-age=60, stale-if-error=30",
            "etag: \"a\"",
        ];
        let kept = 90 + 7 * DAY;
        let cases: &[(&[&str], [i64; 5])] = &[
            // Its own old `Date` and `Age` say nothing any more.
            (&[], [0, 60, 60, 90, kept]),
            (&["etag: \"a\""], [0, 60, 60, 90, kept]),
            (&["etag: W/\"a\""], [0, 60, 60, 90, kept]),
            (&["age: 7"], [-7, 53, 53, 83, kept - 7]),
            (
                &["date: Tue, 14 Nov 2023 22:13:10 GMT"],
                [-10, 50, 50, 80, kept - 10],
            ),
            (
                &["cache-control: max-age=10"],
                [0, 10, 10, 10, 10 + 7 * DAY],
            ),
            (&["cache-control: no-cache"], [0, 0, 0, 0, 7 * DAY]),
            (&["content-encoding: br"], [0, 60, 60, 90, kept]),
        ];
        for &(lines, expected) in cases {
            let refreshed = decide_refresh(
                at(0),
                at(0),
                whole(&headers(object)),
                &headers(lines),
                RouteTimes::default(),
                LARGEST_BODY,
            );
            assert_eq!(refreshed, Some(times(expected)), "{lines:?}");
        }
        let refreshed = decide_refresh(
            at(-5),
            at(0),
            whole(&headers(object)),
            &headers(&["age: 7"]),
            RouteTimes::default(),
            LARGEST_BODY,
        );
        let expected = times([-12, 48, 48, 78, kept - 12]);
        assert_eq!(refreshed, Some(expected), "it took 5 seconds");
    }

    #[test]
    fn a_304_that_does_not_refresh_the_object() {
        let max_age = "cache-control: max-age=60";
        let cases: &[(&[&str], &[&str])] = &[
            (
                &[max_age, "etag: \"a\""],
                &["cache-control: max-age=60, no-store"],
            ),
            (&[max_age, "etag: \"a\""], &["cache-control: private"]),
            (&[max_age, "etag: \"a\""], &["cache-control: public"]),
            (&[max_age, "etag: \"a\""], &["set-cookie: a=b"]),
            (&[max_age, "etag: \"a\""], &["vary: Cookie"]),
            (&[max_age, "etag: \"a\""], &["age: 604860"]),
        ];
        for &(object, lines) in cases {
            let refreshed = decide_refresh(
                at(0),
                at(0),
                whole(&headers(object)),
                &headers(lines),
                RouteTimes::default(),
                LARGEST_BODY,
            );
            assert_eq!(refreshed, None, "{object:?} {lines:?}");
        }
    }

    #[test]
    fn a_304_is_about_the_object_unless_its_tag_differs_in_more_than_the_weakness() {
        let (strong, weak) = ("etag: \"a\"", "etag: W/\"a\"");
        let max_age = "cache-control: max-age=60";
        let cases: &[(&[&str], &[&str], bool)] = &[
            (&[strong], &[], true),
            (&[strong], &[strong], true),
            (&[strong], &[weak], true),
            (&[strong], &["etag: \"b\""], false),
            (&[strong], &["etag: W/\"b\""], false),
            (&[strong], &["etag: \"A\""], false),
            (&[strong], &["etag: a"], false),
            (&[strong], &["etag: w/\"a\""], false),
            (&[strong], &["etag:"], false),
            (&[strong], &[strong, "etag: \"b\""], false),
            (&[weak], &[], true),
            (&[weak], &[strong], true),
            (&[weak], &[weak], true),
            (&[weak], &["etag: \"b\""], false),
            (&[weak], &["etag: W/\"b\""], false),
            (&["etag: a"], &["etag: a"], true),
            (&["last-modified: x"], &[], true),
            (&["last-modified: x"], &[strong], false),
            (&["last-modified: x"], &[weak], false),
            (&["last-modified: x"], &["etag:"], false),
        ];
        for &(validator, lines, is_about_it) in cases {
            let object = headers(&[&[max_age], validator].concat());
            let decision = decide_refresh(
                at(0),
                at(0),
                whole(&object),
                &headers(lines),
                RouteTimes::default(),
                LARGEST_BODY,
            );
            assert_eq!(decision.is_some(), is_about_it, "{validator:?} {lines:?}");
            if is_about_it {
                let refreshed = refreshed_headers(&object, &headers(lines));
                assert_eq!(refreshed, object, "{validator:?} {lines:?}");
            }
        }
    }

    #[test]
    fn a_200_of_a_type_that_is_worth_it_is_compressed() {
        for (value, expected) in [
            ("text/html", true),
            ("text/html; charset=utf-8", true),
            ("text/html;charset=utf-8", true),
            ("text/html ; charset=utf-8", true),
            ("text/html;", true),
            ("text/html; charset=\"a, b\"", true),
            ("TEXT/HTML", true),
            ("text/plain", true),
            ("text/x-made-up", true),
            ("application/javascript", true),
            ("application/x-javascript", true),
            ("application/json", true),
            ("application/xml", true),
            ("application/wasm", true),
            ("Application/WASM", true),
            ("font/ttf", true),
            ("font/otf", true),
            ("image/svg+xml", true),
            ("image/SVG+XML; charset=utf-8", true),
            ("application/ld+json", true),
            ("model/x+json", true),
            ("image/png", false),
            ("image/svg", false),
            ("image/xml", false),
            ("image/svg+xml2", false),
            ("application/a+json+zip", false),
            ("application/octet-stream", false),
            ("application/octet-stream; a=text/html", false),
            ("application/octet-stream; a=b+json", false),
            ("application/ecmascript", false),
            ("application/jsonp", false),
            ("application/x-json", false),
            ("application/javascript2", false),
            ("font/woff", false),
            ("font/woff2", false),
            ("font/collection", false),
            ("audio/wasm", false),
            ("textual/html", false),
            ("x-text/html", false),
            // Those that cannot be read.
            ("", false),
            ("text", false),
            ("text/", false),
            ("/html", false),
            ("text /html", false),
            ("text/ html", false),
            ("text/html/plain", false),
            ("text/html charset=utf-8", false),
            ("text/html, text/html", false),
            ("\"text/html\"", false),
            ("; text/html", false),
        ] {
            let object =
                HeaderMap::from_iter([(header::CONTENT_TYPE, HeaderValue::from_static(value))]);
            assert_eq!(compresses(StatusCode::OK, &object), expected, "{value:?}");
        }
        for lines in [
            &[][..],
            &["cache-control: max-age=60"],
            &["content-type: text/html", "content-type: text/html"],
            &["content-type: text/html", "content-type: image/png"],
            &["content-type: text/html", "content-type:"],
        ] {
            assert!(!compresses(StatusCode::OK, &headers(lines)), "{lines:?}");
        }
    }

    #[test]
    fn another_status_and_a_no_transform_keep_an_object_uncompressed() {
        let html = "content-type: text/html";
        for status in [203, 204, 206, 301, 304, 308, 404, 410, 500] {
            let status = StatusCode::from_u16(status).unwrap();
            assert!(!compresses(status, &headers(&[html])), "{status}");
        }
        let cases: &[(&[&str], bool)] = &[
            (&["cache-control: max-age=60"], true),
            (&["cache-control:"], true),
            (&["cache-control: x-no-transform"], true),
            (&["cache-control: x=no-transform"], true),
            (&["cache-control: x=\"a, no-transform\""], true),
            (&["pragma: no-transform"], true),
            (&["cache-control: no-transform"], false),
            (&["cache-control: public, no-transform, max-age=60"], false),
            (&["cache-control: max-age=60,No-Transform"], false),
            (&["cache-control: no-transform=x"], false),
            (
                &["cache-control: max-age=60", "cache-control: no-transform"],
                false,
            ),
            // One that cannot be read may forbid it.
            (&["cache-control: max-age=60, x=\"no-transform"], false),
        ];
        for &(lines, expected) in cases {
            let object = headers(&[&[html], lines].concat());
            assert_eq!(compresses(StatusCode::OK, &object), expected, "{lines:?}");
        }
    }

    /// The forms of an object by their codings and lengths, the origin's first.
    fn forms(forms: &[(Coding, u64)]) -> Vec<Form> {
        forms
            .iter()
            .map(|&(coding, length)| Form {
                coding,
                length: Some(length),
            })
            .collect()
    }

    /// The only form of an object whose body is still written.
    fn unfinished(coding: Coding) -> Vec<Form> {
        let length = None;
        vec![Form { coding, length }]
    }

    const HTML: &str = "content-type: text/html";
    const NO_TRANSFORM: &str = "cache-control: max-age=60, no-transform";

    /// The status and the headers of objects that forebay compresses.
    const COMPRESSED: &[(u16, &[&str])] =
        &[(200, &[HTML]), (200, &[HTML, "cache-control: max-age=60"])];

    /// Those of objects that it doesn't compress, and that may have an identity
    /// form that it made.
    const NOT_COMPRESSED: &[(u16, &[&str])] = &[
        (200, &["content-type: image/png"]),
        (200, &[]),
        (301, &[]),
        (404, &[HTML]),
    ];

    /// Those of objects that may have no form that forebay made.
    const NOT_TRANSFORMED: &[(u16, &[&str])] = &[
        (200, &[HTML, NO_TRANSFORM]),
        (200, &["content-type: image/png", NO_TRANSFORM]),
        (404, &[HTML, NO_TRANSFORM]),
        (200, &[HTML, "cache-control: x=\"max-age=60"]),
    ];

    #[test]
    fn an_object_gets_the_identity_form_and_then_a_brotli_form() {
        use Coding::{Brotli, Gzip, Identity};
        // The next form of an object that forebay compresses, and of one that it
        // doesn't.
        for (forms, next_of_compressed, next_of_others) in [
            (forms(&[(Identity, 1000)]), Some(Brotli), None),
            (forms(&[(Identity, 1000), (Brotli, 10)]), None, None),
            (forms(&[(Identity, 1000), (Brotli, 2000)]), None, None),
            (forms(&[(Gzip, 10)]), Some(Identity), Some(Identity)),
            (forms(&[(Gzip, 10), (Identity, 1000)]), Some(Brotli), None),
            (
                forms(&[(Gzip, 10), (Identity, 1000), (Brotli, 9)]),
                None,
                None,
            ),
            (forms(&[(Brotli, 10)]), Some(Identity), Some(Identity)),
            (forms(&[(Brotli, 10), (Identity, 1000)]), None, None),
            // The size of the identity form counts for the Brotli form alone.
            (forms(&[(Identity, 0)]), None, None),
            (forms(&[(Identity, 999)]), None, None),
            (forms(&[(Identity, 100_000_000)]), Some(Brotli), None),
            (forms(&[(Identity, 100_000_001)]), None, None),
            (forms(&[(Gzip, 1000), (Identity, 999)]), None, None),
            (forms(&[(Gzip, 1000), (Identity, 100_000_001)]), None, None),
            (forms(&[(Gzip, 0)]), Some(Identity), Some(Identity)),
            (
                forms(&[(Gzip, 100_000_001)]),
                Some(Identity),
                Some(Identity),
            ),
            (unfinished(Identity), None, None),
            (unfinished(Gzip), None, None),
            (unfinished(Brotli), None, None),
        ] {
            for (objects, expected) in [
                (COMPRESSED, next_of_compressed),
                (NOT_COMPRESSED, next_of_others),
                (NOT_TRANSFORMED, None),
            ] {
                for &(status, lines) in objects {
                    let status = StatusCode::from_u16(status).unwrap();
                    let found = decide_next_form(status, &headers(lines), &forms);
                    assert_eq!(found, expected, "{status} {lines:?} {forms:?}");
                }
            }
        }
    }

    #[test]
    fn an_object_that_is_refreshed_keeps_the_forms_that_it_may_still_have() {
        use Coding::{Brotli, Gzip, Identity};
        type Codings = &'static [Coding];
        let cases: &[(Codings, Codings, Codings)] = &[
            // The forms, and which of them an object keeps that forebay doesn't
            // compress, and one that may have no form that it made.
            (&[Identity], &[Identity], &[Identity]),
            (&[Identity, Brotli], &[Identity], &[Identity]),
            (&[Gzip], &[Gzip], &[Gzip]),
            (&[Gzip, Identity], &[Gzip, Identity], &[Gzip]),
            (&[Gzip, Identity, Brotli], &[Gzip, Identity], &[Gzip]),
            (&[Brotli], &[Brotli], &[Brotli]),
            (&[Brotli, Identity], &[Brotli, Identity], &[Brotli]),
        ];
        for &(codings, of_not_compressed, of_not_transformed) in cases {
            for (objects, expected) in [
                (COMPRESSED, codings),
                (NOT_COMPRESSED, of_not_compressed),
                (NOT_TRANSFORMED, of_not_transformed),
            ] {
                for &(status, lines) in objects {
                    // Whatever their lengths are.
                    for length in [0, 999, 1000, 100_000_001] {
                        let forms: Vec<_> = codings.iter().map(|&it| (it, length)).collect();
                        let status = StatusCode::from_u16(status).unwrap();
                        let kept = decide_kept_forms(status, &headers(lines), &self::forms(&forms));
                        assert_eq!(kept, expected, "{status} {lines:?} {forms:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn forebay_makes_a_form_without_a_coding_or_with_brotli() {
        for (objects, may_have_identity, may_have_brotli) in [
            (COMPRESSED, true, true),
            (NOT_COMPRESSED, true, false),
            (NOT_TRANSFORMED, false, false),
        ] {
            for &(status, lines) in objects {
                let status = StatusCode::from_u16(status).unwrap();
                let codings = [Coding::Identity, Coding::Brotli, Coding::Gzip];
                assert_eq!(
                    codings.map(|coding| may_have_made(status, &headers(lines), coding)),
                    [may_have_identity, may_have_brotli, false],
                    "{status} {lines:?}"
                );
            }
        }
    }

    #[test]
    fn an_identity_form_that_forebay_makes_has_no_more_than_100_mb_and_the_largest_body() {
        for (largest_body, expected) in [
            (0, 0),
            (1000, 1000),
            (99_999_999, 99_999_999),
            (100_000_000, 100_000_000),
            (100_000_001, 100_000_000),
            (u64::MAX, 100_000_000),
        ] {
            assert_eq!(longest_made_identity(largest_body), expected);
        }
    }

    /// Requests by their `Accept-Encoding`, and whether they accept a Brotli
    /// and a gzip form.
    const ACCEPTED: &[(&[&str], bool, bool)] = &[
        (&[], false, false),
        (&["accept-encoding:"], false, false),
        (&["accept-encoding: br"], true, false),
        (&["accept-encoding: gzip"], false, true),
        (&["accept-encoding: BR"], true, false),
        (&["accept-encoding: gzip, br"], true, true),
        (&["accept-encoding: ,gzip,,br,"], true, true),
        (&["accept-encoding: gzip, deflate, br, zstd"], true, true),
        (
            &["accept-encoding: gzip", "accept-encoding: br"],
            true,
            true,
        ),
        (
            &["accept-encoding: *;q=0", "accept-encoding: br"],
            true,
            false,
        ),
        (&["accept-encoding: brotli"], false, false),
        (&["accept-encoding: b"], false, false),
        (&["accept-encoding: *"], true, true),
        (&["accept-encoding: *;q=0.1"], true, true),
        (&["accept-encoding: *;q=0"], false, false),
        (&["accept-encoding: *;q=0, br"], true, false),
        (&["accept-encoding: *, br;q=0"], false, true),
        (&["accept-encoding: br;q=0, *"], false, true),
        (
            &["accept-encoding: *", "accept-encoding: BR;q=0"],
            false,
            true,
        ),
        (&["accept-encoding: *;q=0.1, br;q=0.0"], false, true),
        (&["accept-encoding: identity"], false, false),
        (&["accept-encoding: identity;q=0"], false, false),
        (&["accept-encoding: identity;q=0, br"], true, false),
        (&["accept-encoding: identity;q=0, *"], true, true),
        (&["accept-encoding: identity, br;q=0.5"], true, false),
        // The weights.
        (&["accept-encoding: br;q=0"], false, false),
        (&["accept-encoding: br;q=0."], false, false),
        (&["accept-encoding: br;q=0.000"], false, false),
        (&["accept-encoding: br;q=0.001"], true, false),
        (&["accept-encoding: br;q=0.999"], true, false),
        (&["accept-encoding: br;q=1"], true, false),
        (&["accept-encoding: br;q=1."], true, false),
        (&["accept-encoding: br;q=1.000"], true, false),
        (&["accept-encoding: br;Q=0.5"], true, false),
        (&["accept-encoding: br;Q=0"], false, false),
        (&["accept-encoding: br ;\tq=0.5"], true, false),
        (&["accept-encoding: br ; q=0"], false, false),
        // A weight that cannot be read counts as zero.
        (&["accept-encoding: br;q=, gzip"], false, true),
        (&["accept-encoding: br;q=x"], false, false),
        (&["accept-encoding: br;q=0.0001"], false, false),
        (&["accept-encoding: br;q=1.001"], false, false),
        (&["accept-encoding: br;q=1.0000"], false, false),
        (&["accept-encoding: br;q=2"], false, false),
        (&["accept-encoding: br;q=10"], false, false),
        (&["accept-encoding: br;q=-1"], false, false),
        (&["accept-encoding: br;q=.5"], false, false),
        (&["accept-encoding: br;q=0,5"], false, false),
        (&["accept-encoding: br;q=0.5x"], false, false),
        (&["accept-encoding: br;q=\"1\""], false, false),
        (&["accept-encoding: br;q =1"], false, false),
        (&["accept-encoding: br;q= 1"], false, false),
        (&["accept-encoding: br;q=1;a=b"], false, false),
        (&["accept-encoding: br;a=b"], false, false),
        (&["accept-encoding: br;"], false, false),
        (&["accept-encoding: *;q=x"], false, false),
        (&["accept-encoding: *, br;q=x"], false, true),
        (&["accept-encoding: *, br;q=0.0000"], false, true),
        (&["accept-encoding: *, br;q=00"], false, true),
        (&["accept-encoding: *, br; q = 0"], false, true),
        (&["accept-encoding: *, br;q=0;x=1"], false, true),
        (&["accept-encoding: *, br;x=1"], false, true),
        (&["accept-encoding: *, br ;"], false, true),
        // A member whose coding cannot be read counts for nothing.
        (&["accept-encoding: br gzip"], false, false),
        (&["accept-encoding: \"br\""], false, false),
        (&["accept-encoding: ;q=1"], false, false),
        (&["accept-encoding: *, br gzip;q=0"], true, true),
        (&["accept-encoding: *, \"br\";q=0"], true, true),
        (&["accept-encoding: *, ;q=0, ,"], true, true),
        // A zero holds against any other weight of the same coding.
        (&["accept-encoding: br;q=0, br"], false, false),
        (&["accept-encoding: br, br;q=0"], false, false),
        (&["accept-encoding: br, BR;q=x"], false, false),
        (&["accept-encoding: *, br, br;q=0"], false, true),
        (
            &["accept-encoding: br;q=0", "accept-encoding: br"],
            false,
            false,
        ),
        (
            &["accept-encoding: br", "accept-encoding: br;q=0"],
            false,
            false,
        ),
        (&["accept-encoding: br;q=0.1, br"], true, false),
        (&["accept-encoding: *;q=0, *"], false, false),
        (&["accept-encoding: *, *;q=0"], false, false),
        (&["accept-encoding: *, *;q=0, br"], true, false),
        // Another name of gzip.
        (&["accept-encoding: x-gzip"], false, true),
        (&["accept-encoding: X-GZip;q=0.5"], false, true),
        (&["accept-encoding: *, x-gzip;q=0"], true, false),
        (&["accept-encoding: gzip, x-gzip;q=0"], false, false),
        (&["accept-encoding: x-gzip, gzip;q=0"], false, false),
        (&["accept-encoding: *;q=0, x-gzip"], false, true),
        (&["accept-encoding: x-br"], false, false),
    ];

    #[test]
    fn a_request_gets_a_form_that_it_accepts_and_that_is_smaller() {
        use Coding::{Brotli, Gzip, Identity};
        for &(lines, accepts_brotli, accepts_gzip) in ACCEPTED {
            let request = headers(lines);
            for (forms, expected) in [
                (
                    [(Identity, 9), (Brotli, 8)],
                    if accepts_brotli { Brotli } else { Identity },
                ),
                (
                    [(Gzip, 8), (Identity, 9)],
                    if accepts_gzip { Gzip } else { Identity },
                ),
            ] {
                let found = decide_form(&request, &self::forms(&forms));
                assert_eq!(found, Some(expected), "{lines:?} {forms:?}");
            }
            for (coding, is_accepted) in [(Brotli, accepts_brotli), (Gzip, accepts_gzip)] {
                let found = decide_form(&request, &forms(&[(coding, 9)]));
                assert_eq!(found, is_accepted.then_some(coding), "{lines:?} {coding:?}");
            }
        }
    }

    #[test]
    fn a_request_gets_the_smallest_form_that_answers_it_and_none_where_none_does() {
        use Coding::{Brotli, Gzip, Identity};
        let (identity, gzip, brotli) = (Some(Identity), Some(Gzip), Some(Brotli));
        // What a request gets that accepts nothing, gzip, Brotli and both.
        for (forms, expected) in [
            (forms(&[(Identity, 9)]), [identity; 4]),
            (
                forms(&[(Identity, 9), (Brotli, 8)]),
                [identity, identity, brotli, brotli],
            ),
            (forms(&[(Identity, 8), (Brotli, 9)]), [identity; 4]),
            (forms(&[(Identity, 9), (Brotli, 9)]), [identity; 4]),
            (forms(&[(Identity, 0), (Brotli, 1)]), [identity; 4]),
            (forms(&[(Gzip, 9)]), [None, gzip, None, gzip]),
            (
                forms(&[(Gzip, 8), (Identity, 9)]),
                [identity, gzip, identity, gzip],
            ),
            (forms(&[(Gzip, 9), (Identity, 8)]), [identity; 4]),
            (forms(&[(Gzip, 9), (Identity, 9)]), [identity; 4]),
            (
                forms(&[(Gzip, 7), (Identity, 9), (Brotli, 8)]),
                [identity, gzip, brotli, gzip],
            ),
            (
                forms(&[(Gzip, 8), (Identity, 9), (Brotli, 7)]),
                [identity, gzip, brotli, brotli],
            ),
            (
                forms(&[(Gzip, 7), (Identity, 8), (Brotli, 9)]),
                [identity, gzip, identity, gzip],
            ),
            (
                forms(&[(Gzip, 9), (Identity, 8), (Brotli, 7)]),
                [identity, identity, brotli, brotli],
            ),
            (
                forms(&[(Gzip, 8), (Identity, 7), (Brotli, 9)]),
                [identity; 4],
            ),
            (
                forms(&[(Gzip, 9), (Identity, 9), (Brotli, 9)]),
                [identity; 4],
            ),
            (forms(&[(Brotli, 9)]), [None, None, brotli, brotli]),
            (
                forms(&[(Brotli, 8), (Identity, 9)]),
                [identity, identity, brotli, brotli],
            ),
            (forms(&[(Brotli, 9), (Identity, 8)]), [identity; 4]),
            (unfinished(Identity), [identity; 4]),
            (unfinished(Gzip), [None, gzip, None, gzip]),
            (unfinished(Brotli), [None, None, brotli, brotli]),
        ] {
            let has_identity = forms.iter().any(|form| form.coding == Identity);
            for (accepted, expected) in [
                "accept-encoding: identity",
                "accept-encoding: gzip",
                "accept-encoding: br",
                // The weights choose nothing.
                "accept-encoding: gzip, br;q=0.1",
            ]
            .into_iter()
            .zip(expected)
            {
                let found = decide_form(&headers(&[accepted]), &forms);
                assert_eq!(found, expected, "{accepted} {forms:?}");
                for range in ["range: bytes=0-4", "range: bytes=0-1,3-4", "range:"] {
                    let found = decide_form(&headers(&[accepted, range]), &forms);
                    let expected = has_identity.then_some(Identity);
                    assert_eq!(found, expected, "{accepted} {range} {forms:?}");
                }
            }
        }
    }

    #[test]
    fn a_fetch_asks_for_the_codings_that_its_request_accepts() {
        for &(lines, brotli, gzip) in ACCEPTED {
            let expected = AskedCodings { brotli, gzip };
            assert_eq!(decide_asked_codings(&headers(lines)), expected, "{lines:?}");
            assert_eq!(accepted_codings(&headers(lines)), expected, "{lines:?}");
            let ranged = headers(&[lines, &["range: bytes=0-4"]].concat());
            assert_eq!(accepted_codings(&ranged), expected, "{lines:?}");
            let sent = HeaderValue::from_static(expected.accept_encoding());
            let sent = HeaderMap::from_iter([(header::ACCEPT_ENCODING, sent)]);
            assert_eq!(accepted_codings(&sent), expected, "{lines:?}");
        }
        let cases: &[(&[&str], &str)] = &[
            (&[], "identity"),
            (&["accept-encoding: br"], "br"),
            (&["accept-encoding: gzip"], "gzip"),
            (&["accept-encoding: br, gzip"], "br, gzip"),
            (&["accept-encoding: gzip, br"], "br, gzip"),
            (&["accept-encoding: *"], "br, gzip"),
            (&["accept-encoding: br;q=0, *"], "gzip"),
            (&["accept-encoding: zstd"], "identity"),
        ];
        for &(lines, expected) in cases {
            let asked = decide_asked_codings(&headers(lines));
            assert_eq!(asked.accept_encoding(), expected, "{lines:?}");
            for range in ["range: bytes=0-4", "range: bytes=0-1,3-4", "range:"] {
                let asked = decide_asked_codings(&headers(&[lines, &[range]].concat()));
                assert_eq!(asked.accept_encoding(), "identity", "{lines:?} {range}");
            }
        }
    }

    #[test]
    fn a_response_is_stored_with_one_coding_that_the_fetch_asked_for() {
        use Coding::{Brotli, Gzip, Identity};
        let cases: &[(&[&str], Option<Coding>)] = &[
            (&[], Some(Identity)),
            (&["content-encoding: gzip"], Some(Gzip)),
            (&["content-encoding: GZIP"], Some(Gzip)),
            (&["content-encoding: br"], Some(Brotli)),
            (&["content-encoding: Br"], Some(Brotli)),
            (&["content-encoding: x-gzip"], None),
            (&["content-encoding: deflate"], None),
            (&["content-encoding: zstd"], None),
            (&["content-encoding: identity"], None),
            (&["content-encoding: brotli"], None),
            (&["content-encoding: gzip, br"], None),
            (&["content-encoding: gzip,"], None),
            (&["content-encoding:"], None),
            (&["content-encoding: gzip", "content-encoding: br"], None),
            (&["content-encoding: gzip", "content-encoding: gzip"], None),
            (&["content-encoding: gzip", "content-encoding:"], None),
        ];
        let times = times([0, 60, 60, 60, 60]);
        for &(lines, of_body) in cases {
            let headers = headers(&[lines, &["cache-control: max-age=60"]].concat());
            assert_eq!(Coding::of_body(&headers), of_body, "{lines:?}");
            for (brotli, gzip, codings) in [
                (true, true, &[Identity, Gzip, Brotli][..]),
                (false, true, &[Identity, Gzip]),
                (true, false, &[Identity, Brotli]),
                (false, false, &[Identity]),
            ] {
                let codings_asked = AskedCodings { brotli, gzip };
                let decision = decide_fetch(
                    at(0),
                    at(0),
                    StatusCode::OK,
                    &headers,
                    Asked {
                        codings: codings_asked,
                        revalidated: None,
                    },
                    RouteTimes::default(),
                    LARGEST_BODY,
                );
                let expected = match of_body.filter(|coding| codings.contains(coding)) {
                    Some(coding) => FetchDecision::Stored {
                        times,
                        coding,
                        names: Names::default(),
                    },
                    None => FetchDecision::NotStored(NotStoredReason::ContentEncoding),
                };
                assert_eq!(decision, expected, "{lines:?} {codings_asked:?}");
            }
        }
    }

    #[test]
    fn a_304_refreshes_an_object_whatever_coding_the_fetch_asked_for() {
        let kept = 60 + 7 * DAY;
        let refreshed = FetchDecision::Refreshed(times([0, 60, 60, 60, kept]));
        for coding in ["content-encoding: gzip", "content-encoding: br"] {
            let object = headers(&["cache-control: max-age=60", "etag: \"a\"", coding]);
            for (brotli, gzip) in [(false, false), (false, true), (true, false), (true, true)] {
                for lines in [&[][..], &["content-encoding: br"], &["content-encoding: x"]] {
                    let decision = decide_fetch(
                        at(0),
                        at(0),
                        StatusCode::NOT_MODIFIED,
                        &headers(lines),
                        Asked {
                            codings: AskedCodings { brotli, gzip },
                            revalidated: Some(whole(&object)),
                        },
                        RouteTimes::default(),
                        LARGEST_BODY,
                    );
                    assert_eq!(decision, refreshed, "{coding} {brotli} {gzip} {lines:?}");
                    assert_eq!(refreshed_headers(&object, &headers(lines)), object);
                }
            }
        }
    }

    #[test]
    fn a_looked_up_request_with_a_range_is_passed_for_the_identity_form_or_for_the_whole() {
        use LookedUpPass::{AsItCame, PartOfIdentity, Whole};
        let range = "range: bytes=0-4";
        let (brotli, identity) = ("accept-encoding: br", "accept-encoding: identity");
        let date = "if-range: Tue, 14 Nov 2023 22:13:20 GMT";
        let tag = "if-range: \"a\"";
        let cases: &[(&[&str], LookedUpPass)] = &[
            (&[], AsItCame),
            (&[brotli], AsItCame),
            (&[brotli, date], AsItCame),
            (&[range], PartOfIdentity),
            (&["range: lines=0-4"], PartOfIdentity),
            (&[range, brotli], PartOfIdentity),
            (&[range, brotli, date], Whole),
            (&[range, "accept-encoding: *", date], Whole),
            (&[range, "accept-encoding: zstd", date], Whole),
            (
                &[range, brotli, "if-range: Tuesday, 14-Nov-23 22:13:20 GMT"],
                Whole,
            ),
            // Dates that cannot be read.
            (
                &[range, brotli, "if-range: Wed, 1 Nov 2023 22:13:20 GMT"],
                Whole,
            ),
            (
                &[range, brotli, "if-range: Tue, 14 Nov 2023 22:13:20 UTC"],
                Whole,
            ),
            (&[range, brotli, tag], PartOfIdentity),
            (&[range, brotli, "if-range: W/\"a\""], Whole),
            (&[range, brotli, "if-range: a"], Whole),
            (&[range, brotli, "if-range: \"a\", \"b\""], Whole),
            (&[range, brotli, "if-range:"], Whole),
            (&[range, brotli, tag, tag], Whole),
            (&[range, brotli, tag, date], Whole),
            (&[range, brotli, date, tag], Whole),
            (&[range, date], PartOfIdentity),
            (&[range, identity, date], PartOfIdentity),
            (&[range, "accept-encoding: br;q=0", date], PartOfIdentity),
            (&[range, tag], PartOfIdentity),
            (&[range, "if-range: W/\"a\""], PartOfIdentity),
            (&[range, "if-range:"], PartOfIdentity),
            (&[range, identity, tag, date], PartOfIdentity),
        ];
        for &(lines, expected) in cases {
            let found = decide_looked_up_pass(&Method::GET, &headers(lines));
            assert_eq!(found, expected, "{lines:?}");
            let found = decide_looked_up_pass(&Method::HEAD, &headers(lines));
            assert_eq!(found, AsItCame, "a HEAD with {lines:?}");
        }
    }

    #[test]
    fn a_form_is_sent_with_its_coding() {
        for (sent_by_the_origin, coding, is_made, expected) in [
            (None, Coding::Identity, false, None),
            (None, Coding::Brotli, true, Some("br")),
            (Some("gzip"), Coding::Gzip, false, Some("gzip")),
            (Some("GZIP"), Coding::Gzip, false, Some("GZIP")),
            (Some("GZIP"), Coding::Identity, true, None),
            (Some("GZIP"), Coding::Brotli, true, Some("br")),
            (Some("br"), Coding::Brotli, false, Some("br")),
            (Some("br"), Coding::Identity, true, None),
        ] {
            let mut object = HeaderMap::new();
            if let Some(coding) = sent_by_the_origin {
                object.insert("content-encoding", coding.parse().unwrap());
            }
            let sent = form_headers(StatusCode::OK, &object, coding, is_made);
            let found = sent.get("content-encoding");
            let found = found.map(|value| value.to_str().unwrap());
            assert_eq!(found, expected, "{sent_by_the_origin:?} {coding:?}");
        }
    }

    #[test]
    fn each_form_of_an_object_that_came_with_a_coding_has_headers_of_its_own() {
        use Coding::{Brotli, Gzip, Identity};
        let gzip: &[(Coding, bool)] = &[(Gzip, false), (Identity, true), (Brotli, true)];
        let brotli: &[(Coding, bool)] = &[(Brotli, false), (Identity, true)];
        for (encoding, forms) in [
            ("content-encoding: gzip", gzip),
            ("content-encoding: br", brotli),
        ] {
            let of_origin = [
                encoding,
                "etag: \"a\"",
                "content-md5: a",
                "content-digest: sha-256=:YQ==:",
                "repr-digest: sha-256=:YQ==:",
                "digest: sha-256=YQ==",
            ];
            // `Vary` is there whether forebay compresses the object or not.
            for (status, of_object) in [COMPRESSED, NOT_COMPRESSED, NOT_TRANSFORMED].concat() {
                let others = [of_object, &["last-modified: x", "x-a: 1"]].concat();
                let object = headers(&[&others, &of_origin[..], &["accept-ranges: x"]].concat());
                for &(coding, is_made) in forms {
                    let mut expected = [&others[..], &["vary: Accept-Encoding"]].concat();
                    match (is_made, coding) {
                        (false, _) => expected.extend(of_origin),
                        (true, Identity) => expected.push("etag: W/\"a\""),
                        (true, _) => {
                            expected.extend(["etag: W/\"a\"", "content-encoding: br"]);
                        }
                    }
                    if status == 200 && coding == Identity {
                        expected.push("accept-ranges: bytes");
                    }
                    let status = StatusCode::from_u16(status).unwrap();
                    let sent = form_headers(status, &object, coding, is_made);
                    let about = format!("{status} {of_object:?} {encoding} {coding:?}");
                    assert_eq!(sent, headers(&expected), "{about}");
                }
            }
        }
    }

    #[test]
    fn a_form_that_forebay_made_has_a_weak_etag_and_no_digest() {
        let others = [
            "cache-control: max-age=60",
            "content-length: 9",
            "last-modified: Tue, 14 Nov 2023 00:00:00 GMT",
            "link: </a>",
            "link: </b>",
        ];
        let digests = [
            "content-md5: a",
            "content-digest: sha-256=:YQ==:",
            "content-digest: sha-512=:YQ==:",
            "repr-digest: sha-256=:YQ==:",
            "digest: sha-256=YQ==",
        ];
        let encoded = ["content-encoding: br"];
        let cases: &[(&[&str], &[&str])] = &[
            (&["etag: \"abc\""], &["etag: W/\"abc\""]),
            (&["etag: W/\"abc\""], &["etag: W/\"abc\""]),
            (&["etag: \"\""], &["etag: W/\"\""]),
            (&["etag: \"\u{e9}\""], &["etag: W/\"\u{e9}\""]),
            (&[], &[]),
        ];
        for &(etag, weak) in cases {
            let object = headers(&[&others, &digests[..], etag].concat());
            let of_form = |is_made| form_headers(StatusCode::OK, &object, Coding::Brotli, is_made);
            let made = headers(&[&others, &encoded[..], weak].concat());
            assert_eq!(of_form(true), made, "{etag:?}");
            assert_eq!(of_form(false), object, "{etag:?}");
        }
    }

    #[test]
    fn a_response_names_accept_encoding_in_one_vary_where_the_next_may_have_a_coding() {
        let html = "content-type: text/html";
        let cases: &[(&[&str], &[&str])] = &[
            (&[], &["vary: Accept-Encoding"]),
            (&["vary:"], &["vary: Accept-Encoding"]),
            (&["vary: Accept-Encoding"], &["vary: Accept-Encoding"]),
            (&["vary: accept-encoding"], &["vary: accept-encoding"]),
            (&["vary: ,ACCEPT-ENCODING,"], &["vary: ACCEPT-ENCODING"]),
            (
                &["vary: Accept-Encoding", "vary: accept-encoding"],
                &["vary: Accept-Encoding, accept-encoding"],
            ),
            (&["vary: Cookie"], &["vary: Cookie, Accept-Encoding"]),
            (
                &["vary: Cookie", "vary: accept-encoding,X-A"],
                &["vary: Cookie, accept-encoding, X-A"],
            ),
        ];
        for &(stored, expected) in cases {
            let vary = |status, more: &[&'static str], coding, is_made| {
                let object = headers(&[more, stored].concat());
                let sent = form_headers(status, &object, coding, is_made);
                let lines = sent.get_all("vary").iter();
                HeaderMap::from_iter(lines.map(|line| (header::VARY, line.clone())))
            };
            for (coding, is_made) in [(Coding::Identity, false), (Coding::Brotli, true)] {
                let found = vary(StatusCode::OK, &[html], coding, is_made);
                assert_eq!(found, headers(expected), "{stored:?} {coding:?}");
            }
            // The origin's form has a coding.
            for (status, coding, is_made) in [
                (200, Coding::Gzip, false),
                (200, Coding::Identity, true),
                (404, Coding::Gzip, false),
            ] {
                let status = StatusCode::from_u16(status).unwrap();
                let found = vary(status, &["content-encoding: gzip"], coding, is_made);
                assert_eq!(found, headers(expected), "{stored:?} {status} {coding:?}");
            }
            // It stays as it is where neither holds.
            for (status, more) in [
                (404, &[html][..]),
                (200, &["content-type: image/png"]),
                (200, &[]),
                (200, &[html, "cache-control: no-transform"]),
            ] {
                let status = StatusCode::from_u16(status).unwrap();
                let found = vary(status, more, Coding::Identity, false);
                assert_eq!(found, headers(stored), "{stored:?} {status} {more:?}");
            }
        }
    }

    #[test]
    fn only_the_identity_form_of_a_200_has_accept_ranges() {
        for lines in [&[][..], &["accept-ranges: none"], &["accept-ranges: bytes"]] {
            for (status, coding, expected) in [
                (200, Coding::Identity, Some("bytes")),
                (200, Coding::Gzip, None),
                (200, Coding::Brotli, None),
                (301, Coding::Identity, None),
                (404, Coding::Identity, None),
                (404, Coding::Brotli, None),
            ] {
                let status = StatusCode::from_u16(status).unwrap();
                for is_made in [false, true] {
                    let sent = form_headers(status, &headers(lines), coding, is_made);
                    let found = sent
                        .get("accept-ranges")
                        .map(|value| value.to_str().unwrap());
                    assert_eq!(found, expected, "{lines:?} {status} {coding:?} {is_made}");
                }
            }
        }
    }

    #[test]
    fn a_304_to_a_client_has_the_etag_and_the_vary_of_the_form() {
        let object = &["content-type: text/html", "etag: \"a\"", "content-md5: a"];
        for (coding, is_made, etag) in [
            (Coding::Identity, false, "etag: \"a\""),
            (Coding::Brotli, true, "etag: W/\"a\""),
        ] {
            let form = form_headers(StatusCode::OK, &headers(object), coding, is_made);
            let expected = headers(&[etag, "vary: Accept-Encoding"]);
            assert_eq!(not_modified_headers(&form), expected, "{coding:?}");
        }
    }

    /// Checks whether a client that has `request` gets a 304 for a 200 with
    /// `object`.
    #[track_caller]
    fn check_not_modified(cases: &[(&[&'static str], &[&'static str], bool)]) {
        for &(object, request, expected) in cases {
            let (object, request) = (headers(object), headers(request));
            let found = is_not_modified(&request, StatusCode::OK, &object);
            assert_eq!(found, expected, "{object:?} {request:?}");
        }
    }

    #[test]
    fn an_if_none_match_has_the_etag_of_the_object_by_the_weak_comparison() {
        let strong: &[&str] = &["etag: \"a\""];
        let weak: &[&str] = &["etag: W/\"a\""];
        let with_comma: &[&str] = &["etag: \"a, b\""];
        check_not_modified(&[
            (strong, &[], false),
            (strong, &["if-none-match: \"a\""], true),
            (strong, &["if-none-match: W/\"a\""], true),
            (weak, &["if-none-match: \"a\""], true),
            (weak, &["if-none-match: W/\"a\""], true),
            (strong, &["if-none-match: \"b\""], false),
            (strong, &["if-none-match: \"A\""], false),
            (strong, &["if-none-match: a"], false),
            (strong, &["if-none-match: w/\"a\""], false),
            (strong, &["if-none-match: \"b\", \"a\""], true),
            (strong, &["if-none-match: ,\"b\",W/\"a\",\"c\""], true),
            (
                strong,
                &["if-none-match: \"b\"", "if-none-match: \"a\""],
                true,
            ),
            (strong, &["if-none-match: \"b, \"a\""], false),
            (strong, &["if-none-match:"], false),
            (with_comma, &["if-none-match: \"c\", \"a, b\""], true),
            (with_comma, &["if-none-match: \"a\", \"b\""], false),
            (&["etag: a"], &["if-none-match: b, a"], true),
            (&["etag:"], &["if-none-match:"], false),
            (&[], &["if-none-match: \"a\""], false),
            (&[], &["if-none-match: *"], true),
            (strong, &["if-none-match: *"], true),
            (strong, &["if-none-match: \"*\""], false),
            (strong, &["if-none-match: \"b\", *"], false),
        ]);
    }

    #[test]
    fn an_if_modified_since_is_not_before_the_last_change_of_the_object() {
        let modified = "last-modified: Tue, 14 Nov 2023 22:13:20 GMT";
        let earlier = "date: Tue, 14 Nov 2023 22:13:19 GMT";
        let later = "date: Tue, 14 Nov 2023 22:13:21 GMT";
        let since = "if-modified-since: Tue, 14 Nov 2023 22:13:20 GMT";
        check_not_modified(&[
            (&[modified], &[since], true),
            (&[modified, later], &[since], true),
            (
                &[modified],
                &["if-modified-since: Tue, 14 Nov 2023 22:13:21 GMT"],
                true,
            ),
            (
                &[modified, earlier],
                &["if-modified-since: Tue, 14 Nov 2023 22:13:19 GMT"],
                false,
            ),
            (
                &[modified],
                &["if-modified-since: tuesday, 14-nov-23 22:13:20 gmt"],
                true,
            ),
            (&[earlier], &[since], true),
            (&[later], &[since], false),
            (&["last-modified: x", earlier], &[since], false),
            (&[], &[since], false),
            (&[modified], &["if-modified-since: today"], false),
            (&[modified], &["if-modified-since:"], false),
            (&[modified], &[since, since], false),
            // The other condition is there, and holds or not.
            (
                &[modified, "etag: \"a\""],
                &[since, "if-none-match: \"b\""],
                false,
            ),
            (&[modified], &[since, "if-none-match:"], false),
            (
                &[modified, "etag: \"a\""],
                &["if-modified-since: x", "if-none-match: \"a\""],
                true,
            ),
        ]);
    }

    #[test]
    fn no_other_condition_and_no_other_status_makes_a_304() {
        let object: &[&str] = &[
            "etag: \"a\"",
            "last-modified: Tue, 14 Nov 2023 22:13:20 GMT",
        ];
        check_not_modified(&[
            (object, &["if-match: \"b\""], false),
            (
                object,
                &["if-unmodified-since: Tue, 14 Nov 2023 22:13:19 GMT"],
                false,
            ),
            (object, &["if-range: \"a\"", "range: bytes=0-4"], false),
        ]);
        for status in [301, 308, 404, 410] {
            let status = StatusCode::from_u16(status).unwrap();
            for condition in ["if-none-match: \"a\"", "if-none-match: *"] {
                let request = headers(&[condition]);
                let found = is_not_modified(&request, status, &headers(object));
                assert!(!found, "{status} {condition}");
            }
        }
    }

    #[test]
    fn a_304_to_a_client_has_some_headers_of_the_200() {
        let kept = [
            "age: 5",
            "cache-control: max-age=60",
            "cache-control: public",
            "cache-status: Other; hit",
            "content-location: /a.txt",
            "date: Tue, 14 Nov 2023 22:13:20 GMT",
            "etag: \"a\"",
            "expires: Tue, 14 Nov 2023 22:14:20 GMT",
            "last-modified: Tue, 14 Nov 2023 00:00:00 GMT",
            "set-cookie: a=1; Path=/",
            "set-cookie: b=2",
            "vary: accept-encoding",
            "vary: cookie",
        ];
        let others = [
            "accept-ranges: bytes",
            "content-encoding: gzip",
            "content-length: 9",
            "content-type: text/plain",
            "link: </a>",
            "repr-digest: sha-256=:YQ==:",
            "x-a: 1",
        ];
        for line in kept {
            let whole = headers(&[&[line][..], &others].concat());
            assert_eq!(not_modified_headers(&whole), headers(&[line]), "{line}");
        }
        let whole = headers(&[&kept[..], &others].concat());
        assert_eq!(not_modified_headers(&whole), headers(&kept));
        assert_eq!(not_modified_headers(&headers(&others)), HeaderMap::new());
    }

    #[test]
    fn a_get_with_one_range_of_bytes_asks_for_a_part() {
        const MOST: u64 = u64::MAX;
        let from = |first, last| Some(AskedPart::From { first, last });
        let end = |count| Some(AskedPart::End(count));
        let cases: &[(&[&str], Option<AskedPart>)] = &[
            (&[], None),
            (&["range: bytes=0-4"], from(0, Some(4))),
            (&["range: bytes=4-4"], from(4, Some(4))),
            (&["range: bytes=007-010"], from(7, Some(10))),
            (&["range: bytes=5-"], from(5, None)),
            (&["range: bytes=-5"], end(5)),
            (&["range: bytes=-0"], end(0)),
            (&["range: BYTES=0-4"], from(0, Some(4))),
            (
                &["range: bytes=0-18446744073709551615"],
                from(0, Some(MOST)),
            ),
            (
                &["range: bytes=18446744073709551616-99999999999999999999999"],
                from(MOST, Some(MOST)),
            ),
            (&["range: bytes=18446744073709551616-"], from(MOST, None)),
            (&["range: bytes=-18446744073709551616"], end(MOST)),
            (&["range:"], None),
            (&["range: bytes"], None),
            (&["range: bytes="], None),
            (&["range: bytes=-"], None),
            (&["range: bytes=5"], None),
            (&["range: bytes=5-4"], None),
            (&["range: bytes=0-4,6-7"], None),
            (&["range: bytes=0-4, -1"], None),
            (&["range: bytes=0-4,"], None),
            (&["range: bytes=,0-4"], None),
            (&["range: bytes=0-4", "range: bytes=0-4"], None),
            (&["range: bytes=0-4", "range:"], None),
            (&["range: lines=0-4"], None),
            (&["range: =0-4"], None),
            (&["range: 0-4"], None),
            (&["range: bytes= 0-4"], None),
            (&["range: bytes =0-4"], None),
            (&["range: bytes=0 -4"], None),
            (&["range: bytes=0- 4"], None),
            (&["range: bytes=--4"], None),
            (&["range: bytes=0-4-5"], None),
            (&["range: bytes=+0-4"], None),
            (&["range: bytes=0x0-4"], None),
            (&["range: bytes=a-"], None),
            (&["range: bytes=0-é"], None),
        ];
        for &(lines, expected) in cases {
            let found = asked_part(&Method::GET, &headers(lines));
            assert_eq!(found, expected, "{lines:?}");
            for method in [Method::HEAD, Method::POST] {
                let found = asked_part(&method, &headers(lines));
                assert_eq!(found, None, "{method} {lines:?}");
            }
        }
    }

    /// How much of a body of `length` answers a GET with this `Range`.
    fn part_of(range: &'static str, length: Option<u64>) -> PartDecision {
        let request = HeaderMap::from_iter([(header::RANGE, HeaderValue::from_static(range))]);
        let response = HeaderMap::new();
        decide_part(&Method::GET, &request, StatusCode::OK, &response, length)
    }

    #[test]
    fn the_length_of_the_body_says_which_part_of_it_is_asked_for() {
        const MOST: u64 = u64::MAX;
        for (range, length, first, last) in [
            ("bytes=0-4", 9, 0, 4),
            ("bytes=0-0", 1, 0, 0),
            ("bytes=2-8", 9, 2, 8),
            ("bytes=2-9", 9, 2, 8),
            ("bytes=8-100", 9, 8, 8),
            ("bytes=0-18446744073709551616", 9, 0, 8),
            ("bytes=0-", 9, 0, 8),
            ("bytes=8-", 9, 8, 8),
            ("bytes=-1", 9, 8, 8),
            ("bytes=-9", 9, 0, 8),
            ("bytes=-10", 9, 0, 8),
            ("bytes=-18446744073709551616", 9, 0, 8),
            ("bytes=0-", MOST, 0, MOST - 1),
        ] {
            let part = Part { first, last };
            let expected = PartDecision::Part { part, length };
            assert_eq!(part_of(range, Some(length)), expected, "{range} {length}");
            assert_eq!(part.length(), last - first + 1);
        }
        for (range, length) in [
            ("bytes=9-", 9),
            ("bytes=9-9", 9),
            ("bytes=10-20", 9),
            ("bytes=-0", 9),
            ("bytes=18446744073709551616-", 9),
            ("bytes=18446744073709551616-", MOST),
        ] {
            let expected = PartDecision::Outside { length };
            assert_eq!(part_of(range, Some(length)), expected, "{range} {length}");
        }
        for (range, length) in [
            // An empty body has no part and is not outside of one either.
            ("bytes=0-", Some(0)),
            ("bytes=5-", Some(0)),
            ("bytes=-0", Some(0)),
            ("bytes=-5", Some(0)),
            ("bytes=0-4", None),
            ("bytes=-0", None),
            ("bytes=0-1,3-4", Some(9)),
            ("lines=0-4", Some(9)),
        ] {
            let found = part_of(range, length);
            assert_eq!(found, PartDecision::Whole, "{range} {length:?}");
        }
    }

    #[test]
    fn only_a_get_that_is_answered_with_a_200_gets_a_part() {
        let request = headers(&["range: bytes=0-4"]);
        let none = HeaderMap::new();
        let decide = |method, status| {
            let status = StatusCode::from_u16(status).unwrap();
            decide_part(&method, &request, status, &none, Some(9))
        };
        assert_ne!(decide(Method::GET, 200), PartDecision::Whole);
        assert_eq!(decide(Method::HEAD, 200), PartDecision::Whole);
        for status in [203, 206, 301, 308, 404, 410, 500] {
            let found = decide(Method::GET, status);
            assert_eq!(found, PartDecision::Whole, "{status}");
        }
    }

    #[test]
    fn an_if_range_has_the_validator_of_the_response_by_the_strong_comparison() {
        let modified = "last-modified: Tue, 14 Nov 2023 22:13:20 GMT";
        let same = "date: Tue, 14 Nov 2023 22:13:20 GMT";
        let later = "date: Tue, 14 Nov 2023 22:13:21 GMT";
        let earlier = "date: Tue, 14 Nov 2023 22:13:19 GMT";
        let if_modified = "if-range: Tue, 14 Nov 2023 22:13:20 GMT";
        let html = "content-type: text/html";
        let png = "content-type: image/png";
        let strong: &[&str] = &["etag: \"a\"", modified, later];
        let cases: &[(&[&str], &[&str], bool)] = &[
            (strong, &[], true),
            (&[], &[], true),
            (strong, &["if-range: \"a\""], true),
            (strong, &["if-range: \"b\""], false),
            (strong, &["if-range: \"A\""], false),
            (strong, &["if-range: W/\"a\""], false),
            (strong, &["if-range: a"], false),
            (strong, &["if-range:"], false),
            (strong, &["if-range: *"], false),
            (strong, &["if-range: \"a\", \"b\""], false),
            (strong, &["if-range: \"a\"", "if-range: \"a\""], false),
            (strong, &["if-range: \"a\"", if_modified], false),
            (&["etag: W/\"a\""], &["if-range: \"a\""], false),
            (&["etag: W/\"a\""], &["if-range: W/\"a\""], false),
            (&["etag: a"], &["if-range: a"], false),
            (&["etag: \""], &["if-range: \""], false),
            (&["etag: \"\""], &["if-range: \"\""], true),
            (&["etag: \"a\", \"b\""], &["if-range: \"a\", \"b\""], false),
            (&[], &["if-range: \"a\""], false),
            (&[modified, later], &["if-range: \"a\""], false),
            (strong, &[if_modified], true),
            (&[modified, later], &[if_modified], true),
            (
                &[modified, later],
                &["if-range: Tuesday, 14-Nov-23 22:13:20 GMT"],
                true,
            ),
            (&[modified, same], &[if_modified], false),
            (&[modified, earlier], &[if_modified], false),
            (&[modified], &[if_modified], false),
            (&[modified, "date: x"], &[if_modified], false),
            (&[later], &[if_modified], false),
            (&["last-modified: x", later], &["if-range: x"], false),
            (&[later], &["if-range: x"], false),
            (
                &[modified, later],
                &["if-range: Tue, 14 Nov 2023 22:13:19 GMT"],
                false,
            ),
            (
                &[modified, "date: Tue, 14 Nov 2023 22:13:30 GMT"],
                &["if-range: Tue, 14 Nov 2023 22:13:21 GMT"],
                false,
            ),
            (&[modified, later], &[if_modified, if_modified], false),
            // The type says nothing.
            (&[html, modified, later], &[if_modified], true),
            (&[html, "etag: \"a\""], &["if-range: \"a\""], true),
            (&[png, modified, later], &[if_modified], true),
        ];
        for &(response, condition, holds) in cases {
            let request = [&["range: bytes=0-4"], condition].concat();
            let found = decide_part(
                &Method::GET,
                &headers(&request),
                StatusCode::OK,
                &headers(response),
                Some(9),
            );
            let is_part = found != PartDecision::Whole;
            assert_eq!(is_part, holds, "{response:?} {condition:?}");
            // It goes before the 416.
            let request = [&["range: bytes=9-"], condition].concat();
            let found = decide_part(
                &Method::GET,
                &headers(&request),
                StatusCode::OK,
                &headers(response),
                Some(9),
            );
            let is_outside = found == PartDecision::Outside { length: 9 };
            assert_eq!(is_outside, holds, "{response:?} {condition:?}");
        }
    }

    #[test]
    fn an_if_range_holds_by_who_made_the_identity_form_and_what_the_client_accepts() {
        let object = &[
            "etag: \"a\"",
            "last-modified: Tue, 14 Nov 2023 22:13:20 GMT",
            "date: Tue, 14 Nov 2023 22:13:21 GMT",
        ];
        let tag = "if-range: \"a\"";
        let date = "if-range: Tue, 14 Nov 2023 22:13:20 GMT";
        // Whether the date holds where the identity form is the origin's.
        let cases: &[(&[&str], bool)] = &[
            (&[], true),
            (&["accept-encoding:"], true),
            (&["accept-encoding: identity"], true),
            (&["accept-encoding: IDENTITY;q=0.5"], true),
            (&["accept-encoding: identity;q=0"], true),
            (&["accept-encoding: identity;q=1, *;q=0"], true),
            (&["accept-encoding: gzip;q=0"], true),
            (&["accept-encoding: gzip;q=x"], true),
            (&["accept-encoding: br gzip, ;q=1"], true),
            (&["accept-encoding: gzip"], false),
            (&["accept-encoding: br;q=0.001"], false),
            (&["accept-encoding: identity, br"], false),
            (&["accept-encoding: identity", "accept-encoding: br"], false),
            (&["accept-encoding: x-gzip"], false),
            (&["accept-encoding: zstd"], false),
            (&["accept-encoding: *"], false),
            (&["accept-encoding: *, gzip;q=0, br;q=0"], false),
            (&["accept-encoding: gzip, gzip;q=0"], false),
        ];
        for &(accepted, date_holds) in cases {
            for (condition, holds) in [(&[][..], true), (&[tag], true), (&[date], date_holds)] {
                let request = headers(&[&["range: bytes=0-4"], accepted, condition].concat());
                let are_parts = |more: &[&'static str]| {
                    let object = headers(&[object, more].concat());
                    let (get, ok, length) = (Method::GET, StatusCode::OK, Some(9));
                    [
                        decide_part(&get, &request, ok, &object, length),
                        decide_part_of_not_stored(&get, &request, ok, &object, length),
                    ]
                    .map(|decision| decision != PartDecision::Whole)
                };
                let about = format!("{accepted:?} {condition:?}");
                assert_eq!(are_parts(&[]), [holds, holds], "{about}");
                for coding in ["content-encoding: gzip", "content-encoding: br"] {
                    let expected = [condition.is_empty(), false];
                    assert_eq!(are_parts(&[coding]), expected, "{coding} {about}");
                }
            }
        }
    }

    #[test]
    fn a_part_is_near_when_it_begins_within_8_mb_of_what_is_written() {
        const MOST: u64 = u64::MAX;
        for (first, written, expected) in [
            (0, 0, true),
            (8_000_000, 0, true),
            (8_000_001, 0, false),
            (0, 100, true),
            (8_000_100, 100, true),
            (8_000_101, 100, false),
            (MOST, 0, false),
            (MOST, MOST - 8_000_000, true),
            (MOST, MOST - 8_000_001, false),
            (MOST, MOST, true),
        ] {
            assert_eq!(is_near(first, written), expected, "{first} {written}");
        }
        for (range, expected) in [
            ("bytes=0-", true),
            ("bytes=8000000-", true),
            ("bytes=8000000-8000004", true),
            ("bytes=0-9000000", true),
            ("bytes=8000001-", false),
            ("bytes=8000001-8000004", false),
            ("bytes=-1", false),
            ("bytes=-0", false),
        ] {
            let request = HeaderMap::from_iter([(header::RANGE, HeaderValue::from_static(range))]);
            let asked = asked_part(&Method::GET, &request).unwrap();
            assert_eq!(asked.is_near_the_start(), expected, "{range}");
        }
    }

    #[test]
    fn the_headers_keep_a_response_out() {
        use NotStoredReason::*;
        check_not_stored(&[
            (&["cache-control: max-age=60, no-store"], NoStore),
            (&["cache-control: max-age=60, No-Store"], NoStore),
            (&["cache-control: no-store=x, max-age=60"], NoStore),
            (
                &["cache-control: max-age=60", "cache-control: no-store"],
                NoStore,
            ),
            (
                &["cache-control: max-age=60, must-understand, no-store"],
                NoStore,
            ),
            (&["cache-control: private, max-age=60"], Private),
            (&["cache-control: PRIVATE, max-age=60"], Private),
            (&["cache-control: private=\"x-user\", max-age=60"], Private),
            (&["cache-control: max-age=60", "set-cookie: a=b"], SetCookie),
            (&["cache-control: max-age=60", "set-cookie:"], SetCookie),
            (
                &["cache-control: max-age=60", "content-encoding: gzip"],
                ContentEncoding,
            ),
            (
                &["cache-control: max-age=60", "content-encoding: identity"],
                ContentEncoding,
            ),
            (&["cache-control: max-age=60", "vary: *"], Vary),
            (&["cache-control: max-age=60", "vary: Range"], Vary),
            (
                &["cache-control: max-age=60", "vary: Cookie", "vary: *"],
                Vary,
            ),
            // The other headers go before it, and the times after it.
            (&["set-cookie: a=b", "vary: *"], SetCookie),
            (&["vary: *"], Vary),
            (
                &["cache-control: max-age=60", "vary: Accept-Encoding, *"],
                Vary,
            ),
        ]);
    }

    #[test]
    fn a_vary_on_accept_encoding_and_host_alone_is_stored_without_names() {
        let times = [0, 60, 60, 60, 60];
        check_stored(&[
            (
                &["cache-control: max-age=60", "vary: Accept-Encoding"],
                times,
            ),
            (
                &["cache-control: max-age=60", "vary: accept-encoding"],
                times,
            ),
            (
                &[
                    "cache-control: max-age=60",
                    "vary: Accept-Encoding, ACCEPT-ENCODING",
                ],
                times,
            ),
            (
                &["cache-control: max-age=60", "vary: ,Accept-Encoding,"],
                times,
            ),
            (&["cache-control: max-age=60", "vary:"], times),
            (&["cache-control: max-age=60", "vary: Host"], times),
            (
                &["cache-control: max-age=60", "vary: host, Accept-Encoding"],
                times,
            ),
        ]);
    }

    #[test]
    fn a_response_is_stored_by_the_names_that_its_vary_gives() {
        for (lines, expected) in [
            (&["vary: Cookie"][..], "cookie"),
            (&["vary: Accept-Encoding, Origin, Host"], "origin"),
            (&["vary: origin", "vary: COOKIE"], "cookie, origin"),
            // The headers of the connection are still there.
            (&["connection: vary", "vary: Cookie"], "cookie"),
        ] {
            let lines = [&["cache-control: max-age=60"], lines].concat();
            let expected = ResponseDecision::Stored {
                times: times([0, 60, 60, 60, 60]),
                coding: Coding::Identity,
                names: names(expected),
            };
            assert_eq!(decide(&lines), expected, "{lines:?}");
            let decision = decide_fetch(
                at(0),
                at(0),
                StatusCode::OK,
                &headers(&lines),
                asked(None),
                RouteTimes::default(),
                LARGEST_BODY,
            );
            let ResponseDecision::Stored { names, .. } = expected else {
                unreachable!()
            };
            assert!(
                matches!(decision, FetchDecision::Stored { names: found, .. } if found == names),
                "{lines:?}"
            );
        }
    }

    #[test]
    fn a_variant_is_stored_only_if_it_can_be_served_without_the_origin() {
        type Case = (&'static [&'static str], [Option<u64>; 3], [i64; 5], bool);
        let week = 7 * DAY;
        // Each with the times that it is stored with as an object without names,
        // and with whether it is stored as a variant.
        let cases: &[Case] = &[
            (
                &["cache-control: max-age=1"],
                [None; 3],
                [0, 1, 1, 1, 1],
                true,
            ),
            (
                &["cache-control: max-age=1", "etag: \"a\""],
                [None; 3],
                [0, 1, 1, 1, 1 + week],
                true,
            ),
            (
                &["cache-control: no-cache", "etag: \"a\""],
                [None; 3],
                [0, 0, 0, 0, week],
                false,
            ),
            (
                &["cache-control: max-age=0", "last-modified: x"],
                [None; 3],
                [0, 0, 0, 0, week],
                false,
            ),
            (
                &["cache-control: max-age=60", "age: 60", "etag: \"a\""],
                [None; 3],
                [-60, 0, 0, 0, week],
                false,
            ),
            (
                &["cache-control: max-age=60", "age: 59", "etag: \"a\""],
                [None; 3],
                [-59, 1, 1, 1, 1 + week],
                true,
            ),
            (
                &["cache-control: max-age=0, stale-while-revalidate=1"],
                [None; 3],
                [0, 0, 1, 0, 1],
                true,
            ),
            (
                &["cache-control: max-age=0, stale-if-error=1"],
                [None; 3],
                [0, 0, 0, 1, 1],
                true,
            ),
            (
                &[
                    "cache-control: max-age=0, stale-if-error=5",
                    "age: 5",
                    "etag: a",
                ],
                [None; 3],
                [-5, -5, -5, 0, week],
                false,
            ),
            (
                &["etag: a"],
                [Some(0), None, None],
                [0, 0, 0, 0, week],
                false,
            ),
            (
                &["etag: a"],
                [Some(0), Some(9), None],
                [0, 0, 9, 0, 9 + week],
                true,
            ),
            (
                &["etag: a"],
                [Some(0), None, Some(9)],
                [0, 0, 0, 9, 9 + week],
                true,
            ),
            (
                &["etag: a"],
                [Some(9), None, None],
                [0, 9, 9, 9, 9 + week],
                true,
            ),
        ];
        for &(lines, of_route, distances, is_stored) in cases {
            let decision = decide_with_route(200, lines, of_route);
            assert_eq!(decision, stored(distances), "{lines:?} {of_route:?}");
            let lines = [lines, &["vary: Accept-Encoding, Cookie"]].concat();
            let expected = if is_stored {
                ResponseDecision::Stored {
                    times: times(distances),
                    coding: Coding::Identity,
                    names: names("Cookie"),
                }
            } else {
                ResponseDecision::NotStored(NotStoredReason::NotReusable)
            };
            let decision = decide_with_route(200, &lines, of_route);
            assert_eq!(decision, expected, "{lines:?} {of_route:?}");
        }
    }

    #[test]
    fn a_304_whose_vary_gives_another_list_is_about_another_object() {
        let max_age = "cache-control: max-age=60";
        // The `Vary` of the object, that of the 304, and whether the 304 is about
        // the object.
        let cases: &[(&[&str], &[&str], bool)] = &[
            (&[], &[], true),
            (&[], &["vary: Accept-Encoding"], true),
            (&["vary: Accept-Encoding"], &["vary: Host"], true),
            (&[], &["vary: Cookie"], false),
            (&[], &["vary: *"], false),
            (&["vary: Cookie"], &[], true),
            (&["vary: Cookie"], &["vary: cookie, Accept-Encoding"], true),
            (&["vary: Cookie"], &["vary:"], false),
            (&["vary: Cookie"], &["vary: Accept-Encoding"], false),
            (&["vary: Cookie"], &["vary: Origin"], false),
            (&["vary: Cookie"], &["vary: Cookie, Origin"], false),
            (&["vary: Cookie"], &["vary: Cookie, *"], false),
            (&["vary: Cookie, Origin"], &["vary: Cookie"], false),
            (
                &["vary: Cookie, Origin"],
                &["vary: origin", "vary: cookie"],
                true,
            ),
        ];
        for &(object, lines, is_about_it) in cases {
            let own = headers(&[&[max_age, "etag: \"a\""], object].concat());
            let decision = decide_fetch(
                at(0),
                at(0),
                StatusCode::NOT_MODIFIED,
                &headers(lines),
                asked(Some(whole_by(&Names::of_vary(&own).unwrap(), &own))),
                RouteTimes::default(),
                LARGEST_BODY,
            );
            let expected = if is_about_it {
                FetchDecision::Refreshed(times([0, 60, 60, 60, 60 + 7 * DAY]))
            } else {
                FetchDecision::NotRefreshed
            };
            assert_eq!(decision, expected, "{object:?} {lines:?}");
        }
    }

    #[test]
    fn a_304_refreshes_a_variant_only_if_that_can_be_served_without_the_origin() {
        let max_age = "cache-control: max-age=60";
        // One whose `Vary` its `Connection` named is a variant without it.
        for vary in [&["vary: Cookie"][..], &[]] {
            let own = headers(&[&[max_age, "etag: \"a\""], vary].concat());
            for (vary, is_refreshed) in [("Cookie", false), ("", true)] {
                let decision = decide_fetch(
                    at(0),
                    at(0),
                    StatusCode::NOT_MODIFIED,
                    &headers(&["cache-control: no-cache"]),
                    asked(Some(whole_by(&names(vary), &own))),
                    RouteTimes::default(),
                    LARGEST_BODY,
                );
                let expected = if is_refreshed {
                    FetchDecision::Refreshed(times([0, 0, 0, 0, 7 * DAY]))
                } else {
                    FetchDecision::NotRefreshed
                };
                assert_eq!(decision, expected, "{own:?} by {vary:?}");
            }
        }
    }

    #[test]
    fn a_response_without_a_lifetime_is_not_stored() {
        use NotStoredReason::NoLifetime;
        check_not_stored(&[
            (&[], NoLifetime),
            (
                &[
                    "etag: \"a\"",
                    "last-modified: Tue, 14 Nov 2023 00:00:00 GMT",
                ],
                NoLifetime,
            ),
            (
                &["cache-control: public, stale-if-error=60", "etag: \"a\""],
                NoLifetime,
            ),
            (
                &["cache-control: must-revalidate", "etag: \"a\""],
                NoLifetime,
            ),
            (&["cache-control: x-max-age=60"], NoLifetime),
            (&["cache-control: x=\"a, max-age=60, b\""], NoLifetime),
            (&["cache-control: x=\"a\\\", max-age=60, b\""], NoLifetime),
            (&["pragma: no-cache", "etag: \"a\""], NoLifetime),
        ]);
    }

    const HOUR: i64 = 60 * 60;

    /// What a route says whose keys have so many seconds.
    fn route_times(
        [lifetime, stale_while_revalidate, stale_if_error]: [Option<u64>; 3],
    ) -> RouteTimes {
        RouteTimes {
            lifetime: lifetime.map(Duration::from_secs),
            stale_while_revalidate: stale_while_revalidate.map(Duration::from_secs),
            stale_if_error: stale_if_error.map(Duration::from_secs),
        }
    }

    /// Decides on a response that arrived in no time and whose route has these
    /// [`route_times`].
    fn decide_with_route(
        status: u16,
        lines: &[&'static str],
        route: [Option<u64>; 3],
    ) -> ResponseDecision {
        decide_response(
            at(0),
            at(0),
            StatusCode::from_u16(status).unwrap(),
            &headers(lines),
            AskedCodings::default(),
            route_times(route),
            LARGEST_BODY,
        )
    }

    #[test]
    fn a_200_without_a_lifetime_has_that_of_its_route() {
        let etag = "etag: \"a\"";
        let hour = [0, HOUR, HOUR, HOUR, HOUR];
        let cases: &[(&[&str], [i64; 5])] = &[
            (&[], hour),
            (&[etag], [0, HOUR, HOUR, HOUR, HOUR + 7 * DAY]),
            (
                &["last-modified: Tue, 14 Nov 2023 00:00:00 GMT"],
                [0, HOUR, HOUR, HOUR, HOUR + 7 * DAY],
            ),
            (&["cache-control: public"], hour),
            (&["cache-control: x-max-age=60"], hour),
            (&["pragma: no-cache"], hour),
            (&["vary: Accept-Encoding"], hour),
            (&["content-length: 1000"], hour),
            // What else it says holds as it does with a `max-age`.
            (
                &["cache-control: stale-while-revalidate=10, stale-if-error=20"],
                [0, HOUR, HOUR + 10, HOUR + 20, HOUR + 20],
            ),
            (&["cache-control: must-revalidate, stale-if-error=20"], hour),
            (&["age: 600"], [-600, 3000, 3000, 3000, 3000]),
            (
                &["date: Tue, 14 Nov 2023 22:13:10 GMT"],
                [-10, 3590, 3590, 3590, 3590],
            ),
            (&["age: 3600", etag], [-HOUR, 0, 0, 0, 7 * DAY]),
        ];
        for &(lines, expected) in cases {
            let expected = stored(expected);
            assert_eq!(
                decide_with_route(200, lines, [Some(3600), None, None]),
                expected,
                "{lines:?}"
            );
        }
    }

    #[test]
    fn a_200_that_says_how_long_it_is_fresh_keeps_its_own_lifetime() {
        let etag = "etag: \"a\"";
        let past = "expires: Mon, 13 Nov 2023 22:13:20 GMT";
        for lines in [
            &["cache-control: max-age=60"][..],
            &["cache-control: max-age=7200"],
            &["cache-control: s-maxage=60"],
            &["expires: Tue, 14 Nov 2023 22:14:20 GMT"],
            &["cache-control: no-cache", etag],
            &["cache-control: no-cache=\"x-user\"", etag],
            &["cache-control: max-age=0", etag],
            &["cache-control: max-age=x", etag],
            &[past, etag],
            &["expires: 0", etag],
            &["cache-control: no-cache"],
            &["cache-control: max-age=0"],
            &[past],
        ] {
            assert_eq!(
                decide_with_route(200, lines, [Some(3600), None, None]),
                decide(lines),
                "{lines:?}"
            );
        }
    }

    #[test]
    fn the_lifetime_of_a_route_lets_nothing_in_that_is_kept_out() {
        use NotStoredReason::*;
        let cases: &[(u16, &[&str], NotStoredReason)] = &[
            (200, &["cache-control: no-store"], NoStore),
            (200, &["cache-control: private"], Private),
            (200, &["cache-control: x=\""], UnreadableCacheControl),
            (200, &["set-cookie: a=b"], SetCookie),
            (200, &["content-encoding: gzip"], ContentEncoding),
            (200, &["vary: *"], Vary),
            (200, &["content-length: 1001"], TooLarge),
            (200, &["age: 3600"], NotReusable),
            (206, &[], Status),
            (302, &[], Status),
            (301, &["etag: \"a\""], NoLifetime),
            (308, &["etag: \"a\""], NoLifetime),
            (404, &["etag: \"a\""], NoLifetime),
            (410, &["etag: \"a\""], NoLifetime),
        ];
        for &(status, lines, reason) in cases {
            let expected = ResponseDecision::NotStored(reason);
            let decision = decide_with_route(status, lines, [Some(3600), None, None]);
            assert_eq!(decision, expected, "{status} {lines:?}");
        }
    }

    #[test]
    fn a_lifetime_of_zero_needs_a_validator_or_a_stale_use() {
        let not_reusable = ResponseDecision::NotStored(NotStoredReason::NotReusable);
        let cases: &[(&[&str], ResponseDecision)] = &[
            (&["etag: \"a\""], stored([0, 0, 0, 0, 7 * DAY])),
            (&["last-modified: x"], stored([0, 0, 0, 0, 7 * DAY])),
            (
                &["cache-control: stale-if-error=20"],
                stored([0, 0, 0, 20, 20]),
            ),
            (&[], not_reusable),
        ];
        for (lines, expected) in cases {
            assert_eq!(
                decide_with_route(200, lines, [Some(0), None, None]),
                *expected,
                "{lines:?}"
            );
        }
    }

    #[test]
    fn a_lifetime_of_a_route_is_bounded_as_a_max_age_is() {
        let expected = stored([0, MAX, MAX, MAX, MAX]);
        for lifetime in [1 << 31, (1 << 31) + 1, u64::MAX] {
            assert_eq!(
                decide_with_route(200, &[], [Some(lifetime), None, None]),
                expected,
                "{lifetime}"
            );
        }
    }

    #[test]
    fn a_304_is_judged_with_the_lifetime_of_the_route() {
        let etag = "etag: \"a\"";
        let decide = |object: &[&'static str], lines: &[&'static str], lifetime: Option<u64>| {
            decide_fetch(
                at(0),
                at(0),
                StatusCode::NOT_MODIFIED,
                &headers(lines),
                asked(Some(whole(&headers(object)))),
                route_times([lifetime, None, None]),
                LARGEST_BODY,
            )
        };
        let refreshed = |lifetime| {
            let times = [0, lifetime, lifetime, lifetime, lifetime + 7 * DAY];
            FetchDecision::Refreshed(self::times(times))
        };
        let hour = Some(3600);
        let max_age = "cache-control: max-age=60";
        let not_refreshed = FetchDecision::NotRefreshed;
        assert_eq!(decide(&[etag], &[], hour), refreshed(HOUR));
        assert_eq!(decide(&[etag, "age: 60"], &[etag], hour), refreshed(HOUR));
        assert_eq!(decide(&[etag], &[], Some(0)), refreshed(0));
        assert_eq!(decide(&[etag], &[max_age], hour), refreshed(60));
        assert_eq!(decide(&[etag, max_age], &[], hour), refreshed(60));
        assert_eq!(decide(&[etag], &[], None), not_refreshed);
        let no_store = "cache-control: no-store";
        assert_eq!(decide(&[etag], &[no_store], hour), not_refreshed);
    }

    #[test]
    fn a_response_that_gives_no_time_to_serve_it_stale_has_that_of_its_route() {
        let max_age = "cache-control: max-age=60";
        let etag = "etag: \"a\"";
        let fresh = [0, 60, 60, 60, 60];
        let cases = [
            (&[max_age][..], [Some(10), None], [0, 60, 70, 60, 70]),
            (&[max_age], [None, Some(20)], [0, 60, 60, 80, 80]),
            (&[max_age], [Some(10), Some(20)], [0, 60, 70, 80, 80]),
            (&[max_age], [Some(30), Some(20)], [0, 60, 90, 80, 90]),
            (&[max_age], [Some(0), Some(0)], fresh),
            (
                &[max_age, etag],
                [Some(10), Some(20)],
                [0, 60, 70, 80, 80 + 7 * DAY],
            ),
            (
                &["expires: Tue, 14 Nov 2023 22:14:20 GMT"],
                [Some(10), Some(20)],
                [0, 60, 70, 80, 80],
            ),
            // The time that it gives itself holds, and the other one is still
            // that of the route.
            (
                &[max_age, "cache-control: stale-while-revalidate=5"],
                [Some(10), Some(20)],
                [0, 60, 65, 80, 80],
            ),
            (
                &[max_age, "cache-control: stale-if-error=90"],
                [Some(10), Some(20)],
                [0, 60, 70, 150, 150],
            ),
            (
                &[
                    max_age,
                    "cache-control: Stale-While-Revalidate=0, Stale-If-Error=0",
                ],
                [Some(10), Some(20)],
                fresh,
            ),
            (
                &[
                    max_age,
                    "cache-control: stale-while-revalidate, stale-if-error=x",
                ],
                [Some(10), Some(20)],
                fresh,
            ),
            // It can still be used, though it is stale when it arrives.
            (
                &[max_age, "age: 70"],
                [Some(11), None],
                [-70, -10, 1, -10, 1],
            ),
            (
                &[max_age, "age: 70"],
                [None, Some(11)],
                [-70, -10, -10, 1, 1],
            ),
        ];
        for (lines, [while_revalidate, if_error], expected) in cases {
            let route = [None, while_revalidate, if_error];
            let expected = stored(expected);
            let decision = decide_with_route(200, lines, route);
            assert_eq!(decision, expected, "{lines:?} {route:?}");
        }
    }

    #[test]
    fn a_route_gives_every_stored_status_a_time_to_serve_it_stale() {
        let route = [None, Some(10), Some(20)];
        for status in [200, 301, 308, 404, 410] {
            let decision = decide_with_route(status, &["cache-control: max-age=60"], route);
            let expected = stored([0, 60, 70, 80, 80]);
            assert_eq!(decision, expected, "{status}");
        }
    }

    #[test]
    fn a_route_gives_no_time_to_serve_stale_what_is_forbidden_to_be_stale() {
        let etag = "etag: \"a\"";
        let route = [Some(60), Some(10), Some(20)];
        let fresh = [0, 60, 60, 60, 60 + 7 * DAY];
        let never_fresh = [0, 0, 0, 0, 7 * DAY];
        for (cache_control, expected) in [
            ("cache-control: must-revalidate", fresh),
            ("cache-control: max-age=60, Must-Revalidate", fresh),
            ("cache-control: proxy-revalidate", fresh),
            ("cache-control: s-maxage=60", fresh),
            ("cache-control: no-cache", never_fresh),
            (
                "cache-control: max-age=60, no-cache=\"x-user\"",
                never_fresh,
            ),
        ] {
            let decision = decide_with_route(200, &[cache_control, etag], route);
            let expected = stored(expected);
            assert_eq!(decision, expected, "{cache_control}");
        }
    }

    #[test]
    fn the_times_of_a_route_to_serve_stale_let_in_only_what_could_be_used_again() {
        use NotStoredReason::*;
        let max_age = "cache-control: max-age=60";
        let cases: &[(u16, &[&str], NotStoredReason)] = &[
            (200, &[], NoLifetime),
            (200, &["etag: \"a\""], NoLifetime),
            (404, &["etag: \"a\""], NoLifetime),
            (200, &["cache-control: no-store, max-age=60"], NoStore),
            (200, &["cache-control: private, max-age=60"], Private),
            (200, &[max_age, "set-cookie: a=b"], SetCookie),
            (200, &[max_age, "content-length: 1001"], TooLarge),
            (206, &[max_age], Status),
            (200, &[max_age, "age: 80"], NotReusable),
            (200, &["cache-control: no-cache"], NotReusable),
        ];
        for &(status, lines, reason) in cases {
            let decision = decide_with_route(status, lines, [None, Some(10), Some(20)]);
            let expected = ResponseDecision::NotStored(reason);
            assert_eq!(decision, expected, "{status} {lines:?}");
        }

        for (route, expected) in [
            ([Some(0), Some(10), None], Some([0, 0, 10, 0, 10])),
            ([Some(0), None, Some(20)], Some([0, 0, 0, 20, 20])),
            ([Some(0), Some(0), Some(0)], None),
        ] {
            let expected = expected.map_or(ResponseDecision::NotStored(NotReusable), |expected| {
                stored(expected)
            });
            assert_eq!(decide_with_route(200, &[], route), expected, "{route:?}");
        }
    }

    #[test]
    fn a_time_of_a_route_to_serve_stale_is_bounded_as_that_of_a_response_is() {
        let lines = &["cache-control: max-age=60"];
        for seconds in [1 << 31, (1 << 31) + 1, u64::MAX] {
            for (route, expected) in [
                ([None, Some(seconds), None], [0, 60, 60 + MAX, 60, 60 + MAX]),
                ([None, None, Some(seconds)], [0, 60, 60, 60 + MAX, 60 + MAX]),
            ] {
                let expected = stored(expected);
                let decision = decide_with_route(200, lines, route);
                assert_eq!(decision, expected, "{route:?}");
            }
        }
    }

    #[test]
    fn a_304_is_judged_with_the_times_of_the_route_to_serve_stale() {
        let max_age = "cache-control: max-age=60";
        let kept = |last_use| last_use + 7 * DAY;
        let cases: &[(&[&str], &[&str], [i64; 5])] = &[
            (&[max_age], &[], [0, 60, 70, 80, kept(80)]),
            (&[], &[max_age], [0, 60, 70, 80, kept(80)]),
            (
                &["cache-control: max-age=60, stale-if-error=5"],
                &[],
                [0, 60, 70, 65, kept(70)],
            ),
            (
                &["cache-control: max-age=60, stale-if-error=5"],
                &[max_age],
                [0, 60, 70, 80, kept(80)],
            ),
            (
                &[max_age],
                &["cache-control: max-age=60, stale-while-revalidate=0"],
                [0, 60, 60, 80, kept(80)],
            ),
            (
                &[max_age],
                &["cache-control: max-age=60, must-revalidate"],
                [0, 60, 60, 60, kept(60)],
            ),
        ];
        for &(object, lines, expected) in cases {
            let mut object = headers(object);
            object.insert(header::ETAG, HeaderValue::from_static("\"a\""));
            let decision = decide_fetch(
                at(0),
                at(0),
                StatusCode::NOT_MODIFIED,
                &headers(lines),
                asked(Some(whole(&object))),
                route_times([None, Some(10), Some(20)]),
                LARGEST_BODY,
            );
            let expected = FetchDecision::Refreshed(times(expected));
            assert_eq!(decision, expected, "{object:?} {lines:?}");
        }
    }

    #[test]
    fn a_response_that_could_not_be_used_again_is_not_stored() {
        use NotStoredReason::NotReusable;
        check_not_stored(&[
            (&["cache-control: max-age=0"], NotReusable),
            (&["cache-control: no-cache"], NotReusable),
            (&["cache-control: no-cache, max-age=60"], NotReusable),
            (&["cache-control: max-age=60", "age: 60"], NotReusable),
            (
                &[
                    "cache-control: max-age=60, stale-while-revalidate=10",
                    "age: 70",
                ],
                NotReusable,
            ),
            (
                &["cache-control: max-age=60, stale-if-error=10", "age: 70"],
                NotReusable,
            ),
            (
                &["cache-control: max-age=0, stale-if-error=60, must-revalidate"],
                NotReusable,
            ),
            (&["expires: 0"], NotReusable),
            (
                &["cache-control: max-age=60", "age: 604860", "etag: \"a\""],
                NotReusable,
            ),
            (
                &[
                    "cache-control: max-age=60",
                    "age: 604860",
                    "last-modified: x",
                ],
                NotReusable,
            ),
            (
                &[
                    "cache-control: max-age=60, stale-while-revalidate=10",
                    "age: 604870",
                    "etag: \"a\"",
                ],
                NotReusable,
            ),
            (
                &[
                    "cache-control: max-age=60, stale-if-error=10",
                    "age: 604870",
                    "etag: \"a\"",
                ],
                NotReusable,
            ),
        ]);
        check_stored(&[
            (&["cache-control: max-age=60", "age: 59"], [-59, 1, 1, 1, 1]),
            (
                &[
                    "cache-control: max-age=60, stale-while-revalidate=11",
                    "age: 70",
                ],
                [-70, -10, 1, -10, 1],
            ),
            (
                &["cache-control: max-age=60, stale-if-error=11", "age: 70"],
                [-70, -10, -10, 1, 1],
            ),
            (
                &["cache-control: no-cache", "etag: \"a\""],
                [0, 0, 0, 0, 7 * DAY],
            ),
            (&["cache-control: no-cache", "etag:"], [0, 0, 0, 0, 7 * DAY]),
            (
                &["cache-control: no-cache", "last-modified: x"],
                [0, 0, 0, 0, 7 * DAY],
            ),
            (
                &["cache-control: max-age=60", "age: 604859", "etag: \"a\""],
                [-604_859, -604_799, -604_799, -604_799, 1],
            ),
            (
                &[
                    "cache-control: max-age=60",
                    "age: 604859",
                    "last-modified: x",
                ],
                [-604_859, -604_799, -604_799, -604_799, 1],
            ),
            (
                &[
                    "cache-control: max-age=60, stale-while-revalidate=10",
                    "age: 604869",
                    "etag: \"a\"",
                ],
                [-604_869, -604_809, -604_799, -604_809, 1],
            ),
            (
                &[
                    "cache-control: max-age=60, stale-if-error=10",
                    "age: 604869",
                    "etag: \"a\"",
                ],
                [-604_869, -604_809, -604_809, -604_799, 1],
            ),
        ]);
    }

    #[test]
    fn a_lifetime_is_s_maxage_then_max_age_then_expires() {
        let tomorrow = "expires: Wed, 15 Nov 2023 22:13:20 GMT";
        let etag = "etag: \"a\"";
        check_stored(&[
            (
                &["cache-control: max-age=60, s-maxage=30", tomorrow],
                [0, 30, 30, 30, 30],
            ),
            (
                &["cache-control: s-maxage=90, max-age=60"],
                [0, 90, 90, 90, 90],
            ),
            (
                &["cache-control: max-age=60", tomorrow],
                [0, 60, 60, 60, 60],
            ),
            (&[tomorrow], [0, DAY, DAY, DAY, DAY]),
            (
                &["cache-control: public", tomorrow],
                [0, DAY, DAY, DAY, DAY],
            ),
            (
                &["cache-control: s-maxage=x, max-age=60", tomorrow, etag],
                [0, 0, 0, 0, 7 * DAY],
            ),
            (
                &["cache-control: max-age=x", tomorrow, etag],
                [0, 0, 0, 0, 7 * DAY],
            ),
            (
                &["cache-control: no-cache, s-maxage=30", tomorrow, etag],
                [0, 0, 0, 0, 7 * DAY],
            ),
            (
                &["cache-control: max-age=60, no-cache", etag],
                [0, 0, 0, 0, 7 * DAY],
            ),
            (
                &["cache-control: max-age=60, no-cache=\"set-cookie\"", etag],
                [0, 0, 0, 0, 7 * DAY],
            ),
            (
                &["cache-control: no-cache", "age: 10", etag],
                [-10, -10, -10, -10, 7 * DAY - 10],
            ),
        ]);
    }

    #[test]
    fn an_expires_counts_from_the_date() {
        let etag = "etag: \"a\"";
        let stale = [0, 0, 0, 0, 7 * DAY];
        check_stored(&[
            (
                &[
                    "date: Tue, 14 Nov 2023 22:13:10 GMT",
                    "expires: Tue, 14 Nov 2023 22:14:10 GMT",
                ],
                [-10, 50, 50, 50, 50],
            ),
            (
                &[
                    "date: Tue, 14 Nov 2023 22:14:20 GMT",
                    "expires: Tue, 14 Nov 2023 22:14:50 GMT",
                ],
                [0, 30, 30, 30, 30],
            ),
            (
                &["date: yesterday", "expires: Tue, 14 Nov 2023 22:14:20 GMT"],
                [0, 60, 60, 60, 60],
            ),
            (&["expires: Tue, 14 Nov 2023 22:13:19 GMT", etag], stale),
            (&["expires: Thu, 01 Jan 1970 00:00:00 GMT", etag], stale),
            (&["expires: 0", etag], stale),
            (&["expires: -1", etag], stale),
            (&["expires:", etag], stale),
            (
                &["expires: 0", "expires: Tue, 14 Nov 2023 22:14:20 GMT", etag],
                stale,
            ),
            (
                &["expires: Fri, 31 Dec 9999 23:59:59 GMT"],
                [
                    0,
                    251_702_300_799,
                    251_702_300_799,
                    251_702_300_799,
                    251_702_300_799,
                ],
            ),
        ]);
    }

    #[test]
    fn a_date_has_three_forms() {
        let expected = [-10, 60, 60, 60, 60];
        check_stored(&[
            (
                &[
                    "date: Tue, 14 Nov 2023 22:13:10 GMT",
                    "expires: Tue, 14 Nov 2023 22:14:20 GMT",
                ],
                expected,
            ),
            (
                &[
                    "date: Tuesday, 14-Nov-23 22:13:10 GMT",
                    "expires: Tuesday, 14-Nov-23 22:14:20 GMT",
                ],
                expected,
            ),
            (
                &[
                    "date: Tue Nov 14 22:13:10 2023",
                    "expires: Tue Nov 14 22:14:20 2023",
                ],
                expected,
            ),
        ]);
    }

    #[test]
    fn a_date_has_no_case() {
        let max_age = "cache-control: max-age=100";
        let born = [-10, 90, 90, 90, 90];
        let fresh = [0, 60, 60, 60, 60];
        check_stored(&[
            (&[max_age, "date: tue, 14 nov 2023 22:13:10 gmt"], born),
            (&[max_age, "date: TUE, 14 NOV 2023 22:13:10 GMT"], born),
            (&[max_age, "date: tuesday, 14-nov-23 22:13:10 gmt"], born),
            (&[max_age, "date: TUESDAY, 14-NOV-23 22:13:10 GMT"], born),
            (&[max_age, "date: tue nov 14 22:13:10 2023"], born),
            (&[max_age, "date: TUE NOV 14 22:13:10 2023"], born),
            (&["expires: tue, 14 nov 2023 22:14:20 gmt"], fresh),
            (&["expires: tuesday, 14-nov-23 22:14:20 gmt"], fresh),
            (&["expires: tue nov 14 22:14:20 2023"], fresh),
        ]);
    }

    #[test]
    fn a_response_is_born_before_it_arrives_by_its_age() {
        let max_age = "cache-control: max-age=100";
        let ten_ago = "date: Tue, 14 Nov 2023 22:13:10 GMT";
        check_stored(&[
            (&[max_age], [0, 100, 100, 100, 100]),
            (&[max_age, ten_ago], [-10, 90, 90, 90, 90]),
            (
                &[max_age, "date: Tue, 14 Nov 2023 22:13:30 GMT"],
                [0, 100, 100, 100, 100],
            ),
            (&[max_age, "date: ten seconds ago"], [0, 100, 100, 100, 100]),
            (&[max_age, "age: 20"], [-20, 80, 80, 80, 80]),
            (&[max_age, "age: 20", ten_ago], [-20, 80, 80, 80, 80]),
            (&[max_age, "age: 5", ten_ago], [-10, 90, 90, 90, 90]),
            (&[max_age, "age: old"], [0, 100, 100, 100, 100]),
            (&[max_age, "age: -20"], [0, 100, 100, 100, 100]),
            (&[max_age, "age: 20, 30"], [-20, 80, 80, 80, 80]),
            (&[max_age, "age: 20", "age: 30"], [-20, 80, 80, 80, 80]),
            (
                &[
                    "cache-control: max-age=2147483648",
                    "age: 99999999999999999999",
                    "etag: \"a\"",
                ],
                [-MAX, 0, 0, 0, 7 * DAY],
            ),
        ]);
    }

    #[test]
    fn the_time_that_a_response_took_adds_to_its_age_header() {
        let ten_ago = "date: Tue, 14 Nov 2023 22:13:10 GMT";
        let cases: &[(i64, &[&str], i64)] = &[
            (-5, &[], -5),
            (-5, &["age: 20"], -25),
            (-5, &["age: 4", ten_ago], -10),
            (-5, &["age: 6", ten_ago], -11),
            (5, &["age: 20"], -20),
        ];
        for &(sent, lines, born) in cases {
            let mut headers = headers(lines);
            headers.insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("max-age=100"),
            );
            let decision = decide_response(
                at(sent),
                at(0),
                StatusCode::OK,
                &headers,
                AskedCodings::default(),
                RouteTimes::default(),
                LARGEST_BODY,
            );
            let fresh = born + 100;
            let expected = stored([born, fresh, fresh, fresh, fresh]);
            assert_eq!(decision, expected, "sent at {sent}, {lines:?}");
        }
    }

    #[test]
    fn a_response_without_a_date_counts_as_made_when_it_arrives() {
        let headers = headers(&["expires: Tue, 14 Nov 2023 22:14:20 GMT"]);
        let decision = decide_response(
            at(-5),
            at(0),
            StatusCode::OK,
            &headers,
            AskedCodings::default(),
            RouteTimes::default(),
            LARGEST_BODY,
        );
        let expected = stored([-5, 55, 55, 55, 55]);
        assert_eq!(decision, expected);
    }

    #[test]
    fn a_stale_object_is_served_only_where_the_origin_said_so() {
        let etag = "etag: \"a\"";
        check_stored(&[
            (&["cache-control: max-age=60"], [0, 60, 60, 60, 60]),
            (
                &["cache-control: max-age=60", etag],
                [0, 60, 60, 60, 60 + 7 * DAY],
            ),
            (
                &["cache-control: max-age=60, stale-while-revalidate=10"],
                [0, 60, 70, 60, 70],
            ),
            (
                &["cache-control: max-age=60, stale-if-error=20"],
                [0, 60, 60, 80, 80],
            ),
            (
                &["cache-control: max-age=60, stale-while-revalidate=30, stale-if-error=20"],
                [0, 60, 90, 80, 90],
            ),
            (
                &[
                    "cache-control: max-age=60, stale-while-revalidate=10, stale-if-error=20",
                    etag,
                ],
                [0, 60, 70, 80, 80 + 7 * DAY],
            ),
            (
                &["cache-control: max-age=0, stale-while-revalidate=10"],
                [0, 0, 10, 0, 10],
            ),
            (
                &[
                    "cache-control: stale-while-revalidate=10",
                    "expires: Tue, 14 Nov 2023 22:14:20 GMT",
                ],
                [0, 60, 70, 60, 70],
            ),
            (
                &["cache-control: max-age=60, stale-while-revalidate=x, stale-if-error"],
                [0, 60, 60, 60, 60],
            ),
        ]);
    }

    #[test]
    fn a_directive_forbids_a_stale_response() {
        let stale = "cache-control: stale-while-revalidate=10, stale-if-error=20";
        let etag = "etag: \"a\"";
        let fresh = [0, 60, 60, 60, 60];
        check_stored(&[
            (&[stale, "cache-control: max-age=60"], [0, 60, 70, 80, 80]),
            (
                &[stale, "cache-control: max-age=60, must-revalidate"],
                fresh,
            ),
            (
                &[stale, "cache-control: max-age=60, Must-Revalidate"],
                fresh,
            ),
            (
                &[stale, "cache-control: max-age=60, proxy-revalidate"],
                fresh,
            ),
            (&[stale, "cache-control: s-maxage=60"], fresh),
            (
                &[stale, "cache-control: s-maxage=x", etag],
                [0, 0, 0, 0, 7 * DAY],
            ),
            (
                &[stale, "cache-control: no-cache", etag],
                [0, 0, 0, 0, 7 * DAY],
            ),
            (
                &[stale, "cache-control: no-cache=\"x-user\"", etag],
                [0, 0, 0, 0, 7 * DAY],
            ),
        ]);
    }

    #[test]
    fn a_number_of_seconds_is_digits_only() {
        let zero = [0, 0, 0, 0, 7 * DAY];
        let etag = "etag: \"a\"";
        check_stored(&[
            (&["cache-control: max-age=060"], [0, 60, 60, 60, 60]),
            (
                &["cache-control: max-age=2147483647"],
                [0, MAX - 1, MAX - 1, MAX - 1, MAX - 1],
            ),
            (
                &["cache-control: max-age=2147483648"],
                [0, MAX, MAX, MAX, MAX],
            ),
            (
                &["cache-control: max-age=2147483649"],
                [0, MAX, MAX, MAX, MAX],
            ),
            (
                &["cache-control: max-age=99999999999999999999"],
                [0, MAX, MAX, MAX, MAX],
            ),
            (
                &["cache-control: max-age=60, stale-while-revalidate=99999999999999999999"],
                [0, 60, 60 + MAX, 60, 60 + MAX],
            ),
            (&["cache-control: max-age", etag], zero),
            (&["cache-control: max-age=\"\"", etag], zero),
            (&["cache-control: max-age=-60", etag], zero),
            (&["cache-control: max-age=+60", etag], zero),
            (&["cache-control: max-age=60.5", etag], zero),
            (&["cache-control: max-age=60s", etag], zero),
        ]);
    }

    #[test]
    fn the_directives_are_one_list() {
        let expected = [0, 60, 70, 60, 70];
        let etag = "etag: \"a\"";
        check_stored(&[
            (
                &["cache-control: MAX-AGE=60,Stale-While-Revalidate=10"],
                expected,
            ),
            (
                &["cache-control: , max-age=60 ,, stale-while-revalidate=10,"],
                expected,
            ),
            (
                &["cache-control: max-age=60\t,\t\tstale-while-revalidate=10\t, ,\t"],
                expected,
            ),
            (
                &[
                    "cache-control:",
                    "cache-control: max-age=60,stale-while-revalidate=10",
                ],
                expected,
            ),
            (
                &[
                    "cache-control: stale-while-revalidate=10",
                    "cache-control: max-age=60",
                ],
                expected,
            ),
            (
                &["cache-control: max-age=\"60\", stale-while-revalidate=\"\\10\""],
                expected,
            ),
            (
                &[
                    "cache-control: x=\"a, no-store, \\\", private\", max-age=60",
                    "cache-control: stale-while-revalidate=10",
                ],
                expected,
            ),
            (
                &["cache-control: max-age=60, max-age=90, stale-while-revalidate=10"],
                expected,
            ),
            (
                &[
                    "cache-control: max-age=60, stale-while-revalidate=10",
                    "cache-control: max-age=90, stale-while-revalidate=20",
                ],
                expected,
            ),
            (
                &["cache-control: max-age=x, max-age=60", etag],
                [0, 0, 0, 0, 7 * DAY],
            ),
        ]);
        check_not_stored(&[
            (
                &["cache-control: max-age=60, x=\"a, b\", no-store"],
                NotStoredReason::NoStore,
            ),
            (
                &["cache-control: max-age=60, x=\"a\\\", b\", no-store"],
                NotStoredReason::NoStore,
            ),
            (
                &["cache-control: max-age=60, x=\"a\\\\\", no-store"],
                NotStoredReason::NoStore,
            ),
        ]);
    }

    #[test]
    fn a_directive_that_is_not_known_changes_nothing() {
        let expected = [0, 60, 60, 60, 60];
        check_stored(&[
            (&["cache-control: max-age=60, 'no-store'"], expected),
            (&["cache-control: max-age=60, x"], expected),
            (&["cache-control: max-age=60, x=no-store"], expected),
            (&["cache-control: max-age=60, x=\"\u{e9}\""], expected),
        ]);
    }

    #[test]
    fn an_unreadable_cache_control_keeps_a_response_out() {
        let lines: &[&[&str]] = &[
            &["cache-control: max-age=60, x=5\", private, y=6\""],
            &["cache-control: max-age=60, x=a\", no-store, y=b\""],
            &["cache-control: max-age=60, \", no-store, \""],
            &["cache-control: max-age=60, x=\"a, no-store"],
            &[
                "cache-control: max-age=60, x=\"a",
                "cache-control: b\", no-store, y=\"c",
            ],
            &["cache-control: public; no-store, max-age=60"],
            &["cache-control: public no-store, max-age=60"],
            &["cache-control: public private, max-age=60"],
            &["cache-control: max-age=60, \"no-store\""],
            &["cache-control: max-age=60, =no-store"],
            &["cache-control: max-age=60, \u{a0}no-store"],
            &["cache-control: max-age\"60\""],
            &["cache-control: max-age=\"60\\\""],
            &["cache-control: max-age=\"60"],
            &["cache-control: max-age=\"60\"0"],
            &["cache-control: max-age=\"60\" 0"],
            &["cache-control: max-age=60 0"],
            &["cache-control: max-age=60=0"],
            &["cache-control: max-age="],
            &["cache-control: max-age= 60"],
            &["cache-control: max-age =60"],
            &["cache-control: private =x, max-age=60"],
            &["cache-control: no-store, x="],
            &["cache-control: max-age=60", "cache-control: x="],
            &[
                "cache-control: x=",
                "expires: Wed, 15 Nov 2023 22:13:20 GMT",
                "etag: \"a\"",
            ],
        ];
        for &lines in lines {
            check_not_stored(&[(lines, NotStoredReason::UnreadableCacheControl)]);
        }
    }
}
