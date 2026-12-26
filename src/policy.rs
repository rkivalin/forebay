//! The rules of RFC 9111 as functions: no I/O, and the time is an argument.

use hyper::{HeaderMap, Method, Uri, header};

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
}

/// What happens to a request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RequestDecision {
    /// It is passed.
    Pass(PassReason),
    /// The object with this key may answer it.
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
}

/// Says whether a request is looked up or passed.
///
/// `host` is the one that the route was found for, with its port if it has
/// one.
pub fn decide_request(
    method: &Method,
    host: &str,
    uri: &Uri,
    headers: &HeaderMap,
) -> RequestDecision {
    if method != Method::GET && method != Method::HEAD {
        return RequestDecision::Pass(PassReason::Method);
    }
    if headers.contains_key(header::AUTHORIZATION) {
        return RequestDecision::Pass(PassReason::Authorization);
    }
    if has_body(headers) {
        return RequestDecision::Pass(PassReason::Body);
    }
    let path_and_query = uri.path_and_query().map_or("", |path| path.as_str());
    RequestDecision::LookUp(Key::new(host, path_and_query))
}

fn has_body(headers: &HeaderMap) -> bool {
    headers.contains_key(header::TRANSFER_ENCODING)
        || headers
            .get_all(header::CONTENT_LENGTH)
            .iter()
            .any(|length| length != "0")
}

#[cfg(test)]
mod tests {
    use hyper::header::{HeaderName, HeaderValue};

    use super::*;

    /// The headers that `lines` have, each as `name: value`.
    fn headers(lines: &[&'static str]) -> HeaderMap {
        lines
            .iter()
            .map(|line| {
                let (name, value) = line.split_once(':').expect("a line has a colon");
                (
                    HeaderName::from_static(name),
                    HeaderValue::from_static(value.trim_ascii()),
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
        ];
        for &(method, uri, lines, key) in cases {
            let decision = decide_request(
                &method.parse().unwrap(),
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
        ];
        for &(method, lines, reason) in cases {
            let decision = decide_request(
                &method.parse().unwrap(),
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
}
