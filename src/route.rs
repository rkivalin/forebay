//! Which route a request takes.

use crate::config::Route;

/// The first of `routes` that takes a request for `host` and `path`.
///
/// `host` is what the request says, with its port if it has one.
pub fn find<'a>(routes: &'a [Route], host: Option<&str>, path: &str) -> Option<&'a Route> {
    let host = host.map(without_port);
    routes.iter().find(|route| {
        let host_matches = route
            .host
            .as_deref()
            .is_none_or(|wanted| host.is_some_and(|host| host.eq_ignore_ascii_case(wanted)));
        let path_matches = route
            .path
            .as_deref()
            .is_none_or(|prefix| path.starts_with(prefix));
        host_matches && path_matches
    })
}

fn without_port(host: &str) -> &str {
    match host.rsplit_once(':') {
        Some((name, port)) if port.bytes().all(|b| b.is_ascii_digit()) => name,
        _ => host,
    }
}

#[cfg(test)]
mod tests {
    use hyper::http::uri::Authority;

    use super::*;

    fn route(host: Option<&str>, path: Option<&str>, upstream: &'static str) -> Route {
        Route {
            host: host.map(str::to_owned),
            path: path.map(str::to_owned),
            upstream: Authority::from_static(upstream),
        }
    }

    #[track_caller]
    fn check(routes: &[Route], cases: &[(Option<&str>, &str, Option<&str>)]) {
        for &(host, path, expected) in cases {
            let found = find(routes, host, path).map(|route| route.upstream.as_str());
            assert_eq!(found, expected, "{host:?} {path:?}");
        }
    }

    #[test]
    fn a_request_takes_the_first_route_that_matches() {
        let routes = [
            route(Some("files.example.com"), Some("/pub/"), "both:1"),
            route(Some("www.Example.com"), None, "host:1"),
            route(Some("[2001:db8::1]"), None, "address:1"),
            route(None, Some("/static"), "path:1"),
            route(Some("www.example.com"), None, "never:1"),
            route(Some("files.example.com"), Some("/pub/new/"), "never:1"),
        ];
        check(
            &routes,
            &[
                (Some("www.example.com"), "/", Some("host:1")),
                (Some("WWW.EXAMPLE.COM"), "/", Some("host:1")),
                (Some("www.example.com:8080"), "/", Some("host:1")),
                (Some("www.example.com:"), "/", Some("host:1")),
                (Some("www.example.com"), "/static", Some("host:1")),
                (Some("www.example.com.evil.example"), "/", None),
                (Some("a.www.example.com"), "/", None),
                (Some("example.com"), "/", None),
                (Some("[2001:db8::1]"), "/", Some("address:1")),
                (Some("[2001:DB8::1]:8080"), "/", Some("address:1")),
                (Some("[2001:db8::2]"), "/", None),
                (Some("files.example.com"), "/pub/", Some("both:1")),
                (Some("files.example.com"), "/pub/new/a", Some("both:1")),
                (Some("files.example.com"), "/pub", None),
                (Some("files.example.com"), "/PUB/", None),
                (Some("files.example.com"), "/a/pub/", None),
                (Some("other.example.com"), "/pub/", None),
                (Some("other.example.com"), "/static", Some("path:1")),
                (Some("other.example.com"), "/statically", Some("path:1")),
                (None, "/static/a", Some("path:1")),
                (None, "/", None),
                (Some(""), "/", None),
            ],
        );
    }

    #[test]
    fn a_route_with_neither_takes_every_request() {
        let routes = [
            route(Some("www.example.com"), None, "host:1"),
            route(None, None, "rest:1"),
        ];
        check(
            &routes,
            &[
                (Some("www.example.com"), "/", Some("host:1")),
                (Some("other.example.com"), "/", Some("rest:1")),
                (None, "*", Some("rest:1")),
            ],
        );
    }
}
