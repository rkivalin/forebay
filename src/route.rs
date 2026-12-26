//! Which route a request takes.

use crate::config::Route;

/// The position of the first of `routes` that takes a request for `host` and
/// `path`.
///
/// `host` is what the request says, with its port if it has one.
pub fn find(routes: &[Route], host: &str, path: &str) -> Option<usize> {
    let host = without_port(host);
    routes.iter().position(|route| {
        let host_matches = route
            .host
            .as_deref()
            .is_none_or(|wanted| host.eq_ignore_ascii_case(wanted));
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
            upstream: vec![Authority::from_static(upstream)],
        }
    }

    #[track_caller]
    fn check(routes: &[Route], cases: &[(&str, &str, Option<&str>)]) {
        for &(host, path, expected) in cases {
            let found = find(routes, host, path).map(|at| routes[at].upstream[0].as_str());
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
                ("www.example.com", "/", Some("host:1")),
                ("WWW.EXAMPLE.COM", "/", Some("host:1")),
                ("www.example.com:8080", "/", Some("host:1")),
                ("www.example.com:", "/", Some("host:1")),
                ("www.example.com", "/static", Some("host:1")),
                ("www.example.com.evil.example", "/", None),
                ("a.www.example.com", "/", None),
                ("example.com", "/", None),
                ("[2001:db8::1]", "/", Some("address:1")),
                ("[2001:DB8::1]:8080", "/", Some("address:1")),
                ("[2001:db8::2]", "/", None),
                ("files.example.com", "/pub/", Some("both:1")),
                ("files.example.com", "/pub/new/a", Some("both:1")),
                ("files.example.com", "/pub", None),
                ("files.example.com", "/PUB/", None),
                ("files.example.com", "/a/pub/", None),
                ("other.example.com", "/pub/", None),
                ("other.example.com", "/static", Some("path:1")),
                ("other.example.com", "/statically", Some("path:1")),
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
                ("www.example.com", "/", Some("host:1")),
                ("other.example.com", "/", Some("rest:1")),
            ],
        );
    }
}
