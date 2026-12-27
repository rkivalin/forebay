//! Which route a request takes.

use hyper::Uri;

use crate::config::Route;

/// The position of the first of `routes` that takes a request for `host` and
/// `uri`.
///
/// `host` is what the request says, with its port if it has one.
pub fn find(routes: &[Route], host: &str, uri: &Uri) -> Option<usize> {
    let (host, path) = (without_port(host), uri.path());
    routes.iter().position(|route| {
        let host_matches = route
            .host
            .as_deref()
            .is_none_or(|wanted| host.eq_ignore_ascii_case(wanted));
        let path_matches = route
            .path
            .as_deref()
            .is_none_or(|prefix| path.starts_with(prefix));
        let suffix_matches = route
            .suffix
            .as_deref()
            .is_none_or(|suffixes| suffixes.iter().any(|suffix| path.ends_with(suffix)));
        host_matches && path_matches && suffix_matches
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
    use crate::config::UpstreamHost;

    fn route(host: Option<&str>, path: Option<&str>, upstream: &'static str) -> Route {
        Route {
            host: host.map(str::to_owned),
            path: path.map(str::to_owned),
            suffix: None,
            upstream: vec![Authority::from_static(upstream)],
            upstream_host: UpstreamHost::Request,
            lifetime: None,
            stale_while_revalidate: None,
            stale_if_error: None,
            head_timeout: None,
            body_timeout: None,
            late_after: None,
        }
    }

    fn with_suffix(route: Route, suffixes: &[&str]) -> Route {
        let suffixes = suffixes.iter().map(|&suffix| suffix.to_owned());
        Route {
            suffix: Some(suffixes.collect()),
            ..route
        }
    }

    #[track_caller]
    fn check(routes: &[Route], cases: &[(&str, &str, Option<&str>)]) {
        for &(host, uri, expected) in cases {
            let found = find(routes, host, &uri.parse().unwrap());
            let found = found.map(|at| routes[at].upstream[0].as_str());
            assert_eq!(found, expected, "{host:?} {uri:?}");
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
                ("other.example.com", "/a?/static", None),
            ],
        );
    }

    #[test]
    fn a_route_with_suffixes_takes_a_path_that_ends_with_one() {
        let host = Some("mirror.example.com");
        let routes = [
            with_suffix(route(host, None, "file:1"), &[".tar.zst", ".tar.zst.sig"]),
            route(host, None, "rest:1"),
            with_suffix(
                route(Some("files.example.com"), Some("/pub/"), "all:1"),
                &[".zip"],
            ),
            with_suffix(route(None, None, "suffix:1"), &[".zip"]),
        ];
        check(
            &routes,
            &[
                ("mirror.example.com", "/a/b.tar.zst", Some("file:1")),
                ("mirror.example.com:8080", "/b.tar.zst.sig", Some("file:1")),
                ("mirror.example.com", "/.tar.zst", Some("file:1")),
                ("mirror.example.com", "/b.tar.zst?a=b", Some("file:1")),
                ("mirror.example.com", "/b?a=.tar.zst", Some("rest:1")),
                ("mirror.example.com", "/b.db?.tar.zst", Some("rest:1")),
                ("mirror.example.com", "/b.TAR.ZST", Some("rest:1")),
                ("mirror.example.com", "/b.tar.zst/", Some("rest:1")),
                ("mirror.example.com", "/b.tar.zst.old", Some("rest:1")),
                ("mirror.example.com", "/b.tar%2Ezst", Some("rest:1")),
                ("mirror.example.com", "/", Some("rest:1")),
                ("files.example.com", "/pub/a.zip", Some("all:1")),
                ("files.example.com", "/pub/a", None),
                ("files.example.com", "/a.zip", Some("suffix:1")),
                ("other.example.com", "/pub/a.zip", Some("suffix:1")),
                ("other.example.com", "/pub/a.tar.zst", None),
                (
                    "other.example.com",
                    "http://other.example.com/a.zip",
                    Some("suffix:1"),
                ),
                ("other.example.com", "http://other.example.zip", None),
            ],
        );
    }

    #[test]
    fn a_route_with_none_of_the_three_takes_every_request() {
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
