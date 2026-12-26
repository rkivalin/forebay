use hyper::{
    Method, Request, Response, StatusCode, Version,
    header::{HOST, HeaderValue},
};

use crate::{
    Body,
    client::{Client, status_and_text},
    get, headers,
    origin::Origin,
    passed, start, start_for, whole,
};

const INVALID_TARGET: &str = "the target is neither a path nor a URI\n";
const INVALID_TARGET_HOST: &str = "the target does not name a host with an optional port\n";
const NO_HOST: &str = "the request has no Host header\n";
const SEVERAL_HOSTS: &str = "the request has more than one Host header\n";
const INVALID_HOST: &str = "the Host header is not a host with an optional port\n";

/// A GET for `target` with a `Host` header for each of `hosts`.
fn get_with_hosts(target: &str, hosts: &[&[u8]]) -> Request<Body> {
    let mut request = Request::get(target).body(whole("")).unwrap();
    for host in hosts {
        let host = HeaderValue::from_bytes(host).unwrap();
        request.headers_mut().append(HOST, host);
    }
    request
}

/// Checks that each request gets a 400 with its text, and that none of them
/// reaches the upstream.
async fn check_refused(cases: Vec<(Request<Body>, &str)>) {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    for (request, text) in cases {
        let case = format!("{request:?}");
        let mut client = Client::connect(forebay.address()).await;
        let response = tokio::select! {
            response = client.send(request) => response,
            exchange = origin.request() => {
                panic!("the upstream got {:?} for {case}", exchange.request)
            }
        };
        assert_eq!(
            status_and_text(response).await,
            (StatusCode::BAD_REQUEST, text.to_owned()),
            "{case}"
        );
    }

    // The first request that the origin gets is the one after the others.
    let mut client = Client::connect(forebay.address()).await;
    tokio::join!(client.send(get("/last")), async {
        let exchange = origin.request().await;
        assert_eq!(exchange.request.uri, "/last");
        exchange.answer(Response::new(whole("")));
    });
}

#[tokio::test]
async fn a_request_without_one_host_header_is_a_400() {
    let mut cases = Vec::new();
    for target in ["/", "http://www.example.com/"] {
        for version in [Version::HTTP_11, Version::HTTP_10] {
            for (hosts, text) in [
                (&[][..], NO_HOST),
                (
                    &[&b"www.example.com"[..], b"www.example.com"],
                    SEVERAL_HOSTS,
                ),
                (&[b"www.example.com", b"files.example.com"], SEVERAL_HOSTS),
            ] {
                let mut request = get_with_hosts(target, hosts);
                *request.version_mut() = version;
                cases.push((request, text));
            }
        }
    }
    let mut purge = get_with_hosts("/", &[]);
    *purge.method_mut() = Method::from_bytes(b"PURGE").unwrap();
    cases.push((purge, NO_HOST));
    check_refused(cases).await;
}

#[tokio::test]
async fn a_host_header_that_is_not_a_host_with_an_optional_port_is_a_400() {
    let hosts: [&[u8]; 28] = [
        b"",
        b":80",
        b"user@www.example.com",
        b"user:password@www.example.com",
        b"www.example.com/a",
        b"www.example.com?a",
        b"www.example.com#a",
        b"http://www.example.com",
        b"www.example.com files.example.com",
        b"www.example.com, files.example.com",
        b"www.example.com\tfiles.example.com",
        b"www.example.com :80",
        b"www.example.com:http",
        b"www.example.com:+80",
        b"www.example.com:80:80",
        b"www.example.com:80/a",
        b"www%2.example.com",
        b"www.example.com%",
        b"www.example.com\\a",
        b"2001:db8::1",
        b"[2001:db8::1",
        b"[2001:db8::1]80",
        b"[2001:db8::1]:http",
        b"[2001:db8::1%25eth0]",
        b"[]",
        b"[www.example.com]",
        b"www\xff.example.com",
        "www.é.example.com".as_bytes(),
    ];
    let mut cases: Vec<_> = hosts
        .iter()
        .map(|host| (get_with_hosts("/", &[host]), INVALID_HOST))
        .collect();
    cases.push((
        get_with_hosts("http://www.example.com/", &[b"www.example.com/a"]),
        INVALID_HOST,
    ));
    check_refused(cases).await;
}

#[tokio::test]
async fn a_target_that_is_neither_a_path_nor_a_uri_with_a_host_is_a_400() {
    let mut cases = Vec::new();
    for (target, text) in [
        ("*", INVALID_TARGET),
        ("www.example.com", INVALID_TARGET),
        ("www.example.com:80", INVALID_TARGET),
        ("http://:80/", INVALID_TARGET_HOST),
        ("http://user@:80/", INVALID_TARGET_HOST),
        ("http://www.example.com:http/", INVALID_TARGET_HOST),
        ("http://[www.example.com]/", INVALID_TARGET_HOST),
    ] {
        cases.push((get(target), text));
    }
    let mut options = get("*");
    *options.method_mut() = Method::OPTIONS;
    cases.push((options, INVALID_TARGET));
    check_refused(cases).await;
}

#[tokio::test]
async fn a_host_with_an_optional_port_reaches_the_upstream_as_it_was_sent() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    for host in [
        "www.example.com",
        "www.example.com:8080",
        "www.example.com:",
        "WWW.Example.COM",
        "www_1.example.com.",
        "www%2D1.example.com",
        "www!~$&'()*+,;=.example.com",
        "192.0.2.10",
        "192.0.2.10:8080",
        "[2001:db8::1]",
        "[2001:DB8::1]:8080",
        "[2001:db8::192.0.2.10]",
    ] {
        tokio::join!(
            client.send(get_with_hosts("/", &[host.as_bytes()])),
            async {
                let exchange = origin.request().await;
                assert_eq!(exchange.request.headers[HOST], host);
                exchange.answer(Response::new(whole("")));
            }
        );
    }
}

#[tokio::test]
async fn the_host_of_the_target_goes_before_the_header() {
    let mut origin = Origin::start().await;
    let forebay = start(&format!(
        r#"route = [{{ host = "files.example.com", upstream = "{}" }}]"#,
        origin.address()
    ))
    .await;
    let mut client = Client::connect(forebay.address()).await;
    for (target, host) in [
        ("http://files.example.com/pub/?a", "files.example.com"),
        (
            "http://user@files.example.com:8080/pub/?a",
            "files.example.com:8080",
        ),
    ] {
        for header in ["www.example.com", "files.example.com"] {
            let mut request = passed(target);
            request.headers_mut().insert(HOST, header.parse().unwrap());
            tokio::join!(client.send(request), async {
                let exchange = origin.request().await;
                assert_eq!(exchange.request.uri, "/pub/?a");
                assert_eq!(
                    exchange.request.headers,
                    headers(&[("authorization", "Bearer abc"), ("host", host)])
                );
                exchange.answer(Response::new(whole("")));
            });
        }
    }

    let request = get_with_hosts("http://www.example.com/", &[b"files.example.com"]);
    let response = client.send(request).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn the_host_stays_when_connection_names_it() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    for connection in ["Host", "Host, X-Example", "x-example,host"] {
        let mut request = passed("/");
        request.headers_mut().extend(headers(&[
            ("connection", connection),
            ("x-example", "1"),
            ("x-other", "1"),
        ]));
        tokio::join!(client.send(request), async {
            let exchange = origin.request().await;
            let mut expected = headers(&[
                ("authorization", "Bearer abc"),
                ("host", "www.example.com"),
                ("x-other", "1"),
            ]);
            if connection == "Host" {
                expected.extend(headers(&[("x-example", "1")]));
            }
            assert_eq!(exchange.request.headers, expected, "{connection}");
            exchange.answer(Response::new(whole("")));
        });
    }
}
