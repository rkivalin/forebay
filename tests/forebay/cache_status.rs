use hyper::{Method, Response, StatusCode};

use crate::{
    client::{Client, status_and_text},
    exchange, get, headers,
    origin::Origin,
    start_for, whole,
};

/// The members of `Cache-Status` in a response, one for each header line.
fn members<B>(response: &Response<B>) -> Vec<&str> {
    let lines = response.headers().get_all("cache-status").iter();
    lines.map(|line| line.to_str().unwrap()).collect()
}

#[tokio::test]
async fn a_pass_says_why_and_with_which_status() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let cases = [
        (Method::POST, None, "forebay; fwd=method; fwd-status=503"),
        (Method::DELETE, None, "forebay; fwd=method; fwd-status=503"),
        (
            Method::GET,
            Some(("authorization", "Bearer abc")),
            "forebay; fwd=bypass; fwd-status=503; detail=authorization",
        ),
        (
            Method::GET,
            Some(("content-length", "4")),
            "forebay; fwd=bypass; fwd-status=503; detail=body",
        ),
        (
            Method::HEAD,
            Some(("connection", "x-a")),
            "forebay; fwd=bypass; fwd-status=503; detail=connection",
        ),
        (Method::HEAD, None, "forebay; fwd=uri-miss; fwd-status=503"),
    ];
    for (method, header, expected) in cases {
        let mut request = get("/");
        *request.method_mut() = method;
        request.headers_mut().extend(headers(&[("x-a", "1")]));
        request.headers_mut().extend(headers(header.as_slice()));
        if request.headers().contains_key("content-length") {
            *request.body_mut() = whole("text");
        }
        let (response, ()) = tokio::join!(client.send(request), async {
            let mut answer = Response::new(whole(""));
            *answer.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
            answer.headers_mut().extend(headers(&[
                ("cache-status", "Other; hit; ttl=5"),
                ("cache-status", "origin; fwd=miss"),
            ]));
            let mut exchange = origin.request().await;
            exchange.rest().await;
            exchange.answer(answer);
        });
        assert_eq!(
            members(&response),
            ["Other; hit; ttl=5", "origin; fwd=miss", expected]
        );
        status_and_text(response).await;
    }
}

#[tokio::test]
async fn a_fetch_and_a_hit_say_what_happened() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let answer = |cache_control: &'static str| {
        let mut answer = Response::new(whole("some text"));
        answer.headers_mut().extend(headers(&[
            ("cache-control", cache_control),
            ("cache-status", "Other; hit; ttl=5"),
        ]));
        answer
    };
    for (fwd, cache_control, after) in [
        ("uri-miss", "no-store", "; detail=no-store"),
        ("uri-miss", "max-age=60", "; stored"),
        ("stale", "max-age=60", "; stored"),
        ("stale", "private", "; detail=private"),
        ("uri-miss", "max-age=60", "; stored"),
    ] {
        let mut client = Client::connect(forebay.address()).await;
        let answer = answer(cache_control);
        let response = exchange(&mut client, &mut origin, get("/"), answer).await;
        let member = format!("forebay; fwd={fwd}; fwd-status=200{after}");
        assert_eq!(members(&response), ["Other; hit; ttl=5", &member]);
        status_and_text(response).await;
        if after != "; stored" {
            forebay.forget_unstored();
        } else {
            let response = forebay.get_after_fetch("/").await;
            let members = members(&response);
            assert_eq!(members, ["Other; hit; ttl=5", "forebay; hit; ttl=60"]);
            forebay.clock.advance(60);
        }
    }

    let mut responses = Vec::new();
    let (mut first, mut second) = (
        Client::connect(forebay.address()).await,
        Client::connect(forebay.address()).await,
    );
    let (response, mut body) = tokio::join!(first.send(get("/")), async {
        let head = answer("max-age=60").map(|_| ());
        origin.request().await.answer_in_parts(head)
    });
    responses.push(response);
    responses.push(second.send(get("/")).await);
    body.send_data("some text".into()).await.unwrap();
    drop(body);
    for (response, after) in responses.into_iter().zip(["", "; collapsed"]) {
        let member = format!("forebay; fwd=stale; fwd-status=200; stored{after}");
        assert_eq!(members(&response), ["Other; hit; ttl=5", &member]);
        status_and_text(response).await;
    }
    forebay.no_fetch_runs().await;
}

#[tokio::test]
async fn a_response_of_forebay_itself_has_none() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut purge = get("/");
    *purge.method_mut() = Method::from_bytes(b"PURGE").unwrap();
    let mut without_host = get("/");
    without_host.headers_mut().clear();
    let mut post = get("/");
    *post.method_mut() = Method::POST;
    for (request, status) in [
        (purge, StatusCode::METHOD_NOT_ALLOWED),
        (without_host, StatusCode::BAD_REQUEST),
        (get("/"), StatusCode::BAD_GATEWAY),
        (post, StatusCode::BAD_GATEWAY),
    ] {
        let mut client = Client::connect(forebay.address()).await;
        let response = client.send(request);
        let response = tokio::select! {
            response = response => response,
            // It gives no response to those that reach it.
            _ = async { loop { drop(origin.request().await) } } => unreachable!(),
        };
        assert_eq!(response.status(), status);
        assert_eq!(members(&response), [""; 0], "{status}");
    }
}
