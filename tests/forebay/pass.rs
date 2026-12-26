use std::net::SocketAddr;

use http_body_util::BodyExt;
use hyper::{HeaderMap, Method, Request, Response, StatusCode, Version, header};
use tokio::net::TcpSocket;

use crate::{
    client::{Client, part, status_and_text},
    get, headers, in_parts,
    origin::{Origin, start_raw},
    start, start_for, whole,
};

fn with_headers<T>(mut message: T, headers: HeaderMap, of: fn(&mut T) -> &mut HeaderMap) -> T {
    *of(&mut message) = headers;
    message
}

#[tokio::test]
async fn a_request_reaches_the_origin_as_it_was_sent_less_the_headers_of_the_connection() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;

    let request = Request::post("/a%20b/..//c?q=1&&r=%2F?")
        .body(whole("some text"))
        .unwrap();
    let request = with_headers(
        request,
        headers(&[
            ("host", "WWW.example.com:8080"),
            ("connection", "keep-alive, X-Named"),
            ("connection", "x-other"),
            ("x-named", "1"),
            ("x-other", "1"),
            ("keep-alive", "timeout=5"),
            ("te", "trailers"),
            ("trailer", "x-checksum"),
            ("upgrade", "h2c"),
            ("proxy-connection", "keep-alive"),
            ("proxy-authenticate", "Basic"),
            ("proxy-authorization", "Basic YTpi"),
            ("content-length", "9"),
            ("content-type", "text/plain"),
            ("x-forwarded-for", "192.0.2.1"),
            ("x-forwarded-for", "192.0.2.2"),
            ("authorization", "Bearer abc"),
            ("cookie", "a=1"),
            ("range", "bytes=0-4"),
            ("if-none-match", "\"a\""),
            ("accept-encoding", "gzip, br"),
            ("cache-control", "no-cache"),
        ]),
        Request::headers_mut,
    );
    let response = tokio::spawn(async move { client.send(request).await });

    let mut exchange = origin.request().await;
    assert_eq!(exchange.request.method, Method::POST);
    assert_eq!(exchange.request.uri, "/a%20b/..//c?q=1&&r=%2F?");
    assert_eq!(exchange.request.version, Version::HTTP_11);
    assert_eq!(
        exchange.request.headers,
        headers(&[
            ("host", "WWW.example.com:8080"),
            ("content-length", "9"),
            ("content-type", "text/plain"),
            ("x-forwarded-for", "192.0.2.1"),
            ("x-forwarded-for", "192.0.2.2"),
            ("authorization", "Bearer abc"),
            ("cookie", "a=1"),
            ("range", "bytes=0-4"),
            ("if-none-match", "\"a\""),
            ("accept-encoding", "gzip, br"),
            ("cache-control", "no-cache"),
        ])
    );
    assert_eq!(exchange.rest().await, "some text");
    exchange.answer(Response::new(whole("")));
    assert_eq!(response.await.unwrap().status(), StatusCode::OK);
}

#[tokio::test]
async fn a_response_reaches_the_client_as_it_was_sent_less_the_headers_of_the_connection() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let response = tokio::spawn(async move { client.send(get("/")).await });

    let answer = Response::builder()
        .status(StatusCode::NOT_FOUND)
        .body(whole("some text"))
        .unwrap();
    origin.request().await.answer(with_headers(
        answer,
        headers(&[
            ("connection", "x-named"),
            ("x-named", "1"),
            ("keep-alive", "timeout=5"),
            ("upgrade", "h2c"),
            ("proxy-connection", "keep-alive"),
            ("proxy-authenticate", "Basic"),
            ("date", "Tue, 01 Dec 2026 10:00:00 GMT"),
            ("content-length", "9"),
            ("cache-control", "max-age=60"),
            ("set-cookie", "a=1"),
            ("set-cookie", "b=2"),
            ("etag", "\"a\""),
        ]),
        Response::headers_mut,
    ));

    let response = response.await.unwrap();
    assert_eq!(
        *response.headers(),
        headers(&[
            ("date", "Tue, 01 Dec 2026 10:00:00 GMT"),
            ("content-length", "9"),
            ("cache-control", "max-age=60"),
            ("set-cookie", "a=1"),
            ("set-cookie", "b=2"),
            ("etag", "\"a\""),
        ])
    );
    assert_eq!(
        status_and_text(response).await,
        (StatusCode::NOT_FOUND, "some text".to_owned())
    );
}

#[tokio::test]
async fn each_request_goes_to_the_upstream_of_its_route() {
    let mut www = Origin::start().await;
    let mut files = Origin::start().await;
    let forebay = start(&format!(
        r#"
        [[route]]
        host = "www.example.com"
        upstream = "{}"
        [[route]]
        path = "/pub/"
        upstream = "{}"
        "#,
        www.address(),
        files.address(),
    ))
    .await;

    let mut client = Client::connect(forebay.address()).await;
    let (response, ()) = tokio::join!(client.send(get("/pub/")), async {
        www.request().await.answer(Response::new(whole("www")));
    });
    assert_eq!(status_and_text(response).await.1, "www");

    let mut request = get("/pub/");
    request
        .headers_mut()
        .insert(header::HOST, "files.example.com".parse().unwrap());
    let (response, ()) = tokio::join!(client.send(request), async {
        files.request().await.answer(Response::new(whole("files")));
    });
    assert_eq!(status_and_text(response).await.1, "files");

    let mut request = get("/");
    request.headers_mut().remove(header::HOST);
    let response = client.send(request).await;
    assert_eq!(
        response.headers()["content-type"],
        "text/plain; charset=utf-8"
    );
    assert_eq!(
        status_and_text(response).await,
        (
            StatusCode::NOT_FOUND,
            "no route takes this request\n".to_owned()
        )
    );
}

#[tokio::test]
async fn the_host_of_the_request_line_goes_before_the_header() {
    let mut origin = Origin::start().await;
    let forebay = start(&format!(
        r#"route = [{{ host = "files.example.com", upstream = "{}" }}]"#,
        origin.address()
    ))
    .await;
    let mut client = Client::connect(forebay.address()).await;
    tokio::join!(
        client.send(get("http://user@files.example.com:8080/pub/?a")),
        async {
            let exchange = origin.request().await;
            assert_eq!(exchange.request.uri, "/pub/?a");
            assert_eq!(
                exchange.request.headers,
                headers(&[("host", "files.example.com:8080")])
            );
            exchange.answer(Response::new(whole("")));
        }
    );
}

#[tokio::test]
async fn a_request_for_the_server_and_not_a_path_is_passed() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let mut request = get("*");
    *request.method_mut() = Method::OPTIONS;
    tokio::join!(client.send(request), async {
        let exchange = origin.request().await;
        assert_eq!(exchange.request.method, Method::OPTIONS);
        assert_eq!(exchange.request.uri, "*");
        exchange.answer(Response::new(whole("")));
    });
}

#[tokio::test]
async fn a_tunnel_is_a_501() {
    let forebay = start_for(Origin::start().await.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let mut request = get("www.example.com:443");
    *request.method_mut() = Method::CONNECT;
    let response = client.send(request).await;
    assert_eq!(
        status_and_text(response).await,
        (
            StatusCode::NOT_IMPLEMENTED,
            "forebay opens no tunnel\n".to_owned()
        )
    );
}

#[tokio::test]
async fn the_length_of_a_body_that_was_not_sent_is_kept() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let mut request = get("/");
    *request.method_mut() = Method::HEAD;
    let (response, ()) = tokio::join!(client.send(request), async {
        let exchange = origin.request().await;
        assert_eq!(exchange.request.method, Method::HEAD);
        let answer = Response::builder()
            .header(header::CONTENT_LENGTH, "1234")
            .body(whole(""))
            .unwrap();
        exchange.answer(answer);
    });
    assert_eq!(response.headers()[header::CONTENT_LENGTH], "1234");
    assert_eq!(status_and_text(response).await.1, "");
}

#[tokio::test]
async fn a_body_reaches_the_client_while_the_origin_sends_it() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let (mut response, mut body) = tokio::join!(client.send(get("/")), async {
        let exchange = origin.request().await;
        exchange.answer_in_parts(Response::new(()))
    });

    body.send_data("first".into()).await.unwrap();
    assert_eq!(part(&mut response).await, "first");
    body.send_data("second".into()).await.unwrap();
    assert_eq!(part(&mut response).await, "second");
    drop(body);
    assert_eq!(status_and_text(response).await.1, "");
}

#[tokio::test]
async fn a_body_reaches_the_origin_while_the_client_sends_it() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    for method in [Method::POST, Method::GET] {
        let mut client = Client::connect(forebay.address()).await;
        let (mut body, request_body) = in_parts();
        let request = Request::builder()
            .method(&method)
            .uri("/")
            .header(header::HOST, "www.example.com")
            .header(header::TRANSFER_ENCODING, "chunked")
            .body(request_body)
            .unwrap();
        let response = tokio::spawn(async move { client.send(request).await });

        let mut exchange = origin.request().await;
        body.send_data("first".into()).await.unwrap();
        assert_eq!(exchange.part().await.unwrap(), "first", "{method}");
        body.send_data("second".into()).await.unwrap();
        assert_eq!(exchange.part().await.unwrap(), "second", "{method}");
        drop(body);
        assert_eq!(exchange.part().await, None, "{method}");
        exchange.answer(Response::new(whole("")));
        assert_eq!(response.await.unwrap().status(), StatusCode::OK);
    }
}

#[tokio::test]
async fn a_connection_to_the_upstream_is_used_again() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut peers = Vec::<SocketAddr>::new();
    for _ in 0..2 {
        let mut client = Client::connect(forebay.address()).await;
        let (response, ()) = tokio::join!(client.send(get("/")), async {
            let exchange = origin.request().await;
            peers.push(exchange.peer);
            exchange.answer(Response::new(whole("some text")));
        });
        status_and_text(response).await;
    }
    assert_eq!(peers[0], peers[1]);
}

#[tokio::test]
async fn a_refused_connection_is_a_502() {
    // A socket that does not listen keeps its port from the other tests.
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let forebay = start_for(socket.local_addr().unwrap()).await;
    let mut client = Client::connect(forebay.address()).await;
    let response = client.send(get("/")).await;
    assert_eq!(
        response.headers()["content-type"],
        "text/plain; charset=utf-8"
    );
    assert_eq!(
        status_and_text(response).await,
        (
            StatusCode::BAD_GATEWAY,
            "the upstream gave no response\n".to_owned()
        )
    );
}

#[tokio::test]
async fn a_connection_that_breaks_before_the_head_is_a_502() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let (response, ()) = tokio::join!(client.send(get("/")), async {
        drop(origin.request().await);
    });
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
}

#[tokio::test]
async fn a_request_with_an_unknown_transfer_coding_is_a_501() {
    let forebay = start_for(Origin::start().await.address()).await;
    for codings in [
        &["gzip, chunked"][..],
        &["gzip", "chunked"],
        &["chunked, chunked"],
        &["chunked", "chunked"],
        &[", chunked"],
    ] {
        let mut request = get("/");
        *request.method_mut() = Method::POST;
        *request.body_mut() = whole("some text");
        for coding in codings {
            request
                .headers_mut()
                .append(header::TRANSFER_ENCODING, coding.parse().unwrap());
        }
        let mut client = Client::connect(forebay.address()).await;
        let response = client.send(request).await;
        assert_eq!(
            status_and_text(response).await,
            (
                StatusCode::NOT_IMPLEMENTED,
                "forebay knows no transfer coding but chunked\n".to_owned()
            ),
            "{codings:?}"
        );
    }
}

#[tokio::test]
async fn a_response_with_an_unknown_transfer_coding_is_a_502() {
    for answer in [
        "HTTP/1.1 200 OK\r\ntransfer-encoding: gzip, chunked\r\n\r\n4\r\ntext\r\n0\r\n\r\n",
        "HTTP/1.1 200 OK\r\ntransfer-encoding: gzip\r\n\r\ntext",
        "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked,\r\n\r\n4\r\ntext\r\n0\r\n\r\n",
        "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked , \r\n\r\n4\r\ntext\r\n0\r\n\r\n",
        "HTTP/1.1 200 OK\r\ntransfer-encoding: , chunked\r\n\r\n4\r\ntext\r\n0\r\n\r\n",
        "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\ntransfer-encoding: \r\n\r\n4\r\ntext\r\n0\r\n\r\n",
        "HTTP/1.1 200 OK\r\ntransfer-encoding: \r\ntransfer-encoding: chunked\r\n\r\n4\r\ntext\r\n0\r\n\r\n",
        "HTTP/1.1 200 OK\r\ntransfer-encoding: \r\n\r\n4\r\ntext\r\n0\r\n\r\n",
    ] {
        let forebay = start_for(start_raw(answer).await).await;
        let mut client = Client::connect(forebay.address()).await;
        let response = client.send(get("/")).await;
        assert_eq!(
            status_and_text(response).await,
            (
                StatusCode::BAD_GATEWAY,
                "the upstream used a transfer coding other than chunked\n".to_owned()
            ),
            "{answer:?}"
        );
    }
}

#[tokio::test]
async fn the_name_of_the_chunked_coding_has_no_case() {
    let answer = "HTTP/1.1 200 OK\r\ntransfer-encoding: Chunked\r\n\r\n4\r\ntext\r\n0\r\n\r\n";
    let forebay = start_for(start_raw(answer).await).await;
    let mut client = Client::connect(forebay.address()).await;
    let response = client.send(get("/")).await;
    assert_eq!(
        status_and_text(response).await,
        (StatusCode::OK, "text".to_owned())
    );
}

#[tokio::test]
async fn an_upstream_that_switches_the_protocol_is_a_502() {
    let answer = "HTTP/1.1 101 Switching Protocols\r\n\
        connection: upgrade\r\nupgrade: websocket\r\n\r\n";
    let forebay = start_for(start_raw(answer).await).await;
    let mut client = Client::connect(forebay.address()).await;
    let response = client.send(get("/")).await;
    assert_eq!(
        status_and_text(response).await,
        (
            StatusCode::BAD_GATEWAY,
            "the upstream switched to another protocol\n".to_owned()
        )
    );
}

#[tokio::test]
async fn a_purge_is_a_405_and_does_not_reach_the_upstream() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let mut request = get("/");
    *request.method_mut() = Method::from_bytes(b"PURGE").unwrap();
    request
        .headers_mut()
        .insert(header::AUTHORIZATION, "Bearer abc".parse().unwrap());
    let response = tokio::select! {
        response = client.send(request) => response,
        exchange = origin.request() => panic!("the upstream got {:?}", exchange.request),
    };
    assert_eq!(
        status_and_text(response).await,
        (
            StatusCode::METHOD_NOT_ALLOWED,
            "forebay purges nothing yet\n".to_owned()
        )
    );

    // The first request that the origin gets is the one after the PURGE.
    tokio::join!(client.send(get("/")), async {
        let exchange = origin.request().await;
        assert_eq!(exchange.request.method, Method::GET);
        exchange.answer(Response::new(whole("")));
    });
}

#[tokio::test]
async fn an_http_1_0_client_is_served_by_an_http_1_1_upstream() {
    let mut origin = Origin::start().await;
    let forebay = start_for(origin.address()).await;
    let mut client = Client::connect(forebay.address()).await;
    let mut request = get("/");
    *request.version_mut() = Version::HTTP_10;
    let (response, mut body) = tokio::join!(client.send(request), async {
        let exchange = origin.request().await;
        assert_eq!(exchange.request.version, Version::HTTP_11);
        exchange.answer_in_parts(Response::new(()))
    });
    assert_eq!(response.version(), Version::HTTP_10);
    assert!(!response.headers().contains_key(header::TRANSFER_ENCODING));
    body.send_data("some text".into()).await.unwrap();
    drop(body);
    assert_eq!(status_and_text(response).await.1, "some text");
}

#[tokio::test]
async fn an_http_1_1_client_is_served_by_an_http_1_0_upstream() {
    let answer = "HTTP/1.0 200 OK\r\n\r\nsome text";
    let forebay = start_for(start_raw(answer).await).await;
    let mut client = Client::connect(forebay.address()).await;
    for _ in 0..2 {
        let response = client.send(get("/")).await;
        assert_eq!(response.version(), Version::HTTP_11);
        assert_eq!(response.headers()[header::TRANSFER_ENCODING], "chunked");
        assert_eq!(status_and_text(response).await.1, "some text");
    }
}

#[tokio::test]
async fn a_body_that_the_upstream_breaks_off_is_not_complete_for_the_client() {
    for answer in [
        "HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\nfirst",
        "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n5\r\nfirst\r\n",
    ] {
        let forebay = start_for(start_raw(answer).await).await;
        let mut client = Client::connect(forebay.address()).await;
        let response = client.send(get("/")).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.collect().await;
        assert!(
            body.is_err(),
            "the client takes the body of {answer:?} for whole"
        );
        client.closed().await;
    }
}
