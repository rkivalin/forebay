use hyper::Request;

use crate::{
    Body, cache_status,
    client::{Client, status_and_text},
    exchange, fresh, get, headers, log, object_files,
    origin::Origin,
    start_for, store,
};

/// A GET for `/` with these headers.
fn with(lines: &[(&'static str, &'static str)]) -> Request<Body> {
    let mut request = get("/");
    request.headers_mut().extend(headers(lines));
    request
}

/// The lines of the log since it had `count` that are about a request.
fn requests_logged_after(count: usize) -> Vec<String> {
    let lines = log::lines().split_off(count);
    let is_request = |line: &String| line.contains("method=");
    lines.into_iter().filter(is_request).collect()
}

#[tokio::test]
async fn a_part_with_a_precondition_is_passed_as_it_came_whatever_is_stored() {
    for is_stored in [false, true] {
        let mut origin = Origin::start().await;
        let forebay = start_for(origin.address()).await;
        if is_stored {
            store(&forebay, &mut origin, fresh("some text")).await;
        }
        for precondition in [
            ("if-match", "\"a\""),
            ("if-unmodified-since", "Tue, 01 Dec 2026 10:00:00 GMT"),
        ] {
            let logged = log::lines().len();
            let lines = [
                ("range", "bytes=0-4"),
                precondition,
                ("if-range", "\"a\""),
                ("if-none-match", "\"b\""),
                ("accept-encoding", "gzip"),
                ("cookie", "a=1"),
            ];
            let request = with(&lines);
            let sent = request.headers().clone();
            let mut client = Client::connect(forebay.address()).await;
            let (response, ()) = tokio::join!(client.send(request), async {
                let exchange = origin.request().await;
                assert_eq!(exchange.request.headers, sent);
                exchange.answer(fresh("passed"));
            });
            let expected = "forebay; fwd=bypass; fwd-status=200; detail=precondition";
            assert_eq!(cache_status(&response), expected);
            assert_eq!(status_and_text(response).await.1, "passed");
            forebay.has_seen_all().await;
            let logged = requests_logged_after(logged);
            assert!(logged[0].contains(r#"cache="pass" bytes=6 "#), "{logged:?}");
        }
        let objects = object_files(forebay.dir.path()).len();
        assert_eq!(objects, usize::from(is_stored));
        let mut client = Client::connect(forebay.address()).await;
        let response = if is_stored {
            client.send(get("/")).await
        } else {
            exchange(&mut client, &mut origin, get("/"), fresh("some text")).await
        };
        assert_eq!(status_and_text(response).await.1, "some text");
        origin.got_nothing();
    }
}
