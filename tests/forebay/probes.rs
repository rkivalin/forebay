//! What forebay asks each address by itself, and what it does with the answers.

use std::{net::SocketAddr, time::Duration};

use hyper::{Response, StatusCode, header::HOST};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    task::yield_now,
    time::{Instant, pause, resume, sleep},
};

use crate::{
    Forebay,
    addresses::{check_is_answered_at_once, is_back, send},
    cache_status,
    client::status_and_text,
    closing_upstream, get, in_time, log, no_upstream,
    origin::{Origin, RawExchange, RawOrigin},
    passed, silent_upstream, start,
    timeouts::{assert_elapsed, move_time},
    whole,
};

/// An upstream with this name, these addresses and these keys, and a route for
/// every request below `path` that names it.
fn named(name: &str, addresses: &[SocketAddr], keys: &str, path: &str) -> String {
    let addresses: Vec<_> = addresses.iter().map(SocketAddr::to_string).collect();
    format!(
        "[upstream.{name}]\naddress = {addresses:?}\n{keys}\n\
         [[route]]\npath = \"{path}\"\nupstream = \"{name}\"\n"
    )
}

/// The same with a route for every request.
fn route(addresses: &[SocketAddr], keys: &str) -> String {
    named("www", addresses, keys, "/")
}

/// The log names it without its query.
const PROBE: &str = "probe = \"/health?secret\"\nprobe_host = \"www.example.com\"\n";

/// Another probe of the same host.
const OTHER_PROBE: &str = "probe = \"/other\"\nprobe_host = \"www.example.com\"\n";

/// A route that sends this probe to each address.
fn route_with_probe(upstream: &[SocketAddr]) -> String {
    route(upstream, PROBE)
}

/// The next request that `origin` gets, once it is checked to be the probe.
async fn probe(origin: &mut RawOrigin) -> RawExchange {
    let exchange = origin.request().await;
    assert_eq!(exchange.line, "GET /health?secret HTTP/1.1");
    exchange
}

/// The next probe when the last one began up to 10 seconds ago.
async fn next_probe(origin: &mut RawOrigin) -> RawExchange {
    move_time(10).await;
    probe(origin).await
}

/// Answers a probe with a head whose body does not come. Returns when forebay
/// knows whether it was good: it closes the connection then.
async fn answer(probe: RawExchange, status: &str) {
    let head = format!("HTTP/1.1 {status}\r\ncontent-length: 100\r\n\r\n");
    probe.send(&head).await;
    probe.closed().await;
}

const GOOD: &str = "200 OK";
const BAD: &str = "503 Service Unavailable";

/// Answers the first probe and the one after it, neither of them well.
async fn fail(origin: &mut RawOrigin) {
    answer(probe(origin).await, BAD).await;
    answer(next_probe(origin).await, BAD).await;
}

/// Answers a request of a client.
async fn answer_client(exchange: RawExchange, uri: &str) {
    assert_eq!(exchange.line, format!("GET {uri} HTTP/1.1"));
    let response = "HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\nhere";
    exchange.send(response).await;
}

/// Checks that a pass for `uri` goes to `origin`.
async fn check_goes_to(forebay: &Forebay, uri: &str, origin: &mut RawOrigin) {
    let response = send(forebay, passed(uri));
    answer_client(origin.request().await, uri).await;
    let expected = (StatusCode::OK, "here".to_owned());
    assert_eq!(status_and_text(response.await.unwrap()).await, expected);
}

/// Which of the two a pass goes to: 0 or 1.
async fn asked(forebay: &Forebay, first: &mut RawOrigin, second: &mut RawOrigin) -> usize {
    let response = send(forebay, passed("/"));
    let (at, exchange) = tokio::select! {
        exchange = first.request() => (0, exchange),
        exchange = second.request() => (1, exchange),
    };
    answer_client(exchange, "/").await;
    assert_eq!(response.await.unwrap().status(), StatusCode::OK);
    at
}

/// What was logged of addresses, each line from the name of the address on.
fn lines_of(addresses: &[SocketAddr]) -> Vec<String> {
    let of_address = |line: &String| {
        let starts = addresses.iter().map(|address| format!(": {address} "));
        let at = starts.filter_map(|start| line.find(&start)).next()?;
        Some(line[at + 2..].to_owned())
    };
    log::lines().iter().filter_map(of_address).collect()
}

/// Returns when a line that ends so has been logged.
async fn is_logged(end: &str) {
    in_time(async {
        while !log::lines().iter().any(|line| line.ends_with(end)) {
            yield_now().await;
        }
    })
    .await;
}

#[tokio::test]
async fn every_address_gets_a_probe_with_the_host_of_probes_or_its_own() {
    let of_probes = "probe_host = \"Probe.example.com\"";
    for keys in [of_probes, "host = \"address\""] {
        let mut first = Origin::start().await;
        let mut backup = Origin::start().await;
        let first_host = format!("localhost:{}", first.address().port());
        let backup_host = backup.address().to_string();
        let _forebay = start(&format!(
            "[upstream.www]\naddress = \"{first_host}\"\nbackup = \"{backup_host}\"\n\
             probe = \"/health?of=all\"\n{keys}\n\
             [[route]]\nhost = \"www.example.com\"\nupstream = \"www\"\n"
        ))
        .await;
        for (origin, own_host) in [(&mut first, &first_host), (&mut backup, &backup_host)] {
            let exchange = origin.request().await;
            assert_eq!(exchange.request.method, "GET");
            assert_eq!(exchange.request.uri, "/health?of=all");
            let headers = &exchange.request.headers;
            let of_probes = (keys == of_probes).then_some("Probe.example.com");
            assert_eq!(headers[HOST], of_probes.unwrap_or(own_host));
            assert_eq!(headers["user-agent"], "forebay");
            assert_eq!(headers["connection"], "close");
            assert_eq!(headers.len(), 3, "{headers:?}");
            exchange.answer(Response::new(whole("")));
        }
    }
}

#[tokio::test]
async fn an_address_fails_after_two_probes_and_is_back_with_a_good_one() {
    for (order, both_up) in [("list", [0, 0]), ("turns", [0, 1])] {
        let mut first = RawOrigin::start().await;
        let mut second = RawOrigin::start().await;
        let addresses = [first.address(), second.address()];
        let keys = format!("order = \"{order}\"\n{PROBE}");
        let forebay = start(&route(&addresses, &keys)).await;
        for (at, (status, is_up)) in [
            (BAD, true),
            (GOOD, true),
            (BAD, true),
            ("404 Not Found", false),
            (BAD, false),
            ("302 Found", true),
            (BAD, true),
            (GOOD, true),
        ]
        .into_iter()
        .enumerate()
        {
            if at > 0 {
                move_time(10).await;
            }
            answer(probe(&mut first).await, status).await;
            answer(probe(&mut second).await, GOOD).await;
            let mut both = [
                asked(&forebay, &mut first, &mut second).await,
                asked(&forebay, &mut first, &mut second).await,
            ];
            both.sort();
            let expected = if is_up { both_up } else { [1, 1] };
            assert_eq!(both, expected, "{order}, after probe {at}");
        }
        let first = first.address();
        let expected = [
            format!("{first} fails its probe for www.example.com/health: 404 Not Found"),
            format!("{first} is back by its probe for www.example.com/health"),
        ];
        assert_eq!(lines_of(&addresses), expected);
    }
}

#[tokio::test]
async fn a_probe_has_5_seconds_and_the_next_one_waits_for_its_end() {
    for (keys, next) in [("", 10), ("probe_interval = \"1s\"", 5)] {
        let mut origin = RawOrigin::start().await;
        let address = origin.address();
        let start_of_first = Instant::now();
        let forebay = start(&route(&[address], &format!("{PROBE}{keys}"))).await;
        let first = probe(&mut origin).await;
        pause();
        first.closed().await;
        assert_elapsed(start_of_first, 5);
        assert_eq!(lines_of(&[address]), [""; 0], "one alone is not enough");
        let second = probe(&mut origin).await;
        assert_elapsed(start_of_first, next);
        second.closed().await;
        assert_elapsed(start_of_first, next + 5);
        resume();
        let expected = format!("{address} fails its probe for www.example.com/health: ");
        assert_eq!(lines_of(&[address]), [expected + "no response came in 5s"]);
        drop(forebay);
    }
}

#[tokio::test]
async fn a_probe_that_gets_no_status_is_not_good() {
    for (answer, why) in [
        ("", "connection closed before message completed"),
        ("SSH-2.0-a\r\n", "invalid HTTP version parsed"),
    ] {
        let mut origin = RawOrigin::start().await;
        let address = origin.address();
        let forebay = start(&route(
            &[address],
            &format!("{PROBE}probe_interval = \"1s\""),
        ))
        .await;
        for _ in 0..2 {
            let exchange = probe(&mut origin).await;
            exchange.send(answer).await;
            exchange.close().await;
            move_time(1).await;
        }
        is_logged(&format!("www.example.com/health: {why}")).await;
        assert_eq!(lines_of(&[address]).len(), 1);
        drop(forebay);
    }
}

#[tokio::test]
async fn a_probe_that_forebay_cannot_send_says_nothing_about_the_address() {
    // The system refuses to connect to a link-local address without a zone, and
    // sends nothing.
    let unusable = "[fe80::1]:80".parse().unwrap();
    let mut second = RawOrigin::start().await;
    let forebay = start(&route_with_probe(&[unusable, second.address()])).await;
    answer(probe(&mut second).await, GOOD).await;
    for _ in 0..3 {
        answer(next_probe(&mut second).await, GOOD).await;
    }
    let expected = "[fe80::1]:80 gets no probe for www.example.com/health: cannot connect: \
                    Invalid argument (os error 22)";
    assert_eq!(lines_of(&[unusable]), [expected]);
    check_goes_to(&forebay, "/", &mut second).await;
}

#[tokio::test]
async fn an_address_fails_only_for_the_upstreams_with_that_probe() {
    let mut shared = RawOrigin::start().await;
    let mut second = RawOrigin::start().await;
    let addresses = [shared.address(), second.address()];
    // Of the two that share a probe, the shorter interval holds.
    let with = |name: &str, keys: &str| named(name, &addresses, keys, &format!("/{name}"));
    let forebay = start(
        &[
            with("a", &format!("{PROBE}probe_interval = \"30s\"")),
            with("b", &format!("{PROBE}probe_interval = \"10s\"")),
            with("c", &format!("{OTHER_PROBE}probe_interval = \"1h\"")),
            with("d", ""),
        ]
        .concat(),
    )
    .await;
    for origin in [&mut shared, &mut second] {
        let probes = [origin.request().await, origin.request().await];
        origin.got_nothing();
        let is_shared = |probe: &RawExchange| probe.line == "GET /health?secret HTTP/1.1";
        assert_eq!(probes.iter().filter(|probe| is_shared(probe)).count(), 1);
        for probe in probes {
            answer(probe, GOOD).await;
        }
    }
    for _ in 0..2 {
        answer(next_probe(&mut shared).await, BAD).await;
        answer(probe(&mut second).await, GOOD).await;
    }
    check_goes_to(&forebay, "/a", &mut second).await;
    check_goes_to(&forebay, "/b", &mut second).await;
    check_goes_to(&forebay, "/c", &mut shared).await;
    check_goes_to(&forebay, "/d", &mut shared).await;
}

#[tokio::test]
async fn a_request_is_answered_at_once_when_every_address_fails() {
    let mut first = RawOrigin::start().await;
    let mut backup = RawOrigin::start().await;
    let backup_key = format!("backup = \"{}\"\n{PROBE}", backup.address());
    let forebay = start(&route(&[first.address()], &backup_key)).await;
    // An object that may be served when a fetch fails.
    answer(probe(&mut first).await, GOOD).await;
    answer(probe(&mut backup).await, GOOD).await;
    let response = send(&forebay, get("/stale"));
    let head = "HTTP/1.1 200 OK\r\ncache-control: max-age=60, stale-if-error=60\r\n\
                content-length: 3\r\n\r\nold";
    first.request().await.send(head).await;
    status_and_text(response.await.unwrap()).await;
    forebay.no_fetch_runs().await;

    for _ in 0..2 {
        answer(next_probe(&mut first).await, BAD).await;
        answer(probe(&mut backup).await, GOOD).await;
    }
    check_goes_to(&forebay, "/", &mut backup).await;
    for _ in 0..2 {
        answer(next_probe(&mut first).await, BAD).await;
        answer(probe(&mut backup).await, BAD).await;
    }
    check_is_answered_at_once(&forebay).await;
    forebay.clock.advance(60);
    let response = send(&forebay, get("/stale")).await.unwrap();
    let stale = "forebay; fwd=stale; ttl=0; detail=stale-if-error";
    assert_eq!(cache_status(&response), stale);
    assert_eq!(status_and_text(response).await.1, "old");
    first.got_nothing();
    backup.got_nothing();
}

/// Two routes to `first` and then to `second`: `/probed` has a probe, and `/plain`
/// has none.
fn probed_and_plain(first: SocketAddr, second: SocketAddr) -> String {
    let addresses = [first, second];
    named("probed", &addresses, PROBE, "/probed") + &named("plain", &addresses, "", "/plain")
}

#[tokio::test]
async fn a_probe_that_finds_no_connection_takes_the_address_down_for_every_route() {
    // Whether the first probe after that is good.
    for is_good in [true, false] {
        let (socket, refused) = no_upstream();
        let mut second = RawOrigin::start().await;
        let forebay = start(&probed_and_plain(refused, second.address())).await;
        answer(probe(&mut second).await, GOOD).await;
        is_logged(&format!(
            "{refused} is down: Connection refused (os error 111)"
        ))
        .await;
        check_goes_to(&forebay, "/probed", &mut second).await;
        check_goes_to(&forebay, "/plain", &mut second).await;

        let mut first = RawOrigin::start_on(socket.listen(16).unwrap());
        is_back(refused).await;
        let exchange = probe(&mut first).await;
        check_goes_to(&forebay, "/probed", &mut second).await;
        check_goes_to(&forebay, "/plain", &mut first).await;
        let mut expected = lines_of(&[refused]);
        assert_eq!(expected.len(), 2, "{expected:?}");
        if !is_good {
            answer(exchange, BAD).await;
            expected.push(format!(
                "{refused} fails its probe for www.example.com/health: {BAD}"
            ));
            assert_eq!(lines_of(&[refused]), expected);
            check_goes_to(&forebay, "/probed", &mut second).await;
            answer(next_probe(&mut first).await, GOOD).await;
            answer(probe(&mut second).await, GOOD).await;
            expected.push(format!(
                "{refused} is back by its probe for www.example.com/health"
            ));
        } else {
            answer(exchange, GOOD).await;
        }
        check_goes_to(&forebay, "/probed", &mut first).await;
        assert_eq!(lines_of(&[refused]), expected);
        second.got_nothing();
    }
}

#[tokio::test]
async fn a_connection_of_a_probe_that_does_not_open_in_5_seconds_takes_the_address_down() {
    let (_silent, silent) = silent_upstream().await;
    pause();
    let _forebay = start(&route_with_probe(&[silent])).await;
    sleep(Duration::from_secs(6)).await;
    let expected = format!("{silent} is down: no connection opened in 5s");
    assert_eq!(lines_of(&[silent]), [expected]);
}

/// Returns when the head of a request has come on the next connection.
async fn accept(listener: &TcpListener) -> BufReader<TcpStream> {
    let mut stream = BufReader::new(listener.accept().await.unwrap().0);
    let mut line = String::new();
    while line != "\r\n" {
        line.clear();
        stream.read_line(&mut line).await.unwrap();
    }
    stream
}

#[tokio::test]
async fn an_address_that_goes_down_ends_its_probe_and_gets_none_until_it_is_back() {
    let (_socket, listener) = closing_upstream().await;
    let address = listener.local_addr().unwrap();
    let mut second = RawOrigin::start().await;
    let forebay = start(&probed_and_plain(address, second.address())).await;
    let mut in_progress = accept(&listener).await;
    answer(probe(&mut second).await, GOOD).await;

    drop(listener);
    let start = Instant::now();
    check_goes_to(&forebay, "/plain", &mut second).await;
    assert_eq!(in_time(in_progress.read(&mut [0])).await.unwrap(), 0);
    assert!(
        start.elapsed() < Duration::from_secs(4),
        "the probe goes on"
    );
    drop(in_progress);
    move_time(1).await;
    let mut first = RawOrigin::start_on(TcpListener::bind(address).await.unwrap());
    check_goes_to(&forebay, "/probed", &mut second).await;
    first.got_nothing();
    is_back(address).await;
    let exchange = probe(&mut first).await;
    check_goes_to(&forebay, "/probed", &mut second).await;
    answer(exchange, GOOD).await;
    check_goes_to(&forebay, "/probed", &mut first).await;
}

/// Answers the next request on `listener`, and returns when forebay has closed the
/// connection.
async fn answer_on(listener: &TcpListener, status: &str) {
    let mut stream = accept(listener).await;
    let head = format!("HTTP/1.1 {status}\r\ncontent-length: 100\r\n\r\n");
    stream.write_all(head.as_bytes()).await.unwrap();
    assert_eq!(in_time(stream.read(&mut [0])).await.unwrap(), 0);
}

#[tokio::test]
async fn an_address_that_goes_down_after_a_probe_does_not_fail_it() {
    // The one before was good or not, and the connection of the next one or of a
    // request does not open.
    for (status, of_probe) in [(GOOD, false), (BAD, false), (BAD, true)] {
        let (_socket, listener) = closing_upstream().await;
        let address = listener.local_addr().unwrap();
        let interval = if of_probe { "10s" } else { "1h" };
        let keys = format!("{PROBE}probe_interval = \"{interval}\"");
        let forebay = start(&route(&[address], &keys)).await;
        answer_on(&listener, status).await;
        drop(listener);
        if of_probe {
            move_time(10).await;
        } else {
            send(&forebay, passed("/")).await.unwrap();
        }
        let is_down = format!("{address} is down: Connection refused (os error 111)");
        is_logged(&is_down).await;

        // It gets the next one as soon as it is back.
        let mut origin = RawOrigin::start_on(TcpListener::bind(address).await.unwrap());
        is_back(address).await;
        answer(probe(&mut origin).await, GOOD).await;
        check_goes_to(&forebay, "/", &mut origin).await;
        assert_eq!(
            lines_of(&[address]),
            [is_down, format!("{address} is back")]
        );
    }
}

#[tokio::test]
async fn an_address_that_failed_and_went_down_is_logged_anew() {
    for is_good in [true, false] {
        let (_socket, listener) = closing_upstream().await;
        let address = listener.local_addr().unwrap();
        let _forebay = start(&route_with_probe(&[address])).await;
        answer_on(&listener, BAD).await;
        move_time(10).await;
        answer_on(&listener, BAD).await;
        drop(listener);
        move_time(2).await;
        let is_down = format!("{address} is down: Connection refused (os error 111)");
        is_logged(&is_down).await;

        let mut origin = RawOrigin::start_on(TcpListener::bind(address).await.unwrap());
        is_back(address).await;
        let status = if is_good { GOOD } else { BAD };
        answer(probe(&mut origin).await, status).await;
        let fails = format!("{address} fails its probe for www.example.com/health: {BAD}");
        let mut expected = vec![fails.clone(), is_down, format!("{address} is back")];
        if !is_good {
            expected.push(fails);
            assert_eq!(lines_of(&[address]), expected);
            move_time(2).await;
            answer(probe(&mut origin).await, GOOD).await;
            expected.push(format!(
                "{address} is back by its probe for www.example.com/health"
            ));
        }
        assert_eq!(lines_of(&[address]), expected);
    }
}

#[tokio::test]
async fn a_reload_keeps_a_probe_and_what_it_found() {
    let mut first = RawOrigin::start().await;
    let mut second = RawOrigin::start().await;
    let addresses = [first.address(), second.address()];
    let forebay = start(&route_with_probe(&addresses)).await;
    for origin in [&mut first, &mut second] {
        answer(probe(origin).await, GOOD).await;
    }

    // The next one goes by the new interval.
    let slower = route(&addresses, &format!("{PROBE}probe_interval = \"30s\""));
    forebay.reload(&slower);
    move_time(20).await;
    check_goes_to(&forebay, "/", &mut first).await;
    first.got_nothing();
    second.got_nothing();
    forebay.reload(&route_with_probe(&addresses));
    answer(probe(&mut first).await, BAD).await;
    answer(probe(&mut second).await, GOOD).await;

    // One that was not good counts, and one that is in progress goes on.
    move_time(10).await;
    let exchange = probe(&mut first).await;
    answer(probe(&mut second).await, GOOD).await;
    forebay.reload(&slower);
    answer(exchange, BAD).await;
    for _ in 0..2 {
        forebay.reload(&slower);
        check_goes_to(&forebay, "/", &mut second).await;
    }
    answer(next_probe(&mut first).await, GOOD).await;
    check_goes_to(&forebay, "/", &mut first).await;
}

#[tokio::test]
async fn an_address_gets_a_probe_every_2_seconds_while_it_fails() {
    // The interval, and how long the next one takes while the address fails.
    for (interval, next) in [(20, 2), (2, 2), (1, 1)] {
        let mut origin = RawOrigin::start().await;
        let keys = format!("{PROBE}probe_interval = \"{interval}s\"");
        let _forebay = start(&route(&[origin.address()], &keys)).await;
        pause();
        let mut last = Instant::now();
        answer(probe(&mut origin).await, BAD).await;
        for (status, seconds) in [
            (BAD, interval),
            (BAD, next),
            (GOOD, next),
            (BAD, interval),
            (GOOD, interval),
        ] {
            sleep(Duration::from_millis(seconds * 1000 - 100)).await;
            origin.got_nothing();
            let exchange = probe(&mut origin).await;
            assert!(last.elapsed() < Duration::from_millis(seconds * 1000 + 100));
            last = Instant::now();
            answer(exchange, status).await;
        }
        resume();
    }
}

#[tokio::test]
async fn a_probe_with_an_interval_beyond_all_time_goes_on_when_a_reload_shortens_it() {
    let mut origin = RawOrigin::start().await;
    let keys = format!("{PROBE}probe_interval = \"18446744073709551615s\"");
    let forebay = start(&route(&[origin.address()], &keys)).await;
    answer(probe(&mut origin).await, GOOD).await;
    forebay.reload(&route_with_probe(&[origin.address()]));
    next_probe(&mut origin).await;
}

#[tokio::test]
async fn a_reload_ends_the_probe_that_no_route_has() {
    let mut first = RawOrigin::start().await;
    let mut second = RawOrigin::start().await;
    let addresses = [first.address(), second.address()];
    let forebay = start(&route_with_probe(&addresses)).await;
    answer(probe(&mut second).await, GOOD).await;
    fail(&mut first).await;
    // A request that is in progress holds on to its addresses, not to the probe.
    let waiting = send(&forebay, passed("/waits"));
    let mut exchanges = [second.request().await, second.request().await];
    if exchanges[0].line != "GET /health?secret HTTP/1.1" {
        exchanges.swap(0, 1);
    }
    let [in_progress, waits] = exchanges;
    forebay.reload(&route(&addresses, ""));
    in_progress.closed().await;
    check_goes_to(&forebay, "/", &mut first).await;
    pause();
    sleep(Duration::from_secs(60)).await;
    resume();
    first.got_nothing();
    second.got_nothing();
    answer_client(waits, "/waits").await;
    waiting.await.unwrap();
}

#[tokio::test]
async fn a_probe_that_is_new_at_a_reload_goes_out_at_once_and_fails_no_address_before() {
    let mut first = RawOrigin::start().await;
    let mut second = RawOrigin::start().await;
    let forebay = start(&route_with_probe(&[first.address()])).await;
    fail(&mut first).await;

    forebay.reload(&route(&[second.address(), first.address()], OTHER_PROBE));
    for origin in [&mut first, &mut second] {
        let exchange = origin.request().await;
        assert_eq!(exchange.line, "GET /other HTTP/1.1");
        answer(exchange, BAD).await;
    }
    check_goes_to(&forebay, "/", &mut second).await;
    forebay.reload(&route(&[first.address()], OTHER_PROBE));
    check_goes_to(&forebay, "/", &mut first).await;
}

#[tokio::test]
async fn an_upstream_that_no_route_names_gets_no_probe() {
    let mut used = RawOrigin::start().await;
    let mut unused = RawOrigin::start().await;
    let addresses = [unused.address().to_string()];
    let block = format!("[upstream.unused]\naddress = {addresses:?}\n{PROBE}\n");
    let forebay = start(&(block.clone() + &route_with_probe(&[used.address()]))).await;
    answer(probe(&mut used).await, GOOD).await;
    answer(next_probe(&mut used).await, GOOD).await;
    unused.got_nothing();

    // It gets one as soon as a route names it.
    forebay.reload(&(block + "[[route]]\nupstream = \"unused\"\n"));
    answer(probe(&mut unused).await, GOOD).await;
    check_goes_to(&forebay, "/", &mut unused).await;
    used.got_nothing();
}

#[tokio::test]
async fn a_shutdown_ends_the_probes_and_does_not_wait_for_them() {
    let mut origin = RawOrigin::start().await;
    let forebay = start(&route_with_probe(&[origin.address()])).await;
    let exchange = probe(&mut origin).await;
    pause();
    let start = Instant::now();
    in_time(forebay.shutdown()).await;
    assert!(start.elapsed() < Duration::from_secs(1));
    exchange.closed().await;
    assert!(start.elapsed() < Duration::from_secs(1));
    sleep(Duration::from_secs(60)).await;
    origin.got_nothing();
}
