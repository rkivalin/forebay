use std::{
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use http_body_util::BodyExt;
use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
    http::request,
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{
        TcpListener,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::{self, mpsc, oneshot, watch},
    task::JoinSet,
    time::timeout,
};

use crate::{Body, BodySender, in_parts};

/// An origin that a test plays: it hands over each request that it gets, and
/// the test answers it when and how it wants. Once it is dropped, it closes
/// the connection of every request without a response.
pub struct Origin {
    address: SocketAddr,
    connections: Arc<Mutex<JoinSet<hyper::Result<()>>>>,
    exchanges: mpsc::UnboundedReceiver<Exchange>,
}

/// A request that the origin got and has not answered. Dropping it closes
/// the connection without a response.
pub struct Exchange {
    /// The other end of the connection that the request came on.
    pub peer: SocketAddr,
    pub request: request::Parts,
    body: Incoming,
    answer: oneshot::Sender<Response<Body>>,
}

impl Origin {
    pub async fn start() -> Self {
        Self::start_on(TcpListener::bind("127.0.0.1:0").await.unwrap())
    }

    /// Starts one that takes the connections of `listener`.
    pub fn start_on(listener: TcpListener) -> Self {
        let address = listener.local_addr().unwrap();
        let (sender, exchanges) = mpsc::unbounded_channel();
        let connections = Arc::new(Mutex::new(JoinSet::new()));
        let accepted = connections.clone();
        tokio::spawn(async move {
            loop {
                let (stream, peer) = listener.accept().await.unwrap();
                let sender = sender.clone();
                let service = service_fn(move |request: Request<Incoming>| {
                    let (request, body) = request.into_parts();
                    let (answer, answered) = oneshot::channel();
                    let _ = sender.send(Exchange {
                        peer,
                        request,
                        body,
                        answer,
                    });
                    async { answered.await.map_err(io::Error::other) }
                });
                accepted.lock().unwrap().spawn(
                    http1::Builder::new()
                        .auto_date_header(false)
                        .serve_connection(TokioIo::new(stream), service),
                );
            }
        });
        Self {
            address,
            connections,
            exchanges,
        }
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Closes every connection, whatever is in progress on it.
    pub fn break_connections(&self) {
        self.connections.lock().unwrap().abort_all();
    }

    /// Fails the test when a request has come.
    #[track_caller]
    pub fn got_nothing(&mut self) {
        if let Ok(exchange) = self.exchanges.try_recv() {
            panic!("the origin got {:?}", exchange.request);
        }
    }

    /// The next request, in the order in which they came. The test fails when
    /// none comes for 10 seconds. With the time paused it may do so at once.
    pub async fn request(&mut self) -> Exchange {
        timeout(Duration::from_secs(10), self.exchanges.recv())
            .await
            .expect("a request reaches the origin")
            .unwrap()
    }
}

/// Starts an origin that sends `answer`, byte for byte, to the first request
/// of each connection and closes it.
pub async fn start_raw(answer: &'static str) -> SocketAddr {
    start_raw_told(answer).await.0
}

/// Starts an origin like that of `start_raw`, and gives the other end of the
/// connection of each request that it gets.
pub async fn start_raw_told(
    answer: &'static str,
) -> (SocketAddr, mpsc::UnboundedReceiver<SocketAddr>) {
    let (sender, peers) = mpsc::unbounded_channel();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (stream, peer) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let mut line = String::new();
            while line != "\r\n" {
                line.clear();
                stream.read_line(&mut line).await.unwrap();
            }
            let _ = sender.send(peer);
            stream.write_all(answer.as_bytes()).await.unwrap();
        }
    });
    (address, peers)
}

/// An origin that a test plays byte for byte: it hands over the head of each
/// request that it gets, and what the test sends goes out as it is. It reads
/// no bodies.
pub struct RawOrigin {
    address: SocketAddr,
    exchanges: mpsc::UnboundedReceiver<RawExchange>,
}

/// A request that a raw origin got, with the connection that it came on.
pub struct RawExchange {
    /// The first line of the request, without its end.
    pub line: String,
    writer: Arc<sync::Mutex<OwnedWriteHalf>>,
    /// Its sender is dropped when the other end has closed the connection.
    open: watch::Receiver<()>,
}

impl RawOrigin {
    pub async fn start() -> Self {
        Self::start_on(TcpListener::bind("127.0.0.1:0").await.unwrap())
    }

    /// Starts one that takes the connections of `listener`.
    pub fn start_on(listener: TcpListener) -> Self {
        let address = listener.local_addr().unwrap();
        let (sender, exchanges) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let (reader, writer) = stream.into_split();
                let writer = Arc::new(sync::Mutex::new(writer));
                let sender = sender.clone();
                tokio::spawn(async move {
                    let mut reader = BufReader::new(reader);
                    let (_open, open) = watch::channel(());
                    while let Some(line) = next_head(&mut reader).await {
                        let _ = sender.send(RawExchange {
                            line,
                            writer: writer.clone(),
                            open: open.clone(),
                        });
                    }
                });
            }
        });
        Self { address, exchanges }
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Fails the test when a request has come.
    #[track_caller]
    pub fn got_nothing(&mut self) {
        if let Ok(exchange) = self.exchanges.try_recv() {
            panic!("the origin got {:?}", exchange.line);
        }
    }

    /// The next request, in the order in which they came. The test fails when
    /// none comes for 10 seconds.
    pub async fn request(&mut self) -> RawExchange {
        timeout(Duration::from_secs(10), self.exchanges.recv())
            .await
            .expect("a request reaches the origin")
            .unwrap()
    }
}

/// Reads the head of a request and gives its first line, or `None` when the
/// other end has closed the connection.
async fn next_head(reader: &mut BufReader<OwnedReadHalf>) -> Option<String> {
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        if reader.read_line(&mut head).await.ok()? == 0 {
            return None;
        }
    }
    head.lines().next().map(str::to_owned)
}

impl RawExchange {
    /// Sends `text` on the connection, or nothing when that is closed.
    pub async fn send(&self, text: &str) {
        let _ = self.writer.lock().await.write_all(text.as_bytes()).await;
    }

    /// Closes the connection.
    pub async fn close(self) {
        let _ = self.writer.lock().await.shutdown().await;
    }

    /// Returns when the other end has closed the connection. The test fails
    /// when it does not for 10 seconds.
    pub async fn closed(mut self) {
        let closed = timeout(Duration::from_secs(10), self.open.changed()).await;
        assert!(closed.is_ok(), "the connection of {:?} stays", self.line);
    }
}

impl Exchange {
    /// The next part of the body of the request, and `None` at its end.
    pub async fn part(&mut self) -> Option<Bytes> {
        let frame = self.body.frame().await?;
        Some(frame.unwrap().into_data().unwrap())
    }

    /// What is left of the body of the request, once it has ended.
    pub async fn rest(&mut self) -> Bytes {
        (&mut self.body).collect().await.unwrap().to_bytes()
    }

    pub fn answer(self, response: Response<Body>) {
        self.answer.send(response).unwrap();
    }

    /// Answers with a head alone, and gives what sends the body.
    pub fn answer_in_parts(self, head: Response<()>) -> BodySender {
        let (sender, body) = in_parts();
        self.answer(head.map(|()| body));
        sender
    }
}
