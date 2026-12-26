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
    net::TcpListener,
    sync::{mpsc, oneshot},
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
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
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
