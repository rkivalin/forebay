use std::net::SocketAddr;

use http_body_util::BodyExt;
use hyper::{
    Request, Response, StatusCode,
    body::{Bytes, Incoming},
    client::conn::http1::{SendRequest, handshake},
};
use hyper_util::rt::TokioIo;
use tokio::{net::TcpStream, task::JoinHandle};

use crate::{Body, in_time};

/// One connection to forebay. It sends a request as the test wrote it, and
/// adds no header but those that frame the body.
pub struct Client {
    sender: SendRequest<Body>,
    connection: JoinHandle<hyper::Result<()>>,
}

impl Client {
    pub async fn connect(address: SocketAddr) -> Self {
        let stream = TcpStream::connect(address).await.unwrap();
        let (sender, connection) = handshake(TokioIo::new(stream)).await.unwrap();
        Self {
            sender,
            connection: tokio::spawn(connection),
        }
    }

    pub async fn send(&mut self, request: Request<Body>) -> Response<Incoming> {
        self.sender.ready().await.expect("the connection is open");
        in_time(self.sender.send_request(request)).await.unwrap()
    }

    /// Closes the connection, whatever is in progress on it.
    pub async fn leave(self) {
        self.connection.abort();
        let _ = self.connection.await;
    }

    /// Returns when forebay has closed the connection.
    pub async fn closed(self) {
        let _ = in_time(self.connection).await.unwrap();
    }
}

/// The next part of the body of a response.
pub async fn part(response: &mut Response<Incoming>) -> Bytes {
    let frame = in_time(response.frame()).await.expect("the body goes on");
    frame.unwrap().into_data().unwrap()
}

/// The whole body of a response, or the error that breaks it off.
pub async fn body(response: Response<Incoming>) -> hyper::Result<Bytes> {
    Ok(in_time(response.collect()).await?.to_bytes())
}

/// The status and the whole body of a response.
pub async fn status_and_text(response: Response<Incoming>) -> (StatusCode, String) {
    let status = response.status();
    let body = body(response).await.unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap())
}
