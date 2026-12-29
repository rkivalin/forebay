//! The connections that carry a WebSocket: once both sides speak it, the bytes of
//! each go to the other as they come, and nothing reads them.

use std::{error::Error, io, os::fd::AsRawFd, time::Duration};

use hyper::{
    body::Bytes,
    upgrade::{OnUpgrade, Upgraded},
};
use hyper_util::rt::TokioIo;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, Interest},
    net::{
        TcpStream,
        tcp::{ReadHalf, WriteHalf},
    },
    sync::{Barrier, watch},
    time::timeout,
};

/// How long a side that has ended what it sends still gets what the other sends.
const LONGEST_REST: Duration = Duration::from_secs(10);

/// How many bytes are read from a side at once.
const PART: usize = 8 * 1024;

/// How long a side has sent nothing when the system asks whether it is there.
const KEEPALIVE_AFTER: Duration = Duration::from_secs(60);

/// How long after each question the next one follows.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);

/// How many questions without an answer say that the side is gone.
const KEEPALIVE_QUESTIONS: libc::c_int = 4;

/// The connections of clients that speak WebSocket to an upstream.
pub struct WebSockets {
    /// Whether they are to close.
    are_closed: watch::Sender<bool>,
}

impl WebSockets {
    pub fn new() -> Self {
        Self {
            are_closed: watch::Sender::new(false),
        }
    }

    /// Joins a client to an upstream, in the background, as soon as the 101 has
    /// passed on both connections. When one side has ended what it sends, the other
    /// sees that end, and has a short time to end too. Then both are closed. When
    /// one fails, both are closed at once.
    pub fn join(&self, client: OnUpgrade, upstream: OnUpgrade) {
        let mut are_closed = self.are_closed.subscribe();
        tokio::spawn(async move {
            tokio::select! {
                _ = are_closed.wait_for(|&are_closed| are_closed) => {}
                _ = carry(client, upstream) => {}
            }
        });
    }

    /// How many are joined, with those whose 101 is still on its way.
    pub fn count(&self) -> usize {
        // Each has a receiver until it is over.
        self.are_closed.receiver_count()
    }

    /// Closes all of them, whatever is on its way, and each that is joined from
    /// here on.
    pub fn close(&self) {
        self.are_closed.send_replace(true);
    }
}

/// Returns when both sides have ended what they send, when one did so a while ago
/// or when one has failed. Both are closed then.
async fn carry(client: OnUpgrade, upstream: OnUpgrade) -> Result<(), Box<dyn Error + Send + Sync>> {
    let (client, upstream) = tokio::try_join!(client, upstream)?;
    let (mut client, of_client) = stream(client);
    let (mut upstream, of_upstream) = stream(upstream);
    let (from_client, to_client) = client.split();
    let (from_upstream, to_upstream) = upstream.split();
    let ends = Barrier::new(2);
    tokio::select! {
        result = hand_on(of_client, from_client, to_upstream, &ends) => result?,
        result = hand_on(of_upstream, from_upstream, to_client, &ends) => result?,
    }
    Ok(())
}

/// The connection that was HTTP before, with keepalive, and what was read from
/// it behind the last head.
fn stream(upgraded: Upgraded) -> (TcpStream, Bytes) {
    let parts = upgraded
        .downcast::<TokioIo<TcpStream>>()
        .expect("both sides are a TCP connection");
    let stream = parts.io.into_inner();
    let _ = set_keepalive(&stream);
    (stream, parts.read_buf)
}

/// Copies `first` and then all that comes from one side to the other, and then
/// the end. Returns when the other side has come to its end at `ends` too, or
/// `LONGEST_REST` later. It is an error as soon as `from` fails, also while `to`
/// takes nothing.
async fn hand_on(
    first: Bytes,
    mut from: ReadHalf<'_>,
    mut to: WriteHalf<'_>,
    ends: &Barrier,
) -> io::Result<()> {
    unless_failed(&from, to.write_all(&first)).await??;
    let mut part = vec![0; PART];
    loop {
        let length = from.read(&mut part).await?;
        if length == 0 {
            break;
        }
        unless_failed(&from, to.write_all(&part[..length])).await??;
    }
    to.shutdown().await?;
    let _ = unless_failed(&from, timeout(LONGEST_REST, ends.wait())).await?;
    Ok(())
}

/// What `future` gives, or an error when `side`, which nothing reads meanwhile,
/// fails before.
async fn unless_failed<F: Future>(side: &ReadHalf<'_>, future: F) -> io::Result<F::Output> {
    tokio::select! {
        output = future => Ok(output),
        _ = side.ready(Interest::ERROR) => Err(io::ErrorKind::ConnectionReset.into()),
    }
}

/// Has the system find out when the other end is gone without a word.
fn set_keepalive(stream: &TcpStream) -> io::Result<()> {
    for (level, name, value) in [
        (
            libc::IPPROTO_TCP,
            libc::TCP_KEEPIDLE,
            seconds(KEEPALIVE_AFTER),
        ),
        (
            libc::IPPROTO_TCP,
            libc::TCP_KEEPINTVL,
            seconds(KEEPALIVE_INTERVAL),
        ),
        (libc::IPPROTO_TCP, libc::TCP_KEEPCNT, KEEPALIVE_QUESTIONS),
        (libc::SOL_SOCKET, libc::SO_KEEPALIVE, 1),
    ] {
        // SAFETY: the descriptor is open for as long as `stream` is there, and the
        // value of each of these options is a `c_int`, whose length is given.
        let result = unsafe {
            libc::setsockopt(
                stream.as_raw_fd(),
                level,
                name,
                (&raw const value).cast(),
                size_of_val(&value) as libc::socklen_t,
            )
        };
        if result != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

fn seconds(duration: Duration) -> libc::c_int {
    duration.as_secs() as libc::c_int
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpListener;

    use super::*;

    fn option(stream: &TcpStream, level: libc::c_int, name: libc::c_int) -> libc::c_int {
        let mut value: libc::c_int = -1;
        let mut length = size_of_val(&value) as libc::socklen_t;
        // SAFETY: the descriptor is open, and the option has room for its value.
        let result = unsafe {
            libc::getsockopt(
                stream.as_raw_fd(),
                level,
                name,
                (&raw mut value).cast(),
                &raw mut length,
            )
        };
        assert_eq!(result, 0, "{}", io::Error::last_os_error());
        value
    }

    #[tokio::test]
    async fn a_side_without_a_sign_of_life_is_gone_after_2_minutes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let stream = TcpStream::connect(address).await.unwrap();
        assert_eq!(option(&stream, libc::SOL_SOCKET, libc::SO_KEEPALIVE), 0);
        set_keepalive(&stream).unwrap();
        assert_eq!(option(&stream, libc::SOL_SOCKET, libc::SO_KEEPALIVE), 1);
        let of_tcp = |name| option(&stream, libc::IPPROTO_TCP, name);
        let first = of_tcp(libc::TCP_KEEPIDLE);
        assert_eq!(first, 60);
        let interval = of_tcp(libc::TCP_KEEPINTVL);
        assert_eq!(first + interval * of_tcp(libc::TCP_KEEPCNT), 120);
    }
}
