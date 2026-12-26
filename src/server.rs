//! The listener and the connections of clients.

use std::{convert::Infallible, io, net::SocketAddr, sync::Arc, time::Duration};

use hyper::{server::conn::http1, service::service_fn};
use hyper_util::{rt::TokioIo, server::graceful::GracefulShutdown};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::oneshot,
    task::{JoinHandle, spawn_blocking},
    time::sleep,
};

use crate::{Clock, config::Config, handler::Handler, store::Store, token::Token};

/// How long to leave the listener alone when it gives no connection, such as
/// when the process has no file descriptor left.
const ACCEPT_PAUSE: Duration = Duration::from_millis(100);

/// A forebay that listens.
pub struct Server {
    address: SocketAddr,
    handler: Arc<Handler>,
    store: Store,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

/// Reads the token of a purge if `config` names its file, opens the store in
/// the directory of `config`, then listens on its address and answers requests
/// by it, in the background. The time of day comes from `clock`. An error says
/// what could not be done.
pub async fn start(config: Config, clock: Clock) -> io::Result<Server> {
    let purge_token = config
        .purge
        .map(|purge| Token::load(&purge.token_file))
        .transpose()?;
    let now = clock();
    let cache = config.cache;
    let store = spawn_blocking(move || Store::open(&cache.dir, cache.size, now))
        .await
        .unwrap_or_else(|error| Err(io::Error::other(error)))?;
    let listener = TcpListener::bind(config.listen).await.map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("cannot listen on {}: {error}", config.listen),
        )
    })?;
    let address = listener.local_addr()?;
    let handler = Arc::new(Handler::new(
        config.routes,
        purge_token,
        store.clone(),
        clock,
    ));
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(serve(listener, handler.clone(), stopped));
    Ok(Server {
        address,
        handler,
        store,
        stop,
        task,
    })
}

impl Server {
    /// The address it listens on, with the port that it got where the
    /// configuration asks for port 0.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// How many fetches run. One runs until its object is in the store, or
    /// until it is known that there will be none. A request for its key joins
    /// it until then. One that a purge cut off does not count.
    pub fn running_fetches(&self) -> usize {
        self.handler.running_fetches()
    }

    /// Stops listening, and returns when the requests in progress have
    /// finished and another forebay can start on the directory. An object whose
    /// body has ended is stored by then. A removal of objects that makes room
    /// is over too, which [`running_fetches`](Self::running_fetches) does not
    /// show. It waits for no other fetch, and one that still runs stores
    /// nothing any more.
    pub async fn shutdown(self) {
        let _ = self.stop.send(());
        let _ = self.task.await;
        self.store.close().await;
    }
}

async fn serve(listener: TcpListener, handler: Arc<Handler>, mut stopped: oneshot::Receiver<()>) {
    let connections = GracefulShutdown::new();
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            _ = &mut stopped => break,
        };
        match accepted {
            Ok((stream, _)) => serve_connection(stream, handler.clone(), &connections),
            Err(error) => {
                tracing::error!("cannot accept a connection: {error}");
                sleep(ACCEPT_PAUSE).await;
            }
        }
    }
    drop(listener);
    connections.shutdown().await;
}

fn serve_connection(stream: TcpStream, handler: Arc<Handler>, connections: &GracefulShutdown) {
    let _ = stream.set_nodelay(true);
    let service = service_fn(move |request| {
        let handler = handler.clone();
        async move { Ok::<_, Infallible>(handler.handle(request).await) }
    });
    let connection = http1::Builder::new().serve_connection(TokioIo::new(stream), service);
    tokio::spawn(connections.watch(connection));
}
