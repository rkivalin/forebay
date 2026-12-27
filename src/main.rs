use std::{
    io::{self, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
    time::SystemTime,
};

use clap::Parser;
use forebay::{
    config::Config,
    server::{self, Server},
};
use tokio::{
    runtime::Runtime,
    signal::unix::{SignalKind, signal},
};

/// The version of this build: that of the release, such as `0.143`, which the
/// build is given as `FOREBAY_VERSION`, or the version in `Cargo.toml` for a
/// build without it.
const VERSION: &str = match option_env!("FOREBAY_VERSION") {
    Some(version) if !version.is_empty() => version,
    _ => env!("CARGO_PKG_VERSION"),
};

/// A caching reverse proxy.
#[derive(Parser)]
#[command(version = VERSION)]
struct Options {
    /// The configuration file.
    #[arg(long, value_name = "FILE", default_value = "/etc/forebay/forebay.toml")]
    config: PathBuf,
    /// Say whether forebay takes the configuration, and do nothing else.
    #[arg(long)]
    check: bool,
}

fn main() -> ExitCode {
    let options = Options::parse();
    tracing_subscriber::fmt()
        .with_writer(io::stderr)
        // Otherwise a failed write is told with `eprintln!`, which panics in
        // the middle of a response when standard error is what fails.
        .log_internal_errors(false)
        .init();
    let result = if options.check {
        server::check(&options.config)
    } else {
        let runtime = Runtime::new().expect("a runtime starts");
        let result = runtime.block_on(run(&options.config));
        // A name that is still being looked up does not hold up the exit.
        runtime.shutdown_background();
        result
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            // `eprintln!` panics when standard error cannot be written.
            let _ = writeln!(io::stderr(), "forebay: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run(path: &Path) -> io::Result<()> {
    let socket = server::socket_of_systemd()?;
    // Before the file is read, so that no change of it is missed.
    let mut hangup = signal(SignalKind::hangup())?;
    let config = Config::load(path).map_err(io::Error::other)?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let server = server::start(config, socket, Arc::new(SystemTime::now)).await?;
    loop {
        tokio::select! {
            _ = terminate.recv() => break,
            _ = interrupt.recv() => break,
            _ = hangup.recv() => reload(&server, path),
        }
    }
    server.shutdown().await;
    Ok(())
}

fn reload(server: &Server, path: &Path) {
    match server.reload(path) {
        Ok(()) => tracing::info!("took over {}", path.display()),
        Err(error) => tracing::error!("the configuration stays as it was: {error}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_build_without_a_version_has_that_of_the_package() {
        if option_env!("FOREBAY_VERSION").is_none_or(str::is_empty) {
            assert_eq!(VERSION, env!("CARGO_PKG_VERSION"));
        }
    }
}
