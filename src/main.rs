use std::{
    io::{self, Write},
    path::PathBuf,
    process::ExitCode,
    sync::Arc,
    time::SystemTime,
};

use clap::Parser;
use forebay::{config::Config, server};
use tokio::{
    runtime::Runtime,
    signal::unix::{SignalKind, signal},
};

/// A caching reverse proxy.
#[derive(Parser)]
#[command(version)]
struct Options {
    /// The configuration file.
    #[arg(long, value_name = "FILE", default_value = "/etc/forebay/forebay.toml")]
    config: PathBuf,
}

fn main() -> ExitCode {
    let options = Options::parse();
    tracing_subscriber::fmt()
        .with_writer(io::stderr)
        // Otherwise a failed write is told with `eprintln!`, which panics in
        // the middle of a response when standard error is what fails.
        .log_internal_errors(false)
        .init();
    let runtime = Runtime::new().expect("a runtime starts");
    let result = runtime.block_on(run(options));
    // A name that is still being looked up does not hold up the exit.
    runtime.shutdown_background();
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            // `eprintln!` panics when standard error cannot be written.
            let _ = writeln!(io::stderr(), "forebay: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run(options: Options) -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load(&options.config)?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let server = server::start(config, Arc::new(SystemTime::now)).await?;
    tokio::select! {
        _ = terminate.recv() => {}
        _ = interrupt.recv() => {}
    }
    server.shutdown().await;
    Ok(())
}
