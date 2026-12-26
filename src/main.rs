use std::{path::PathBuf, process::ExitCode};

use clap::Parser;
use forebay::config::Config;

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
    if let Err(error) = Config::load(&options.config) {
        eprintln!("forebay: {error}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
