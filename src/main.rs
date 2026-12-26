use clap::Parser;

/// A caching reverse proxy.
#[derive(Parser)]
#[command(version)]
struct Options {}

fn main() {
    Options::parse();
}
