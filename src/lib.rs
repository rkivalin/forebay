//! A caching reverse proxy.

use std::{sync::Arc, time::SystemTime};

pub mod config;
pub mod encoder;
mod fetch;
mod forms;
mod handler;
pub mod index;
mod metrics;
pub mod policy;
mod probe;
pub mod quota;
mod resolver;
pub mod room;
pub mod route;
pub mod server;
pub mod store;
pub mod token;
mod trouble;
mod unstored;
mod upstream;
mod websocket;

/// The version of this build: that of the release, such as `0.143`, which the
/// build is given as `FOREBAY_VERSION`, or the version in `Cargo.toml` for a
/// build without it.
pub const VERSION: &str = match option_env!("FOREBAY_VERSION") {
    Some(version) if !version.is_empty() => version,
    _ => env!("CARGO_PKG_VERSION"),
};

/// Gives the time of day. What depends on it asks this and nothing else.
pub type Clock = Arc<dyn Fn() -> SystemTime + Send + Sync>;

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
