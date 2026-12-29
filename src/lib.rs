//! A caching reverse proxy.

use std::{sync::Arc, time::SystemTime};

pub mod config;
mod fetch;
mod forms;
mod handler;
pub mod index;
pub mod policy;
mod probe;
pub mod route;
pub mod server;
pub mod store;
pub mod token;
mod unstored;
mod upstream;
mod websocket;

/// Gives the time of day. What depends on it asks this and nothing else.
pub type Clock = Arc<dyn Fn() -> SystemTime + Send + Sync>;
