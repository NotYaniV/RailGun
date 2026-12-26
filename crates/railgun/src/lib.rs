//! Railgun: a thread-per-core HTTP reverse proxy.
#![forbid(unsafe_code)]

pub mod admin;
pub mod config;
pub mod conn;
pub mod cores;
pub mod h2;
pub mod listener;
pub mod metrics;
pub mod pool;
pub mod relay;
pub mod timer;
pub mod tls;
pub mod worker;
