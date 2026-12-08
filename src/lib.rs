//! Synchronize deterministic state machines across a cluster.
//!
//! The crate is organized into focused layers: state management, protocol
//! framing, transport adapters, and cluster coordination.

pub mod cluster;
pub mod protocol;
pub mod service;
pub mod state;
pub mod transport;

mod utils;

#[cfg(test)]
mod test_logs;

pub use cluster::peer_connections::PeerLinkStats;
pub use service::{
    ConfigError, LinkStats, SharedState, SharedStateConfig, SharedStateRecoverableConfig, SharedStateSettings,
};
