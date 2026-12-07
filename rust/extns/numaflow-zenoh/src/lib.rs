//! numaflow-zenoh — Zenoh source for Numaflow pipelines.
//!
//! Subscribes to a Zenoh key expression (e.g. `robot/sensor/**`) and feeds the
//! received samples into the pipeline. Zenoh is pure Rust, so unlike the ROS 2
//! source there is no feature flag gating the implementation: the subscriber is
//! always compiled.
//!
//! # Delivery guarantee
//!
//! Zenoh pub/sub has no acknowledgement or offset concept. This source provides
//! **at-most-once** delivery: messages are emitted exactly once per receipt,
//! nacks are no-ops, and messages published while the pod is down are lost.
//! If you need at-least-once delivery, bridge to a durable log (e.g. Kafka)
//! upstream and use the Kafka source instead.

pub mod source;

pub type Result<T> = core::result::Result<T, Error>;

#[derive(thiserror::Error, Debug)]
pub enum Error {
    /// Invalid Zenoh configuration (bad mode or endpoint value).
    #[error("Zenoh configuration error: {0}")]
    Config(String),

    /// Error opening the Zenoh session (e.g. no reachable router in client mode).
    #[error("Failed to open Zenoh session: {0}")]
    Connect(String),

    /// Error declaring the subscriber for a key expression.
    #[error("Failed to subscribe to key expression '{key_expression}': {error}")]
    Subscribe {
        key_expression: String,
        error: String,
    },

    /// Non-retryable runtime error (e.g. the subscriber channel was closed
    /// because the session went away).
    #[error("Non-retryable Zenoh error: {0}")]
    NonRetryable(String),

    #[error("{0}")]
    Other(String),
}
