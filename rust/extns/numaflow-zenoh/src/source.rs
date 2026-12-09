//! Zenoh source implementation.
//!
//! Architecture: actor pattern mirroring `numaflow-ros2` / `numaflow-nats`.
//!
//! ```text
//!   ZenohSource (clone-able handle)
//!       |
//!       | mpsc channel (ZenohActorMessage)
//!       v
//!   ZenohActor (tokio task, owns the session + subscriber)
//!       |
//!       | RingChannel handler (drops oldest samples when full)
//!       v
//!   Zenoh network
//! ```
//!
//! The subscriber uses a [`zenoh::handlers::RingChannel`] so a slow reader
//! never blocks Zenoh's reception thread: when the channel is full the oldest
//! samples are dropped, which matches the at-most-once semantics of this
//! source.

use std::time::Duration;

use bytes::Bytes;
use chrono::Utc;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::{Error, Result};

/// Unix epoch at process start, in seconds. Used as the high-order component
/// of every offset so that offsets survive pod restarts without collision.
///
/// Format: `<start_epoch_secs>:<key_expr>:<local_seq>`
///
/// The JetStream dedup window is 2 minutes by default. After a restart the
/// new pod begins at seq=1 again, but the epoch component is different, so
/// `<new_epoch>:key:1` ≠ `<old_epoch>:key:1`.
static START_EPOCH_SECS: std::sync::OnceLock<u64> = std::sync::OnceLock::new();

fn start_epoch() -> u64 {
    *START_EPOCH_SECS.get_or_init(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
    })
}

// ---------------------------------------------------------------------------
// Public config
// ---------------------------------------------------------------------------

/// Configuration for a Zenoh source.
///
/// # Delivery guarantee
///
/// Zenoh pub/sub has no acknowledgement or offset concept. This source
/// provides **at-most-once** delivery:
///
/// - A message is emitted to the pipeline exactly once per receipt.
/// - If Numaflow nacks a batch (e.g. a failed downstream write or shutdown),
///   the nack is a no-op — those messages are **not** replayed.
/// - There is no persistent queue; messages that arrive while the pod is down
///   are lost.
///
/// If you need at-least-once delivery, run a durable bridge (e.g. a node that
/// writes to Kafka) and use the Kafka source instead.
#[derive(Debug, Clone)]
pub struct ZenohSourceConfig {
    /// Zenoh key expression to subscribe to, e.g. `robot/sensor/**`.
    ///
    /// Every subscriber receives every published sample matching the
    /// expression — there is no queue-group load-sharing. Running more than
    /// one replica duplicates all data. Set `scale.max: 1` in the pipeline
    /// vertex spec.
    pub key_expression: String,
    /// Zenoh connect endpoint of the router/peer to join, e.g.
    /// `tcp/localhost:7447`. Empty string means no explicit endpoint
    /// (multicast/gossip scouting only).
    pub endpoint: String,
    /// Role this node takes in the Zenoh topology: `client`, `peer` or
    /// `router`. Empty string keeps the Zenoh default (`peer`).
    pub mode: String,
    /// How long to wait for samples before returning an empty batch.
    pub read_timeout: Duration,
    /// Maximum number of samples to return per `read` call.
    pub batch_size: usize,
    /// Capacity of the ring channel between Zenoh's reception thread and this
    /// actor. When the actor is slower than the publisher, the oldest samples
    /// are dropped at this boundary. Increase it to absorb bursts. Default: 256.
    pub channel_capacity: usize,
}

// ---------------------------------------------------------------------------
// Message type
// ---------------------------------------------------------------------------

/// A single raw sample received from Zenoh.
#[derive(Debug)]
pub struct ZenohMessage {
    /// Serialised payload (`ZBytes` → raw bytes).
    pub payload: Bytes,
    /// Wall-clock time when the sample was received by Numaflow.
    pub event_time: chrono::DateTime<Utc>,
    /// A unique-enough offset string: `<epoch>:<key_expr>:<seq>`.
    /// `seq` increments per actor instance and is NOT globally unique across
    /// restarts — Numaflow uses it only for within-batch ordering.
    pub offset: String,
}

// ---------------------------------------------------------------------------
// Actor messages
// ---------------------------------------------------------------------------

#[allow(dead_code)]
pub(crate) enum ZenohActorMessage {
    Read {
        respond_to: oneshot::Sender<Option<Result<Vec<ZenohMessage>>>>,
    },
}

// ---------------------------------------------------------------------------
// Actor
// ---------------------------------------------------------------------------

mod actor_impl {
    use super::*;
    use zenoh::handlers::RingChannel;
    use zenoh::pubsub::Subscriber;
    use zenoh::sample::Sample;

    pub(super) struct ZenohActor {
        handler_rx: mpsc::Receiver<ZenohActorMessage>,
        cancel_token: CancellationToken,
        read_timeout: Duration,
        batch_size: usize,
        key_expression: String,
        /// The session must outlive the subscriber; dropping the actor
        /// undeclares the subscriber and closes the session.
        session: zenoh::Session,
        subscriber: Subscriber<zenoh::handlers::RingChannelHandler<Sample>>,
        /// Monotonically increasing sequence counter for offset strings.
        seq: u64,
    }

    impl ZenohActor {
        pub(super) async fn start(
            config: super::ZenohSourceConfig,
            handler_rx: mpsc::Receiver<ZenohActorMessage>,
            cancel_token: CancellationToken,
        ) -> Result<()> {
            // Build the Zenoh configuration. `Config` has no public fields, so
            // values are inserted through the JSON5 tree API.
            let mut zconfig = zenoh::Config::default();
            if !config.mode.is_empty() {
                zconfig
                    .insert_json5("mode", &format!("\"{}\"", config.mode))
                    .map_err(|e| Error::Config(format!("invalid mode '{}': {e}", config.mode)))?;
            }
            if !config.endpoint.is_empty() {
                zconfig
                    .insert_json5("connect/endpoints", &format!("[\"{}\"]", config.endpoint))
                    .map_err(|e| {
                        Error::Config(format!("invalid endpoint '{}': {e}", config.endpoint))
                    })?;
            }

            let session = zenoh::open(zconfig)
                .await
                .map_err(|e| Error::Connect(e.to_string()))?;

            let subscriber = session
                .declare_subscriber(config.key_expression.as_str())
                .with(RingChannel::new(config.channel_capacity))
                .await
                .map_err(|e| Error::Subscribe {
                    key_expression: config.key_expression.clone(),
                    error: e.to_string(),
                })?;

            tokio::spawn(async move {
                let actor = ZenohActor {
                    handler_rx,
                    cancel_token,
                    read_timeout: config.read_timeout,
                    batch_size: config.batch_size,
                    key_expression: config.key_expression,
                    session,
                    subscriber,
                    seq: 0,
                };
                tracing::info!(
                    key_expression = %actor.key_expression,
                    "Starting Zenoh source actor"
                );
                actor.run().await;
            });

            Ok(())
        }

        async fn run(mut self) {
            loop {
                tokio::select! {
                    biased;

                    _ = self.cancel_token.cancelled() => break,
                    msg = self.handler_rx.recv() => match msg {
                        Some(m) => self.handle_message(m).await,
                        None => break,
                    },
                }
            }

            // Explicitly close the session so the router/peers see a clean
            // disconnect instead of waiting for lease expiry.
            if let Err(e) = self.session.close().await {
                tracing::warn!(error = %e, "Error closing Zenoh session");
            }
        }

        async fn handle_message(&mut self, msg: ZenohActorMessage) {
            match msg {
                ZenohActorMessage::Read { respond_to } => {
                    let result = self.read_messages().await;
                    let _ = respond_to.send(result);
                }
            }
        }

        /// Read up to `batch_size` samples, waiting at most `read_timeout`.
        ///
        /// Returns `None` on cancellation (shutdown), `Some(Err(_))` when the
        /// subscriber channel dies (session closed) before any sample was
        /// collected, and `Some(Ok(msgs))` (possibly empty on timeout)
        /// otherwise.
        async fn read_messages(&mut self) -> Option<Result<Vec<ZenohMessage>>> {
            if self.cancel_token.is_cancelled() {
                return None;
            }

            let mut messages: Vec<ZenohMessage> = Vec::with_capacity(self.batch_size);
            let deadline = tokio::time::timeout(self.read_timeout, std::future::pending::<()>());
            tokio::pin!(deadline);

            loop {
                if messages.len() >= self.batch_size {
                    break;
                }

                tokio::select! {
                    biased;

                    _ = self.cancel_token.cancelled() => {
                        return None;
                    }

                    _ = &mut deadline => {
                        break;
                    }

                    sample = self.subscriber.recv_async() => {
                        match sample {
                            Ok(sample) => {
                                self.seq += 1;
                                let key = sample.key_expr().to_string();
                                let offset = format!(
                                    "{}:{}:{}",
                                    start_epoch(),
                                    key,
                                    self.seq
                                );
                                messages.push(ZenohMessage {
                                    payload: Bytes::copy_from_slice(&sample.payload().to_bytes()),
                                    event_time: Utc::now(),
                                    offset,
                                });
                            }
                            Err(e) => {
                                // The channel is closed only when the session
                                // went away — nothing will ever arrive again.
                                if messages.is_empty() {
                                    return Some(Err(Error::NonRetryable(format!(
                                        "Zenoh subscriber for '{}' terminated: {e}",
                                        self.key_expression
                                    ))));
                                }
                                // Deliver what we already collected.
                                break;
                            }
                        }
                    }
                }
            }

            tracing::debug!(
                key_expression = %self.key_expression,
                sample_count = messages.len(),
                "Read samples from Zenoh"
            );
            Some(Ok(messages))
        }
    }
}

// ---------------------------------------------------------------------------
// Public handle
// ---------------------------------------------------------------------------

/// A clone-able handle to the Zenoh source actor.
#[derive(Clone, Debug)]
pub struct ZenohSource {
    actor_tx: mpsc::Sender<ZenohActorMessage>,
    cancel_token: CancellationToken,
}

#[cfg(test)]
impl ZenohSource {
    /// Test-only constructor that lets tests inject a custom sender, so they
    /// can simulate a dead actor without opening a real Zenoh session.
    pub(crate) fn from_sender(tx: mpsc::Sender<ZenohActorMessage>) -> Self {
        Self {
            actor_tx: tx,
            cancel_token: CancellationToken::new(),
        }
    }
}

impl ZenohSource {
    /// Open a Zenoh session and start the subscriber actor.
    pub async fn connect(
        config: ZenohSourceConfig,
        cancel_token: CancellationToken,
    ) -> Result<Self> {
        let (tx, rx) = mpsc::channel(10);
        actor_impl::ZenohActor::start(config, rx, cancel_token.clone()).await?;
        Ok(Self {
            actor_tx: tx,
            cancel_token,
        })
    }

    /// Read the next batch of messages.
    ///
    /// Returns `None` when the source has been cancelled, `Some(Err(_))` on a
    /// non-retryable error, and `Some(Ok(msgs))` (possibly empty) otherwise.
    pub async fn read_messages(&self) -> Option<Result<Vec<ZenohMessage>>> {
        // Check the token directly: after cancellation the actor task exits
        // and closes its channel, which would otherwise surface as an error.
        if self.cancel_token.is_cancelled() {
            return None;
        }
        let (tx, rx) = oneshot::channel();
        let _ = self
            .actor_tx
            .send(ZenohActorMessage::Read { respond_to: tx })
            .await;
        rx.await
            .unwrap_or_else(|_| Some(Err(Error::Other("Zenoh actor task terminated".into()))))
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    // -----------------------------------------------------------------------
    // Offline tests (no Zenoh network required)
    // -----------------------------------------------------------------------

    /// Config carries the user settings through unchanged.
    #[test]
    fn zenoh_source_config_debug_prints() {
        let cfg = ZenohSourceConfig {
            key_expression: "robot/sensor/**".into(),
            endpoint: "tcp/localhost:7447".into(),
            mode: "client".into(),
            read_timeout: Duration::from_millis(500),
            batch_size: 100,
            channel_capacity: 256,
        };
        let dbg = format!("{cfg:?}");
        assert!(dbg.contains("robot/sensor/**"));
        assert!(dbg.contains("tcp/localhost:7447"));
        assert!(dbg.contains("100"));
    }

    /// Error messages carry the context strings through.
    #[test]
    fn error_variants_carry_context() {
        let cfg_err = Error::Config("invalid mode".into());
        assert!(cfg_err.to_string().contains("invalid mode"));

        let conn_err = Error::Connect("connection refused".into());
        assert!(conn_err.to_string().contains("connection refused"));

        let sub_err = Error::Subscribe {
            key_expression: "robot/**".into(),
            error: "bad keyexpr".into(),
        };
        let sub_msg = sub_err.to_string();
        assert!(sub_msg.contains("robot/**"));
        assert!(sub_msg.contains("bad keyexpr"));

        let nr_err = Error::NonRetryable("session gone".into());
        assert!(nr_err.to_string().contains("session gone"));
    }

    /// `ZenohMessage` fields round-trip correctly.
    #[test]
    fn zenoh_message_fields_are_preserved() {
        let now = chrono::Utc::now();
        let msg = ZenohMessage {
            payload: Bytes::from_static(b"sensor_data"),
            event_time: now,
            offset: "1700000000:robot/lidar:17".to_string(),
        };
        assert_eq!(msg.payload, Bytes::from_static(b"sensor_data"));
        assert_eq!(msg.offset, "1700000000:robot/lidar:17");
        assert_eq!(msg.event_time, now);
    }

    /// When the actor task is dropped (channel closed), `read_messages`
    /// returns `Some(Err("Actor task terminated"))`.
    // Zenoh's internal runtime does not support the current-thread scheduler.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn read_messages_returns_error_when_actor_is_gone() {
        let (tx, rx) = mpsc::channel::<ZenohActorMessage>(1);
        drop(rx); // actor is gone
        let source = ZenohSource::from_sender(tx);

        let result = source.read_messages().await;
        match result {
            Some(Err(Error::Other(msg))) => {
                assert!(msg.contains("terminated"), "unexpected msg: {msg}");
            }
            other => panic!("Expected Some(Err(Other(...))), got {other:?}"),
        }
    }

    /// Opening a session with an unreachable endpoint in client mode fails
    /// cleanly with `Error::Connect` instead of hanging forever.
    // Zenoh's internal runtime does not support the current-thread scheduler.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn connect_to_unreachable_router_fails_cleanly() {
        let config = ZenohSourceConfig {
            key_expression: "test/zenoh/**".into(),
            // Nothing listens on this port; client mode exits on failure.
            endpoint: "tcp/127.0.0.1:1".into(),
            mode: "client".into(),
            read_timeout: Duration::from_millis(100),
            batch_size: 10,
            channel_capacity: 16,
        };
        let result = ZenohSource::connect(config, CancellationToken::new()).await;
        match result {
            Err(Error::Connect(_)) => {}
            other => panic!("Expected Error::Connect, got {other:?}"),
        }
    }

    // -----------------------------------------------------------------------
    // Loopback integration test — requires TCP on 127.0.0.1
    // -----------------------------------------------------------------------

    /// Run with: `cargo test -p numaflow-zenoh --features zenoh-tests`
    ///
    /// Starts a listening peer session plus a connecting source session in
    /// the same process, publishes three samples and reads them back.
    #[cfg(feature = "zenoh-tests")]
    // Zenoh's internal runtime does not support the current-thread scheduler.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_zenoh_source_read_integration() {
        const LISTEN_PORT: u16 = 17447;

        // The "publisher" side: a peer that listens on loopback.
        let mut pub_config = zenoh::Config::default();
        pub_config
            .insert_json5(
                "listen/endpoints",
                &format!("[\"tcp/127.0.0.1:{LISTEN_PORT}\"]"),
            )
            .expect("listen endpoint must be valid");
        let pub_session = zenoh::open(pub_config)
            .await
            .expect("publisher session opens");

        let config = ZenohSourceConfig {
            key_expression: "numaflow/zenoh_test/**".into(),
            endpoint: format!("tcp/127.0.0.1:{LISTEN_PORT}"),
            mode: "client".into(),
            read_timeout: Duration::from_secs(5),
            batch_size: 10,
            channel_capacity: 64,
        };

        let source = ZenohSource::connect(config, CancellationToken::new())
            .await
            .expect("connect should succeed with a listener on loopback");

        // Give the subscriber a moment to propagate its declaration.
        tokio::time::sleep(Duration::from_millis(500)).await;

        for i in 0..3u32 {
            pub_session
                .put("numaflow/zenoh_test/topic", format!("hello {i}"))
                .await
                .expect("put should succeed");
        }

        let messages = source.read_messages().await.unwrap().unwrap();
        assert_eq!(messages.len(), 3, "expected all three samples");
        let joined: Vec<String> = messages
            .iter()
            .map(|m| String::from_utf8_lossy(&m.payload).into_owned())
            .collect();
        assert!(joined.contains(&"hello 0".to_string()));
        assert!(joined.contains(&"hello 2".to_string()));
        for msg in &messages {
            assert!(!msg.payload.is_empty(), "payload should not be empty");
            assert!(
                msg.offset.contains("numaflow/zenoh_test/topic"),
                "offset should contain the key expression, got {}",
                msg.offset
            );
        }

        pub_session.close().await.expect("publisher closes cleanly");
    }

    /// Reading with no publishers returns an empty batch after the timeout
    /// (peer mode, offline — no router needed).
    // Zenoh's internal runtime does not support the current-thread scheduler.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn read_returns_empty_batch_when_no_publishers() {
        let config = ZenohSourceConfig {
            key_expression: "numaflow/zenoh_quiet/**".into(),
            endpoint: String::new(), // scouting only
            mode: "peer".into(),
            read_timeout: Duration::from_millis(200),
            batch_size: 10,
            channel_capacity: 16,
        };

        let source = ZenohSource::connect(config, CancellationToken::new())
            .await
            .expect("peer-mode session opens offline");

        let messages = source.read_messages().await.unwrap().unwrap();
        assert!(messages.is_empty(), "no publishers → no samples");
    }

    /// Cancellation makes `read_messages` return `None`.
    // Zenoh's internal runtime does not support the current-thread scheduler.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn cancelled_source_returns_none() {
        let config = ZenohSourceConfig {
            key_expression: "numaflow/zenoh_cancel/**".into(),
            endpoint: String::new(),
            mode: "peer".into(),
            read_timeout: Duration::from_secs(30),
            batch_size: 10,
            channel_capacity: 16,
        };

        let cancel_token = CancellationToken::new();
        let source = ZenohSource::connect(config, cancel_token.clone())
            .await
            .expect("peer-mode session opens offline");

        cancel_token.cancel();
        // The actor exits its run loop; the next read either observes the
        // cancellation directly or finds the channel closed.
        let result = tokio::time::timeout(Duration::from_secs(5), source.read_messages())
            .await
            .expect("read should not hang after cancellation");
        assert!(
            result.is_none(),
            "cancelled source returns None, got {result:?}"
        );
    }
}
