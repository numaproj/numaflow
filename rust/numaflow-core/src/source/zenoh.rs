//! Numaflow-core wiring for the Zenoh source.
//!
//! This module implements the three source traits:
//! - [`SourceReader`] — reads a batch of messages from the Zenoh key expression.
//! - [`SourceAcker`] — ack/nack are no-ops (Zenoh pub/sub has no acknowledgement).
//! - [`LagReader`]   — pending is `None` (Zenoh does not expose an offset concept).

use std::sync::Arc;

use numaflow_zenoh::source::{ZenohMessage, ZenohSource, ZenohSourceConfig};
use tokio_util::sync::CancellationToken;

use crate::config::{get_vertex_name, get_vertex_replica};
use crate::error::Error;
use crate::message::{Message, MessageID, NackOffset, Offset, StringOffset};
use crate::metadata::Metadata;
use crate::source::{LagReader, SourceAcker, SourcePartitions, SourceReader};

// ---------------------------------------------------------------------------
// Constructor
// ---------------------------------------------------------------------------

pub(crate) async fn new_zenoh_source(
    config: ZenohSourceConfig,
    cancel_token: CancellationToken,
) -> crate::Result<ZenohSource> {
    Ok(ZenohSource::connect(config, cancel_token).await?)
}

// ---------------------------------------------------------------------------
// Message conversion
// ---------------------------------------------------------------------------

impl From<ZenohMessage> for Message {
    fn from(msg: ZenohMessage) -> Self {
        let offset = Offset::String(StringOffset::new(msg.offset.clone(), *get_vertex_replica()));
        Message {
            typ: Default::default(),
            keys: Arc::from(vec![]),
            tags: None,
            value: msg.payload,
            offset: offset.clone(),
            event_time: msg.event_time,
            watermark: None,
            id: MessageID {
                vertex_name: get_vertex_name().to_string().into(),
                offset: offset.to_string().into(),
                index: 0,
            },
            headers: Default::default(),
            metadata: Some(Arc::new(Metadata::default())),
            is_late: false,
            nack_options: None,
        }
    }
}

// ---------------------------------------------------------------------------
// Error mapping
// ---------------------------------------------------------------------------

impl From<numaflow_zenoh::Error> for Error {
    fn from(e: numaflow_zenoh::Error) -> Self {
        match e {
            numaflow_zenoh::Error::NonRetryable(msg) => Error::NonRetryable(msg),
            other => Error::Source(other.to_string()),
        }
    }
}

// ---------------------------------------------------------------------------
// Trait impls
// ---------------------------------------------------------------------------

impl SourceReader for ZenohSource {
    fn name(&self) -> &'static str {
        "Zenoh"
    }

    async fn read(&mut self) -> Option<crate::Result<Vec<Message>>> {
        match self.read_messages().await {
            Some(Ok(msgs)) => Some(Ok(msgs.into_iter().map(Message::from).collect())),
            Some(Err(e)) => Some(Err(e.into())),
            None => None,
        }
    }

    async fn partitions(&mut self) -> crate::Result<SourcePartitions> {
        // Zenoh pub/sub has no partition concept; expose one logical partition
        // per vertex replica, mirroring the NATS source.
        Ok(SourcePartitions::new(vec![*get_vertex_replica()], None))
    }
}

impl SourceAcker for ZenohSource {
    async fn ack(&mut self, _offsets: Vec<Offset>) -> crate::Result<()> {
        // Zenoh pub/sub does not support acknowledgement (at-most-once delivery).
        Ok(())
    }

    async fn nack(&mut self, _offsets: Vec<NackOffset>) -> crate::Result<()> {
        // Zenoh pub/sub does not support nack.
        Ok(())
    }
}

impl LagReader for ZenohSource {
    async fn pending(&mut self) -> crate::Result<Option<usize>> {
        // Zenoh does not expose an offset / pending-message count.
        Ok(None)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use chrono::Utc;
    use numaflow_zenoh::source::ZenohMessage;

    #[test]
    fn test_zenoh_message_to_numaflow_message() {
        let zenoh_msg = ZenohMessage {
            payload: Bytes::from("hello zenoh"),
            event_time: Utc::now(),
            offset: "1700000000:robot/lidar:42".to_string(),
        };

        let msg = Message::from(zenoh_msg);
        assert_eq!(msg.value, Bytes::from("hello zenoh"));
        assert!(msg.offset.to_string().contains("42"));
        assert!(msg.metadata.is_some());
    }

    #[test]
    fn test_zenoh_error_maps_to_non_retryable() {
        let e: Error = numaflow_zenoh::Error::NonRetryable("session gone".into()).into();
        assert!(matches!(e, Error::NonRetryable(_)));

        let other: Error = numaflow_zenoh::Error::Connect("refused".into()).into();
        assert!(matches!(other, Error::Source(_)));
    }
}
