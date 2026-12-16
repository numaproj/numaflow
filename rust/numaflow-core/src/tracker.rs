//! Tracker is added because when we do data forwarding in [MonoVertex](crate::monovertex::forwarder) or
//! in [Pipeline](crate::pipeline::forwarder), immaterial whether we are in source, UDF, or Sink, we
//! have to track whether the message has completely moved to the next vertex (N+1)th before we can
//! mark that message as done in the Nth vertex. When the [crate::message::AckHandle] is dropped,
//! [crate::pipeline::isb::reader] call [Tracker::delete] to mark that message as done.
//!
//! Items tracked by the tracker and uses [Offset] as the key.
//!   - The oldest Watermark is tracked

use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

use crate::Result;
use crate::error::Error;
use crate::message::{Message, Offset};

/// TrackerEntry represents the state of a tracked message.
#[derive(Debug)]
struct TrackerEntry {
    /// Watermark for the message
    watermark: Option<DateTime<Utc>>,
    /// EventTime for the message
    event_time: DateTime<Utc>,
}

/// TrackerState holds the mutable state of the tracker.
struct TrackerState {
    /// entries organized by (buffer, partition), each has its own BTreeMap of offsets.
    /// The buffer is part of the key because a vertex with several ingress edges reads
    /// one buffer per edge for the same partition, and their sequences overlap.
    entries: HashMap<(&'static str, u16), BTreeMap<Offset, TrackerEntry>>,
}

impl Drop for TrackerState {
    fn drop(&mut self) {
        let total_entries: usize = self.entries.values().map(|value| value.len()).sum();
        if total_entries > 0 {
            error!(
                total_entries,
                "TrackerState dropped with {} unacknowledged messages still tracked", total_entries
            );
        }
    }
}

/// Idle head WMB offset of every (from vertex, partition) the reader consumes; None means it is
/// not idle.
type IdleOffsets = HashMap<(&'static str, u16), Option<i64>>;

/// TrackerHandle provides an interface to interact with the Tracker.
/// It allows inserting, updating, deleting, and discarding tracked messages.
#[derive(Clone)]
pub(crate) struct Tracker {
    state: Arc<RwLock<TrackerState>>,
    /// tracks whether each (from vertex, partition) the reader consumes is idle (its buffer read
    /// nothing). If it's set to none, it means it is not idle. Keyed by the edge as well as the
    /// partition, because every edge into a partition has its own buffer.
    idle_offset_map: Arc<RwLock<IdleOffsets>>,
    processed_msg_count: Arc<AtomicUsize>,
}

impl Tracker {
    /// Creates a new TrackerHandle instance.
    pub(crate) fn new(cln_token: CancellationToken) -> Self {
        let processed_msg_count = Arc::new(AtomicUsize::new(0));

        let state = Arc::new(RwLock::new(TrackerState {
            entries: HashMap::new(),
        }));

        let idle_offset_map = Arc::new(RwLock::new(HashMap::new()));
        let tracker = Self {
            state,
            idle_offset_map,
            processed_msg_count: Arc::clone(&processed_msg_count),
        };

        // spawn a task to log the number of processed messages every second, cln_token is used to
        // stop the task when the tracker is dropped.
        tokio::spawn({
            let processed_msg_count = Arc::clone(&processed_msg_count);
            async move {
                Self::log_processed_msg_count(processed_msg_count, cln_token).await;
            }
        });

        tracker
    }

    /// Logs the number of processed messages every second.
    async fn log_processed_msg_count(
        processed_msg_count: Arc<AtomicUsize>,
        cln_token: CancellationToken,
    ) {
        let mut ticker = tokio::time::interval(tokio::time::Duration::from_secs(1));
        loop {
            tokio::select! {
                _ = cln_token.cancelled() => {
                    break;
                }
                _ = ticker.tick() => {
                    let processed = processed_msg_count.swap(0, Ordering::Relaxed);
                    info!(?processed, "Processed messages per second");
                }
            }
        }
    }

    /// Inserts a new message into the Tracker with the given offset.
    ///
    /// Returns `Err(Error::DuplicateInflight)` if the offset is already being tracked for this
    /// partition. Callers use this to detect intra-pod redeliveries and drop them before they
    /// reach downstream components like UDFs or sinks.
    pub(crate) async fn insert(&self, message: &Message) -> Result<()> {
        let offset = message.offset.clone();
        let partition = (offset.stream(), offset.partition_idx());
        let mut state = self.state.write().await;
        let partition_entries = state.entries.entry(partition).or_default();
        if partition_entries.contains_key(&offset) {
            return Err(Error::DuplicateInflight(offset.to_string()));
        }
        partition_entries.insert(
            offset,
            TrackerEntry {
                watermark: message.watermark,
                event_time: message.event_time,
            },
        );
        Ok(())
    }

    /// Deletes a message from the Tracker with the given offset.
    pub(crate) async fn delete(&self, offset: &Offset) -> Result<()> {
        let partition = (offset.stream(), offset.partition_idx());
        let mut state = self.state.write().await;
        let Some(partition_entries) = state.entries.get_mut(&partition) else {
            return Ok(());
        };
        if partition_entries.remove(offset).is_some() {
            self.processed_msg_count.fetch_add(1, Ordering::Relaxed);
        }

        Ok(())
    }

    /// Checks if the Tracker is empty. Used for testing to make sure all messages are acknowledged.
    #[cfg(test)]
    pub(crate) async fn is_empty(&self) -> Result<bool> {
        let state = self.state.read().await;
        Ok(state.entries.values().all(|partition| partition.is_empty()))
    }

    /// Returns the lowest watermark among all the tracked offsets.
    pub(crate) async fn lowest_watermark(&self) -> Result<DateTime<Utc>> {
        let state = self.state.read().await;
        // Get the lowest watermark across all partitions
        let watermark = state
            .entries
            .values()
            .filter_map(|partition_entries| {
                partition_entries
                    .first_key_value()
                    .and_then(|(_, entry)| entry.watermark)
            })
            .min();
        Ok(watermark.unwrap_or(DateTime::from_timestamp_millis(-1).unwrap()))
    }

    /// Returns the lowest event_time among all the tracked offsets.
    pub(crate) async fn lowest_event_time(&self) -> Result<DateTime<Utc>> {
        let state = self.state.read().await;
        // Get the lowest event_time across all partitions
        let event_time = state
            .entries
            .values()
            .flat_map(|partition_entries| partition_entries.values())
            .map(|entry| entry.event_time)
            .min();
        Ok(event_time.unwrap_or(DateTime::from_timestamp_millis(-1).unwrap()))
    }

    /// Sets the idle status of the tracker. Setting idle offset to None means the partition is not
    /// idling. This offset is the Head WMB offset which is used for "optimistic locking" on the idle
    /// status and Head WMB. Bear in mind that the watermark itself is not stored because the Watermark
    /// can monotonically increase for the same Head MWB offset.
    pub(crate) async fn set_idle_offset(
        &self,
        from_vertex: &'static str,
        partition_idx: u16,
        idle_offset: Option<i64>,
    ) -> Result<()> {
        let mut idle_map = self.idle_offset_map.write().await;
        idle_map.insert((from_vertex, partition_idx), idle_offset);
        Ok(())
    }

    /// Gets the idle wmb status of the tracker. It returns a map of (from vertex, partition) to the
    /// idle offset. This idle offset is compared against the newly fetch Head WMB as part of the
    /// optimistic locking.
    pub(crate) async fn get_idle_offset(&self) -> Result<IdleOffsets> {
        let idle_map = self.idle_offset_map.read().await;
        Ok(idle_map.clone())
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use std::collections::HashMap;
    use std::sync::Arc;

    use super::*;
    use crate::message::StringOffset;
    use crate::message::{IntOffset, MessageID, Offset};

    #[tokio::test]
    async fn test_insert_delete() {
        let handle = Tracker::new(CancellationToken::new());
        let message = Message {
            typ: Default::default(),
            keys: Arc::from([]),
            tags: None,
            value: Bytes::from_static(b"test"),
            offset: Offset::String(StringOffset::new("offset1".to_string(), 0)),
            event_time: Default::default(),
            watermark: None,
            id: MessageID {
                vertex_name: "in".into(),
                offset: Bytes::from_static(b"offset1"),
                index: 1,
            },
            ..Default::default()
        };

        // Insert a new message
        handle.insert(&message).await.unwrap();

        handle.delete(&message.offset).await.unwrap();

        assert!(handle.is_empty().await.unwrap(), "Tracker should be empty");
    }

    #[tokio::test]
    async fn test_same_sequence_on_different_buffers_is_not_duplicate() {
        let handle = Tracker::new(CancellationToken::new());
        let message = |stream: &'static str| Message {
            offset: Offset::Int(IntOffset::with_stream(1, 0, stream)),
            ..Default::default()
        };
        let from_a = message("ns-pl-a-c-0");
        let from_b = message("ns-pl-b-c-0");

        handle.insert(&from_a).await.unwrap();
        handle.insert(&from_b).await.unwrap();
        assert!(matches!(
            handle.insert(&from_a).await,
            Err(Error::DuplicateInflight(_))
        ));

        handle.delete(&from_a.offset).await.unwrap();
        assert!(!handle.is_empty().await.unwrap());
        handle.delete(&from_b.offset).await.unwrap();
        assert!(handle.is_empty().await.unwrap());
    }

    #[tokio::test]
    async fn test_idle_status_tracking() {
        let handle = Tracker::new(CancellationToken::new());
        assert_eq!(handle.get_idle_offset().await.unwrap(), HashMap::new());

        handle.set_idle_offset("in", 0, Some(100)).await.unwrap();
        handle.set_idle_offset("in", 1, Some(200)).await.unwrap();
        handle.set_idle_offset("in", 2, None).await.unwrap();
        // a second edge into the same partition has its own idle state
        handle.set_idle_offset("other", 0, None).await.unwrap();

        let idle_offsets = handle.get_idle_offset().await.unwrap();
        assert_eq!(idle_offsets.get(&("in", 0)), Some(&Some(100)));
        assert_eq!(idle_offsets.get(&("in", 1)), Some(&Some(200)));
        assert_eq!(idle_offsets.get(&("in", 2)), Some(&None));
        assert_eq!(idle_offsets.get(&("other", 0)), Some(&None));

        handle.set_idle_offset("in", 0, None).await.unwrap();
        let idle_offsets = handle.get_idle_offset().await.unwrap();
        assert_eq!(idle_offsets.get(&("in", 0)), Some(&None));
        assert_eq!(idle_offsets.get(&("in", 1)), Some(&Some(200)));
        assert_eq!(idle_offsets.get(&("in", 2)), Some(&None));
    }

    #[tokio::test]
    async fn test_tracker_state_drop_with_unacknowledged_messages() {
        // This test verifies that dropping TrackerState with unacknowledged messages
        // logs an error. We can't easily assert on log output, but we can verify
        // the drop doesn't panic and the logic works correctly.
        let handle = Tracker::new(CancellationToken::new());

        let message1 = Message {
            typ: Default::default(),
            keys: Arc::from([]),
            tags: None,
            value: Bytes::from_static(b"test1"),
            offset: Offset::String(StringOffset::new("offset1".to_string(), 0)),
            event_time: Default::default(),
            watermark: None,
            id: MessageID {
                vertex_name: "in".into(),
                offset: Bytes::from_static(b"offset1"),
                index: 1,
            },
            ..Default::default()
        };

        let message2 = Message {
            typ: Default::default(),
            keys: Arc::from([]),
            tags: None,
            value: Bytes::from_static(b"test2"),
            offset: Offset::String(StringOffset::new("offset2".to_string(), 1)),
            event_time: Default::default(),
            watermark: None,
            id: MessageID {
                vertex_name: "in".into(),
                offset: Bytes::from_static(b"offset2"),
                index: 2,
            },
            ..Default::default()
        };

        // Insert messages but don't acknowledge them
        handle.insert(&message1).await.unwrap();
        handle.insert(&message2).await.unwrap();

        // Verify tracker is not empty
        assert!(!handle.is_empty().await.unwrap());

        // When handle is dropped, TrackerState's drop should log an error
        // about 2 unacknowledged messages
        drop(handle);
        // The error log will appear in test output if running with --nocapture
    }
}
