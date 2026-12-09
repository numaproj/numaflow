//! Message is the message read from the source or ISB and is passed around till it is forwarded to
//! the next vertex or the sink. The moment the message is read, it is inserted into the [crate::tracker]
//! and an ack task is spawned (for ISB we have an additional work-in-progress loop). This spawned task
//! is responsible for sending the ack/nak to the source once the [Message] has completed its life-cycle
//! (successfully processed (can include dropped) - ack, or failed - nack).
//! The spawned task exposes an [AckHandle] which implements [Drop] trait. As the message is processed,
//! and cloned (e.g., flat-map), the reference counted Handle will keep track and eventually will be
//! dropped once the all the copies of [Message] are dropped. This trigger the final ack/nak.
//!
//! [MessageHandle] is a wrapper around [Message] that holds the [AckHandle]. It should be explicitly
//! marked as success after processing via [MessageHandle::mark_success], so that it can be acked.
//! By default, it will be nacked if not marked as success.
//!
//! ## Macros
//! - [mark_success!] - Marks a single [MessageHandle] as success (consumes the handle).
//! - [mark_success_batch!] - Marks a batch of [MessageHandle]s as success (consumes the batch).
//! - [mark_failed!] - Marks a single [MessageHandle] as failed with a reason (consumes the handle).

/// Marks a single [MessageHandle] as success (consumes the handle).
///
/// # Example
/// ```ignore
/// mark_success!(message_handle);
/// ```
#[macro_export]
macro_rules! mark_success {
    ($msg:expr) => {{
        $msg.mark_success();
    }};
}

/// Marks a single [MessageHandle] as failed (consumes the handle), recording the failure reason.
///
/// # Example
/// ```ignore
/// mark_failed!(message_handle, error);
/// ```
#[macro_export]
macro_rules! mark_failed {
    ($msg:expr, $err:expr, $opt:expr) => {{
        $msg.mark_failed($err, $opt);
    }};
}

/// Marks a batch of [MessageHandle]s as success (consumes the batch).
///
/// # Example
/// ```ignore
/// mark_success_batch!(message_handles);
/// ```
#[macro_export]
macro_rules! mark_success_batch {
    ($batch:expr) => {{
        for msg in $batch {
            msg.mark_success();
        }
    }};
}

/// Marks a batch of [MessageHandle]s as failed (consumes the batch), recording the failure reason.
/// Also used for nacking messages using the nack options provided. Nack options provided should be
/// a vector of same length as the batch of messages.
///
/// # Example
/// ```ignore
/// mark_failed_batch!(message_handles, error);
/// ```
#[macro_export]
macro_rules! mark_failed_batch {
    ($batch:expr, $err:expr) => {{
        for msg in $batch {
            msg.mark_failed($err, None);
        }
    }};
}

use crate::Error;
use crate::metadata::Metadata;
use crate::shared::grpc::{prost_timestamp_from_utc, utc_from_timestamp};
use bytes::{Bytes, BytesMut};
use chrono::{DateTime, Utc};
use prost::Message as ProtoMessage;
use serde::{Deserialize, Serialize};
use std::cmp::{Ordering, PartialEq};
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;
use tokio::sync::oneshot;
use tracing::{error, warn};

const DROP: &str = "U+005C__DROP__";
const NACK: &str = "U+005C__NACK__";
const FAIL: &str = "U+005C__FAIL__";

/// The message that is passed from the source to the sink.
/// NOTE: It is cheap to clone.
#[derive(Debug, Clone)]
pub(crate) struct Message {
    /// Type of the message that flows through the ISB.
    pub(crate) typ: MessageType,
    /// keys of the message
    pub(crate) keys: Arc<[String]>,
    /// tags of the message
    pub(crate) tags: Option<Arc<[String]>>,
    /// actual payload of the message
    pub(crate) value: Bytes,
    /// offset of the message, it is optional because offset is only
    /// available when we read the message, and we don't persist the
    /// offset in the ISB.
    pub(crate) offset: Offset,
    /// event time of the message
    pub(crate) event_time: DateTime<Utc>,
    /// watermark of the message
    pub(crate) watermark: Option<DateTime<Utc>>,
    /// id of the message
    pub(crate) id: MessageID,
    /// headers of the message
    pub(crate) headers: Arc<HashMap<String, String>>,
    /// Additional metadata that could be passed per message between the vertices.
    pub(crate) metadata: Option<Arc<Metadata>>,
    /// is_late is used to indicate if the message is a late data. Late data is data that arrives
    /// after the watermark has passed. This is set only at source.
    pub(crate) is_late: bool,
    /// Nack options are boxed so they do not inflate every Message on the hot
    /// path, since they are only populated on the (rare) nack path.
    pub(crate) nack_options: Option<Box<NackOptions>>,
}

/// AckHandle is used to send the ack/nak to the source. It uses a reference count to track
/// the number of active references. When dropped, it sends NAK if ref_count != 0 (not all
/// references were marked as success), or ACK if ref_count == 0 (all references were marked
/// as success). If [MessageHandle::mark_failed] was called, the failure reason is logged at
/// NAK time.
#[derive(Debug)]
struct AckHandle {
    sender: Option<oneshot::Sender<ReadAck>>,
    /// Reference count to track active references. Starts at 1 when created.
    /// Incremented when cloned (via MessageHandle::clone or with_message), decremented when
    /// mark_success is called. On drop: NAK if ref_count != 0, ACK if ref_count == 0.
    ref_count: AtomicUsize,
    /// Set by mark_failed to record why the message is being nacked.
    /// Uses OnceLock to capture only the first failure reason without locking overhead.
    failure_reason: OnceLock<String>,
    /// Tracing span covering the full message lifecycle (created in source, dropped on ack).
    /// Uses OnceLock since the span is set exactly once after construction; subsequent calls
    /// to `set_pipeline_span` are no-ops.
    pipeline_span: OnceLock<tracing::Span>,
    // options for nacking
    nack_options: OnceLock<NackOptions>,
}

impl AckHandle {
    fn new(sender: oneshot::Sender<ReadAck>) -> Self {
        Self {
            sender: Some(sender),
            ref_count: AtomicUsize::new(1),
            failure_reason: OnceLock::new(),
            pipeline_span: OnceLock::new(),
            nack_options: OnceLock::new(),
        }
    }

    /// Store the local `vertex.process` tracing span so it is dropped when this AckHandle is
    /// dropped. The span covers the message lifecycle owned by this AckHandle; each topology
    /// decides where that lifecycle starts and ends.
    pub(crate) fn set_pipeline_span(&self, span: tracing::Span) {
        if span.is_disabled() {
            return;
        }

        let _ = self.pipeline_span.set(span);
    }
}

impl Drop for AckHandle {
    fn drop(&mut self) {
        if let Some(sender) = self.sender.take() {
            // NAK if ref_count is not 0 (meaning not all references were marked as success)
            let ack = if self.ref_count.load(std::sync::atomic::Ordering::Relaxed) != 0 {
                if let Some(reason) = self.failure_reason.get() {
                    error!(reason = reason.as_str(), "received nack");
                }
                ReadAck::Nak(self.nack_options.get().cloned())
            } else {
                ReadAck::Ack
            };
            if sender.send(ack).is_err() {
                warn!(
                    "ack/nak receiver exited before receiving ack/nak; the listener task may have exited prematurely"
                );
            }
        }
    }
}

/// MessageHandle is the message read from the ISB/Source. MessageHandle should be explicitly marked as
/// success after processing via [MessageHandle::mark_success], so that it can be acked/nacked.
/// By default, it will be nacked if not marked as success.
///
/// MessageHandle implements Clone - when cloned, the reference count is incremented, so each
/// clone must be marked as success for the original message to be ACK'd.
#[derive(Debug)]
pub(crate) struct MessageHandle {
    pub(crate) message: Message,
    ack_handle: Arc<AckHandle>,
}

impl Clone for MessageHandle {
    fn clone(&self) -> Self {
        self.ack_handle
            .ref_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self {
            message: self.message.clone(),
            ack_handle: Arc::clone(&self.ack_handle),
        }
    }
}

impl MessageHandle {
    /// Creates a new MessageHandle with the given ack sender.
    /// The caller owns the corresponding receiver and awaits it to know when to ack/nak upstream.
    pub(crate) fn new(message: Message, ack_tx: oneshot::Sender<ReadAck>) -> Self {
        Self {
            message,
            ack_handle: Arc::new(AckHandle::new(ack_tx)),
        }
    }

    /// Mark the message as successfully processed (consumes the handle).
    /// This decrements the reference count. When all references are marked as success
    /// (ref_count reaches 0), the message will be ACK'd when the AckHandle is dropped.
    pub(crate) fn mark_success(self) {
        self.ack_handle
            .ref_count
            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Mark the message as failed (consumes the handle), recording the reason it will be nacked.
    /// ref_count is not decremented, so the message will be NAK'd when the AckHandle is dropped.
    /// The error is logged at NAK time.
    pub(crate) fn mark_failed(self, reason: impl fmt::Display, nack_option: Option<NackOptions>) {
        let _ = self.ack_handle.failure_reason.set(reason.to_string());
        if let Some(opt) = nack_option {
            let _ = self.ack_handle.nack_options.set(opt);
        }
    }

    /// Creates a new MessageHandle with a different message but sharing this handle's ack tracking.
    /// The ref_count is incremented so both handles must be marked as success for ACK.
    /// Use this when fanning out one input message into multiple downstream messages (e.g., map).
    pub(crate) fn with_message(&self, message: Message) -> Self {
        self.ack_handle
            .ref_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self {
            message,
            ack_handle: Arc::clone(&self.ack_handle),
        }
    }

    /// Get a reference to the inner message.
    pub(crate) fn message(&self) -> &Message {
        &self.message
    }

    /// Get a mutable reference to the inner message.
    pub(crate) fn message_mut(&mut self) -> &mut Message {
        &mut self.message
    }

    /// Store the per-message platform tracing span so its lifetime follows this message handle.
    pub(crate) fn set_pipeline_span(&self, span: tracing::Span) {
        self.ack_handle.set_pipeline_span(span);
    }
}

/// Converts a [Message] into a [MessageHandle] without ack tracking.
/// This is used for newly created messages (e.g., reduce output, watermark messages)
/// that don't need to be acked back to a source.
/// The ack handle is a no-op - mark_success() and drop will have no effect.
impl From<Message> for MessageHandle {
    fn from(message: Message) -> Self {
        Self {
            message,
            ack_handle: Arc::new(AckHandle {
                sender: None,
                ref_count: AtomicUsize::new(0), // Already "success" state
                failure_reason: OnceLock::new(),
                pipeline_span: OnceLock::new(),
                nack_options: OnceLock::new(),
            }),
        }
    }
}

/// Type of the [Message].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) enum MessageType {
    /// the payload is Data
    #[default]
    Data,
    /// the payload is a control message.
    #[allow(clippy::upper_case_acronyms)]
    WMB,
}

impl fmt::Display for MessageType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MessageType::Data => write!(f, "Data"),
            MessageType::WMB => write!(f, "WMB"),
        }
    }
}

// proto enum is an i32 type and WMB is defined as enum in the proto.
impl From<i32> for MessageType {
    fn from(kind: i32) -> Self {
        match kind {
            0 => MessageType::Data,
            _ => MessageType::WMB,
        }
    }
}

impl From<MessageType> for i32 {
    fn from(kind: MessageType) -> Self {
        match kind {
            MessageType::Data => 0,
            MessageType::WMB => 1,
        }
    }
}

impl Default for Message {
    fn default() -> Self {
        Self {
            keys: Arc::new([]),
            tags: None,
            value: Bytes::new(),
            offset: Default::default(),
            event_time: Utc::now(),
            watermark: None,
            id: Default::default(),
            headers: Arc::new(HashMap::new()),
            metadata: None,
            typ: Default::default(),
            is_late: false,
            nack_options: None,
        }
    }
}

/// Offset of the message which will be used to acknowledge the message.
#[derive(Debug, Clone, Hash, Serialize, Deserialize, Eq, PartialEq)]
pub(crate) enum Offset {
    Int(IntOffset),
    String(StringOffset),
}

impl Offset {
    pub(crate) fn partition_idx(&self) -> u16 {
        match self {
            Offset::Int(offset) => offset.partition_idx,
            Offset::String(offset) => offset.partition_idx,
        }
    }

    /// ISB buffer the offset belongs to, empty if it is not an ISB offset.
    pub(crate) fn stream(&self) -> &'static str {
        match self {
            Offset::Int(offset) => offset.stream,
            Offset::String(_) => "",
        }
    }
}

impl fmt::Display for Offset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Offset::Int(offset) => write!(f, "{offset}"),
            Offset::String(offset) => write!(f, "{offset}"),
        }
    }
}

impl PartialOrd for Offset {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Offset {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Offset::Int(a), Offset::Int(b)) => a.cmp(b),
            (Offset::String(a), Offset::String(b)) => a.cmp(b),
            _ => Ordering::Equal,
        }
    }
}

impl Default for Offset {
    fn default() -> Self {
        Offset::Int(Default::default())
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct NackOffset {
    pub(crate) offset: Offset,
    pub(crate) option: Option<NackOptions>,
}

impl Message {
    // Check if the message should be dropped.
    pub(crate) fn dropped(&self) -> bool {
        self.tags
            .as_ref()
            .is_some_and(|tags| tags.contains(&DROP.to_string()))
    }

    // Check if the message should be nacked.
    pub(crate) fn nacked(&self) -> bool {
        self.tags
            .as_ref()
            .is_some_and(|tags| tags.contains(&NACK.to_string()))
    }

    pub(crate) fn failed(&self) -> bool {
        self.tags
            .as_ref()
            .is_some_and(|tags| tags.contains(&FAIL.to_string()))
    }

    pub(crate) fn strip_tracing_udf(&mut self) {
        if let Some(ref mut metadata) = self.metadata {
            Arc::make_mut(metadata)
                .sys_metadata
                .remove(crate::shared::otel::TRACING_UDF_METADATA_KEY);
        }
    }

    pub(crate) fn inject_tracing_udf(&mut self, cx: &opentelemetry::Context) {
        if let Some(ref mut metadata) = self.metadata {
            crate::shared::otel::inject_context_into_metadata(
                Arc::make_mut(metadata),
                crate::shared::otel::TRACING_UDF_METADATA_KEY,
                cx,
            );
        }
    }

    /// Records the sink retry attempt count so user-defined sinks can observe it.
    /// Metadata is created if it is absent.
    pub(crate) fn set_sink_retry_count(&mut self, count: u64) {
        let metadata = self
            .metadata
            .get_or_insert_with(|| Arc::new(crate::metadata::Metadata::default()));
        Arc::make_mut(metadata).set_sink_retry_count(count);
    }
}

/// IntOffset is integer based offset enum type.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash, Default)]
pub(crate) struct IntOffset {
    pub(crate) offset: i64,
    pub(crate) partition_idx: u16,
    /// Name of the ISB buffer the offset belongs to (empty when not read from an ISB).
    /// Sequences are only unique within one buffer, and a vertex with several ingress edges
    /// reads several buffers for the same partition, so the buffer is part of the identity.
    #[serde(skip)]
    pub(crate) stream: &'static str,
}

impl IntOffset {
    pub(crate) fn new(seq: i64, partition_idx: u16) -> Self {
        Self {
            offset: seq,
            partition_idx,
            stream: "",
        }
    }

    pub(crate) fn with_stream(seq: i64, partition_idx: u16, stream: &'static str) -> Self {
        Self {
            offset: seq,
            partition_idx,
            stream,
        }
    }
}

impl PartialOrd for IntOffset {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for IntOffset {
    fn cmp(&self, other: &Self) -> Ordering {
        self.offset.cmp(&other.offset)
    }
}

impl fmt::Display for IntOffset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.offset, self.partition_idx)
    }
}

/// StringOffset is string based offset enum type.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub(crate) struct StringOffset {
    /// offset could be a complex base64 string.
    pub(crate) offset: Bytes,
    pub(crate) partition_idx: u16,
}

impl StringOffset {
    pub fn new(seq: String, partition_idx: u16) -> Self {
        Self {
            offset: seq.into(),
            partition_idx,
        }
    }
}

impl PartialOrd for StringOffset {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for StringOffset {
    fn cmp(&self, other: &Self) -> Ordering {
        self.offset.cmp(&other.offset)
    }
}

impl fmt::Display for StringOffset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}-{}",
            std::str::from_utf8(&self.offset).expect("it should be valid utf-8"),
            self.partition_idx
        )
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct NackOptions {
    // Delay in milliseconds
    pub(crate) delay: Option<u64>,
    // Number of max redeliveries that are intended to be made
    pub(crate) max_deliveries: Option<u32>,
    // Human-readable reason for nacking this message
    pub(crate) reason: Option<String>,
    // Generic values passed as nack options
    pub(crate) nack_map: HashMap<String, String>,
}

impl From<NackOptions> for numaflow_pb::common::nack_options::NackOptions {
    fn from(value: NackOptions) -> Self {
        Self {
            reason: value.reason,
            max_deliveries: value.max_deliveries,
            delay: value.delay,
            nack_map: value.nack_map,
        }
    }
}

impl From<numaflow_pb::common::nack_options::NackOptions> for NackOptions {
    fn from(value: numaflow_pb::common::nack_options::NackOptions) -> Self {
        Self {
            reason: value.reason,
            max_deliveries: value.max_deliveries,
            delay: value.delay,
            nack_map: value.nack_map,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) enum ReadAck {
    /// Message was successfully processed.
    Ack,
    /// Message will not be processed now and processing can move onto the next message, NAK’d message will be retried.
    Nak(Option<NackOptions>),
}

/// Message ID which is used to uniquely identify a message. It cheap to clone this.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub(crate) struct MessageID {
    /// name of the vertex which is processing the message
    pub(crate) vertex_name: Bytes,
    pub(crate) offset: Bytes,
    /// Index is used to identify the index of the message in case of flatmap.
    pub(crate) index: i32,
}

impl Default for MessageID {
    fn default() -> Self {
        Self {
            vertex_name: Bytes::new(),
            offset: Bytes::new(),
            index: 0,
        }
    }
}

impl From<numaflow_pb::objects::isb::MessageId> for MessageID {
    fn from(id: numaflow_pb::objects::isb::MessageId) -> Self {
        Self {
            vertex_name: id.vertex_name.into(),
            offset: id.offset.into(),
            index: id.index,
        }
    }
}

impl From<MessageID> for numaflow_pb::objects::isb::MessageId {
    fn from(id: MessageID) -> Self {
        Self {
            vertex_name: String::from_utf8_lossy(&id.vertex_name).to_string(),
            offset: String::from_utf8_lossy(&id.offset).to_string(),
            index: id.index,
        }
    }
}
impl fmt::Display for MessageID {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}-{}-{}",
            std::str::from_utf8(&self.vertex_name).expect("it should be valid utf-8"),
            std::str::from_utf8(&self.offset).expect("it should be valid utf-8"),
            self.index
        )
    }
}

impl TryFrom<Message> for Bytes {
    type Error = Error;

    fn try_from(value: Message) -> Result<Self, Self::Error> {
        let b: BytesMut = value.try_into()?;
        Ok(b.freeze())
    }
}

impl TryFrom<Message> for BytesMut {
    type Error = Error;

    fn try_from(message: Message) -> Result<Self, Self::Error> {
        let proto_message = numaflow_pb::objects::isb::Message {
            header: Some(numaflow_pb::objects::isb::Header {
                message_info: Some(numaflow_pb::objects::isb::MessageInfo {
                    event_time: Some(prost_timestamp_from_utc(message.event_time)),
                    is_late: message.is_late,
                }),
                kind: message.typ.into(),
                id: Some(message.id.into()),
                keys: message.keys.to_vec(),
                headers: Arc::unwrap_or_clone(message.headers),
                metadata: message.metadata.map(|m| {
                    // When writing to JetStream, we set previous_vertex to current vertex name
                    // so that the next vertex knows who sent the message
                    let mut m = Arc::unwrap_or_clone(m);
                    m.previous_vertex = crate::config::get_vertex_name().to_string();
                    m.into()
                }),
            }),
            body: Some(numaflow_pb::objects::isb::Body {
                payload: message.value.to_vec(),
            }),
        };

        let mut buf = BytesMut::with_capacity(proto_message.encoded_len());
        proto_message
            .encode(&mut buf)
            .map_err(|e| Error::Proto(e.to_string()))?;
        Ok(buf)
    }
}

/// Decode an ISB protobuf [`numaflow_pb::objects::isb::Message`] into a core [`Message`],
/// assigning the given broker offset.
///
/// Shared by JetStream and in-memory ISB readers to keep field mapping in sync.
/// Callers that need to transform the payload (e.g. decompress) should do so on the
/// proto before calling this helper. [`watermark`](Message::watermark) and
/// [`tags`](Message::tags) are always `None` on decode (matching JetStream).
pub(crate) fn message_from_isb_proto(
    proto: numaflow_pb::objects::isb::Message,
    offset: Offset,
) -> Result<Message, Error> {
    let header = proto
        .header
        .ok_or_else(|| Error::Proto("Missing header".to_string()))?;
    let body = proto
        .body
        .ok_or_else(|| Error::Proto("Missing body".to_string()))?;
    let message_info = header
        .message_info
        .ok_or_else(|| Error::Proto("Missing message_info".to_string()))?;

    Ok(Message {
        typ: header.kind.into(),
        keys: Arc::from(header.keys.into_boxed_slice()),
        tags: None,
        value: body.payload.into(),
        offset,
        event_time: message_info
            .event_time
            .map(utc_from_timestamp)
            .ok_or_else(|| Error::Proto("Missing event_time".to_string()))?,
        id: header.id.map(MessageID::from).unwrap_or_default(),
        headers: Arc::new(header.headers),
        watermark: None,
        metadata: header.metadata.map(|m| Arc::new(Metadata::from(m))),
        is_late: message_info.is_late,
        nack_options: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Result;
    use chrono::TimeZone;
    use numaflow_pb::objects::isb::{
        Body, Header, Message as ProtoMessage, MessageId, MessageInfo,
    };

    #[test]
    fn test_offset_display() {
        let offset = Offset::String(StringOffset {
            offset: "123".to_string().into(),
            partition_idx: 1,
        });
        assert_eq!(format!("{}", offset), "123-1");
    }

    #[test]
    fn test_message_id_display() {
        let message_id = MessageID {
            vertex_name: "vertex".to_string().into(),
            offset: "123".to_string().into(),
            index: 0,
        };
        assert_eq!(format!("{}", message_id), "vertex-123-0");
    }

    #[test]
    fn test_message_to_vec_u8() {
        let message = Message {
            typ: Default::default(),
            keys: Arc::from(vec!["key1".to_string()]),
            tags: None,
            value: vec![1, 2, 3].into(),
            offset: Offset::String(StringOffset {
                offset: "123".to_string().into(),
                partition_idx: 0,
            }),
            event_time: Utc.timestamp_opt(1627846261, 0).unwrap(),
            watermark: None,
            id: MessageID {
                vertex_name: "vertex".to_string().into(),
                offset: "123".to_string().into(),
                index: 0,
            },
            ..Default::default()
        };

        let result: Result<BytesMut> = message.clone().try_into();
        assert!(result.is_ok());

        let proto_message = ProtoMessage {
            header: Some(Header {
                message_info: Some(MessageInfo {
                    event_time: Some(prost_timestamp_from_utc(message.event_time)),
                    is_late: false,
                }),
                kind: numaflow_pb::objects::isb::MessageKind::Data as i32,
                id: Some(message.id.into()),
                keys: message.keys.to_vec(),
                headers: Arc::unwrap_or_clone(message.headers),
                metadata: message.metadata.map(|m| Arc::unwrap_or_clone(m).into()),
            }),
            body: Some(Body {
                payload: message.value.clone().into(),
            }),
        };

        let mut buf = Vec::new();
        prost::Message::encode(&proto_message, &mut buf).unwrap();
        assert_eq!(result.unwrap(), buf);
    }

    #[test]
    fn test_message_id_from_proto() {
        let proto_id = MessageId {
            vertex_name: "vertex".to_string(),
            offset: "123".to_string(),
            index: 0,
        };
        let message_id: MessageID = proto_id.into();
        assert_eq!(message_id.vertex_name, "vertex");
        assert_eq!(message_id.offset, "123");
        assert_eq!(message_id.index, 0);
    }

    #[test]
    fn test_message_id_to_proto() {
        let message_id = MessageID {
            vertex_name: "vertex".to_string().into(),
            offset: "123".to_string().into(),
            index: 0,
        };
        let proto_id: MessageId = message_id.into();
        assert_eq!(proto_id.vertex_name, "vertex");
        assert_eq!(proto_id.offset, "123");
        assert_eq!(proto_id.index, 0);
    }

    #[test]
    fn test_offset_cases() {
        let int_offset = IntOffset::new(42, 1);
        assert_eq!(int_offset.offset, 42);
        assert_eq!(int_offset.partition_idx, 1);
        assert_eq!(format!("{}", int_offset), "42-1");

        let string_offset = StringOffset::new("42".to_string(), 1);
        assert_eq!(string_offset.offset, "42");
        assert_eq!(string_offset.partition_idx, 1);
        assert_eq!(format!("{}", string_offset), "42-1");

        let offset_int = Offset::Int(int_offset);
        assert_eq!(format!("{}", offset_int), "42-1");

        let offset_string = Offset::String(string_offset);
        assert_eq!(format!("{}", offset_string), "42-1");
    }

    #[tokio::test]
    async fn test_read_message_nack_by_default() {
        // When MessageHandle is dropped without calling mark_success, it should NAK
        let message = Message::default();
        let (ack_tx, ack_rx) = oneshot::channel();
        let read_message = MessageHandle::new(message, ack_tx);

        // Drop the MessageHandle without calling mark_success
        drop(read_message);

        // Should receive NAK
        let result = ack_rx.await.unwrap();
        assert_eq!(result, ReadAck::Nak(None));
    }

    #[tokio::test]
    async fn test_read_message_ack_on_mark_success() {
        // When mark_success is called, it should ACK
        let message = Message::default();
        let (ack_tx, ack_rx) = oneshot::channel();
        let read_message = MessageHandle::new(message, ack_tx);

        // Mark as success (consumes the handle)
        read_message.mark_success();

        // Should receive ACK
        let result = ack_rx.await.unwrap();
        assert_eq!(result, ReadAck::Ack);
    }

    #[tokio::test]
    async fn test_read_message_clone_all_success() {
        // When cloning, all clones must be marked as success for ACK
        let message = Message::default();
        let (ack_tx, ack_rx) = oneshot::channel();
        let read_message = MessageHandle::new(message, ack_tx);

        // Clone (simulating message split in map/transformer)
        let cloned = read_message.clone();

        // Mark both as success (each call consumes the handle)
        read_message.mark_success();
        cloned.mark_success();

        // Should receive ACK since all were marked as success
        let result = ack_rx.await.unwrap();
        assert_eq!(result, ReadAck::Ack);
    }

    #[tokio::test]
    async fn test_read_message_clone_partial_success() {
        // When only some clones are marked as success, it should NAK
        let message = Message::default();
        let (ack_tx, ack_rx) = oneshot::channel();
        let read_message = MessageHandle::new(message, ack_tx);

        // Clone
        let _cloned = read_message.clone();

        // Only mark the original as success (consumes it), not the clone
        read_message.mark_success();
        // Explicitly drop the clone before awaiting — _cloned must be dropped to
        // trigger the NAK send, otherwise awaiting the channel would deadlock.
        drop(_cloned);

        // Should receive NAK since not all were marked as success
        let result = ack_rx.await.unwrap();
        assert_eq!(result, ReadAck::Nak(None));
    }

    #[tokio::test]
    async fn test_mark_failed_with_nack_options() {
        // mark_failed with Some(options) must surface those options in the NAK.
        let (ack_tx, ack_rx) = oneshot::channel();
        let read_message = MessageHandle::new(Message::default(), ack_tx);

        let opts = NackOptions {
            delay: Some(5000),
            max_deliveries: Some(3),
            reason: Some("downstream unavailable".to_string()),
            nack_map: HashMap::new(),
        };
        read_message.mark_failed("nacked by udf", Some(opts.clone()));

        assert_eq!(ack_rx.await.unwrap(), ReadAck::Nak(Some(opts)));
    }

    #[tokio::test]
    async fn test_mark_failed_without_options_naks_with_none() {
        // mark_failed with None behaves like the implicit nack (no options).
        let (ack_tx, ack_rx) = oneshot::channel();
        let read_message = MessageHandle::new(Message::default(), ack_tx);

        read_message.mark_failed("infra error", None);

        assert_eq!(ack_rx.await.unwrap(), ReadAck::Nak(None));
    }

    #[tokio::test]
    async fn test_nack_options_some_wins_over_prior_none_on_shared_handle() {
        // On a shared AckHandle (fan-out), a no-option failure must not squat the slot and
        // block a later options-bearing failure from being recorded.
        let (ack_tx, ack_rx) = oneshot::channel();
        let read_message = MessageHandle::new(Message::default(), ack_tx);
        let cloned = read_message.clone();

        let opts = NackOptions {
            delay: Some(1000),
            max_deliveries: None,
            reason: Some("retry later".to_string()),
            nack_map: HashMap::new(),
        };
        read_message.mark_failed("no opts", None);
        cloned.mark_failed("with opts", Some(opts.clone()));

        assert_eq!(ack_rx.await.unwrap(), ReadAck::Nak(Some(opts)));
    }

    #[tokio::test]
    async fn test_fanout_nack_one_ref_failed_with_options() {
        // A fanned-out handle (map/transform) shares one AckHandle. If one downstream
        // ref is marked failed-with-options while the rest succeed, the shared handle
        // must NAK with those options.
        let (ack_tx, ack_rx) = oneshot::channel();
        let parent = MessageHandle::new(Message::default(), ack_tx);

        let child_a = parent.with_message(Message::default());
        let child_b = parent.with_message(Message::default());

        let opts = NackOptions {
            delay: Some(2000),
            max_deliveries: Some(3),
            reason: Some("downstream nack".to_string()),
            nack_map: HashMap::new(),
        };

        parent.mark_success();
        child_a.mark_success();
        child_b.mark_failed("message nacked", Some(opts.clone()));

        assert_eq!(ack_rx.await.unwrap(), ReadAck::Nak(Some(opts)));
    }

    #[test]
    fn test_message_nacked_tag_detection() {
        let mut message = Message::default();
        assert!(!message.nacked(), "default message must not be nacked");

        message.tags = Some(Arc::from(vec![NACK.to_string()]));
        assert!(message.nacked(), "message tagged NACK must be nacked");

        message.tags = Some(Arc::from(vec!["some-other-tag".to_string()]));
        assert!(!message.nacked(), "unrelated tags must not nack");
    }

    #[test]
    fn test_nack_options_pb_round_trip() {
        // Fully populated round-trips losslessly.
        let opts = NackOptions {
            delay: Some(7500),
            max_deliveries: Some(4),
            reason: Some("rate limited".to_string()),
            nack_map: HashMap::new(),
        };
        let pb: numaflow_pb::common::nack_options::NackOptions = opts.clone().into();
        assert_eq!(NackOptions::from(pb), opts);

        // Partially populated: unset fields stay None (proto3 `optional`), they must NOT
        // collapse to 0 / "" on the wire.
        let partial = NackOptions {
            delay: Some(2000),
            max_deliveries: None,
            reason: None,
            nack_map: HashMap::new(),
        };
        let pb: numaflow_pb::common::nack_options::NackOptions = partial.clone().into();
        assert_eq!(NackOptions::from(pb), partial);
    }

    fn message_with_metadata() -> Message {
        Message {
            metadata: Some(Arc::new(Metadata::default())),
            ..Default::default()
        }
    }

    #[test]
    fn strip_tracing_udf_removes_key() {
        use crate::metadata::KeyValueGroup;
        use crate::shared::otel::TRACING_UDF_METADATA_KEY;

        let mut msg = message_with_metadata();
        Arc::make_mut(msg.metadata.as_mut().unwrap())
            .sys_metadata
            .insert(
                TRACING_UDF_METADATA_KEY.to_string(),
                KeyValueGroup {
                    key_value: HashMap::new(),
                },
            );
        assert!(
            msg.metadata
                .as_ref()
                .unwrap()
                .sys_metadata
                .contains_key(TRACING_UDF_METADATA_KEY)
        );

        msg.strip_tracing_udf();

        assert!(
            !msg.metadata
                .as_ref()
                .unwrap()
                .sys_metadata
                .contains_key(TRACING_UDF_METADATA_KEY)
        );
    }

    #[test]
    fn strip_tracing_udf_noop_without_metadata() {
        let mut msg = Message::default();
        assert!(msg.metadata.is_none());
        msg.strip_tracing_udf();
        assert!(msg.metadata.is_none());
    }

    #[test]
    fn inject_tracing_udf_adds_key() {
        use crate::shared::otel::TRACING_UDF_METADATA_KEY;

        let mut msg = message_with_metadata();
        assert!(
            !msg.metadata
                .as_ref()
                .unwrap()
                .sys_metadata
                .contains_key(TRACING_UDF_METADATA_KEY)
        );

        let cx = opentelemetry::Context::new();
        msg.inject_tracing_udf(&cx);

        assert!(
            msg.metadata
                .as_ref()
                .unwrap()
                .sys_metadata
                .contains_key(TRACING_UDF_METADATA_KEY)
        );
    }

    #[test]
    fn set_sink_retry_count_preserves_existing_metadata() {
        use crate::metadata::{KeyValueGroup, RETRY_COUNT_KEY, SINK_METADATA_GROUP};

        let mut sys_metadata = HashMap::new();
        sys_metadata.insert(
            "existing-system-group".to_string(),
            KeyValueGroup {
                key_value: HashMap::from([("system-key".to_string(), Bytes::from("system-value"))]),
            },
        );

        let mut user_metadata = HashMap::new();
        user_metadata.insert(
            "existing-user-group".to_string(),
            KeyValueGroup {
                key_value: HashMap::from([("user-key".to_string(), Bytes::from("user-value"))]),
            },
        );

        let mut msg = Message {
            metadata: Some(Arc::new(Metadata {
                previous_vertex: "source".to_string(),
                sys_metadata,
                user_metadata,
            })),
            ..Default::default()
        };

        msg.set_sink_retry_count(2);

        let metadata = msg.metadata.as_ref().unwrap();
        assert_eq!(metadata.previous_vertex, "source");
        assert_eq!(
            metadata
                .sys_metadata
                .get("existing-system-group")
                .unwrap()
                .key_value
                .get("system-key")
                .unwrap(),
            &Bytes::from("system-value")
        );
        assert_eq!(
            metadata
                .user_metadata
                .get("existing-user-group")
                .unwrap()
                .key_value
                .get("user-key")
                .unwrap(),
            &Bytes::from("user-value")
        );
        assert_eq!(
            metadata
                .sys_metadata
                .get(SINK_METADATA_GROUP)
                .unwrap()
                .key_value
                .get(RETRY_COUNT_KEY)
                .unwrap(),
            &Bytes::from("2")
        );
    }
}
