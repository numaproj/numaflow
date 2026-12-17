use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio::time::{Duration, Instant, sleep};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

use crate::config::pipeline::isb::{BufferFullStrategy, Stream};
use crate::config::pipeline::{ToVertexConfig, VertexType};
use crate::error::Error;
use crate::mark_success;
use crate::message::{Message, MessageHandle, Offset};
use crate::metrics::{
    MetricLabels, pipeline_drop_metric_labels, pipeline_metric_labels, pipeline_metrics,
    pipeline_partition_metric_labels,
};
use crate::pipeline::isb::dyn_adapter::ISBWriterRef;
use crate::pipeline::isb::error::ISBError;
use crate::pipeline::isb::{PendingWrite, WriteError, WriteResult};
use crate::shared::forward;
use crate::watermark::WatermarkHandle;
use crate::{Result, mark_failed};

const DEFAULT_RETRY_INTERVAL_MILLIS: u64 = 10;

/// Type alias for stream metric labels map
type StreamMetricLabelsMap = Arc<HashMap<&'static str, MetricLabels>>;

/// Result of a successful async write operation to a stream.
/// Contains the pending write (boxed future) that needs to be awaited.
struct PendingWriteResult {
    stream: Stream,
    paf: PendingWrite,
    write_start: Instant,
}

/// Outcome of a single `write_to_stream` call.
enum WriteOutcome {
    /// Write succeeded; contains the PAF to resolve.
    Success(PendingWriteResult),
    /// Message intentionally dropped via DiscardLatest strategy. Source should ACK.
    Dropped,
    /// CancellationToken fired during retry. Source must NAK so the message is redelivered.
    Cancelled,
}

/// ISBWriteTask encapsulates all the context needed to execute a write operation per message.
/// Similar to MapUnaryTask, it spawns as a tokio task and calls mark_success() at the end.
struct ISBWriteTask {
    orchestrator: ISBWriterOrchestrator,
    /// Permit to achieve structured concurrency by ensuring we do not exceed the concurrency limit
    /// and all the tasks are cleaned up when the component is shutting down.
    permit: OwnedSemaphorePermit,
    msg_handle: MessageHandle,
    cln_token: CancellationToken,
}

impl ISBWriteTask {
    /// Spawns the ISB write task as a tokio task.
    /// The task will write the message to ISB, resolve PAFs, publish watermarks, and mark success.
    fn spawn(self) {
        tokio::spawn(async move {
            self.execute().await;
        });
    }

    /// Executes the ISB write operation.
    /// Flow: check dropped -> route and write -> resolve PAFs -> publish watermarks -> mark_success
    async fn execute(self) {
        // Hold the permit until the task completes
        let _permit = self.permit;

        let message = self.msg_handle.message().clone();

        // Handle dropped messages
        if message.dropped() {
            // Increment metric for user-initiated drops via DROP tag
            pipeline_metrics()
                .forwarder
                .udf_drop_total
                .get_or_create(pipeline_metric_labels(
                    self.orchestrator.vertex_type.as_str(),
                ))
                .inc();
            // Mark as success since dropped messages are intentionally dropped
            mark_success!(self.msg_handle);
            return;
        }

        if message.nacked() {
            // TODO: send nacked message metric
            mark_failed!(
                self.msg_handle,
                "message nacked",
                message.nack_options.map(|o| *o)
            );
            return;
        }

        // Route and write to appropriate streams
        let write_results = self
            .orchestrator
            .route_and_write_message(&message, self.cln_token.clone())
            .await;

        // Partition outcomes: cancellations must NAK, drops are intentional (ACK), successes proceed.
        let mut successes = vec![];
        let mut cancelled_count = 0usize;
        for outcome in write_results {
            match outcome {
                WriteOutcome::Success(paf) => successes.push(paf),
                WriteOutcome::Dropped => {}
                WriteOutcome::Cancelled => cancelled_count += 1,
            }
        }

        if cancelled_count > 0 {
            warn!(
                cancelled = cancelled_count,
                "Shutdown signal received during write retry, message will be NAK'd for redelivery"
            );
            mark_failed!(
                self.msg_handle,
                format!(
                    "Token cancelled during ISB write: {cancelled_count} write(s) did not complete"
                ),
                None
            );
            return;
        }

        let expected_writes = successes.len();

        // Resolve all PAFs
        let resolved_offsets = self
            .orchestrator
            .resolve_all_pafs(successes, &message, self.cln_token.clone())
            .await;

        // If any of the writes failed, NAK the message
        if resolved_offsets.len() != expected_writes {
            warn!(
                expected = expected_writes,
                actual = resolved_offsets.len(),
                "Some writes failed during PAF resolution, message will be NAK'd"
            );
            mark_failed!(
                self.msg_handle,
                format!(
                    "PAF resolution failed: {}/{} writes succeeded",
                    resolved_offsets.len(),
                    expected_writes
                ),
                None
            );
            return;
        }

        // Publish watermarks for successful writes
        self.orchestrator
            .clone()
            .publish_watermarks_for_offsets(resolved_offsets, &message)
            .await;

        // All PAFs resolved successfully, mark as success to ACK
        mark_success!(self.msg_handle);
    }
}

/// Components needed to create an ISBWriterOrchestrator.
pub(crate) struct ISBWriterOrchestratorComponents {
    pub config: Vec<ToVertexConfig>,
    pub writers: HashMap<&'static str, ISBWriterRef>,
    pub paf_concurrency: usize,
    pub watermark_handle: Option<WatermarkHandle>,
    pub vertex_type: VertexType,
}

/// ISBWriterOrchestrator orchestrates writing to multiple ISB streams.
/// It manages multiple ISBWriters (one per stream), handles message routing,
/// watermark publishing, and tracker operations.
#[derive(Clone)]
pub(crate) struct ISBWriterOrchestrator {
    config: Arc<Vec<ToVertexConfig>>,
    /// HashMap: stream_name -> ISBWriter
    writers: Arc<HashMap<&'static str, ISBWriterRef>>,
    watermark_handle: Option<WatermarkHandle>,
    sem: Arc<Semaphore>,
    paf_concurrency: usize,
    vertex_type: VertexType,
    /// Cached metric labels per stream to avoid repeated allocations
    /// HashMap: stream_name -> labels
    stream_metric_labels: StreamMetricLabelsMap,
}

impl ISBWriterOrchestrator {
    /// Creates a new ISBWriterOrchestrator from pre-created ISBWriters.
    /// The ISBWriters are created upstream and passed in, making this more testable
    /// and decoupled from ISB implementation details.
    pub(crate) fn new(components: ISBWriterOrchestratorComponents) -> Self {
        // Build metric labels for each stream once during initialization
        let mut stream_metric_labels = HashMap::new();
        for stream_name in components.writers.keys() {
            let labels =
                pipeline_partition_metric_labels(components.vertex_type.as_str(), stream_name);
            stream_metric_labels.insert(*stream_name, Arc::new(labels));
        }

        Self {
            config: Arc::new(components.config),
            writers: Arc::new(components.writers),
            watermark_handle: components.watermark_handle,
            sem: Arc::new(Semaphore::new(components.paf_concurrency)),
            paf_concurrency: components.paf_concurrency,
            vertex_type: components.vertex_type,
            stream_metric_labels: Arc::new(stream_metric_labels),
        }
    }

    /// Starts reading messages from the stream and writes them to Jetstream ISB.
    /// Each message is processed by spawning an ISBWriteTask that handles the full write flow:
    /// check dropped -> route and write -> resolve PAFs -> publish watermarks -> mark_success
    pub(crate) async fn streaming_write(
        self,
        messages_stream: ReceiverStream<MessageHandle>,
        cln_token: CancellationToken,
    ) -> Result<JoinHandle<Result<()>>> {
        let handle: JoinHandle<Result<()>> = tokio::spawn(async move {
            let mut messages_stream = messages_stream;

            while let Some(msg_handle) = messages_stream.next().await {
                // Acquire permit for structured concurrency
                let permit = match Arc::clone(&self.sem).acquire_owned().await {
                    Ok(permit) => permit,
                    Err(_) => {
                        error!("Failed to acquire semaphore permit");
                        cln_token.cancel();
                        return Err(Error::ISB(ISBError::Other(
                            "Failed to acquire semaphore permit".to_string(),
                        )));
                    }
                };

                // Spawn the write task
                ISBWriteTask {
                    orchestrator: self.clone(),
                    permit,
                    msg_handle,
                    cln_token: cln_token.clone(),
                }
                .spawn();
            }

            // Wait for all the write tasks to complete before returning
            self.wait_for_paf_resolvers().await?;

            Ok(())
        });
        Ok(handle)
    }

    /// Routes a message to appropriate streams and writes to each.
    /// Returns one `WriteOutcome` per matched downstream vertex.
    async fn route_and_write_message(
        &self,
        message: &Message,
        cln_token: CancellationToken,
    ) -> Vec<WriteOutcome> {
        let mut results = vec![];

        for vertex in &*self.config {
            // Check whether we need to write this message to downstream vertex
            if !forward::should_forward(message.tags.clone(), vertex.conditions.clone()) {
                continue;
            }

            // Determine target stream based on partitioning
            let stream = Self::determine_target_stream(message, vertex);

            // Write to the stream with retry logic
            results.push(
                self.write_to_stream(
                    message,
                    &stream,
                    vertex.writer_config.buffer_full_strategy.clone(),
                    cln_token.clone(),
                )
                .await,
            );
        }

        // Handle empty results (conditional forwarding not met or all writes failed)
        if results.is_empty() {
            debug!(
                tags = ?message.tags,
                "message will be dropped because conditional forwarding rules are not met or buffer is full"
            );
            self.publish_stream_drop_metric("n/a", "forwarding-rules-not-met", 0);
        }

        results
    }

    /// Determines the target stream for a message based on vertex configuration.
    /// When `ordered_processing_enabled` is true and the target vertex is Map or Sink,
    /// uses keys for shuffling to ensure messages with the same keys land on the same partition.
    fn determine_target_stream(message: &Message, vertex: &ToVertexConfig) -> Stream {
        // Determine the shuffle key based on vertex type and ordered processing setting
        let shuffle_key = match vertex.to_vertex_type {
            // For ReduceUDF, always use keys for shuffling (existing behavior)
            VertexType::ReduceUDF => message.keys.join(":"),
            // For Map/Sink/Source, use keys if ordered processing is enabled, otherwise use offset
            VertexType::MapUDF | VertexType::Sink | VertexType::Source => {
                if vertex.ordered_processing_enabled {
                    message.keys.join(":")
                } else {
                    String::from_utf8_lossy(&message.id.offset).to_string()
                }
            }
        };

        // Determine partition
        let partition = forward::determine_partition(shuffle_key, vertex.partitions);

        // Get the stream for this partition
        vertex
            .writer_config
            .streams
            .get(partition as usize)
            .expect("stream should be present")
            .clone()
    }

    /// Writes a message to a single stream with retry logic.
    /// Returns `WriteOutcome::Dropped` when DiscardLatest is configured and the buffer is full.
    /// Returns `WriteOutcome::Cancelled` when the cancellation token fires during a retry.
    /// On success, returns `WriteOutcome::Success` with the PAF that needs to be resolved.
    async fn write_to_stream(
        &self,
        message: &Message,
        stream: &Stream,
        buffer_full_strategy: BufferFullStrategy,
        cln_token: CancellationToken,
    ) -> WriteOutcome {
        let writer = self
            .writers
            .get(stream.name)
            .expect("writer should exist for stream");
        let write_start = Instant::now();
        let mut log_counter = 500u16;

        loop {
            // Use the trait's async_write method which returns immediately with a PAF
            match writer.async_write(message.clone()).await {
                Ok(paf) => {
                    return WriteOutcome::Success(PendingWriteResult {
                        stream: stream.clone(),
                        paf,
                        write_start,
                    });
                }
                Err(WriteError::BufferFull) => {
                    // Throttled logging for buffer full
                    if log_counter >= 500 {
                        warn!(stream = ?stream, "stream is full (throttled logging)");
                        log_counter = 0;
                    }
                    log_counter += 1;

                    // Handle buffer full based on strategy
                    match buffer_full_strategy {
                        BufferFullStrategy::DiscardLatest => {
                            self.publish_stream_drop_metric(
                                stream.name,
                                "buffer-full",
                                message.value.len(),
                            );
                            return WriteOutcome::Dropped;
                        }
                        BufferFullStrategy::RetryUntilSuccess => {
                            // Continue retrying
                        }
                    }
                }
                Err(WriteError::WriteFailed(e)) => {
                    // Write failed, continue retrying
                    error!(?e, "Publishing failed, retrying");
                }
            }

            if cln_token.is_cancelled() {
                error!("Shutdown signal received, exiting write loop");
                return WriteOutcome::Cancelled;
            }

            // Sleep to avoid busy looping
            sleep(Duration::from_millis(DEFAULT_RETRY_INTERVAL_MILLIS)).await;
        }
    }

    /// Waits for all PAF resolvers to complete.
    async fn wait_for_paf_resolvers(&self) -> Result<()> {
        let _ = Arc::clone(&self.sem)
            .acquire_many_owned(self.paf_concurrency as u32)
            .await
            .expect("Failed to acquire semaphore permit");
        Ok(())
    }

    /// Publishes drop metrics for a specific stream.
    fn publish_stream_drop_metric(&self, stream_name: &str, reason: &str, bytes: usize) {
        pipeline_metrics()
            .forwarder
            .drop_total
            .get_or_create(&pipeline_drop_metric_labels(
                self.vertex_type.as_str(),
                stream_name,
                reason,
            ))
            .inc();
        pipeline_metrics()
            .forwarder
            .drop_bytes_total
            .get_or_create(&pipeline_drop_metric_labels(
                self.vertex_type.as_str(),
                stream_name,
                reason,
            ))
            .inc_by(bytes as u64);
    }

    /// Publishes write metrics for a successful write.
    fn publish_write_metrics(
        &self,
        partition_name: &str,
        message: &Message,
        write_processing_start: Instant,
    ) {
        let labels = self
            .stream_metric_labels
            .get(partition_name)
            .expect("labels should exist for stream");

        pipeline_metrics()
            .forwarder
            .write_total
            .get_or_create(labels)
            .inc();
        pipeline_metrics()
            .forwarder
            .write_bytes_total
            .get_or_create(labels)
            .inc_by(message.value.len() as u64);
        pipeline_metrics()
            .forwarder
            .write_processing_time
            .get_or_create(labels)
            .observe(write_processing_start.elapsed().as_micros() as f64);

        // jetstream write time histogram metric
        pipeline_metrics()
            .jetstream_isb
            .write_time_total
            .get_or_create(&crate::metrics::jetstream_isb_metrics_labels(
                partition_name,
            ))
            .observe(write_processing_start.elapsed().as_micros() as f64);
        pipeline_metrics()
            .isb
            .write_time_total
            .get_or_create(&crate::metrics::jetstream_isb_metrics_labels(
                partition_name,
            ))
            .observe(write_processing_start.elapsed().as_micros() as f64);
    }

    /// Resolves all PAFs and returns the offsets for successful writes.
    async fn resolve_all_pafs(
        &self,
        write_results: Vec<PendingWriteResult>,
        message: &Message,
        cln_token: CancellationToken,
    ) -> Vec<(Stream, Offset)> {
        let mut offsets = Vec::new();

        for write_result in write_results {
            // The paf is a boxed future - await it directly
            let resolve_result = match write_result.paf.await {
                Ok(result) => Ok(result),
                Err(e) => {
                    error!(
                        ?e, stream = ?write_result.stream,
                        "Failed to resolve the future, trying write with retry",
                    );
                    Self::publish_paf_error_metrics(write_result.stream.name, &e);
                    // Fallback to write with retry loop
                    let writer = self
                        .writers
                        .get(write_result.stream.name)
                        .expect("writer should exist for stream");
                    self.write_with_retry(writer, message.clone(), cln_token.clone())
                        .await
                }
            };

            // Handle the resolve result
            if let Some(offset) =
                self.handle_paf_result(resolve_result, &write_result.stream, message)
            {
                // Publish write metrics for successful write
                self.publish_write_metrics(
                    write_result.stream.name,
                    message,
                    write_result.write_start,
                );
                offsets.push((write_result.stream.clone(), offset));
            }
        }

        offsets
    }

    /// Writes a message using the write method with retry logic.
    /// Retries until success or cancellation.
    async fn write_with_retry(
        &self,
        writer: &ISBWriterRef,
        message: Message,
        cln_token: CancellationToken,
    ) -> std::result::Result<WriteResult, WriteError> {
        loop {
            match writer.write(message.clone()).await {
                Ok(result) => return Ok(result),
                Err(WriteError::BufferFull) => {
                    // Buffer is full, wait and retry
                    debug!("Buffer full during write retry, waiting before next attempt");
                }
                Err(WriteError::WriteFailed(ref e)) => {
                    error!(?e, "Write failed during retry, will retry");
                }
            }

            if cln_token.is_cancelled() {
                return Err(WriteError::WriteFailed("Cancelled".to_string()));
            }

            // Sleep to avoid busy looping
            sleep(Duration::from_millis(DEFAULT_RETRY_INTERVAL_MILLIS)).await;
        }
    }

    /// Handles the result of a PAF resolution or write.
    /// Returns Some(offset) if successful, None if failed.
    /// Also handles duplicate detection and publishes appropriate metrics.
    fn handle_paf_result(
        &self,
        result: std::result::Result<WriteResult, WriteError>,
        stream: &Stream,
        message: &Message,
    ) -> Option<Offset> {
        match result {
            Ok(write_result) => {
                if write_result.is_duplicate {
                    warn!(
                        message_id = ?message.id,
                        stream = ?stream,
                        "Duplicate message detected"
                    );
                    self.publish_stream_drop_metric(
                        stream.name,
                        "duplicate-id",
                        message.value.len(),
                    );
                }
                Some(write_result.offset)
            }
            Err(e) => {
                error!(?e, stream = ?stream, "Write/resolve failed");
                self.publish_stream_drop_metric(stream.name, "write-failed", message.value.len());
                None
            }
        }
    }

    /// Publishes error metrics for PAF resolution failures.
    fn publish_paf_error_metrics(stream_name: &str, e: &WriteError) {
        let error_kind = match e {
            WriteError::BufferFull => "buffer_full",
            WriteError::WriteFailed(_) => "write_failed",
        };
        pipeline_metrics()
            .jetstream_isb
            .write_error_total
            .get_or_create(&crate::metrics::jetstream_isb_error_metrics_labels(
                stream_name,
                error_kind.to_string(),
            ))
            .inc();
        pipeline_metrics()
            .isb
            .write_error_total
            .get_or_create(&crate::metrics::jetstream_isb_error_metrics_labels(
                stream_name,
                error_kind.to_string(),
            ))
            .inc();
    }

    /// Publishes watermarks for all resolved offsets.
    async fn publish_watermarks_for_offsets(
        &mut self,
        offsets: Vec<(Stream, Offset)>,
        message: &Message,
    ) {
        let Some(watermark_handle) = self.watermark_handle.as_mut() else {
            return;
        };

        for (stream, offset) in offsets {
            match watermark_handle {
                WatermarkHandle::ISB(handle) => {
                    handle.publish_watermark(stream, offset).await;
                }
                WatermarkHandle::Source(handle) => {
                    let input_partition = match &message.offset {
                        Offset::Int(offset) => offset.partition_idx,
                        Offset::String(offset) => offset.partition_idx,
                    };
                    handle
                        .publish_source_isb_watermark(stream, offset, input_partition)
                        .await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::pipeline::isb::BufferWriterConfig;
    use crate::message::{IntOffset, Message, MessageHandle, MessageID, Offset, ReadAck};
    use crate::pipeline::isb::dyn_adapter::ISBWriterRef;
    use crate::pipeline::isb::jetstream::js_writer::JetStreamWriter;
    use async_nats::jetstream;
    use async_nats::jetstream::consumer::{self, Config, Consumer};
    use async_nats::jetstream::stream;
    use chrono::Utc;
    use numaflow_models::models::{ForwardConditions, TagConditions};
    use tokio::sync::mpsc;

    #[cfg(feature = "nats-tests")]
    #[tokio::test]
    async fn test_streaming_write() {
        let cln_token = CancellationToken::new();
        let js_url = "localhost:4222";
        // Create JetStream context
        let client = async_nats::connect(js_url).await.unwrap();
        let context = jetstream::new(client);

        let stream = Stream::new("test-streaming", "temp", 0);
        // Delete stream if it exists
        let _ = context.delete_stream(stream.name).await;
        let _stream = context
            .get_or_create_stream(stream::Config {
                name: stream.name.to_string(),
                subjects: vec![stream.name.to_string()],
                ..Default::default()
            })
            .await
            .unwrap();

        let _consumer = context
            .create_consumer_on_stream(
                Config {
                    name: Some(stream.name.to_string()),
                    ack_policy: consumer::AckPolicy::Explicit,
                    ..Default::default()
                },
                stream.name,
            )
            .await
            .unwrap();

        let writer_config = BufferWriterConfig {
            streams: vec![stream.clone()],
            ..Default::default()
        };

        // Create JetStreamWriter
        let mut writers = HashMap::new();
        writers.insert(
            stream.name,
            Arc::new(
                JetStreamWriter::new(
                    stream.clone(),
                    context.clone(),
                    writer_config.clone(),
                    None,
                    cln_token.clone(),
                )
                .await
                .unwrap(),
            ) as ISBWriterRef,
        );

        let writer_components: ISBWriterOrchestratorComponents = ISBWriterOrchestratorComponents {
            config: vec![ToVertexConfig {
                name: "test-vertex",
                partitions: 1,
                writer_config,
                conditions: None,
                to_vertex_type: VertexType::Sink,
                ordered_processing_enabled: false,
            }],
            writers,
            paf_concurrency: 100,
            watermark_handle: None,
            vertex_type: VertexType::Source,
        };
        let writer = ISBWriterOrchestrator::new(writer_components);

        let (tx, rx) = mpsc::channel(10);
        let messages_stream = ReceiverStream::new(rx);

        let write_handle = writer
            .streaming_write(messages_stream, cln_token.clone())
            .await
            .unwrap();

        let mut ack_rxs = vec![];
        // Send messages
        for i in 0..10 {
            let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
            let message = Message {
                typ: Default::default(),
                keys: Arc::from(vec![format!("key_{}", i)]),
                tags: None,
                value: format!("message {}", i).as_bytes().to_vec().into(),
                offset: Offset::Int(IntOffset::new(i, 0)),
                event_time: Utc::now(),
                watermark: None,
                id: MessageID {
                    vertex_name: "vertex".to_string().into(),
                    offset: format!("offset_{}", i).into(),
                    index: i as i32,
                },
                ..Default::default()
            };
            let read_message = MessageHandle::new(message, ack_tx);
            ack_rxs.push(ack_rx);
            tx.send(read_message).await.unwrap();
        }
        drop(tx);

        for ack_rx in ack_rxs {
            assert_eq!(ack_rx.await.unwrap(), ReadAck::Ack);
        }

        write_handle.await.unwrap().unwrap();
        context.delete_stream(stream.name).await.unwrap();
    }

    #[cfg(feature = "nats-tests")]
    #[tokio::test]
    async fn test_streaming_write_with_cancellation() {
        let js_url = "localhost:4222";
        // Create JetStream context
        let client = async_nats::connect(js_url).await.unwrap();
        let context = jetstream::new(client);
        let cln_token = CancellationToken::new();

        let stream = Stream::new("test-streaming-cancel", "temp", 0);
        // Delete stream if it exists
        let _ = context.delete_stream(stream.name).await;
        let _stream = context
            .get_or_create_stream(stream::Config {
                name: stream.name.to_string(),
                subjects: vec![stream.name.to_string()],
                ..Default::default()
            })
            .await
            .unwrap();

        let _consumer = context
            .create_consumer_on_stream(
                Config {
                    name: Some(stream.name.to_string()),
                    ack_policy: consumer::AckPolicy::Explicit,
                    ..Default::default()
                },
                stream.name,
            )
            .await
            .unwrap();

        let writer_config = BufferWriterConfig {
            streams: vec![stream.clone()],
            ..Default::default()
        };

        // Create JetStreamWriter
        let mut writers = HashMap::new();
        writers.insert(
            stream.name,
            Arc::new(
                JetStreamWriter::new(
                    stream.clone(),
                    context.clone(),
                    writer_config.clone(),
                    None,
                    cln_token.clone(),
                )
                .await
                .unwrap(),
            ) as ISBWriterRef,
        );

        // Wait until is_full flips to false — it is initialized to true and the
        // background task flips it after the first stream poll. Without this,
        // the orchestrator's retry-on-BufferFull races with cln_token.cancel().
        tokio::time::timeout(tokio::time::Duration::from_secs(2), async {
            while writers.get(stream.name).unwrap().is_full() {
                tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("timed out waiting for buffer to become available");

        let writer_components: ISBWriterOrchestratorComponents = ISBWriterOrchestratorComponents {
            config: vec![ToVertexConfig {
                name: "test-vertex",
                partitions: 1,
                writer_config,
                conditions: None,
                to_vertex_type: VertexType::Sink,
                ordered_processing_enabled: false,
            }],
            writers,
            paf_concurrency: 100,
            watermark_handle: None,
            vertex_type: VertexType::Source,
        };
        let writer = ISBWriterOrchestrator::new(writer_components);

        let (tx, rx) = mpsc::channel(10);
        let messages_stream = ReceiverStream::new(rx);

        let write_handle = writer
            .streaming_write(messages_stream, cln_token.clone())
            .await
            .unwrap();

        let mut ack_rxs = vec![];
        // Send some messages
        for i in 0..5 {
            let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
            let message = Message {
                typ: Default::default(),
                keys: Arc::from(vec![format!("key_{}", i)]),
                tags: None,
                value: format!("message {}", i).as_bytes().to_vec().into(),
                offset: Offset::Int(IntOffset::new(i, 0)),
                event_time: Utc::now(),
                watermark: None,
                id: MessageID {
                    vertex_name: "vertex".to_string().into(),
                    offset: format!("offset_{}", i).into(),
                    index: i as i32,
                },
                ..Default::default()
            };
            let read_message = MessageHandle::new(message, ack_tx);
            ack_rxs.push(ack_rx);
            tx.send(read_message).await.unwrap();
        }

        // Cancel after sending some messages
        cln_token.cancel();
        drop(tx);

        for ack_rx in ack_rxs {
            assert_eq!(ack_rx.await.unwrap(), ReadAck::Ack);
        }

        write_handle.await.unwrap().unwrap();
        context.delete_stream(stream.name).await.unwrap();
    }

    #[cfg(feature = "nats-tests")]
    #[tokio::test]
    async fn test_streaming_write_multiple_streams_vertices() {
        let js_url = "localhost:4222";
        let client = async_nats::connect(js_url).await.unwrap();
        let context = jetstream::new(client);
        let cln_token = CancellationToken::new();

        // Create multiple streams for different vertices
        let vertex1_streams = vec![
            Stream::new("test-multi-v1-0", "vertex1", 0),
            Stream::new("test-multi-v1-1", "vertex1", 1),
        ];
        let vertex2_streams = vec![Stream::new("test-multi-v2-0", "vertex2", 0)];
        let vertex3_streams = vec![Stream::new("test-multi-v3-0", "vertex3", 0)];

        let (_, _) = create_streams_and_consumers(&context, &vertex1_streams).await;
        let (_, _) = create_streams_and_consumers(&context, &vertex2_streams).await;
        let (_, _) = create_streams_and_consumers(&context, &vertex3_streams).await;

        let vertex1_writer_config = BufferWriterConfig {
            streams: vertex1_streams.clone(),
            ..Default::default()
        };
        let vertex2_writer_config = BufferWriterConfig {
            streams: vertex2_streams.clone(),
            ..Default::default()
        };
        let vertex3_writer_config = BufferWriterConfig {
            streams: vertex3_streams.clone(),
            ..Default::default()
        };

        // Create JetStreamWriters for all streams
        let mut writers = HashMap::new();
        for stream in &vertex1_streams {
            writers.insert(
                stream.name,
                Arc::new(
                    JetStreamWriter::new(
                        stream.clone(),
                        context.clone(),
                        vertex1_writer_config.clone(),
                        None,
                        cln_token.clone(),
                    )
                    .await
                    .unwrap(),
                ) as crate::pipeline::isb::dyn_adapter::ISBWriterRef,
            );
        }
        for stream in &vertex2_streams {
            writers.insert(
                stream.name,
                Arc::new(
                    JetStreamWriter::new(
                        stream.clone(),
                        context.clone(),
                        vertex2_writer_config.clone(),
                        None,
                        cln_token.clone(),
                    )
                    .await
                    .unwrap(),
                ) as crate::pipeline::isb::dyn_adapter::ISBWriterRef,
            );
        }
        for stream in &vertex3_streams {
            writers.insert(
                stream.name,
                Arc::new(
                    JetStreamWriter::new(
                        stream.clone(),
                        context.clone(),
                        vertex3_writer_config.clone(),
                        None,
                        cln_token.clone(),
                    )
                    .await
                    .unwrap(),
                ) as crate::pipeline::isb::dyn_adapter::ISBWriterRef,
            );
        }

        let writer_components: ISBWriterOrchestratorComponents = ISBWriterOrchestratorComponents {
            config: vec![
                ToVertexConfig {
                    name: "vertex1",
                    partitions: 2,
                    writer_config: vertex1_writer_config,
                    conditions: Some(Box::new(ForwardConditions {
                        tags: Box::new(TagConditions {
                            operator: Some("or".to_string()),
                            values: vec!["tag1".to_string()],
                        }),
                    })),
                    to_vertex_type: VertexType::Sink,
                    ordered_processing_enabled: false,
                },
                ToVertexConfig {
                    name: "vertex2",
                    partitions: 1,
                    writer_config: vertex2_writer_config,
                    conditions: Some(Box::new(ForwardConditions {
                        tags: Box::new(TagConditions {
                            operator: Some("or".to_string()),
                            values: vec!["tag2".to_string()],
                        }),
                    })),
                    to_vertex_type: VertexType::Sink,
                    ordered_processing_enabled: false,
                },
                ToVertexConfig {
                    name: "vertex3",
                    partitions: 1,
                    writer_config: vertex3_writer_config,
                    conditions: None, // No conditions, always forward
                    to_vertex_type: VertexType::Sink,
                    ordered_processing_enabled: false,
                },
            ],
            writers,
            paf_concurrency: 100,
            watermark_handle: None,
            vertex_type: VertexType::Source,
        };
        let writer = ISBWriterOrchestrator::new(writer_components);

        let (tx, rx) = mpsc::channel(10);
        let messages_stream = ReceiverStream::new(rx);

        let write_handle = writer
            .streaming_write(messages_stream, cln_token.clone())
            .await
            .unwrap();

        let mut ack_rxs = vec![];
        // Send messages with different tags
        for i in 0..10 {
            let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
            let tags = if i % 3 == 0 {
                Some(Arc::from(vec!["tag1".to_string()]))
            } else if i % 3 == 1 {
                Some(Arc::from(vec!["tag2".to_string()]))
            } else {
                None
            };

            let message = Message {
                typ: Default::default(),
                keys: Arc::from(vec![format!("key_{}", i)]),
                tags,
                value: format!("message {}", i).as_bytes().to_vec().into(),
                offset: Offset::Int(IntOffset::new(i, 0)),
                event_time: Utc::now(),
                watermark: None,
                id: MessageID {
                    vertex_name: "vertex".to_string().into(),
                    offset: format!("offset_{}", i).into(),
                    index: i as i32,
                },
                ..Default::default()
            };
            let read_message = MessageHandle::new(message, ack_tx);
            ack_rxs.push(ack_rx);
            tx.send(read_message).await.unwrap();
        }
        drop(tx);

        // make sure all messages are acked
        for ack_rx in ack_rxs {
            assert_eq!(ack_rx.await.unwrap(), ReadAck::Ack);
        }

        write_handle.await.unwrap().unwrap();
        for stream_name in vertex1_streams
            .iter()
            .chain(&vertex2_streams)
            .chain(&vertex3_streams)
        {
            context.delete_stream(stream_name.name).await.unwrap();
        }
    }

    async fn create_streams_and_consumers(
        context: &jetstream::Context,
        stream_names: &[Stream],
    ) -> (Vec<stream::Stream>, Vec<Consumer<Config>>) {
        let mut streams = Vec::new();
        let mut consumers = Vec::new();

        for stream_name in stream_names {
            let _ = context.delete_stream(stream_name.name).await;
            let stream = context
                .get_or_create_stream(stream::Config {
                    name: stream_name.name.to_string(),
                    subjects: vec![stream_name.name.to_string()],
                    ..Default::default()
                })
                .await
                .unwrap();
            streams.push(stream);

            let consumer = context
                .create_consumer_on_stream(
                    Config {
                        name: Some(stream_name.name.to_string()),
                        ack_policy: consumer::AckPolicy::Explicit,
                        ..Default::default()
                    },
                    stream_name.name,
                )
                .await
                .unwrap();
            consumers.push(consumer);
        }

        (streams, consumers)
    }
}

// SimpleBuffer Integration Tests
// These tests use SimpleBuffer to test ISBWriterOrchestrator without a distributed ISB.
#[cfg(test)]
mod simple_buffer_tests {
    use super::*;
    use crate::config::pipeline::isb::BufferWriterConfig;
    use crate::message::{IntOffset, MessageHandle, MessageID, ReadAck};
    use crate::pipeline::isb::ISBWriter;
    use crate::pipeline::isb::dyn_adapter::ISBWriterRef;
    use crate::pipeline::isb::inmemory::{SimpleBuffer, SimpleBufferAdapter};
    use bytes::Bytes;
    use chrono::Utc;
    use numaflow_models::models::{ForwardConditions, TagConditions};
    use tokio::sync::mpsc;

    /// Helper to create a test message with an ack handle
    fn create_test_message(
        id: i64,
        value: &str,
        tags: Option<Vec<&str>>,
    ) -> (MessageHandle, tokio::sync::oneshot::Receiver<ReadAck>) {
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        let message = Message {
            typ: Default::default(),
            keys: Arc::from(vec![format!("key-{}", id)]),
            tags: tags.map(|t| Arc::from(t.into_iter().map(String::from).collect::<Vec<_>>())),
            value: Bytes::from(value.to_string()),
            offset: Offset::Int(IntOffset::new(id, 0)),
            event_time: Utc::now(),
            watermark: None,
            id: MessageID {
                vertex_name: "test".into(),
                index: id as i32,
                offset: format!("offset-{}", id).into(),
            },
            headers: Arc::new(HashMap::new()),
            metadata: None,
            is_late: false,
            nack_options: None,
        };
        (MessageHandle::new(message, ack_tx), ack_rx)
    }

    /// Helper to create ISBWriterOrchestrator with a single SimpleBuffer
    fn create_single_stream_orchestrator(
        adapter: &SimpleBufferAdapter,
        stream_name: &'static str,
        buffer_full_strategy: BufferFullStrategy,
        paf_concurrency: usize,
    ) -> (ISBWriterOrchestrator, CancellationToken) {
        let stream = Stream::new(stream_name, "test-vertex", 0);
        let cancel = CancellationToken::new();

        let writer_config = BufferWriterConfig {
            streams: vec![stream.clone()],
            buffer_full_strategy,
            ..Default::default()
        };

        let mut writers = HashMap::new();
        writers.insert(stream_name, Arc::new(adapter.writer()) as ISBWriterRef);

        let components = ISBWriterOrchestratorComponents {
            config: vec![ToVertexConfig {
                name: "test-vertex",
                partitions: 1,
                writer_config,
                conditions: None,
                to_vertex_type: VertexType::Sink,
                ordered_processing_enabled: false,
            }],
            writers,
            paf_concurrency,
            watermark_handle: None,
            vertex_type: VertexType::Source,
        };

        let orchestrator = ISBWriterOrchestrator::new(components);
        (orchestrator, cancel)
    }

    // ==================== Happy Path Tests ====================

    /// Test: Single message write completes successfully
    #[tokio::test]
    async fn test_streaming_write_single_message() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        let (orchestrator, cancel) = create_single_stream_orchestrator(
            &adapter,
            "test-buffer",
            BufferFullStrategy::RetryUntilSuccess,
            10,
        );

        let (tx, rx) = mpsc::channel(10);
        let messages_stream = ReceiverStream::new(rx);

        let handle = orchestrator
            .streaming_write(messages_stream, cancel.clone())
            .await
            .unwrap();

        let (msg, ack_rx) = create_test_message(1, "hello", None);
        tx.send(msg).await.unwrap();
        drop(tx);

        // Wait for ack
        let ack = ack_rx.await.unwrap();
        assert_eq!(ack, ReadAck::Ack);

        handle.await.unwrap().unwrap();

        // Verify message was written to buffer
        assert_eq!(adapter.pending_count(), 1);
    }

    /// Test: Multiple messages write completes successfully
    #[tokio::test]
    async fn test_streaming_write_multiple_messages() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        let (orchestrator, cancel) = create_single_stream_orchestrator(
            &adapter,
            "test-buffer",
            BufferFullStrategy::RetryUntilSuccess,
            10,
        );

        let (tx, rx) = mpsc::channel(20);
        let messages_stream = ReceiverStream::new(rx);

        let handle = orchestrator
            .streaming_write(messages_stream, cancel.clone())
            .await
            .unwrap();

        let mut ack_rxs = vec![];
        for i in 0..10 {
            let (msg, ack_rx) = create_test_message(i, &format!("message-{}", i), None);
            ack_rxs.push(ack_rx);
            tx.send(msg).await.unwrap();
        }
        drop(tx);

        // All messages should be acked
        for ack_rx in ack_rxs {
            let ack = ack_rx.await.unwrap();
            assert_eq!(ack, ReadAck::Ack);
        }

        handle.await.unwrap().unwrap();
        assert_eq!(adapter.pending_count(), 10);
    }

    // ==================== Buffer Full Tests ====================

    /// Test: Buffer full with DiscardLatest strategy drops message
    #[tokio::test]
    async fn test_buffer_full_with_discard_strategy() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        // Force buffer full
        adapter.error_injector().set_buffer_full(true);

        let (orchestrator, cancel) = create_single_stream_orchestrator(
            &adapter,
            "test-buffer",
            BufferFullStrategy::DiscardLatest,
            10,
        );

        let (tx, rx) = mpsc::channel(10);
        let messages_stream = tokio_stream::wrappers::ReceiverStream::new(rx);

        let handle = orchestrator
            .streaming_write(messages_stream, cancel.clone())
            .await
            .unwrap();

        let (msg, ack_rx) = create_test_message(1, "hello", None);
        tx.send(msg).await.unwrap();
        drop(tx);

        // Message should be acked: DiscardLatest is an intentional drop, not a failure.
        let ack = ack_rx.await.unwrap();
        assert_eq!(ack, ReadAck::Ack);

        handle.await.unwrap().unwrap();

        // No messages should be in buffer (was dropped)
        assert_eq!(adapter.pending_count(), 0);
    }

    /// Test: Buffer full with RetryUntilSuccess strategy retries until buffer available
    #[tokio::test]
    async fn test_buffer_full_with_retry_strategy() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        // Force buffer full initially
        adapter.error_injector().set_buffer_full(true);

        let (orchestrator, cancel) = create_single_stream_orchestrator(
            &adapter,
            "test-buffer",
            BufferFullStrategy::RetryUntilSuccess,
            10,
        );

        let (tx, rx) = mpsc::channel(10);
        let messages_stream = ReceiverStream::new(rx);

        let handle = orchestrator
            .streaming_write(messages_stream, cancel.clone())
            .await
            .unwrap();

        let (msg, ack_rx) = create_test_message(1, "hello", None);
        tx.send(msg).await.unwrap();

        // Let it retry a few times, then unblock (this sleep is to simulate some retries, won't
        // affect the test outcome)
        sleep(Duration::from_millis(50)).await;
        adapter.error_injector().set_buffer_full(false);

        drop(tx);

        // Should eventually succeed
        let ack = tokio::time::timeout(Duration::from_secs(2), ack_rx)
            .await
            .expect("Should receive ack")
            .unwrap();
        assert_eq!(ack, ReadAck::Ack);

        handle.await.unwrap().unwrap();
        // So pending_count() == 1 is correct - one message is in the buffer, and no consumer has
        // read it.
        assert_eq!(adapter.pending_count(), 1);
    }

    // ==================== Write Failure Tests ====================

    /// Test: Write failures are retried until success
    #[tokio::test]
    async fn test_write_failed_retries_until_success() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        // Fail first 3 writes
        adapter.error_injector().fail_writes(3);

        let (orchestrator, cancel) = create_single_stream_orchestrator(
            &adapter,
            "test-buffer",
            BufferFullStrategy::RetryUntilSuccess,
            10,
        );

        let (tx, rx) = mpsc::channel(10);
        let messages_stream = ReceiverStream::new(rx);

        let handle = orchestrator
            .streaming_write(messages_stream, cancel.clone())
            .await
            .unwrap();

        let (msg, ack_rx) = create_test_message(1, "hello", None);
        tx.send(msg).await.unwrap();
        drop(tx);

        // Should eventually succeed after retries
        let ack = tokio::time::timeout(Duration::from_secs(2), ack_rx)
            .await
            .expect("Should receive ack")
            .unwrap();
        assert_eq!(ack, ReadAck::Ack);

        handle.await.unwrap().unwrap();
        assert_eq!(adapter.pending_count(), 1);
    }

    /// Test: Write failures with cancellation stops retry loop
    #[tokio::test]
    async fn test_write_failed_with_cancellation() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        // Force buffer full forever (will keep retrying)
        adapter.error_injector().set_buffer_full(true);

        let (orchestrator, cancel) = create_single_stream_orchestrator(
            &adapter,
            "test-buffer",
            BufferFullStrategy::RetryUntilSuccess,
            10,
        );

        let (tx, rx) = mpsc::channel(10);
        let messages_stream = ReceiverStream::new(rx);

        let handle = orchestrator
            .streaming_write(messages_stream, cancel.clone())
            .await
            .unwrap();

        let (msg, ack_rx) = create_test_message(1, "hello", None);
        tx.send(msg).await.unwrap();

        // Let it try a few times (doesn't affect test outcome)
        sleep(Duration::from_millis(50)).await;

        // Cancel to stop retries
        cancel.cancel();
        drop(tx);

        // Message should be nacked (we exit the loop on cancel)
        let ack = tokio::time::timeout(Duration::from_secs(2), ack_rx)
            .await
            .expect("Should receive nack")
            .unwrap();
        assert_eq!(ack, ReadAck::Nak(None));

        handle.await.unwrap().unwrap();
        assert_eq!(adapter.pending_count(), 0);
    }

    // ==================== PAF Resolution Failure Tests ====================

    /// Test: PAF resolution failure triggers write_with_retry fallback
    #[tokio::test]
    async fn test_paf_resolution_failure_triggers_write_retry() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        // Fail first resolve, but write should succeed on retry
        adapter.error_injector().fail_resolves(1);

        let (orchestrator, cancel) = create_single_stream_orchestrator(
            &adapter,
            "test-buffer",
            BufferFullStrategy::RetryUntilSuccess,
            10,
        );

        let (tx, rx) = mpsc::channel(10);
        let messages_stream = ReceiverStream::new(rx);

        let handle = orchestrator
            .streaming_write(messages_stream, cancel.clone())
            .await
            .unwrap();

        let (msg, ack_rx) = create_test_message(1, "hello", None);
        tx.send(msg).await.unwrap();
        drop(tx);

        // Should succeed via fallback write
        let ack = tokio::time::timeout(Duration::from_secs(2), ack_rx)
            .await
            .expect("Should receive ack")
            .unwrap();
        assert_eq!(ack, ReadAck::Ack);

        handle.await.unwrap().unwrap();
        assert_eq!(adapter.pending_count(), 1);
    }

    /// Test: writing to the in-memory ISB, including the PAF failure fallback,
    /// reports the ISB-agnostic metrics.
    #[tokio::test]
    async fn test_inmemory_write_emits_isb_metrics() {
        use crate::metrics::{jetstream_isb_error_metrics_labels, jetstream_isb_metrics_labels};

        let stream_name = "inmemory-isb-metrics";
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, stream_name));
        adapter.error_injector().fail_resolves(1);

        let (orchestrator, cancel) = create_single_stream_orchestrator(
            &adapter,
            stream_name,
            BufferFullStrategy::RetryUntilSuccess,
            10,
        );

        let (tx, rx) = mpsc::channel(10);
        let handle = orchestrator
            .streaming_write(ReceiverStream::new(rx), cancel.clone())
            .await
            .unwrap();

        let (msg, ack_rx) = create_test_message(1, "hello", None);
        tx.send(msg).await.unwrap();
        drop(tx);
        let ack = tokio::time::timeout(Duration::from_secs(2), ack_rx)
            .await
            .expect("Should receive ack")
            .unwrap();
        assert_eq!(ack, ReadAck::Ack);
        handle.await.unwrap().unwrap();

        let isb = &pipeline_metrics().isb;
        assert!(
            isb.write_time_total
                .get(&jetstream_isb_metrics_labels(stream_name))
                .is_some()
        );
        assert!(
            isb.write_error_total
                .get(&jetstream_isb_error_metrics_labels(
                    stream_name,
                    "write_failed".to_string()
                ))
                .is_some()
        );
    }

    /// Test: When resolve fails but is still retrying when cancellation happens,
    /// the message still gets processed correctly.
    ///
    /// This tests that when PAF resolution fails and triggers write_with_retry,
    /// if the retry eventually succeeds (as duplicate detection), the message is ACK'd.
    /// Note: Testing the NAK path where write_with_retry fails is non-trivial with
    /// SimpleBuffer because async_write and write share the same error injection.
    #[tokio::test]
    async fn test_paf_resolution_failure_with_retry_succeeds_as_duplicate() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        // Fail only the first resolve - this triggers write_with_retry fallback
        // The fallback write will succeed because the message is already in the buffer
        // (written by async_write), so it will be detected as a duplicate.
        adapter.error_injector().fail_resolves(1);

        let (orchestrator, cancel) = create_single_stream_orchestrator(
            &adapter,
            "test-buffer",
            BufferFullStrategy::RetryUntilSuccess,
            10,
        );

        let (tx, rx) = mpsc::channel(10);
        let messages_stream = ReceiverStream::new(rx);

        let handle = orchestrator
            .streaming_write(messages_stream, cancel.clone())
            .await
            .unwrap();

        let (msg, ack_rx) = create_test_message(1, "hello", None);
        tx.send(msg).await.unwrap();

        // Message should succeed via duplicate detection in fallback write
        let ack = tokio::time::timeout(Duration::from_secs(2), ack_rx)
            .await
            .expect("Timeout future should not error out");
        assert!(ack.is_ok(), "Should receive ack before timeout");
        assert_eq!(ack.expect("Should receive an ack"), ReadAck::Ack);

        cancel.cancel();
        drop(tx);

        handle.await.unwrap().unwrap();
        assert_eq!(adapter.pending_count(), 1);
    }

    // ==================== Dropped Message Tests ====================

    /// Test: Messages with DROP tag are not written to buffer
    #[tokio::test]
    async fn test_dropped_message_not_written() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        let (orchestrator, cancel) = create_single_stream_orchestrator(
            &adapter,
            "test-buffer",
            BufferFullStrategy::RetryUntilSuccess,
            10,
        );

        let (tx, rx) = mpsc::channel(10);
        let messages_stream = ReceiverStream::new(rx);

        let handle = orchestrator
            .streaming_write(messages_stream, cancel.clone())
            .await
            .unwrap();

        // Send a message with DROP tag
        let (msg, ack_rx) = create_test_message(1, "hello", Some(vec!["U+005C__DROP__"]));
        tx.send(msg).await.unwrap();
        drop(tx);

        // Should be acked (drop is considered successful processing)
        let ack = ack_rx.await.unwrap();
        assert_eq!(ack, ReadAck::Ack);

        handle.await.unwrap().unwrap();

        // Message should NOT be in buffer
        assert_eq!(adapter.pending_count(), 0);
    }

    // ==================== Duplicate Detection Tests ====================

    /// Test: Duplicate messages are detected
    #[tokio::test]
    async fn test_duplicate_message_detection() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        let (orchestrator, cancel) = create_single_stream_orchestrator(
            &adapter,
            "test-buffer",
            BufferFullStrategy::RetryUntilSuccess,
            10,
        );

        let (tx, rx) = mpsc::channel(10);
        let messages_stream = ReceiverStream::new(rx);

        let handle = orchestrator
            .streaming_write(messages_stream, cancel.clone())
            .await
            .unwrap();

        // Send the same message twice (same ID)
        let (msg1, ack_rx1) = create_test_message(1, "hello", None);
        let (msg2, ack_rx2) = create_test_message(1, "hello", None); // Same ID!

        tx.send(msg1).await.unwrap();
        // Wait for first to complete
        let ack1 = ack_rx1.await.unwrap();
        assert_eq!(ack1, ReadAck::Ack);

        tx.send(msg2).await.unwrap();
        drop(tx);

        // Second should also be acked (duplicate is still successful)
        let ack2 = ack_rx2.await.unwrap();
        assert_eq!(ack2, ReadAck::Ack);

        handle.await.unwrap().unwrap();

        // Only 1 message should be in buffer (duplicate was detected)
        assert_eq!(adapter.pending_count(), 1);
    }

    // ==================== Graceful Shutdown Tests ====================

    /// Test: wait_for_paf_resolvers blocks until all PAF resolutions complete
    #[tokio::test]
    async fn test_graceful_shutdown_waits_for_paf_resolvers() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        // Add resolve latency to make the wait observable
        adapter.error_injector().set_resolve_latency(10);

        let (orchestrator, cancel) = create_single_stream_orchestrator(
            &adapter,
            "test-buffer",
            BufferFullStrategy::RetryUntilSuccess,
            10,
        );

        let (tx, rx) = mpsc::channel(10);
        let messages_stream = ReceiverStream::new(rx);

        let handle = orchestrator
            .streaming_write(messages_stream, cancel.clone())
            .await
            .unwrap();

        let mut ack_rxs = vec![];
        for i in 0..3 {
            let (msg, ack_rx) = create_test_message(i, &format!("message-{}", i), None);
            ack_rxs.push(ack_rx);
            tx.send(msg).await.unwrap();
        }
        drop(tx); // Close the channel to signal end of stream

        // Wait for all acks
        for ack_rx in ack_rxs {
            let ack = tokio::time::timeout(Duration::from_secs(5), ack_rx)
                .await
                .expect("Should receive ack")
                .unwrap();
            assert_eq!(ack, ReadAck::Ack);
        }

        // Handle should complete cleanly (wait_for_paf_resolvers ensures all done)
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("Handle should complete")
            .unwrap()
            .unwrap();

        assert_eq!(adapter.pending_count(), 3);
    }

    /// Test: Multiple messages with paf_concurrency=1 are processed sequentially,
    /// and the semaphore properly gates concurrent PAF resolutions.
    #[tokio::test]
    async fn test_paf_concurrency_one_processes_sequentially() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        // Add resolve latency to make timing observable
        adapter.error_injector().set_resolve_latency(10);

        let (orchestrator, cancel) = create_single_stream_orchestrator(
            &adapter,
            "test-buffer",
            BufferFullStrategy::RetryUntilSuccess,
            1, // paf_concurrency = 1
        );

        let (tx, rx) = mpsc::channel(10);
        let messages_stream = ReceiverStream::new(rx);

        let handle = orchestrator
            .streaming_write(messages_stream, cancel.clone())
            .await
            .unwrap();

        let start = std::time::Instant::now();

        // Send 3 messages
        let mut ack_rxs = vec![];
        for i in 0..3 {
            let (msg, ack_rx) = create_test_message(i, &format!("msg-{}", i), None);
            ack_rxs.push(ack_rx);
            tx.send(msg).await.unwrap();
        }
        drop(tx);

        // All should complete
        for ack_rx in ack_rxs {
            let ack = tokio::time::timeout(Duration::from_secs(5), ack_rx)
                .await
                .expect("Should receive ack")
                .unwrap();
            assert_eq!(ack, ReadAck::Ack);
        }

        handle.await.unwrap().unwrap();

        // With paf_concurrency=1 and 10ms resolve latency per message,
        // 3 messages should take at least 30ms (sequential processing)
        let elapsed = start.elapsed();
        assert!(
            elapsed.as_millis() >= 30,
            "Expected sequential processing (>=30ms), but took {}ms",
            elapsed.as_millis()
        );

        assert_eq!(adapter.pending_count(), 3);
    }

    /// Sends 10 messages through a `paf_concurrency=1` writer, waits for all acks, then
    /// asserts the buffer holds exactly those 10 messages in send order.
    async fn assert_one_permit_writes_in_send_order(adapter: &SimpleBufferAdapter) {
        use crate::pipeline::isb::ISBReader;

        const COUNT: i64 = 10;
        // Resolve latency gives concurrent write tasks a chance to interleave.
        adapter.error_injector().set_resolve_latency(5);
        let (orchestrator, cancel) = create_single_stream_orchestrator(
            adapter,
            "test-buffer",
            BufferFullStrategy::RetryUntilSuccess,
            1,
        );

        let (tx, rx) = mpsc::channel(20);
        let handle = orchestrator
            .streaming_write(ReceiverStream::new(rx), cancel.clone())
            .await
            .unwrap();

        let mut ack_rxs = vec![];
        for i in 0..COUNT {
            let (msg, ack_rx) = create_test_message(i, &format!("msg-{}", i), None);
            ack_rxs.push(ack_rx);
            tx.send(msg).await.unwrap();
        }
        drop(tx);

        for ack_rx in ack_rxs {
            let ack = tokio::time::timeout(Duration::from_secs(5), ack_rx)
                .await
                .expect("Should receive ack")
                .unwrap();
            assert_eq!(ack, ReadAck::Ack);
        }
        handle.await.unwrap().unwrap();

        let written = adapter
            .reader()
            .fetch(100, Duration::from_millis(100))
            .await
            .unwrap();
        let payloads: Vec<_> = written.iter().map(|m| m.value.clone()).collect();
        let expected: Vec<_> = (0..COUNT)
            .map(|i| Bytes::from(format!("msg-{}", i)))
            .collect();
        assert_eq!(payloads, expected, "ISB write order must equal send order");
    }

    /// Test: a failed write is retried without letting later messages overtake it.
    #[tokio::test]
    async fn test_paf_concurrency_one_preserves_order_on_write_retry() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        adapter.error_injector().fail_writes(1);

        assert_one_permit_writes_in_send_order(&adapter).await;

        assert!(
            !adapter.error_injector().should_fail_write(),
            "injected write failure should have been consumed"
        );
    }

    /// Test: a failed PAF resolution is retried with no drop, duplicate or reorder at one permit.
    /// The in-memory adapter fails via the PAF, so `write_to_stream`'s sync retry arm is not hit.
    #[tokio::test]
    async fn test_paf_concurrency_one_preserves_order_on_resolve_retry() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        adapter.error_injector().fail_resolves(1);

        assert_one_permit_writes_in_send_order(&adapter).await;

        assert!(
            !adapter.error_injector().should_fail_resolve(),
            "injected resolve failure should have been consumed"
        );
    }

    /// Test: buffer-full retries lose and duplicate nothing and keep send order at one permit.
    /// Like the resolve-retry test, it does not tell one permit from many.
    #[tokio::test]
    async fn test_paf_concurrency_one_preserves_order_when_buffer_full() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        adapter.error_injector().set_buffer_full(true);

        // Clear the full flag after a delay, reporting what was written while it was set.
        let releaser = {
            let adapter = adapter.clone();
            tokio::spawn(async move {
                sleep(Duration::from_millis(100)).await;
                let written_while_full = adapter.pending_count();
                adapter.error_injector().set_buffer_full(false);
                written_while_full
            })
        };

        assert_one_permit_writes_in_send_order(&adapter).await;

        assert_eq!(
            releaser.await.unwrap(),
            0,
            "nothing should be written while the buffer is full"
        );
    }

    // ==================== Multi-Stream Tests ====================

    /// Helper to create ISBWriterOrchestrator with multiple downstream vertices.
    /// Each vertex has its own stream with independent error injection.
    /// This allows testing scenarios where a message is written to multiple streams
    /// (one per downstream vertex).
    fn create_multi_vertex_orchestrator(
        adapters: Vec<(
            &'static str,
            &SimpleBufferAdapter,
            Option<Box<ForwardConditions>>,
        )>,
        buffer_full_strategy: BufferFullStrategy,
        paf_concurrency: usize,
    ) -> (ISBWriterOrchestrator, CancellationToken) {
        let cancel = CancellationToken::new();

        let mut writers = HashMap::new();
        let mut vertex_configs = vec![];

        for (idx, (stream_name, adapter, condition)) in adapters.iter().enumerate() {
            let vertex_name: &'static str = Box::leak(format!("vertex-{}", idx).into_boxed_str());
            let stream = Stream::new(stream_name, vertex_name, 0);
            writers.insert(*stream_name, Arc::new(adapter.writer()) as ISBWriterRef);

            let writer_config = BufferWriterConfig {
                streams: vec![stream],
                buffer_full_strategy: buffer_full_strategy.clone(),
                ..Default::default()
            };

            vertex_configs.push(ToVertexConfig {
                name: Box::leak(format!("vertex-{}", idx).into_boxed_str()),
                partitions: 1,
                writer_config,
                conditions: condition.clone(),
                to_vertex_type: VertexType::Sink,
                ordered_processing_enabled: false,
            });
        }

        let components = ISBWriterOrchestratorComponents {
            config: vertex_configs,
            writers,
            paf_concurrency,
            watermark_handle: None,
            vertex_type: VertexType::Source,
        };

        let orchestrator = ISBWriterOrchestrator::new(components);
        (orchestrator, cancel)
    }

    /// Test: When writing to multiple downstream vertices and one vertex's PAF resolution fails
    /// (and retry also fails due to cancellation), the message should be NAK'd.
    ///
    /// This tests the `resolved_offsets.len() != n` path in resolve_and_finalize.
    #[tokio::test]
    async fn test_multi_vertex_partial_failure_naks_message() {
        // Create two separate buffers with independent error injection
        let adapter1 = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "stream-1"));
        let adapter2 = SimpleBufferAdapter::new(SimpleBuffer::new(100, 1, "stream-2"));

        // Stream 2 configuration:
        // 1. Initial write succeeds (skip 1 write before failing)
        // 2. Resolve fails (fail_resolves(1))
        // 3. Retry writes fail (fail all writes after skipping the first one)
        // 4. Cancellation will cause write_with_retry to exit with error
        adapter2.error_injector().fail_resolves(1);
        adapter2
            .error_injector()
            .skip_writes_then_fail(1, usize::MAX);

        let (orchestrator, cancel) = create_multi_vertex_orchestrator(
            vec![("stream-1", &adapter1, None), ("stream-2", &adapter2, None)],
            BufferFullStrategy::RetryUntilSuccess,
            10,
        );

        let (tx, rx) = mpsc::channel(10);
        let messages_stream = ReceiverStream::new(rx);

        let handle = orchestrator
            .streaming_write(messages_stream, cancel.clone())
            .await
            .unwrap();

        let (msg, ack_rx) = create_test_message(1, "hello", None);
        tx.send(msg).await.unwrap();

        // Cancel after a short delay to allow the initial write and resolve to happen,
        // then cause the retry loop to exit with error
        let cancel_clone = cancel.clone();
        tokio::spawn(async move {
            // Wait for the resolve to fail and retry to start
            sleep(Duration::from_millis(50)).await;
            cancel_clone.cancel();
        });

        // The message should be NAK'd because stream-2's retry fails due to cancellation
        let ack = tokio::time::timeout(Duration::from_secs(2), ack_rx)
            .await
            .expect("Should receive ack response")
            .unwrap();
        assert_eq!(ack, ReadAck::Nak(None));

        drop(tx);

        handle.await.unwrap().unwrap();

        // Stream 1 should have the message (write succeeded)
        assert_eq!(adapter1.pending_count(), 1);
        // Stream 2 should also have the message from initial write (before resolve failed)
        assert_eq!(adapter2.pending_count(), 1);
    }

    /// Test: Semaphore permit is properly released even when PAF resolution fails,
    /// allowing subsequent messages to be processed.
    ///
    /// This test differs from `test_multi_vertex_partial_failure_naks_message` in that:
    /// - It uses `paf_concurrency = 1` (vs 10) to make semaphore behavior critical
    /// - It sends a **second message after the first fails** to explicitly verify
    ///   the semaphore permit was released
    ///
    /// With `paf_concurrency = 1`, if the permit wasn't released after the first
    /// message's failure, the second message would never be processed (deadlock).
    /// The first test only verifies NAK behavior; this test verifies resource cleanup.
    #[tokio::test]
    async fn test_semaphore_released_on_paf_failure() {
        let adapter1 = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "stream-1"));
        let adapter2 = SimpleBufferAdapter::new(SimpleBuffer::new(100, 1, "stream-2"));

        // First message: stream-2 will fail resolve only (no write failures)
        // The resolve failure will trigger write_with_retry, which will succeed
        // (detecting the duplicate from the initial async_write).
        // The key is that the first message's PAF resolution "fails" initially.
        adapter2.error_injector().fail_resolves(1);

        // Use paf_concurrency = 1 to ensure sequential processing
        // This makes semaphore release critical - if not released, second message blocks forever
        let (orchestrator, cancel) = create_multi_vertex_orchestrator(
            vec![("stream-1", &adapter1, None), ("stream-2", &adapter2, None)],
            BufferFullStrategy::RetryUntilSuccess,
            1,
        );

        let (tx, rx) = mpsc::channel(10);
        let messages_stream = ReceiverStream::new(rx);

        let handle = orchestrator
            .streaming_write(messages_stream, cancel.clone())
            .await
            .unwrap();

        // Send first message (resolve will fail on stream-2, but retry write succeeds as duplicate)
        let (msg1, ack_rx1) = create_test_message(1, "first", None);
        tx.send(msg1).await.unwrap();

        // First message should be ACK'd (resolve failed but retry succeeded via duplicate detection)
        let ack1 = tokio::time::timeout(Duration::from_secs(2), ack_rx1)
            .await
            .expect("Should receive ack response for msg1")
            .unwrap();
        assert_eq!(ack1, ReadAck::Ack);

        // Send second message - this is the key assertion!
        // If the semaphore permit wasn't released after msg1's PAF resolution completed,
        // this message would never be processed (blocked waiting for permit)
        let (msg2, ack_rx2) = create_test_message(2, "second", None);
        tx.send(msg2).await.unwrap();

        // Second message should be ACK'd (proves semaphore was released)
        let ack2 = tokio::time::timeout(Duration::from_secs(2), ack_rx2)
            .await
            .expect("Should receive ack response for msg2 - semaphore should have been released")
            .unwrap();
        assert_eq!(ack2, ReadAck::Ack);

        drop(tx);
        handle.await.unwrap().unwrap();

        // Both messages should have been written to both streams
        // (msg1's retry detected duplicate, so still only 1 entry per message)
        assert_eq!(adapter1.pending_count(), 2);
        assert_eq!(adapter2.pending_count(), 2);
    }

    /// Test: Conditional forwarding based on tag values.
    ///
    /// This test verifies that messages are forwarded to the correct streams based on tag values.
    #[tokio::test]
    async fn test_conditional_forwarding() {
        let adapter1 = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "stream-1"));
        let adapter2 = SimpleBufferAdapter::new(SimpleBuffer::new(100, 1, "stream-2"));

        let condition1: Option<Box<ForwardConditions>> = Some(Box::new(ForwardConditions {
            tags: Box::new(TagConditions {
                operator: Some(String::from("or")),
                values: vec![String::from("tag1")],
            }),
        }));

        let condition2: Option<Box<ForwardConditions>> = Some(Box::new(ForwardConditions {
            tags: Box::new(TagConditions {
                operator: Some(String::from("or")),
                values: vec![String::from("tag2")],
            }),
        }));

        // Use paf_concurrency = 1 to ensure sequential processing
        // This makes semaphore release critical - if not released, second message blocks forever
        let (orchestrator, cancel) = create_multi_vertex_orchestrator(
            vec![
                ("stream-1", &adapter1, condition1),
                ("stream-2", &adapter2, condition2),
            ],
            BufferFullStrategy::RetryUntilSuccess,
            1,
        );

        let (tx, rx) = mpsc::channel(10);
        let messages_stream = ReceiverStream::new(rx);

        let handle = orchestrator
            .streaming_write(messages_stream, cancel.clone())
            .await
            .unwrap();

        let (msg1, ack_rx1) = create_test_message(1, "first", Some(vec!["tag1"]));
        tx.send(msg1).await.unwrap();

        let (msg2, ack_rx2) = create_test_message(2, "second", Some(vec!["tag2"]));
        tx.send(msg2).await.unwrap();

        let ack1 = tokio::time::timeout(Duration::from_secs(2), ack_rx1)
            .await
            .expect("Should receive ack response for msg1")
            .unwrap();
        assert_eq!(ack1, ReadAck::Ack);

        let ack2 = tokio::time::timeout(Duration::from_secs(2), ack_rx2)
            .await
            .expect("Should receive ack response for msg2")
            .unwrap();
        assert_eq!(ack2, ReadAck::Ack);

        drop(tx);
        handle.await.unwrap().unwrap();

        // Only one message should have been written to each stream
        assert_eq!(adapter1.pending_count(), 1);
        assert_eq!(adapter2.pending_count(), 1);
    }

    /// Helper to create a message with specific keys and offset.
    fn create_message_with_keys_and_offset(keys: Vec<&str>, offset: &str) -> Message {
        Message {
            typ: Default::default(),
            keys: Arc::from(keys.into_iter().map(String::from).collect::<Vec<_>>()),
            tags: None,
            value: Bytes::from("test"),
            offset: Offset::Int(IntOffset::new(0, 0)),
            event_time: Utc::now(),
            watermark: None,
            id: MessageID {
                vertex_name: "test".into(),
                index: 0,
                offset: Bytes::from(offset.to_string()),
            },
            headers: Arc::new(HashMap::new()),
            metadata: None,
            is_late: false,
            nack_options: None,
        }
    }

    /// Helper to create a ToVertexConfig for routing tests.
    fn create_vertex_config(
        vertex_type: VertexType,
        ordered: bool,
        num_partitions: u16,
    ) -> ToVertexConfig {
        let streams: Vec<Stream> = (0..num_partitions)
            .map(|i| {
                let name: &'static str = Box::leak(format!("stream-{}", i).into_boxed_str());
                Stream::new(name, "test-vertex", i)
            })
            .collect();
        ToVertexConfig {
            name: "test-vertex",
            partitions: num_partitions,
            writer_config: BufferWriterConfig {
                streams,
                ..Default::default()
            },
            conditions: None,
            to_vertex_type: vertex_type,
            ordered_processing_enabled: ordered,
        }
    }

    #[test]
    fn test_ordered_mode_routes_by_keys() {
        // Messages with the same keys but different offsets should land on the same stream
        // when ordered processing is enabled.
        let vertex = create_vertex_config(VertexType::MapUDF, true, 3);
        let msg1 = create_message_with_keys_and_offset(vec!["user-42"], "offset-1");
        let msg2 = create_message_with_keys_and_offset(vec!["user-42"], "offset-999");

        let stream1 = ISBWriterOrchestrator::determine_target_stream(&msg1, &vertex);
        let stream2 = ISBWriterOrchestrator::determine_target_stream(&msg2, &vertex);

        assert_eq!(
            stream1, stream2,
            "Same keys must route to the same stream in ordered mode"
        );

        // Also verify for Sink vertex type
        let sink_vertex = create_vertex_config(VertexType::Sink, true, 3);
        let s1 = ISBWriterOrchestrator::determine_target_stream(&msg1, &sink_vertex);
        let s2 = ISBWriterOrchestrator::determine_target_stream(&msg2, &sink_vertex);
        assert_eq!(
            s1, s2,
            "Same keys must route to the same stream in ordered mode for Sink"
        );
    }

    #[test]
    fn test_ordered_mode_multi_key_messages() {
        // Multi-key messages should use keys.join(":") as shuffle key.
        // ["region", "us-east"] should hash differently than ["region:us-east"].
        let vertex = create_vertex_config(VertexType::MapUDF, true, 16);

        let msg_multi = create_message_with_keys_and_offset(vec!["region", "us-east"], "offset-1");
        let msg_single = create_message_with_keys_and_offset(vec!["region:us-east"], "offset-1");

        let stream_multi = ISBWriterOrchestrator::determine_target_stream(&msg_multi, &vertex);
        let stream_single = ISBWriterOrchestrator::determine_target_stream(&msg_single, &vertex);

        // The join of ["region", "us-east"] is "region:us-east", which equals the single key
        // "region:us-east". So they should hash to the same partition.
        assert_eq!(
            stream_multi, stream_single,
            "Multi-key join should produce the same shuffle key as the equivalent single key"
        );

        // Now verify a genuinely different multi-key produces a different shuffle key
        // (with enough partitions, this should differ for most key combinations)
        let msg_different =
            create_message_with_keys_and_offset(vec!["region", "eu-west"], "offset-1");
        let stream_different =
            ISBWriterOrchestrator::determine_target_stream(&msg_different, &vertex);

        // Two messages with the same multi-key should always match
        let msg_multi_again =
            create_message_with_keys_and_offset(vec!["region", "us-east"], "offset-2");
        let stream_multi_again =
            ISBWriterOrchestrator::determine_target_stream(&msg_multi_again, &vertex);
        assert_eq!(
            stream_multi, stream_multi_again,
            "Same multi-key must always route to the same stream"
        );

        // stream_different may or may not equal stream_multi depending on hash collisions,
        // so we just verify the function doesn't panic with different multi-keys.
        let _ = stream_different;
    }

    #[test]
    fn test_single_partition_always_returns_partition_zero() {
        // With a single partition, all messages must route to partition 0
        // regardless of keys, offset, or ordered mode.
        let ordered_vertex = create_vertex_config(VertexType::MapUDF, true, 1);
        let unordered_vertex = create_vertex_config(VertexType::MapUDF, false, 1);

        for key in ["a", "b", "c", "user-123", "xyz"] {
            let msg = create_message_with_keys_and_offset(vec![key], &format!("offset-{}", key));

            let stream_ordered =
                ISBWriterOrchestrator::determine_target_stream(&msg, &ordered_vertex);
            let stream_unordered =
                ISBWriterOrchestrator::determine_target_stream(&msg, &unordered_vertex);

            assert_eq!(
                stream_ordered.partition, 0,
                "Single partition ordered must always be partition 0"
            );
            assert_eq!(
                stream_unordered.partition, 0,
                "Single partition unordered must always be partition 0"
            );
        }
    }

    // ==================== Cancellation-during-retry bug ====================

    /// https://github.com/numaproj/numaflow/issues/3403
    #[derive(Clone, Debug)]
    struct AlwaysFailWriter;

    impl ISBWriter for AlwaysFailWriter {
        async fn async_write(
            &self,
            _message: Message,
        ) -> std::result::Result<PendingWrite, WriteError> {
            Err(WriteError::WriteFailed(
                "induced async_write failure".to_string(),
            ))
        }

        async fn write(&self, _message: Message) -> std::result::Result<WriteResult, WriteError> {
            Err(WriteError::WriteFailed("induced write failure".to_string()))
        }

        fn name(&self) -> &'static str {
            "always-fail"
        }
    }

    // ==================== Nack Interception Tests ====================

    /// Test: Messages with NACK tag are intercepted by the writer — the handle receives
    /// `ReadAck::Nak(Some(opts))` and nothing is written to the buffer.
    #[tokio::test]
    async fn test_writer_intercepts_nacked_message() {
        use crate::message::NackOptions;
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        let (orchestrator, cancel) = create_single_stream_orchestrator(
            &adapter,
            "test-buffer",
            BufferFullStrategy::RetryUntilSuccess,
            10,
        );

        let (tx, rx) = mpsc::channel(10);
        let handle = orchestrator
            .streaming_write(ReceiverStream::new(rx), cancel.clone())
            .await
            .unwrap();

        let opts = NackOptions {
            delay: Some(1500),
            max_deliveries: None,
            reason: Some("udf nack".to_string()),
            ..Default::default()
        };
        let (mut msg, ack_rx) = create_test_message(1, "hello", Some(vec!["U+005C__NACK__"]));
        msg.message.nack_options = Some(Box::new(opts.clone()));
        tx.send(msg).await.unwrap();
        drop(tx);

        // Interception: the handle NAKs with options, and nothing is written.
        assert_eq!(ack_rx.await.unwrap(), ReadAck::Nak(Some(opts)));
        handle.await.unwrap().unwrap();
        assert_eq!(
            adapter.pending_count(),
            0,
            "a nacked message must NOT be written to the buffer"
        );
    }

    /// Reproduces the cancellation-during-retry bug in
    /// `ISBWriterOrchestrator::write_to_stream` (https://github.com/numaproj/numaflow/issues/3403).
    ///
    /// At-least-once requires `ReadAck::Nak` so the source can redeliver after
    /// a graceful shutdown / restart.
    #[tokio::test]
    async fn test_cancellation_during_retry_should_nak_not_ack() {
        let cancel = CancellationToken::new();
        let stream = Stream::new("always-fail", "test-vertex", 0);
        let writer_config = BufferWriterConfig {
            streams: vec![stream.clone()],
            // Default is RetryUntilSuccess; we want async_write's WriteFailed
            // to drive the retry loop in write_to_stream.
            ..Default::default()
        };

        let mut writers = HashMap::new();
        writers.insert(stream.name, Arc::new(AlwaysFailWriter) as ISBWriterRef);

        let components = ISBWriterOrchestratorComponents {
            config: vec![ToVertexConfig {
                name: "test-vertex",
                partitions: 1,
                writer_config,
                conditions: None,
                to_vertex_type: VertexType::Sink,
                ordered_processing_enabled: false,
            }],
            writers,
            paf_concurrency: 10,
            watermark_handle: None,
            vertex_type: VertexType::Source,
        };

        let orchestrator = ISBWriterOrchestrator::new(components);

        let (tx, rx) = mpsc::channel(1);
        let messages_stream = ReceiverStream::new(rx);

        let handle = orchestrator
            .streaming_write(messages_stream, cancel.clone())
            .await
            .unwrap();

        let (msg, ack_rx) = create_test_message(1, "hello", None);
        tx.send(msg).await.unwrap();

        // Give the spawned ISBWriteTask a chance to enter the retry loop.
        // DEFAULT_RETRY_INTERVAL_MILLIS = 10ms, so a few iterations land here.
        sleep(Duration::from_millis(50)).await;

        // Trigger the buggy path: cancellation observed during retry → write_to_stream
        // returns None → execute() conflates with intentional drop → mark_success.
        cancel.cancel();
        drop(tx);

        // Bound the wait so the test fails (instead of hanging) if the bug ever
        // changes shape and the ack channel never fires.
        let ack = tokio::time::timeout(Duration::from_secs(2), ack_rx)
            .await
            .expect("ack channel should produce a result within 2s")
            .expect("ack_tx should still be alive");

        // EXPECTED: cancelled-during-retry NAKs so the source can redeliver.
        assert_eq!(
            ack,
            ReadAck::Nak(None),
            "Cancellation during retry must NAK to preserve at-least-once. Got ACK"
        );

        handle.await.unwrap().unwrap();
    }
}
