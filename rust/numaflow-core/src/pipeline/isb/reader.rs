//! ISBReaderOrchestrator is responsible for reading messages from every ISB buffer of a pod,
//! assigning watermark to the messages and starts tracking them using the tracker and also listens
//! for ack/nack from the tracker and performs the ack/nack to the ISB.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{self, Instant, MissedTickBehavior};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;

use crate::Result;
use crate::config::get_vertex_name;
use crate::config::pipeline::VertexType::ReduceUDF;
use crate::config::pipeline::isb::{BufferReaderConfig, Stream};
use crate::error::Error;
#[cfg(test)]
use crate::mark_success;
#[cfg(test)]
use crate::mark_success_batch;
use crate::message::{
    IntOffset, Message, MessageHandle, MessageType, NackOptions, Offset, ReadAck,
};
use crate::metrics::pipeline_drop_metric_labels;
use crate::metrics::{
    MetricLabels, jetstream_isb_error_metrics_labels, jetstream_isb_metrics_labels,
    pipeline_metrics, pipeline_partition_metric_labels,
};
use crate::pipeline::isb::dyn_adapter::ISBReaderRef;
use crate::pipeline::isb::error::ISBError;
use crate::shared::otel;
use crate::tracker::Tracker;
use crate::typ::NumaflowTypeConfig;
use crate::watermark::isb::ISBWatermarkHandle;

use crate::watermark::wmb::WMB;
use backoff::retry::Retry;
use backoff::strategy::fixed;
use numaflow_throttling::RateLimiter;
use tracing::{error, info, warn};

const ACK_RETRY_INTERVAL: u64 = 100; // ms
const ACK_RETRY_ATTEMPTS: usize = usize::MAX;

/// How often the watermark timelines are pruned up to the ack floor of the streams being read.
const TIMELINE_PRUNE_INTERVAL: Duration = Duration::from_secs(5);

/// One ISB buffer read by the [ISBReaderOrchestrator].
pub(crate) struct ISBStreamReader {
    pub(crate) stream: Stream,
    pub(crate) config: BufferReaderConfig,
    pub(crate) reader: ISBReaderRef,
}

/// ISBReaderOrchestrator reads the ISB buffers of a pod, assigns watermark to the messages,
/// starts tracking them using the tracker and also listens for ack/nack from the tracker and
/// performs the ack/nack to the ISB.
///
/// A pod has one orchestrator holding a reader for every buffer it consumes (every ingress edge
/// times every partition). The readers are shared, so a clone can be handed to every component
/// that reads, and each of them picks the streams it wants with [Self::streaming_read].
pub(crate) struct ISBReaderOrchestrator<C: NumaflowTypeConfig> {
    workers: Arc<Vec<StreamWorker<C>>>,
    rate_limiter: Option<C::RateLimiter>,
    /// Max watermark skew in milliseconds between the streams read in one
    /// [Self::streaming_read], set for a reduce join. See [workers_to_read].
    max_watermark_skew_ms: Option<i64>,
}

impl<C: NumaflowTypeConfig> Clone for ISBReaderOrchestrator<C> {
    fn clone(&self) -> Self {
        Self {
            workers: Arc::clone(&self.workers),
            rate_limiter: self.rate_limiter.clone(),
            max_watermark_skew_ms: self.max_watermark_skew_ms,
        }
    }
}

impl<C: NumaflowTypeConfig> ISBReaderOrchestrator<C> {
    pub(crate) async fn new(
        components: ISBReaderComponents,
        readers: Vec<ISBStreamReader>,
        rate_limiter: Option<C::RateLimiter>,
    ) -> Result<Self> {
        if readers.is_empty() {
            return Err(Error::Config(
                "ISB reader orchestrator requires at least one stream".to_string(),
            ));
        }
        let workers = readers
            .into_iter()
            .map(|reader| StreamWorker::new(&components, reader, rate_limiter.clone()))
            .collect();
        Ok(Self {
            workers: Arc::new(workers),
            rate_limiter,
            max_watermark_skew_ms: None,
        })
    }

    /// Reads the streams with the lowest watermarks first, see [workers_to_read]. It is used by
    /// a reduce join, which reads every incoming edge in one [Self::streaming_read], so that a
    /// fast edge does not run more than `max_skew` ahead of the slowest one. None reads every
    /// stream in every round.
    pub(crate) fn with_max_watermark_skew(mut self, max_skew: Option<Duration>) -> Self {
        // A skew too large for i64 never holds anything back, same as i64::MAX.
        self.max_watermark_skew_ms =
            max_skew.map(|skew| i64::try_from(skew.as_millis()).unwrap_or(i64::MAX));
        self
    }

    /// The streams read by this orchestrator, in the order they were given.
    pub(crate) fn streams(&self) -> impl Iterator<Item = &Stream> {
        self.workers.iter().map(|w| &w.stream)
    }

    /// Reads the given streams into one output until cancelled. Returns the output and a
    /// JoinHandle for monitoring errors.
    ///
    /// Map and sink process every buffer on its own, so they read one stream per call. Reduce
    /// needs every buffer in the same reducer, so it reads all of them in one call. The fetches
    /// of the streams overlap, but their messages are handed downstream from a single task, and
    /// the watermark of a message is fetched just before it is handed over. The fetcher takes the
    /// min across every stream, so the watermarks on the output never go backwards.
    ///
    /// The rate limiter is shared by all the streams, so it is not shut down here; call
    /// [Self::shutdown] once every read has stopped.
    pub(crate) async fn streaming_read(
        &self,
        streams: &[Stream],
        cancel: CancellationToken,
    ) -> Result<(ReceiverStream<MessageHandle>, JoinHandle<Result<()>>)> {
        let mut workers = Vec::with_capacity(streams.len());
        for stream in streams {
            let worker = self
                .workers
                .iter()
                .find(|w| w.stream.name == stream.name)
                .cloned()
                .ok_or_else(|| {
                    Error::ISB(ISBError::Other(format!(
                        "stream {} is not read by this orchestrator",
                        stream.name
                    )))
                })?;
            workers.push(worker);
        }
        if workers.is_empty() {
            return Err(Error::ISB(ISBError::Other(
                "streaming_read requires at least one stream".to_string(),
            )));
        }

        let capacity = workers.iter().map(|w| w.batch_size).max().unwrap_or(1);
        let (tx, rx) = mpsc::channel::<MessageHandle>(capacity);
        let handle = tokio::spawn(read_streams(
            workers,
            tx,
            cancel,
            self.max_watermark_skew_ms,
        ));
        Ok((ReceiverStream::new(rx), handle))
    }

    /// Shuts down the rate limiter if configured. Call it once every read has stopped.
    pub(crate) async fn shutdown(&self) -> Result<()> {
        if let Some(rl) = &self.rate_limiter {
            info!("ISBReaderOrchestrator is shutting down, shutting down rate limiter");
            rl.shutdown().await.map_err(|e| {
                Error::ISB(ISBError::Other(format!(
                    "Failed to shutdown rate limiter: {e}"
                )))
            })?;
        }
        Ok(())
    }

    /// Returns the pending count of every stream, keyed by the reader name.
    pub(crate) async fn pending(&self) -> Vec<(&'static str, Result<Option<usize>>)> {
        let mut pending = Vec::with_capacity(self.workers.len());
        for worker in self.workers.iter() {
            pending.push((worker.reader_name, worker.reader.pending().await));
        }
        pending
    }
}

/// Returns the workers whose streams to read in the next round.
///
/// Every worker is returned unless `max_watermark_skew_ms` is set, which it is only for a reduce
/// join. Then an edge more than `max_watermark_skew_ms` ahead of the slowest one is left in the
/// ISB until the slowest one catches up. Reading it would only grow the window state, since no
/// window can close before the slowest edge passes it. The slowest edge is always read, so every
/// round reads something.
async fn workers_to_read<C: NumaflowTypeConfig>(
    workers: &mut [StreamWorker<C>],
    max_watermark_skew_ms: Option<i64>,
) -> Vec<&mut StreamWorker<C>> {
    // Every worker shares the same watermark handle.
    let watermark_handle = workers.first().and_then(|w| w.watermark.as_ref());
    let (Some(max_skew_ms), Some(watermark)) = (max_watermark_skew_ms, watermark_handle) else {
        return workers.iter_mut().collect();
    };

    let streams: Vec<&Stream> = workers.iter().map(|w| &w.stream).collect();
    let watermarks = watermark.last_processed_watermarks(&streams).await;

    // The slowest edge whose watermark is known. Edges with no watermark yet (-1) are left out,
    // otherwise an edge that has produced nothing would hold back all the others.
    let Some(slowest) = watermarks.iter().copied().filter(|&wm| wm >= 0).min() else {
        // nothing known yet, read everything
        return workers.iter_mut().collect();
    };

    // Read an edge unless it is more than max_skew ahead of the slowest one. An edge with no
    // watermark yet is read too.
    workers
        .iter_mut()
        .zip(watermarks)
        .filter(|(_, wm)| *wm < 0 || *wm - slowest <= max_skew_ms)
        .map(|(worker, _)| worker)
        .collect()
}

/// Reads the given streams and places their messages on `tx` until canceled.
///
/// Every round fetches a batch from the streams at once and then hands the batches downstream
/// one after the other. A round lasts as long as its slowest fetch, which is bounded by the read
/// timeout once the permits are acquired. [workers_to_read] picks the streams a round fetches.
async fn read_streams<C: NumaflowTypeConfig>(
    mut workers: Vec<StreamWorker<C>>,
    tx: mpsc::Sender<MessageHandle>,
    cancel: CancellationToken,
    max_watermark_skew_ms: Option<i64>,
) -> Result<()> {
    // Every worker shares the same watermark handle. The task is aborted when the read stops.
    let _prune_task = workers.first().and_then(|w| w.watermark.clone()).map(|wm| {
        let readers = workers
            .iter()
            .map(|w| (w.stream.clone(), Arc::clone(&w.reader)))
            .collect();
        AbortOnDropHandle::new(tokio::spawn(prune_timelines(wm, readers)))
    });

    let result = async {
        'read: loop {
            // cancel is only honored here since the reader is the first block in the chain.
            if cancel.is_cancelled() {
                break;
            }

            let to_read = workers_to_read(&mut workers, max_watermark_skew_ms).await;
            let batches = futures::future::try_join_all(
                to_read.iter().map(|worker| worker.acquire_and_fetch()),
            )
            .await?;

            // Only the streams that were read are processed
            for (worker, batch) in to_read.into_iter().zip(batches) {
                let sent = worker.process_batch(batch, &tx, &cancel).await?;
                if !sent {
                    break 'read;
                }
            }
        }

        for worker in &workers {
            worker.cleanup_on_shutdown().await?;
        }
        Ok(())
    }
    .await;

    result.inspect_err(|e| {
        error!(
            ?e,
            "ISBReaderOrchestrator encountered a critical error, cancelling token"
        );
        cancel.cancel();
    })
}

/// Periodically drops the watermark timeline entries that the given streams do not need anymore.
///
/// It uses the ack floor of the buffer instead of the offsets read by this pod, since a message that
/// was read by another replica can be redelivered to this one.
async fn prune_timelines(watermark: ISBWatermarkHandle, readers: Vec<(Stream, ISBReaderRef)>) {
    let mut ticker = tokio::time::interval(TIMELINE_PRUNE_INTERVAL);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        ticker.tick().await;
        for (stream, reader) in &readers {
            match reader.ack_floor().await {
                Ok(Some(ack_floor)) => watermark.prune_timelines(stream, ack_floor).await,
                Ok(None) => {}
                Err(e) => {
                    warn!(
                        ?e,
                        ?stream,
                        "Failed to get the ack floor (ignoring, will be retried)"
                    )
                }
            }
        }
    }
}

/// StreamWorker reads one ISB buffer on behalf of the [ISBReaderOrchestrator].
struct StreamWorker<C: NumaflowTypeConfig> {
    vertex_type: String,
    stream: Stream,
    max_ack_pending: usize,
    /// Caps this buffer's inflight messages at `max_ack_pending`. Every buffer has its own, so the
    /// inflight limit of one buffer does not eat into another's. See
    /// `BufferReaderConfig::max_ack_pending`.
    semaphore: Arc<Semaphore>,
    batch_size: usize,
    read_timeout: Duration,
    tracker: Tracker,
    watermark: Option<ISBWatermarkHandle>,
    reader: ISBReaderRef,
    /// Reader name cached to avoid lock acquisition
    reader_name: &'static str,
    rate_limiter: Option<C::RateLimiter>,
    /// Cached metric labels to avoid repeated allocations
    metric_labels: MetricLabels,
    /// Upper bound for ack/nack retries, taken from the ISB's ack wait. `None` means retries are
    /// only stopped by cancellation (the ISB does not redeliver on its own).
    ack_retry_timeout: Option<Duration>,
}

/// Manual Clone implementation for StreamWorker.
///
/// We implement Clone manually instead of using `#[derive(Clone)]` because
/// `rate_limiter: Option<C::RateLimiter>` may not always derive Clone via the
/// derive macro's implied bounds in the way we want; the Arc-wrapped reader is
/// always cheap to clone.
impl<C: NumaflowTypeConfig> Clone for StreamWorker<C> {
    fn clone(&self) -> Self {
        Self {
            vertex_type: self.vertex_type.clone(),
            stream: self.stream.clone(),
            max_ack_pending: self.max_ack_pending,
            // A clone shares the inflight permits with the original. Nothing clones a worker
            // that reads; give the clone its own semaphore if that changes.
            semaphore: Arc::clone(&self.semaphore),
            batch_size: self.batch_size,
            read_timeout: self.read_timeout,
            tracker: self.tracker.clone(),
            watermark: self.watermark.clone(),
            reader: Arc::clone(&self.reader),
            reader_name: self.reader_name,
            rate_limiter: self.rate_limiter.clone(),
            metric_labels: Arc::clone(&self.metric_labels),
            ack_retry_timeout: self.ack_retry_timeout,
        }
    }
}

impl<C: NumaflowTypeConfig> StreamWorker<C> {
    fn new(
        components: &ISBReaderComponents,
        reader: ISBStreamReader,
        rate_limiter: Option<C::RateLimiter>,
    ) -> Self {
        // Build metric labels once during initialization
        let labels = pipeline_partition_metric_labels(&components.vertex_type, reader.stream.name);
        let max_ack_pending = reader.config.max_ack_pending;

        // A zero ack wait would make every ack give up immediately, so treat it as unbounded.
        let ack_retry_timeout = reader.reader.ack_wait().filter(|d| !d.is_zero());

        Self {
            vertex_type: components.vertex_type.clone(),
            reader_name: reader.reader.name(),
            stream: reader.stream,
            max_ack_pending,
            semaphore: Arc::new(Semaphore::new(max_ack_pending)),
            batch_size: std::cmp::min(components.batch_size, max_ack_pending),
            read_timeout: components.read_timeout,
            tracker: components.tracker.clone(),
            watermark: components.watermark_handle.clone(),
            reader: reader.reader,
            rate_limiter,
            metric_labels: Arc::new(labels),
            ack_retry_timeout,
        }
    }

    /// Acquires the permits for a batch and fetches it.
    async fn acquire_and_fetch(&self) -> Result<(Vec<Message>, OwnedSemaphorePermit, Instant)> {
        // Acquire permits up-front to cap inflight messages
        let permits = Arc::clone(&self.semaphore)
            .acquire_many_owned(self.batch_size as u32)
            .await
            .map_err(|e| {
                Error::ISB(ISBError::Other(format!(
                    "Failed to acquire semaphore permit: {e}"
                )))
            })?;

        let start = Instant::now();
        // Apply rate limiting and fetch message batch
        let batch = self.apply_rate_limiting_and_fetch(self.batch_size).await;

        pipeline_metrics()
            .jetstream_isb
            .read_time_total
            .get_or_create(&jetstream_isb_metrics_labels(self.stream.name))
            .observe(start.elapsed().as_micros() as f64);

        pipeline_metrics()
            .isb
            .read_time_total
            .get_or_create(&jetstream_isb_metrics_labels(self.stream.name))
            .observe(start.elapsed().as_micros() as f64);

        Ok((batch, permits, start))
    }

    /// Sends a batch fetched by [Self::acquire_and_fetch] downstream, message by message. An empty
    /// batch marks the edge idle. Returns false if downstream is gone, so there is nothing left
    /// to read for.
    async fn process_batch(
        &mut self,
        (messages, mut permits, start): (Vec<Message>, OwnedSemaphorePermit, Instant),
        tx: &mpsc::Sender<MessageHandle>,
        cancel: &CancellationToken,
    ) -> Result<bool> {
        // tx is passed so that wmbs can be written to downstream
        self.handle_idle_watermarks(messages.is_empty(), tx).await?;

        for message in messages {
            let sent = self
                .process_message(message, tx, &mut permits, cancel.clone(), start)
                .await?;
            if !sent {
                return Ok(false);
            }
        }

        self.publish_read_processing_time(start);
        Ok(true)
    }

    fn publish_read_processing_time(&self, start: Instant) {
        pipeline_metrics()
            .forwarder
            .read_processing_time
            .get_or_create(&self.metric_labels)
            .observe(start.elapsed().as_micros() as f64);
    }

    /// Periodically mark WIP until ack/nack received, then perform final ack/nack and publish metrics.
    async fn wip_loop(mut params: WipParams) {
        // Create interval for WIP if supported by the reader
        let mut wip_interval = params.tick.map(time::interval);

        loop {
            tokio::select! {
                // Only tick if WIP is supported
                _ = async {
                    if let Some(ref mut interval) = wip_interval {
                        interval.tick().await
                    } else {
                        // If no WIP support, wait forever (never fires)
                        std::future::pending::<tokio::time::Instant>().await
                    }
                } => {
                    // mark_wip will be called only if interval returns
                    let _ = params.reader.mark_wip(&params.offset).await;
                },
                res = &mut params.ack_rx => {
                    match res.unwrap_or(ReadAck::Nak(None)) {
                        ReadAck::Ack => {
                            let ack_start = Instant::now();
                            if let Err(e) = Self::ack_with_retry(&params.reader, &params.offset, &params.cancel, params.ack_retry_timeout).await {
                                Self::publish_ack_retry_timeout_metric(params.stream_name, &e, "ack");
                                error!(?e, ?params.offset, "Failed to ack message after retries");
                            } else {
                                Self::publish_ack_metrics(
                                    params.stream_name,
                                    &params.labels,
                                    ack_start,
                                );
                            }
                        },
                        ReadAck::Nak(option) => {
                            let nack_start = Instant::now();
                            info!(?params.offset, "Nak received for offset");
                            if let Err(e) = Self::nak_with_retry(&params.reader, &params.offset, option, &params.cancel, params.ack_retry_timeout).await {
                                Self::publish_ack_retry_timeout_metric(params.stream_name, &e, "nack");
                                error!(?e, ?params.offset, "Failed to nack message after retries");
                            } else {
                                Self::publish_nack_metrics(
                                    params.stream_name,
                                    &params.labels,
                                    nack_start,
                                );
                            }
                        },
                    }

                    Self::publish_e2e_metric(&params.labels, params.message_processing_start);

                    params.tracker.delete(&params.offset).await.expect("Failed to remove offset from tracker");
                    break;
                }
            }
        }
    }

    /// invokes the ack with retries until it succeeds, the cancellation token is cancelled, or
    /// `timeout` (the ISB's ack wait) elapses.
    async fn ack_with_retry(
        reader: &ISBReaderRef,
        offset: &Offset,
        cancel: &CancellationToken,
        timeout: Option<Duration>,
    ) -> Result<()> {
        let interval = fixed::Interval::from_millis(ACK_RETRY_INTERVAL).take(ACK_RETRY_ATTEMPTS);
        let retry = Retry::new(
            interval,
            async || reader.ack(offset).await,
            |e: &Error| {
                if cancel.is_cancelled() {
                    error!(
                        ?e,
                        ?offset,
                        "Cancellation received, stopping Ack retry loop"
                    );
                    return false;
                }
                // Don't retry on OffsetNotFound - it won't succeed on retry
                if matches!(e, Error::ISB(ISBError::OffsetNotFound(_))) {
                    error!(?e, ?offset, "Offset not found, stopping Ack retry loop");
                    return false;
                }
                warn!(?e, ?offset, "Ack failed, retrying...");
                true
            },
        );
        Self::with_ack_retry_timeout(retry, timeout, offset, "Ack").await
    }

    /// invokes the nack with retries until it succeeds, the cancellation token is cancelled, or
    /// `timeout` (the ISB's ack wait) elapses.
    async fn nak_with_retry(
        reader: &ISBReaderRef,
        offset: &Offset,
        option: Option<NackOptions>,
        cancel: &CancellationToken,
        timeout: Option<Duration>,
    ) -> Result<()> {
        let interval = fixed::Interval::from_millis(ACK_RETRY_INTERVAL).take(ACK_RETRY_ATTEMPTS);
        let retry = Retry::new(
            interval,
            async || reader.nack(offset, option.clone()).await,
            |e: &Error| {
                if cancel.is_cancelled() {
                    error!(
                        ?e,
                        ?offset,
                        "Cancellation received, stopping Nak retry loop"
                    );
                    return false;
                }
                // Don't retry on OffsetNotFound - it won't succeed on retry
                if matches!(e, Error::ISB(ISBError::OffsetNotFound(_))) {
                    error!(?e, ?offset, "Offset not found, stopping Nak retry loop");
                    return false;
                }
                warn!(?e, ?offset, "Nak failed, retrying...");
                true
            },
        );
        let result = Self::with_ack_retry_timeout(retry, timeout, offset, "Nak").await;

        if result.is_ok() {
            info!(?offset, "Nak sent for offset");
        }
        result
    }

    /// Bounds an ack/nack retry loop by `timeout`. The timeout also covers a single attempt that
    /// never returns (e.g. the broker never answers), not just repeated failures.
    ///
    /// Once the ISB's ack wait has passed, the ISB has redelivered the message, so retrying the
    /// old delivery only keeps the inflight permit and the tracker entry (and with it the
    /// watermark) held. The redelivered copy is processed under the at-least-once guarantee.
    async fn with_ack_retry_timeout(
        retry: impl std::future::Future<Output = Result<()>>,
        timeout: Option<Duration>,
        offset: &Offset,
        op: &str,
    ) -> Result<()> {
        let Some(timeout) = timeout else {
            return retry.await;
        };
        match time::timeout(timeout, retry).await {
            Ok(result) => result,
            Err(_) => {
                warn!(
                    ?offset,
                    ?timeout,
                    "{op} did not succeed within the ack wait, giving up, the message will be redelivered"
                );
                Err(Error::ISB(ISBError::AckRetryTimeout(format!(
                    "{op} for offset {offset} did not succeed within {timeout:?}"
                ))))
            }
        }
    }

    fn publish_ack_retry_timeout_metric(stream_name: &'static str, err: &Error, op: &str) {
        if matches!(err, Error::ISB(ISBError::AckRetryTimeout(_))) {
            pipeline_metrics()
                .isb
                .ack_retry_timeout_total
                .get_or_create(&jetstream_isb_error_metrics_labels(
                    stream_name,
                    op.to_string(),
                ))
                .inc();
        }
    }

    /// Creates and writes a WMB message for reduce vertex when it is idle.
    async fn create_and_write_wmb_message_for_reduce(
        vertex_type: &str,
        partition: u16,
        idle_wmb: WMB,
        tx: &mpsc::Sender<MessageHandle>,
    ) -> Result<()> {
        if vertex_type != ReduceUDF.as_str() {
            return Ok(());
        }

        let idle_watermark = chrono::DateTime::from_timestamp_millis(idle_wmb.watermark)
            .expect("Failed to create watermark from WMB");
        let msg = Message {
            typ: MessageType::WMB,
            watermark: Some(idle_watermark),
            offset: Offset::Int(IntOffset::new(idle_wmb.offset, partition)),
            event_time: idle_watermark,
            id: crate::message::MessageID {
                vertex_name: get_vertex_name().to_string().into(),
                offset: idle_wmb.offset.to_string().into(),
                index: 0,
            },
            ..Default::default()
        };

        let read_msg: MessageHandle = msg.into();
        tx.send(read_msg).await.map_err(|_| {
            Error::ISB(crate::pipeline::isb::error::ISBError::Other(
                "Failed to send wmb message to channel".to_string(),
            ))
        })
    }

    fn publish_ack_metrics(stream_name: &'static str, labels: &MetricLabels, ack_start: Instant) {
        pipeline_metrics()
            .jetstream_isb
            .ack_time_total
            .get_or_create(&jetstream_isb_metrics_labels(stream_name))
            .observe(ack_start.elapsed().as_micros() as f64);
        pipeline_metrics()
            .isb
            .ack_time_total
            .get_or_create(&jetstream_isb_metrics_labels(stream_name))
            .observe(ack_start.elapsed().as_micros() as f64);
        pipeline_metrics()
            .forwarder
            .ack_processing_time
            .get_or_create(labels)
            .observe(ack_start.elapsed().as_micros() as f64);
        pipeline_metrics()
            .forwarder
            .ack_total
            .get_or_create(labels)
            .inc();
    }

    fn publish_nack_metrics(stream_name: &'static str, labels: &MetricLabels, nack_start: Instant) {
        pipeline_metrics()
            .jetstream_isb
            .nack_time_total
            .get_or_create(&jetstream_isb_metrics_labels(stream_name))
            .observe(nack_start.elapsed().as_micros() as f64);
        pipeline_metrics()
            .isb
            .nack_time_total
            .get_or_create(&jetstream_isb_metrics_labels(stream_name))
            .observe(nack_start.elapsed().as_micros() as f64);
        pipeline_metrics()
            .forwarder
            .nack_processing_time
            .get_or_create(labels)
            .observe(nack_start.elapsed().as_micros() as f64);
        pipeline_metrics()
            .forwarder
            .nack_total
            .get_or_create(labels)
            .inc();
    }

    fn publish_e2e_metric(labels: &MetricLabels, message_processing_start: Instant) {
        pipeline_metrics()
            .forwarder
            .e2e_time
            .get_or_create(labels)
            .observe(message_processing_start.elapsed().as_micros() as f64);
    }

    fn publish_read_metrics(labels: &MetricLabels, message: &Message) {
        let message_bytes = message.value.len();
        pipeline_metrics()
            .forwarder
            .read_total
            .get_or_create(labels)
            .inc();
        pipeline_metrics()
            .forwarder
            .data_read_total
            .get_or_create(labels)
            .inc();
        pipeline_metrics()
            .forwarder
            .read_bytes_total
            .get_or_create(labels)
            .inc_by(message_bytes as u64);
        pipeline_metrics()
            .forwarder
            .data_read_bytes_total
            .get_or_create(labels)
            .inc_by(message_bytes as u64);
    }

    /// Applies rate limiting and fetches the message batch.
    async fn apply_rate_limiting_and_fetch(&self, batch_size: usize) -> Vec<Message> {
        // Apply rate limiting if configured to determine effective batch size
        let effective_batch_size = match &self.rate_limiter {
            Some(rl) => {
                let acquired = rl
                    .acquire_n(Some(batch_size), Some(Duration::from_secs(1)))
                    .await;
                std::cmp::min(acquired, batch_size)
            }
            None => batch_size,
        };

        // Fetch message batch
        let batch = if effective_batch_size == 0 {
            // if throttled
            Vec::new()
        } else {
            match self
                .reader
                .fetch(effective_batch_size, self.read_timeout)
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    pipeline_metrics()
                        .jetstream_isb
                        .read_error_total
                        .get_or_create(&jetstream_isb_error_metrics_labels(
                            self.stream.name,
                            e.to_string(),
                        ))
                        .inc();
                    pipeline_metrics()
                        .isb
                        .read_error_total
                        .get_or_create(&jetstream_isb_error_metrics_labels(
                            self.stream.name,
                            e.to_string(),
                        ))
                        .inc();
                    warn!(?e, stream=?self.stream, "Failed to get message batch from ISB (ignoring, will be retried)");
                    Vec::new()
                }
            }
        };

        // Deposit unused tokens back if any
        if let Some(rl) = &self.rate_limiter {
            rl.deposit_unused(batch_size.saturating_sub(batch.len()))
                .await;
        }

        batch
    }

    /// Handles idle watermarks for the given batch.
    ///
    /// Only this stream's own empty read says its edge is idle. The idle watermark handed to the
    /// reducer is the min across every edge, so an edge that still has a backlog holds it back.
    async fn handle_idle_watermarks(
        &mut self,
        batch_is_empty: bool,
        wmb_tx: &mpsc::Sender<MessageHandle>,
    ) -> Result<()> {
        let (from_vertex, partition) = (self.stream.from_vertex, self.stream.partition);
        if !batch_is_empty {
            return self
                .tracker
                .set_idle_offset(from_vertex, partition, None)
                .await;
        }
        let Some(wm) = self.watermark.as_mut() else {
            return Ok(());
        };

        match wm.fetch_head_idle_wmb(&self.stream).await {
            Some(wmb) => {
                self.tracker
                    .set_idle_offset(from_vertex, partition, Some(wmb.offset))
                    .await?;
                // -1 means some edge has not been read yet, nothing to tell the reducer.
                if wmb.watermark >= 0 {
                    Self::create_and_write_wmb_message_for_reduce(
                        &self.vertex_type,
                        partition,
                        wmb,
                        wmb_tx,
                    )
                    .await?;
                }
            }
            None => {
                self.tracker
                    .set_idle_offset(from_vertex, partition, None)
                    .await?;
            }
        }
        Ok(())
    }

    /// Enriches the message with watermark, starts tracking it, and sends it to the downstream
    /// channel. Returns false if the downstream channel is closed.
    async fn process_message(
        &mut self,
        mut message: Message,
        tx: &mpsc::Sender<MessageHandle>,
        permits: &mut OwnedSemaphorePermit,
        cancel: CancellationToken,
        processing_start: Instant,
    ) -> Result<bool> {
        // Skip WMB control messages
        if let MessageType::WMB = message.typ {
            self.reader.ack(&message.offset).await?;
            return Ok(true);
        }

        // Enrich message with watermark
        if let Some(wm) = self.watermark.as_mut() {
            let watermark = wm
                .fetch_watermark(&self.stream, message.offset.clone())
                .await;
            message.watermark = Some(watermark);
        }

        // Insert into the tracker first, before constructing any AckHandle. A duplicate
        // in-flight delivery is dropped here so downstream components (UDF, sink) never
        // see the redelivery while the original copy is still being processed.
        //
        // We do NOT ack or nack the duplicate delivery against the broker. JetStream
        // tracks by stream_seq (not by delivery), and the JetStream reader's
        // `InflightMessages` holds at most one handle per offset - the most recent
        // fetch overwrites prior ones. The
        // original's eventual ack/nack via the current handle resolves the stream_seq
        // for all deliveries.
        match self.tracker.insert(&message).await {
            Ok(()) => {}
            Err(Error::DuplicateInflight(_)) => {
                warn!(
                    offset = ?message.offset,
                    "duplicate delivery, dropping; original copy drives broker ack/nack"
                );
                self.publish_duplicate_drop_metric(message.value.len());
                return Ok(true);
            }
            Err(e) => return Err(e),
        }

        // Publish read metrics
        Self::publish_read_metrics(&self.metric_labels, &message);

        // Tracing: start this pod's `vertex.process` span as a child of the upstream
        // vertex's context (carried in sys_metadata["tracing"]) and overwrite that key
        // with the new context so map/sink stage spans on this pod parent to *this*
        // pod's vertex.process. The short-lived isb.read span scopes the per-message
        // handoff into the downstream channel.
        let (platform_span, _isb_read_guard) =
            otel::start_vertex_process_from_isb(&mut message).into_parts();

        let (ack_tx, ack_rx) = oneshot::channel();
        let read_message = MessageHandle::new(message, ack_tx);
        read_message.set_pipeline_span(platform_span);

        // Spawn the WIP loop that ties the AckHandle to the broker ack/nack.
        self.spawn_wip_loop(
            read_message.message().offset.clone(),
            permits.split(1).expect("Failed to split permit"),
            cancel.clone(),
            processing_start,
            ack_rx,
        );

        // _isb_read_guard drops after the message is either handed off to the forwarder or the
        // channel send fails.
        Ok(tx.send(read_message).await.is_ok())
    }

    /// Spawns a task to periodically mark WIP until ack/nack is received and then forwards the
    /// final decision to the underlying reader.
    fn spawn_wip_loop(
        &self,
        offset: Offset,
        permit: OwnedSemaphorePermit,
        cancel: CancellationToken,
        processing_start: Instant,
        ack_rx: oneshot::Receiver<ReadAck>,
    ) {
        let tick = self.reader.wip_ack_interval();
        let params = WipParams {
            stream_name: self.stream.name,
            labels: Arc::clone(&self.metric_labels),
            reader: Arc::clone(&self.reader),
            offset,
            ack_rx,
            tick,
            _permit: permit,
            cancel,
            message_processing_start: processing_start,
            tracker: self.tracker.clone(),
            ack_retry_timeout: self.ack_retry_timeout,
        };

        tokio::spawn(async move {
            Self::wip_loop(params).await;
        });
    }

    /// Publishes the drop metric when a duplicate is detected on the ISB read path.
    /// Pipeline-only path — the ISB reader is not used in monovertex mode, so there
    /// is no monovertex counterpart to increment here.
    fn publish_duplicate_drop_metric(&self, bytes: usize) {
        let labels = pipeline_drop_metric_labels(&self.vertex_type, self.stream.name, "duplicate");
        pipeline_metrics()
            .forwarder
            .drop_total
            .get_or_create(&labels)
            .inc();
        pipeline_metrics()
            .forwarder
            .drop_bytes_total
            .get_or_create(&labels)
            .inc_by(bytes as u64);
    }

    /// Wait until all inflight messages of this stream are acked/nacked before shutting down.
    async fn cleanup_on_shutdown(&self) -> Result<()> {
        info!(
            stream = self.stream.name,
            "ISBReaderOrchestrator is shutting down (pending={}), waiting for inflight messages to be acked/nacked",
            self.max_ack_pending - self.semaphore.available_permits()
        );
        // Wait for inflight messages to finish
        let _ = Arc::clone(&self.semaphore)
            .acquire_many_owned(self.max_ack_pending as u32)
            .await;

        info!(
            stream = self.stream.name,
            "ISBReaderOrchestrator cleanup on shutdown completed."
        );

        Ok(())
    }
}

struct WipParams {
    stream_name: &'static str,
    labels: MetricLabels,
    reader: ISBReaderRef,
    offset: Offset,
    ack_rx: oneshot::Receiver<ReadAck>,
    tick: Option<Duration>,
    _permit: OwnedSemaphorePermit, // drop guard
    cancel: CancellationToken,
    message_processing_start: Instant,
    tracker: Tracker,
    ack_retry_timeout: Option<Duration>,
}

/// Components needed to create an ISB reader.
///
/// This struct holds all the configuration and runtime components needed
/// to create an ISB reader. It is ISB-agnostic - the actual reader creation
/// is handled by the ISBFactory.
#[derive(Clone)]
pub(crate) struct ISBReaderComponents {
    pub vertex_type: String,
    pub tracker: Tracker,
    pub batch_size: usize,
    pub read_timeout: Duration,
    pub watermark_handle: Option<ISBWatermarkHandle>,
}

impl ISBReaderComponents {
    pub fn new<C: crate::typ::NumaflowTypeConfig>(
        watermark_handle: Option<ISBWatermarkHandle>,
        context: &crate::pipeline::PipelineContext<'_, C>,
    ) -> Self {
        Self {
            vertex_type: context.config.vertex_type.to_string(),
            tracker: context.tracker.clone(),
            batch_size: context.config.batch_size,
            read_timeout: context.config.read_timeout,
            watermark_handle,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::io::Write;
    use std::sync::Arc;

    use super::*;
    use crate::config::pipeline::isb::{BufferReaderConfig, CompressionType, ISBConfig};
    use crate::message::{Message, MessageID};
    use crate::pipeline::isb::ISBReader;
    use crate::pipeline::isb::error::ISBError;
    use crate::pipeline::isb::jetstream::js_reader::JetStreamReader;
    use crate::pipeline::isb::reader::{ISBReaderComponents, ISBReaderOrchestrator};
    use crate::tracker::Tracker;
    use async_nats::jetstream;
    use async_nats::jetstream::consumer::PullConsumer;
    use async_nats::jetstream::{consumer, stream};
    use bytes::{Bytes, BytesMut};
    use chrono::Utc;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use tokio::time::sleep;
    use tokio_stream::StreamExt;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn simple_permit_test() {
        use tokio::sync::Semaphore;

        let sem = Arc::new(Semaphore::new(20));
        let mut permit = Arc::clone(&sem).acquire_many_owned(10).await.unwrap();
        assert_eq!(sem.available_permits(), 10);

        assert_eq!(permit.num_permits(), 10);
        let first_split = permit.split(5).unwrap();
        assert_eq!(first_split.num_permits(), 5);
        assert_eq!(permit.num_permits(), 5);

        let second_split = permit.split(3).unwrap();
        assert_eq!(second_split.num_permits(), 3);
        assert_eq!(permit.num_permits(), 2);

        assert_eq!(sem.available_permits(), 10);

        drop(first_split);
        assert_eq!(sem.available_permits(), 15);

        drop(second_split);
        assert_eq!(sem.available_permits(), 18);

        drop(permit);
        assert_eq!(sem.available_permits(), 20);
    }

    #[cfg(feature = "nats-tests")]
    #[tokio::test]
    async fn test_jetstream_read() {
        let js_url = "localhost:4222";
        // Create JetStream context
        let client = async_nats::connect(js_url).await.unwrap();
        let context = jetstream::new(client);

        let stream = Stream::new("test_jetstream_read", "test", 0);
        // Delete stream if it exists
        let _ = context.delete_stream(stream.name).await;
        context
            .get_or_create_stream(stream::Config {
                name: stream.name.to_string(),
                subjects: vec![stream.name.to_string()],
                max_message_size: 1024,
                ..Default::default()
            })
            .await
            .unwrap();

        let _consumer = context
            .create_consumer_on_stream(
                consumer::Config {
                    name: Some(stream.name.to_string()),
                    ack_policy: consumer::AckPolicy::Explicit,
                    ..Default::default()
                },
                stream.name,
            )
            .await
            .unwrap();

        let buf_reader_config = BufferReaderConfig {
            streams: vec![],
            wip_ack_interval: Duration::from_millis(5),
            ..Default::default()
        };
        let tracker = Tracker::new(CancellationToken::new());

        let js_reader = JetStreamReader::new(stream.clone(), context.clone(), None)
            .await
            .unwrap();

        let isb_reader_components = ISBReaderComponents {
            vertex_type: "Map".to_string(),
            tracker: tracker.clone(),
            batch_size: 500,
            read_timeout: Duration::from_millis(100),
            watermark_handle: None,
        };

        let isb_reader: ISBReaderOrchestrator<crate::typ::WithoutRateLimiter> =
            ISBReaderOrchestrator::new(
                isb_reader_components,
                vec![ISBStreamReader {
                    stream: stream.clone(),
                    config: buf_reader_config,
                    reader: Arc::new(js_reader) as crate::pipeline::isb::dyn_adapter::ISBReaderRef,
                }],
                None,
            )
            .await
            .unwrap();

        let reader_cancel_token = CancellationToken::new();
        let read_stream = isb_reader.streams().next().cloned().unwrap();
        let (mut js_reader_rx, js_reader_task) = isb_reader
            .streaming_read(
                std::slice::from_ref(&read_stream),
                reader_cancel_token.clone(),
            )
            .await
            .unwrap();

        let mut offsets = vec![];
        for i in 0..10 {
            let offset = Offset::Int(IntOffset::new(i + 1, 0));
            offsets.push(offset.clone());
            let message = Message {
                typ: Default::default(),
                keys: Arc::from(vec![format!("key_{}", i)]),
                tags: None,
                value: format!("message {}", i).as_bytes().to_vec().into(),
                offset,
                event_time: Utc::now(),
                watermark: None,
                id: MessageID {
                    vertex_name: "vertex".to_string().into(),
                    offset: format!("offset_{}", i).into(),
                    index: i as i32,
                },
                ..Default::default()
            };
            let message_bytes: BytesMut = message.try_into().unwrap();
            context
                .publish(stream.name, message_bytes.into())
                .await
                .unwrap();
        }

        let mut buffer = vec![];
        for _ in 0..10 {
            let Some(val) = js_reader_rx.next().await else {
                break;
            };
            buffer.push(val);
        }

        assert_eq!(
            buffer.len(),
            10,
            "Expected 10 messages from the jetstream reader"
        );
        // Mark all messages as success to ACK them
        mark_success_batch!(buffer);

        reader_cancel_token.cancel();
        js_reader_task.await.unwrap().unwrap();
        context.delete_stream(stream.name).await.unwrap();
    }

    #[cfg(feature = "nats-tests")]
    #[tokio::test]
    async fn test_jetstream_ack() {
        let js_url = "localhost:4222";
        // Create JetStream context
        let client = async_nats::connect(js_url).await.unwrap();
        let context = jetstream::new(client);
        let tracker = Tracker::new(CancellationToken::new());

        let js_stream = Stream::new("test-ack", "test", 0);
        // Delete stream if it exists
        let _ = context.delete_stream(js_stream.name).await;
        context
            .get_or_create_stream(stream::Config {
                name: js_stream.to_string(),
                subjects: vec![js_stream.to_string()],
                max_message_size: 1024,
                ..Default::default()
            })
            .await
            .unwrap();

        let _consumer = context
            .create_consumer_on_stream(
                consumer::Config {
                    name: Some(js_stream.to_string()),
                    ack_policy: consumer::AckPolicy::Explicit,
                    ..Default::default()
                },
                js_stream.name.to_string(),
            )
            .await
            .unwrap();

        let buf_reader_config = BufferReaderConfig {
            streams: vec![],
            wip_ack_interval: Duration::from_millis(5),
            ..Default::default()
        };

        let js_reader = JetStreamReader::new(js_stream.clone(), context.clone(), None)
            .await
            .unwrap();

        let isb_reader_components = ISBReaderComponents {
            vertex_type: "Map".to_string(),
            tracker: tracker.clone(),
            batch_size: 1,
            read_timeout: Duration::from_millis(100),
            watermark_handle: None,
        };

        let isb_reader: ISBReaderOrchestrator<crate::typ::WithoutRateLimiter> =
            ISBReaderOrchestrator::new(
                isb_reader_components,
                vec![ISBStreamReader {
                    stream: js_stream.clone(),
                    config: buf_reader_config,
                    reader: Arc::new(js_reader) as crate::pipeline::isb::dyn_adapter::ISBReaderRef,
                }],
                None,
            )
            .await
            .unwrap();

        let reader_cancel_token = CancellationToken::new();
        let read_stream = isb_reader.streams().next().cloned().unwrap();
        let (mut js_reader_rx, js_reader_task) = isb_reader
            .streaming_read(
                std::slice::from_ref(&read_stream),
                reader_cancel_token.clone(),
            )
            .await
            .unwrap();

        let mut offsets = vec![];
        // write 5 messages
        for i in 0..5 {
            let message = Message {
                typ: Default::default(),
                keys: Arc::from(vec![format!("key_{}", i)]),
                tags: None,
                value: format!("message {}", i).as_bytes().to_vec().into(),
                offset: Offset::Int(IntOffset::new(i + 1, 0)),
                event_time: Utc::now(),
                watermark: None,
                id: MessageID {
                    vertex_name: "vertex".to_string().into(),
                    offset: format!("{}-0", i + 1).into(),
                    index: i as i32,
                },
                ..Default::default()
            };
            offsets.push(message.offset.clone());
            let message_bytes: BytesMut = message.try_into().unwrap();
            context
                .publish(js_stream.name, message_bytes.into())
                .await
                .unwrap();
        }

        for _ in 0..5 {
            let Some(val) = js_reader_rx.next().await else {
                break;
            };
            // Mark as success to ACK the message
            mark_success!(val);
        }

        // wait until the tracker becomes empty, don't wait more than 1 second
        tokio::time::timeout(Duration::from_secs(1), async {
            while !tracker.is_empty().await.unwrap() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Tracker is not empty after 1 second");

        let mut consumer: PullConsumer = context
            .get_consumer_from_stream(js_stream.name, js_stream.name)
            .await
            .unwrap();

        let consumer_info = consumer.info().await.unwrap();

        assert_eq!(consumer_info.num_pending, 0);
        assert_eq!(consumer_info.num_ack_pending, 0);

        reader_cancel_token.cancel();
        js_reader_task.await.unwrap().unwrap();

        context.delete_stream(js_stream.name).await.unwrap();
    }

    #[cfg(feature = "nats-tests")]
    #[tokio::test]
    async fn test_compression_with_empty_payload() {
        let js_url = "localhost:4222";
        // Create JetStream context
        let client = async_nats::connect(js_url).await.unwrap();
        let context = jetstream::new(client);

        let stream = Stream::new("test_compression_empty", "test", 0);
        // Delete stream if it exists
        let _ = context.delete_stream(stream.name).await;
        context
            .get_or_create_stream(stream::Config {
                name: stream.name.to_string(),
                subjects: vec![stream.name.to_string()],
                max_message_size: 1024,
                ..Default::default()
            })
            .await
            .unwrap();

        let _consumer = context
            .create_consumer_on_stream(
                consumer::Config {
                    name: Some(stream.name.to_string()),
                    ack_policy: consumer::AckPolicy::Explicit,
                    ..Default::default()
                },
                stream.name,
            )
            .await
            .unwrap();

        // Create ISB config with gzip compression
        let isb_config = ISBConfig {
            compression: crate::config::pipeline::isb::Compression {
                compress_type: CompressionType::Gzip,
            },
        };

        let buf_reader_config = BufferReaderConfig {
            streams: vec![],
            wip_ack_interval: Duration::from_millis(5),
            ..Default::default()
        };
        let tracker = Tracker::new(CancellationToken::new());

        let js_reader =
            JetStreamReader::new(stream.clone(), context.clone(), Some(isb_config.clone()))
                .await
                .unwrap();

        let isb_reader_components = ISBReaderComponents {
            vertex_type: "Map".to_string(),
            tracker: tracker.clone(),
            batch_size: 500,
            read_timeout: Duration::from_millis(100),
            watermark_handle: None,
        };

        let isb_reader: ISBReaderOrchestrator<crate::typ::WithoutRateLimiter> =
            ISBReaderOrchestrator::new(
                isb_reader_components,
                vec![ISBStreamReader {
                    stream: stream.clone(),
                    config: buf_reader_config,
                    reader: Arc::new(js_reader) as crate::pipeline::isb::dyn_adapter::ISBReaderRef,
                }],
                None,
            )
            .await
            .unwrap();

        let reader_cancel_token = CancellationToken::new();
        let read_stream = isb_reader.streams().next().cloned().unwrap();
        let (mut js_reader_rx, js_reader_task) = isb_reader
            .streaming_read(
                std::slice::from_ref(&read_stream),
                reader_cancel_token.clone(),
            )
            .await
            .unwrap();

        let mut compressed = GzEncoder::new(Vec::new(), Compression::default());
        compressed
            .write_all(Bytes::new().as_ref())
            .map_err(|e| {
                Error::ISB(ISBError::Other(format!(
                    "Failed to compress message (write_all): {}",
                    e
                )))
            })
            .unwrap();

        let body = Bytes::from(
            compressed
                .finish()
                .map_err(|e| {
                    Error::ISB(ISBError::Other(format!(
                        "Failed to compress message (finish): {}",
                        e
                    )))
                })
                .unwrap(),
        );

        // Create a message with empty payload
        let offset = Offset::Int(IntOffset::new(1, 0));
        let message = Message {
            typ: Default::default(),
            keys: Arc::from(vec!["empty_key".to_string()]),
            tags: None,
            value: body, // Empty payload
            offset: offset.clone(),
            event_time: Utc::now(),
            watermark: None,
            id: MessageID {
                vertex_name: "vertex".to_string().into(),
                offset: "offset_1".into(),
                index: 0,
            },
            ..Default::default()
        };

        // Convert message to bytes and publish it
        let message_bytes: BytesMut = message.try_into().unwrap();
        context
            .publish(stream.name, message_bytes.into())
            .await
            .unwrap();

        // Read the message back
        let received_message = js_reader_rx.next().await.expect("Should receive a message");

        // Verify the message was correctly decompressed
        assert_eq!(
            received_message.message().value.len(),
            0,
            "Empty payload should remain empty after compression/decompression"
        );
        assert_eq!(
            received_message.message().keys.as_ref(),
            &["empty_key".to_string()]
        );
        assert_eq!(
            received_message.message().offset.to_string(),
            offset.to_string()
        );

        // Mark as success to ACK the message (this consumes the message)
        mark_success!(received_message);

        reader_cancel_token.cancel();
        js_reader_task.await.unwrap().unwrap();
        context.delete_stream(stream.name).await.unwrap();
    }

    #[cfg(feature = "nats-tests")]
    #[tokio::test]
    async fn test_nack_with_retry_success() {
        let js_url = "localhost:4222";
        let client = async_nats::connect(js_url).await.unwrap();
        let context = jetstream::new(client);

        let stream = Stream::new("test_nack_retry_success", "test", 0);
        let _ = context.delete_stream(stream.name).await;
        context
            .get_or_create_stream(stream::Config {
                name: stream.name.to_string(),
                subjects: vec![stream.name.to_string()],
                max_message_size: 1024,
                ..Default::default()
            })
            .await
            .unwrap();

        let _consumer = context
            .create_consumer_on_stream(
                consumer::Config {
                    name: Some(stream.name.to_string()),
                    ack_policy: consumer::AckPolicy::Explicit,
                    ..Default::default()
                },
                stream.name,
            )
            .await
            .unwrap();

        let js_reader = JetStreamReader::new(stream.clone(), context.clone(), None)
            .await
            .unwrap();

        // Publish a message
        let message = Message {
            keys: Arc::from(vec!["test-key".to_string()]),
            value: Bytes::from("test message"),
            offset: Offset::Int(IntOffset::new(1, 0)),
            event_time: Utc::now(),
            id: MessageID {
                vertex_name: "vertex".to_string().into(),
                offset: "offset_1".into(),
                index: 0,
            },
            ..Default::default()
        };

        let message_bytes: BytesMut = message.try_into().unwrap();
        context
            .publish(stream.name, message_bytes.into())
            .await
            .unwrap();

        // Fetch the message to populate the reader's inflight messages
        let messages = js_reader
            .fetch(1, Duration::from_millis(1000))
            .await
            .unwrap();
        assert_eq!(messages.len(), 1);

        let offset = messages
            .first()
            .expect("Expected at least one message")
            .offset
            .clone();
        let cancel_token = CancellationToken::new();
        let js_reader: ISBReaderRef = Arc::new(js_reader);

        // Test nack_with_retry - should succeed
        let result = StreamWorker::<crate::typ::WithoutRateLimiter>::nak_with_retry(
            &js_reader,
            &offset,
            None,
            &cancel_token,
            None,
        )
        .await;
        assert!(result.is_ok(), "nack_with_retry should succeed");

        // Verify message is back in pending
        let pending = js_reader.pending().await.unwrap();
        assert_eq!(pending, Some(1));

        context.delete_stream(stream.name).await.unwrap();
    }
    /// A message nacked with a `delay` must NOT be redelivered before the delay elapses,
    /// and MUST be redelivered afterwards. This verifies that the JetStream ISB reader
    /// honors `NackOptions.delay` via `AckKind::Nak(Some(delay))`.
    #[cfg(feature = "nats-tests")]
    #[tokio::test]
    async fn test_nack_with_delay_defers_redelivery() {
        let js_url = "localhost:4222";
        let client = async_nats::connect(js_url).await.unwrap();
        let context = jetstream::new(client);

        let stream = Stream::new("test_nack_delay", "test", 0);
        let _ = context.delete_stream(stream.name).await;
        context
            .get_or_create_stream(stream::Config {
                name: stream.name.to_string(),
                subjects: vec![stream.name.to_string()],
                max_message_size: 1024,
                ..Default::default()
            })
            .await
            .unwrap();

        // Large ack_wait so the original delivery does not auto-redeliver before our
        // explicit nack-with-delay drives the redelivery timing.
        context
            .create_consumer_on_stream(
                consumer::Config {
                    name: Some(stream.name.to_string()),
                    ack_policy: consumer::AckPolicy::Explicit,
                    ack_wait: Duration::from_secs(60),
                    ..Default::default()
                },
                stream.name,
            )
            .await
            .unwrap();

        let js_reader = JetStreamReader::new(stream.clone(), context.clone(), None)
            .await
            .unwrap();

        // Publish and fetch one message to populate the reader's inflight messages.
        let message = Message {
            keys: Arc::from(vec!["k".to_string()]),
            value: Bytes::from("delayed"),
            offset: Offset::Int(IntOffset::new(1, 0)),
            event_time: Utc::now(),
            id: MessageID {
                vertex_name: "vertex".to_string().into(),
                offset: "offset_1".into(),
                index: 0,
            },
            ..Default::default()
        };
        let message_bytes: BytesMut = message.try_into().unwrap();
        context
            .publish(stream.name, message_bytes.into())
            .await
            .unwrap();

        let messages = js_reader
            .fetch(1, Duration::from_millis(1000))
            .await
            .unwrap();
        assert_eq!(messages.len(), 1);
        let offset = messages.first().unwrap().offset.clone();

        // Nack with a 3s redelivery delay.
        let opts = NackOptions {
            delay: Some(3000),
            max_deliveries: None,
            reason: Some("retry later".to_string()),
            nack_map: HashMap::new(),
        };
        js_reader.nack(&offset, Some(opts)).await.unwrap();

        // Before the delay elapses, the message must NOT be redelivered.
        let early = js_reader
            .fetch(1, Duration::from_millis(1000))
            .await
            .unwrap();
        assert!(
            early.is_empty(),
            "message was redelivered before the nack delay elapsed"
        );

        // After the delay elapses, the message must be redelivered.
        tokio::time::sleep(Duration::from_secs(3)).await;
        let redelivered = js_reader
            .fetch(1, Duration::from_millis(2000))
            .await
            .unwrap();
        assert_eq!(
            redelivered.len(),
            1,
            "message was not redelivered after the nack delay elapsed"
        );
        assert_eq!(
            redelivered.first().unwrap().offset.to_string(),
            offset.to_string()
        );

        context.delete_stream(stream.name).await.unwrap();
    }

    #[cfg(feature = "nats-tests")]
    #[tokio::test]
    async fn test_nack_with_retry_missing_offset() {
        let js_url = "localhost:4222";
        let client = async_nats::connect(js_url).await.unwrap();
        let context = jetstream::new(client);

        let stream = Stream::new("test_nack_retry_missing", "test", 0);
        let _ = context.delete_stream(stream.name).await;
        context
            .get_or_create_stream(stream::Config {
                name: stream.name.to_string(),
                subjects: vec![stream.name.to_string()],
                max_message_size: 1024,
                ..Default::default()
            })
            .await
            .unwrap();

        let _consumer = context
            .create_consumer_on_stream(
                consumer::Config {
                    name: Some(stream.name.to_string()),
                    ack_policy: consumer::AckPolicy::Explicit,
                    ..Default::default()
                },
                stream.name,
            )
            .await
            .unwrap();

        let js_reader = JetStreamReader::new(stream.clone(), context.clone(), None)
            .await
            .unwrap();
        let js_reader: ISBReaderRef = Arc::new(js_reader);

        // Try to nack an offset that doesn't exist
        let missing_offset = Offset::Int(IntOffset::new(999, 0));
        let cancel_token = CancellationToken::new();

        // Test nack_with_retry - should fail with OffsetNotFound
        let result = StreamWorker::<crate::typ::WithoutRateLimiter>::nak_with_retry(
            &js_reader,
            &missing_offset,
            None,
            &cancel_token,
            None,
        )
        .await;
        assert!(
            result.is_err(),
            "nack_with_retry should fail for missing offset"
        );

        if let Err(Error::ISB(ISBError::OffsetNotFound(msg))) = result {
            assert!(msg.contains("999"));
        } else {
            panic!("Expected ISBError::OffsetNotFound");
        }

        context.delete_stream(stream.name).await.unwrap();
    }

    #[cfg(feature = "nats-tests")]
    #[tokio::test]
    async fn test_ack_with_retry_success() {
        let js_url = "localhost:4222";
        let client = async_nats::connect(js_url).await.unwrap();
        let context = jetstream::new(client);

        let stream = Stream::new("test_ack_retry_success", "test", 0);
        let _ = context.delete_stream(stream.name).await;
        context
            .get_or_create_stream(stream::Config {
                name: stream.name.to_string(),
                subjects: vec![stream.name.to_string()],
                max_message_size: 1024,
                ..Default::default()
            })
            .await
            .unwrap();

        let _consumer = context
            .create_consumer_on_stream(
                consumer::Config {
                    name: Some(stream.name.to_string()),
                    ack_policy: consumer::AckPolicy::Explicit,
                    ..Default::default()
                },
                stream.name,
            )
            .await
            .unwrap();

        let js_reader = JetStreamReader::new(stream.clone(), context.clone(), None)
            .await
            .unwrap();

        // Publish a message
        let message = Message {
            keys: Arc::from(vec!["test-key".to_string()]),
            value: Bytes::from("test message"),
            offset: Offset::Int(IntOffset::new(1, 0)),
            event_time: Utc::now(),
            id: MessageID {
                vertex_name: "vertex".to_string().into(),
                offset: "offset_1".into(),
                index: 0,
            },
            ..Default::default()
        };

        let message_bytes: BytesMut = message.try_into().unwrap();
        context
            .publish(stream.name, message_bytes.into())
            .await
            .unwrap();

        // Fetch the message to populate the reader's inflight messages
        let messages = js_reader
            .fetch(1, Duration::from_millis(1000))
            .await
            .unwrap();
        assert_eq!(messages.len(), 1);

        let offset = messages
            .first()
            .expect("Expected at least one message")
            .offset
            .clone();
        let cancel_token = CancellationToken::new();
        let js_reader: ISBReaderRef = Arc::new(js_reader);

        // Test ack_with_retry - should succeed
        let result = StreamWorker::<crate::typ::WithoutRateLimiter>::ack_with_retry(
            &js_reader,
            &offset,
            &cancel_token,
            None,
        )
        .await;
        assert!(result.is_ok(), "ack_with_retry should succeed");

        // Verify message is acked
        let pending = js_reader.pending().await.unwrap();
        assert_eq!(pending, Some(0));

        context.delete_stream(stream.name).await.unwrap();
    }

    #[cfg(feature = "nats-tests")]
    #[tokio::test]
    async fn test_ack_with_retry_missing_offset() {
        let js_url = "localhost:4222";
        let client = async_nats::connect(js_url).await.unwrap();
        let context = jetstream::new(client);

        let stream = Stream::new("test_ack_retry_missing", "test", 0);
        let _ = context.delete_stream(stream.name).await;
        context
            .get_or_create_stream(stream::Config {
                name: stream.name.to_string(),
                subjects: vec![stream.name.to_string()],
                max_message_size: 1024,
                ..Default::default()
            })
            .await
            .unwrap();

        let _consumer = context
            .create_consumer_on_stream(
                consumer::Config {
                    name: Some(stream.name.to_string()),
                    ack_policy: consumer::AckPolicy::Explicit,
                    ..Default::default()
                },
                stream.name,
            )
            .await
            .unwrap();

        let js_reader = JetStreamReader::new(stream.clone(), context.clone(), None)
            .await
            .unwrap();
        let js_reader: ISBReaderRef = Arc::new(js_reader);

        // Try to ack an offset that doesn't exist
        let missing_offset = Offset::Int(IntOffset::new(999, 0));
        let cancel_token = CancellationToken::new();

        // Test ack_with_retry - should fail with OffsetNotFound
        let result = StreamWorker::<crate::typ::WithoutRateLimiter>::ack_with_retry(
            &js_reader,
            &missing_offset,
            &cancel_token,
            None,
        )
        .await;
        assert!(
            result.is_err(),
            "ack_with_retry should fail for missing offset"
        );

        if let Err(Error::ISB(ISBError::OffsetNotFound(msg))) = result {
            assert!(msg.contains("999"));
        } else {
            panic!("Expected ISBError::OffsetNotFound");
        }

        context.delete_stream(stream.name).await.unwrap();
    }
}

// SimpleBuffer Integration Tests
// These tests use SimpleBuffer to test ISBReaderOrchestrator without a distributed ISB.
#[cfg(test)]
mod simplebuffer_tests {
    use super::*;
    use crate::message::MessageID;
    use crate::pipeline::isb::dyn_adapter::ISBReaderRef;
    use crate::pipeline::isb::inmemory::{SimpleBuffer, SimpleBufferAdapter, WithSimpleBuffer};
    use bytes::Bytes;
    use chrono::Utc;
    use std::collections::HashMap;
    use tokio::time::sleep;
    use tokio_stream::StreamExt;
    use tokio_util::sync::CancellationToken;

    /// Helper to create ISBReaderOrchestrator with SimpleBuffer
    async fn create_orchestrator(
        adapter: &SimpleBufferAdapter,
        batch_size: usize,
        max_ack_pending: usize,
    ) -> (
        ISBReaderOrchestrator<WithSimpleBuffer>,
        Tracker,
        CancellationToken,
    ) {
        let stream = Stream::new("test-stream", "test", 0);
        let cancel = CancellationToken::new();
        let tracker = Tracker::new(cancel.clone());

        let buf_reader_config = BufferReaderConfig {
            streams: vec![],
            wip_ack_interval: Duration::from_millis(10),
            max_ack_pending,
        };

        let components = ISBReaderComponents {
            vertex_type: "Map".to_string(),
            tracker: tracker.clone(),
            batch_size,
            read_timeout: Duration::from_millis(50),
            watermark_handle: None,
        };

        let orchestrator: ISBReaderOrchestrator<WithSimpleBuffer> = ISBReaderOrchestrator::new(
            components,
            vec![ISBStreamReader {
                stream,
                config: buf_reader_config,
                reader: Arc::new(adapter.reader()) as ISBReaderRef,
            }],
            None,
        )
        .await
        .unwrap();

        (orchestrator, tracker, cancel)
    }

    /// Helper to write messages to the buffer
    async fn write_messages(adapter: &SimpleBufferAdapter, count: usize) {
        let writer = adapter.writer();
        for i in 0..count {
            use crate::pipeline::isb::ISBWriter;
            let msg = Message {
                typ: Default::default(),
                keys: Arc::new([format!("key-{}", i)]),
                tags: None,
                value: Bytes::from(format!("payload-{}", i)),
                offset: Offset::Int(IntOffset::new(i as i64, 0)),
                event_time: Utc::now(),
                watermark: None,
                id: MessageID {
                    vertex_name: "test".into(),
                    index: i as i32,
                    offset: format!("{}", i).into(),
                },
                headers: Arc::new(HashMap::new()),
                metadata: None,
                is_late: false,
                nack_options: None,
            };
            writer.write(msg).await.expect("write should succeed");
        }
    }

    /// Test: streaming_read happy path - read messages, ack them, verify completion
    #[tokio::test]
    async fn test_streaming_read_and_ack_flow() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        write_messages(&adapter, 5).await;

        let (orchestrator, tracker, cancel) = create_orchestrator(&adapter, 10, 100).await;

        let read_stream = orchestrator.streams().next().cloned().unwrap();
        let (mut rx, handle) = orchestrator
            .streaming_read(std::slice::from_ref(&read_stream), cancel.clone())
            .await
            .unwrap();

        // Read all 5 messages
        let mut received = Vec::new();
        for _ in 0..5 {
            if let Some(msg) = rx.next().await {
                received.push(msg);
            }
        }
        assert_eq!(received.len(), 5, "Should receive all 5 messages");

        // Ack all messages by marking them as success
        for msg in received {
            mark_success!(msg);
        }

        // Wait for tracker to become empty (all acks processed)
        tokio::time::timeout(Duration::from_secs(2), async {
            while !tracker.is_empty().await.unwrap() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Tracker should become empty after acks");

        // Cancel and verify clean shutdown
        cancel.cancel();
        handle.await.unwrap().unwrap();
    }

    /// Test: reading from and acking on the in-memory ISB reports the
    /// ISB-agnostic metrics.
    #[tokio::test]
    async fn test_inmemory_read_emits_isb_metrics() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        write_messages(&adapter, 3).await;

        let (orchestrator, tracker, cancel) = create_orchestrator(&adapter, 10, 100).await;
        let read_stream = orchestrator.streams().next().cloned().unwrap();
        let (mut rx, handle) = orchestrator
            .streaming_read(std::slice::from_ref(&read_stream), cancel.clone())
            .await
            .unwrap();

        for _ in 0..3 {
            let msg = rx.next().await.expect("should receive message");
            mark_success!(msg);
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            while !tracker.is_empty().await.unwrap() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Tracker should become empty after acks");
        cancel.cancel();
        handle.await.unwrap().unwrap();

        // create_orchestrator reads the "test-stream" stream
        let labels = jetstream_isb_metrics_labels("test-stream");
        let isb = &pipeline_metrics().isb;
        assert!(isb.read_time_total.get(&labels).is_some());
        assert!(isb.ack_time_total.get(&labels).is_some());
    }

    /// Test: fetch errors are handled gracefully and reading continues
    #[tokio::test]
    async fn test_fetch_error_recovery() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        write_messages(&adapter, 3).await;

        // Inject 2 fetch failures
        adapter.error_injector().fail_fetches(2);

        let (orchestrator, _tracker, cancel) = create_orchestrator(&adapter, 10, 100).await;

        let read_stream = orchestrator.streams().next().cloned().unwrap();
        let (mut rx, handle) = orchestrator
            .streaming_read(std::slice::from_ref(&read_stream), cancel.clone())
            .await
            .unwrap();

        // Despite fetch failures, we should eventually get messages
        let mut received = Vec::new();
        let timeout_result = tokio::time::timeout(Duration::from_secs(2), async {
            while received.len() < 3 {
                if let Some(msg) = rx.next().await {
                    received.push(msg);
                }
            }
        })
        .await;

        assert!(
            timeout_result.is_ok(),
            "Should recover from fetch errors and receive messages"
        );
        assert_eq!(received.len(), 3);

        // Ack all messages by marking them as success
        for msg in received {
            mark_success!(msg);
        }

        cancel.cancel();
        handle.await.unwrap().unwrap();
    }

    /// Test: ack retries on transient failures and eventually succeeds
    /// Note: We only test ack retries here because nacks cause message redelivery,
    /// which creates an infinite fetch loop with the streaming_read.
    #[tokio::test]
    async fn test_ack_retry_on_transient_failures() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        write_messages(&adapter, 2).await;

        let (orchestrator, tracker, cancel) = create_orchestrator(&adapter, 10, 100).await;

        let read_stream = orchestrator.streams().next().cloned().unwrap();
        let (mut rx, handle) = orchestrator
            .streaming_read(std::slice::from_ref(&read_stream), cancel.clone())
            .await
            .unwrap();

        // Read both messages
        let msg1 = rx.next().await.expect("Should receive first message");
        let msg2 = rx.next().await.expect("Should receive second message");

        // Inject ack failures - will retry and succeed after 2 failures
        // With ACK_RETRY_INTERVAL=100ms, 2 failures = ~200ms of retries per message
        adapter.error_injector().fail_acks(4); // 2 failures per message * 2 messages
        drop(msg1);
        drop(msg2);

        // Wait for tracker to process both (ack retries should succeed)
        // Allow 5 seconds: 4 retries * 100ms = 400ms + buffer
        let result = tokio::time::timeout(Duration::from_secs(5), async {
            while !tracker.is_empty().await.unwrap() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await;

        // Cancel before checking result to ensure cleanup
        cancel.cancel();

        // Check the result
        result.expect("Tracker should become empty after retried acks");

        // Wait for handle with a timeout to avoid hanging
        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
    }

    /// Test: ack/nack stops immediately on OffsetNotFound (non-retryable error)
    #[tokio::test]
    async fn test_ack_nack_stops_on_offset_not_found() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        let reader = adapter.reader();
        let reader: ISBReaderRef = Arc::new(reader) as ISBReaderRef;
        let cancel = CancellationToken::new();

        // Test ack with non-existent offset
        let missing_offset = Offset::Int(IntOffset::new(999, 0));
        let ack_result = StreamWorker::<WithSimpleBuffer>::ack_with_retry(
            &reader,
            &missing_offset,
            &cancel,
            None,
        )
        .await;

        assert!(ack_result.is_err());
        assert!(
            matches!(ack_result, Err(Error::ISB(ISBError::OffsetNotFound(_)))),
            "Should get OffsetNotFound error for ack"
        );

        // Test nack with non-existent offset
        let nack_result = StreamWorker::<WithSimpleBuffer>::nak_with_retry(
            &reader,
            &missing_offset,
            None,
            &cancel,
            None,
        )
        .await;

        assert!(nack_result.is_err());
        assert!(
            matches!(nack_result, Err(Error::ISB(ISBError::OffsetNotFound(_)))),
            "Should get OffsetNotFound error for nack"
        );
    }

    /// Test: cancellation stops ack/nack retry loops
    #[tokio::test]
    async fn test_cancellation_stops_retry_loops() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        write_messages(&adapter, 1).await;

        let reader = adapter.reader();
        use crate::pipeline::isb::ISBReader;

        // Fetch the message to get a valid offset
        let messages = ISBReader::fetch(&reader, 1, Duration::from_millis(100))
            .await
            .unwrap();
        let offset = messages
            .first()
            .expect("should have at least one message")
            .offset
            .clone();

        // Inject infinite ack failures
        adapter.error_injector().fail_acks(1000);

        let cancel = CancellationToken::new();
        let cancel_clone = cancel.clone();
        let reader: ISBReaderRef = Arc::new(reader) as ISBReaderRef;

        // Spawn ack_with_retry in background
        let ack_handle = tokio::spawn(async move {
            StreamWorker::<WithSimpleBuffer>::ack_with_retry(&reader, &offset, &cancel_clone, None)
                .await
        });

        // Cancel should stop the retry loop
        cancel.cancel();

        // Should complete quickly after cancellation
        let result = tokio::time::timeout(Duration::from_secs(1), ack_handle)
            .await
            .expect("ack_with_retry should complete after cancellation")
            .unwrap();

        // Result should be an error (cancelled during retry)
        assert!(result.is_err(), "Should error after cancellation");
    }

    /// Fetches one message from a fresh SimpleBuffer and returns its offset with the reader.
    async fn fetched_offset(adapter: &SimpleBufferAdapter) -> (ISBReaderRef, Offset) {
        use crate::pipeline::isb::ISBReader;
        write_messages(adapter, 1).await;
        let reader = adapter.reader();
        let messages = ISBReader::fetch(&reader, 1, Duration::from_millis(100))
            .await
            .unwrap();
        let offset = messages.first().expect("one message").offset.clone();
        (Arc::new(reader) as ISBReaderRef, offset)
    }

    /// Test: an ack that keeps failing gives up once the ack wait elapses.
    #[tokio::test]
    async fn test_ack_with_retry_gives_up_after_ack_wait() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        let (reader, offset) = fetched_offset(&adapter).await;
        adapter.error_injector().fail_acks(1000);

        let start = Instant::now();
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            StreamWorker::<WithSimpleBuffer>::ack_with_retry(
                &reader,
                &offset,
                &CancellationToken::new(),
                Some(Duration::from_millis(300)),
            ),
        )
        .await
        .expect("ack_with_retry should give up on its own");

        assert!(
            matches!(result, Err(Error::ISB(ISBError::AckRetryTimeout(_)))),
            "expected AckRetryTimeout, got {result:?}"
        );
        assert!(start.elapsed() >= Duration::from_millis(300));
    }

    /// Test: the bound also covers a single ack attempt that never returns.
    #[tokio::test]
    async fn test_ack_with_retry_gives_up_on_unanswered_ack() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        let (reader, offset) = fetched_offset(&adapter).await;
        adapter.error_injector().set_ack_latency(60_000);

        let result = tokio::time::timeout(
            Duration::from_secs(5),
            StreamWorker::<WithSimpleBuffer>::ack_with_retry(
                &reader,
                &offset,
                &CancellationToken::new(),
                Some(Duration::from_millis(200)),
            ),
        )
        .await
        .expect("a hung ack should be cut off by the ack wait");

        assert!(matches!(
            result,
            Err(Error::ISB(ISBError::AckRetryTimeout(_)))
        ));
    }

    /// Test: transient ack failures inside the ack wait still end in a successful ack.
    #[tokio::test]
    async fn test_ack_with_retry_succeeds_within_ack_wait() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        let (reader, offset) = fetched_offset(&adapter).await;
        adapter.error_injector().fail_acks(2);

        let result = StreamWorker::<WithSimpleBuffer>::ack_with_retry(
            &reader,
            &offset,
            &CancellationToken::new(),
            Some(Duration::from_secs(5)),
        )
        .await;
        assert!(result.is_ok(), "expected ack to succeed, got {result:?}");
    }

    /// Test: a nack that keeps failing gives up once the ack wait elapses.
    #[tokio::test]
    async fn test_nak_with_retry_gives_up_after_ack_wait() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        let (reader, offset) = fetched_offset(&adapter).await;
        adapter.error_injector().fail_nacks(1000);

        let result = tokio::time::timeout(
            Duration::from_secs(5),
            StreamWorker::<WithSimpleBuffer>::nak_with_retry(
                &reader,
                &offset,
                None,
                &CancellationToken::new(),
                Some(Duration::from_millis(300)),
            ),
        )
        .await
        .expect("nak_with_retry should give up on its own");

        assert!(matches!(
            result,
            Err(Error::ISB(ISBError::AckRetryTimeout(_)))
        ));
    }

    /// Test (#3704): with max_ack_pending == batch_size, an ack that never succeeds used to hold
    /// its permit forever and stop all later fetches. With the ack wait bound, the reader gives
    /// up on the stuck ack, releases the permit and the tracker entry, and keeps reading.
    #[tokio::test]
    async fn test_stuck_ack_does_not_stall_reader() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        write_messages(&adapter, 2).await;

        let (mut orchestrator, tracker, cancel) = create_orchestrator(&adapter, 1, 1).await;
        Arc::get_mut(&mut orchestrator.workers)
            .and_then(|workers| workers.first_mut())
            .expect("one unshared worker")
            .ack_retry_timeout = Some(Duration::from_millis(300));
        let labels = jetstream_isb_error_metrics_labels("test-stream", "ack".to_string());
        let before = pipeline_metrics()
            .isb
            .ack_retry_timeout_total
            .get_or_create(&labels)
            .get();

        let read_stream = orchestrator.streams().next().cloned().unwrap();
        let (mut rx, handle) = orchestrator
            .streaming_read(std::slice::from_ref(&read_stream), cancel.clone())
            .await
            .unwrap();

        let first = rx.next().await.expect("should receive the first message");
        let first_message = first.message().clone();
        adapter.error_injector().fail_acks(usize::MAX);
        mark_success!(first);

        // The only permit is held by the stuck ack. The second message can only be fetched
        // after the ack wait releases it.
        let second = tokio::time::timeout(Duration::from_secs(5), rx.next())
            .await
            .expect("reader stalled behind an ack that never succeeds");
        assert!(second.is_some());

        let after = pipeline_metrics()
            .isb
            .ack_retry_timeout_total
            .get_or_create(&labels)
            .get();
        assert!(
            after > before,
            "ack_retry_timeout metric should be incremented"
        );

        // The tracker entry for the first message was removed, so the watermark can move.
        // Re-inserting it only succeeds if it is no longer tracked.
        tracker
            .insert(&first_message)
            .await
            .expect("first message should no longer be in the tracker");
        tracker.delete(&first_message.offset).await.unwrap();

        drop(second);
        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
    }

    /// Test: WIP failures are ignored and loop continues
    #[tokio::test]
    async fn test_wip_failures_are_ignored() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        write_messages(&adapter, 1).await;

        // Inject WIP failures - these should be ignored
        adapter.error_injector().fail_wip_acks(5);

        let (orchestrator, tracker, cancel) = create_orchestrator(&adapter, 10, 100).await;

        let read_stream = orchestrator.streams().next().cloned().unwrap();
        let (mut rx, handle) = orchestrator
            .streaming_read(std::slice::from_ref(&read_stream), cancel.clone())
            .await
            .unwrap();

        // Read message
        let msg = rx.next().await.expect("Should receive message");

        // Ack by marking as success
        mark_success!(msg);

        // Tracker should become empty
        tokio::time::timeout(Duration::from_secs(2), async {
            while !tracker.is_empty().await.unwrap() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Tracker should become empty despite WIP failures");

        cancel.cancel();
        handle.await.unwrap().unwrap();
    }

    /// Test: nack causes message redelivery
    /// When a message is nacked, it goes back to Pending state in the buffer
    /// and the streaming_read loop will refetch it.
    #[tokio::test]
    async fn test_nack_causes_redelivery() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        write_messages(&adapter, 1).await;

        let (orchestrator, tracker, cancel) = create_orchestrator(&adapter, 1, 100).await;

        let read_stream = orchestrator.streams().next().cloned().unwrap();
        let (mut rx, handle) = orchestrator
            .streaming_read(std::slice::from_ref(&read_stream), cancel.clone())
            .await
            .unwrap();

        // Read message first time
        let msg1 = rx.next().await.expect("Should receive message first time");
        let payload1 = msg1.message.value.clone();

        // Nack it by dropping without calling mark_success (ref_count != 0 causes NAK on drop)
        drop(msg1);

        // After nacking, the message goes back to Pending state and will be refetched.
        // The streaming_read loop immediately fetches it again, so wait for redelivery.
        let msg2 = tokio::time::timeout(Duration::from_secs(1), rx.next())
            .await
            .expect("Should receive redelivered message")
            .expect("Stream should not end");

        assert_eq!(
            msg2.message.value, payload1,
            "Redelivered message should have same payload"
        );

        // Ack it this time by marking as success
        mark_success!(msg2);

        // Wait for final ack
        let result = tokio::time::timeout(Duration::from_secs(1), async {
            while !tracker.is_empty().await.unwrap() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await;

        cancel.cancel();
        result.expect("Tracker should become empty after final ack");
        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
    }

    /// Test: cleanup waits for inflight messages before shutdown
    #[tokio::test]
    async fn test_cleanup_waits_for_inflight() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        write_messages(&adapter, 3).await;

        let (orchestrator, tracker, cancel) = create_orchestrator(&adapter, 10, 100).await;

        let read_stream = orchestrator.streams().next().cloned().unwrap();
        let (mut rx, handle) = orchestrator
            .streaming_read(std::slice::from_ref(&read_stream), cancel.clone())
            .await
            .unwrap();

        // Read all messages but don't ack yet
        let mut messages = Vec::new();
        for _ in 0..3 {
            if let Some(msg) = rx.next().await {
                messages.push(msg);
            }
        }
        assert_eq!(messages.len(), 3);

        // Cancel while messages are inflight
        cancel.cancel();

        // Ack messages after cancellation by marking them as success
        for msg in messages {
            mark_success!(msg);
        }

        // Handle should complete (cleanup waits for inflight)
        let result = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("Handle should complete after inflight messages are acked");

        assert!(result.unwrap().is_ok(), "Shutdown should be clean");
        assert!(tracker.is_empty().await.unwrap(), "Tracker should be empty");
    }

    /// Test: semaphore limits inflight messages (backpressure)
    /// Note: We use batch_size=1 to ensure permits are acquired one at a time.
    /// With larger batch sizes, the loop would wait for all batch_size permits at once,
    /// which would prevent incremental permit release from unblocking the next fetch.
    #[tokio::test]
    async fn test_semaphore_backpressure() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        write_messages(&adapter, 10).await;

        // Set max_ack_pending to 3 with batch_size=1 - only 3 messages can be inflight
        // batch_size=1 means we acquire 1 permit per fetch iteration
        let (orchestrator, _tracker, cancel) = create_orchestrator(&adapter, 1, 3).await;

        let read_stream = orchestrator.streams().next().cloned().unwrap();
        let (mut rx, handle) = orchestrator
            .streaming_read(std::slice::from_ref(&read_stream), cancel.clone())
            .await
            .unwrap();

        // Read 3 messages (should work)
        let mut inflight = Vec::new();
        for _ in 0..3 {
            let msg = tokio::time::timeout(Duration::from_millis(500), rx.next())
                .await
                .expect("Should receive message within timeout")
                .expect("Stream should not end");
            inflight.push(msg);
        }

        // Try to read 4th message - should block because semaphore is exhausted
        let fourth = tokio::time::timeout(Duration::from_millis(100), rx.next()).await;
        assert!(
            fourth.is_err(),
            "4th message should block due to backpressure"
        );

        // Ack first message to free a permit
        let first_msg = inflight.remove(0);
        mark_success!(first_msg);

        // Now 4th message should come through
        let fourth = tokio::time::timeout(Duration::from_millis(500), rx.next())
            .await
            .expect("Should receive 4th message after ack")
            .expect("Stream should not end");
        inflight.push(fourth);

        // Cleanup - ack remaining
        for msg in inflight {
            mark_success!(msg);
        }

        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
    }

    /// Test: multiple concurrent ack operations complete successfully
    /// Note: This test only uses acks (not nacks) because nacks cause messages
    /// to be redelivered, which would create an infinite fetch loop.
    #[tokio::test]
    async fn test_concurrent_ack_operations() {
        let adapter = SimpleBufferAdapter::new(SimpleBuffer::new(100, 0, "test-buffer"));
        write_messages(&adapter, 10).await;

        let (orchestrator, tracker, cancel) = create_orchestrator(&adapter, 10, 100).await;

        let read_stream = orchestrator.streams().next().cloned().unwrap();
        let (mut rx, handle) = orchestrator
            .streaming_read(std::slice::from_ref(&read_stream), cancel.clone())
            .await
            .unwrap();

        // Read all messages
        let mut messages = Vec::new();
        for _ in 0..10 {
            if let Some(msg) = rx.next().await {
                messages.push(msg);
            }
        }
        assert_eq!(messages.len(), 10);

        // Ack all messages by marking as success
        for msg in messages {
            mark_success!(msg);
        }

        // Wait for all ack operations to complete
        let result = tokio::time::timeout(Duration::from_secs(2), async {
            while !tracker.is_empty().await.unwrap() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await;

        cancel.cancel();
        result.expect("All ack operations should complete");
        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
    }
}

/// Tests for the duplicate-inflight read path. These use a hand-rolled mock ISBReader
/// because SimpleBuffer auto-assigns offsets per write and can't produce two messages
/// with the same offset in one batch.
#[cfg(test)]
mod duplicate_inflight_tests {
    use super::*;
    use crate::message::{IntOffset, Message, MessageID};
    use crate::pipeline::isb::ISBReader;
    use crate::pipeline::isb::dyn_adapter::ISBReaderRef;
    use crate::typ::WithoutRateLimiter;
    use bytes::Bytes;
    use chrono::Utc;
    use std::sync::Mutex;
    use std::time::Duration;
    use tokio::time::sleep;
    use tokio_stream::StreamExt;
    use tokio_util::sync::CancellationToken;

    /// Mock ISBReader that returns a pre-scripted batch on the first fetch and an empty
    /// batch thereafter. Records every ack/nack call (with delay) for assertions.
    #[derive(Debug, Clone)]
    struct ScriptedReader {
        batch: Arc<Mutex<Option<Vec<Message>>>>,
        acks: Arc<Mutex<Vec<Offset>>>,
        #[allow(clippy::type_complexity)]
        nacks: Arc<Mutex<Vec<(Offset, Option<NackOptions>)>>>,
    }

    impl ScriptedReader {
        fn new(batch: Vec<Message>) -> Self {
            Self {
                batch: Arc::new(Mutex::new(Some(batch))),
                acks: Arc::new(Mutex::new(Vec::new())),
                nacks: Arc::new(Mutex::new(Vec::new())),
            }
        }
    }

    impl ISBReader for ScriptedReader {
        async fn fetch(&self, _max: usize, _timeout: Duration) -> Result<Vec<Message>> {
            Ok(self.batch.lock().unwrap().take().unwrap_or_default())
        }

        async fn ack(&self, offset: &Offset) -> Result<()> {
            self.acks.lock().unwrap().push(offset.clone());
            Ok(())
        }

        async fn nack(&self, offset: &Offset, nack_options: Option<NackOptions>) -> Result<()> {
            self.nacks
                .lock()
                .unwrap()
                .push((offset.clone(), nack_options));
            Ok(())
        }

        async fn pending(&self) -> Result<Option<usize>> {
            Ok(Some(0))
        }

        async fn ack_floor(&self) -> Result<Option<i64>> {
            Ok(None)
        }

        fn name(&self) -> &'static str {
            "scripted"
        }

        async fn mark_wip(&self, _offset: &Offset) -> Result<()> {
            Ok(())
        }
    }

    fn make_message(seq: i64, partition: u16, payload: &str) -> Message {
        Message {
            typ: Default::default(),
            keys: Arc::new([]),
            tags: None,
            value: Bytes::from(payload.to_string()),
            offset: Offset::Int(IntOffset::new(seq, partition)),
            event_time: Utc::now(),
            watermark: None,
            id: MessageID {
                vertex_name: "test".into(),
                index: 0,
                offset: seq.to_string().into(),
            },
            headers: Arc::new(std::collections::HashMap::new()),
            metadata: None,
            is_late: false,
            nack_options: None,
        }
    }

    /// nak_with_retry must thread the NackOptions through to ISBReader::nack unchanged.
    #[tokio::test]
    async fn nak_with_retry_forwards_nack_options() {
        let scripted = ScriptedReader::new(vec![]);
        let reader: ISBReaderRef = Arc::new(scripted.clone()) as ISBReaderRef;
        let offset = Offset::Int(IntOffset::new(11, 0));
        let opts = NackOptions {
            delay: Some(3000),
            max_deliveries: Some(2),
            reason: Some("transient".to_string()),
            ..Default::default()
        };
        let cancel = CancellationToken::new();

        StreamWorker::<WithoutRateLimiter>::nak_with_retry(
            &reader,
            &offset,
            Some(opts.clone()),
            &cancel,
            None,
        )
        .await
        .expect("nack should succeed");

        assert_eq!(*scripted.nacks.lock().unwrap(), vec![(offset, Some(opts))]);
    }

    /// A batch containing two messages with the same offset should only forward one
    /// downstream; the duplicate is dropped without any ack or nack against the
    /// underlying reader. The original copy's eventual ack/nack drives the broker
    /// outcome.
    #[tokio::test]
    async fn duplicate_inflight_in_batch_is_dropped() {
        let stream = Stream::new("test-dup-stream", "test", 0);
        let cancel = CancellationToken::new();
        let tracker = Tracker::new(cancel.clone());

        // Two messages with the same offset, one with a distinct offset for control.
        let scripted = ScriptedReader::new(vec![
            make_message(7, 0, "first"),
            make_message(7, 0, "duplicate"),
            make_message(8, 0, "unique"),
        ]);
        let scripted_clone = scripted.clone();

        let components = ISBReaderComponents {
            vertex_type: "Map".to_string(),
            tracker: tracker.clone(),
            batch_size: 3,
            read_timeout: Duration::from_millis(50),
            watermark_handle: None,
        };

        let orchestrator: ISBReaderOrchestrator<WithoutRateLimiter> = ISBReaderOrchestrator::new(
            components,
            vec![ISBStreamReader {
                stream,
                config: BufferReaderConfig {
                    streams: vec![],
                    wip_ack_interval: Duration::from_millis(10),
                    max_ack_pending: 100,
                },
                reader: Arc::new(scripted) as ISBReaderRef,
            }],
            None,
        )
        .await
        .unwrap();

        let read_stream = orchestrator.streams().next().cloned().unwrap();
        let (mut rx, handle) = orchestrator
            .streaming_read(std::slice::from_ref(&read_stream), cancel.clone())
            .await
            .unwrap();

        // Only two distinct offsets should be forwarded; the duplicate must be filtered.
        let first = tokio::time::timeout(Duration::from_secs(1), rx.next())
            .await
            .expect("should receive first message")
            .expect("stream open");
        let second = tokio::time::timeout(Duration::from_secs(1), rx.next())
            .await
            .expect("should receive second message")
            .expect("stream open");

        let mut forwarded_offsets = vec![
            first.message().offset.clone(),
            second.message().offset.clone(),
        ];
        forwarded_offsets.sort_by_key(|o| match o {
            Offset::Int(i) => i.offset,
            Offset::String(_) => 0,
        });
        assert_eq!(
            forwarded_offsets,
            vec![
                Offset::Int(IntOffset::new(7, 0)),
                Offset::Int(IntOffset::new(8, 0)),
            ],
            "should forward each distinct offset exactly once"
        );

        // The duplicate must NOT trigger any nack against the underlying reader;
        // the original's eventual ack drives the broker outcome.
        let nacks = scripted_clone.nacks.lock().unwrap().clone();
        assert!(
            nacks.is_empty(),
            "no nack should fire for the duplicate, got {nacks:?}"
        );

        // Ack the legitimate copies so cleanup completes.
        mark_success!(first);
        mark_success!(second);

        tokio::time::timeout(Duration::from_secs(1), async {
            while !tracker.is_empty().await.unwrap() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("tracker should drain after acking originals");

        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
    }
}

#[cfg(test)]
#[allow(clippy::indexing_slicing)]
mod multi_stream_read_tests {
    use super::*;
    use crate::config::pipeline::VertexType;
    use crate::config::pipeline::isb::BufferWriterConfig;
    use crate::config::pipeline::watermark::{BucketConfig, EdgeWatermarkConfig};
    use crate::message::MessageID;
    use crate::pipeline::isb::ISBFactory;
    use crate::pipeline::isb::inmemory::InMemoryFactory;
    use crate::typ::WithoutRateLimiter;
    use crate::watermark::isb::wm_publisher::ISBWatermarkPublisher;
    use chrono::{TimeZone, Utc};
    use std::collections::{HashMap, HashSet};
    use tokio_stream::StreamExt;

    const TO_VERTEX: &str = "merged-reduce";

    fn reader_config(stream: &Stream) -> BufferReaderConfig {
        BufferReaderConfig {
            streams: vec![stream.clone()],
            wip_ack_interval: Duration::from_millis(10),
            max_ack_pending: 100,
        }
    }

    fn components(
        tracker: &Tracker,
        batch_size: usize,
        watermark_handle: Option<ISBWatermarkHandle>,
    ) -> ISBReaderComponents {
        ISBReaderComponents {
            vertex_type: ReduceUDF.as_str().to_string(),
            tracker: tracker.clone(),
            batch_size,
            read_timeout: Duration::from_millis(20),
            watermark_handle,
        }
    }

    /// Writes one message per event time to `stream` and publishes the matching offset timeline
    /// entry (watermark at an offset = event time of the message written there).
    async fn write_with_watermarks(
        factory: &InMemoryFactory,
        publisher: &mut ISBWatermarkPublisher,
        stream: &Stream,
        event_times_ms: &[i64],
        cancel: &CancellationToken,
    ) {
        let writer = factory
            .create_writer(
                stream.clone(),
                BufferWriterConfig {
                    streams: vec![stream.clone()],
                    ..Default::default()
                },
                None,
                cancel.clone(),
            )
            .await
            .unwrap();
        for (i, &et) in event_times_ms.iter().enumerate() {
            let result = writer
                .write(Message {
                    keys: Arc::from(vec!["k".to_string()]),
                    value: format!("{}-{i}", stream.from_vertex).into(),
                    offset: Offset::Int(IntOffset::new(0, 0)),
                    event_time: Utc.timestamp_millis_opt(et).unwrap(),
                    id: MessageID {
                        vertex_name: stream.from_vertex.into(),
                        // unique across calls, or the buffer would drop it as a duplicate
                        offset: format!("{et}-{i}").into(),
                        index: i as i32,
                    },
                    ..Default::default()
                })
                .await
                .unwrap();
            let Offset::Int(offset) = result.offset else {
                panic!("in-memory writer must return an integer offset");
            };
            publisher
                .publish_watermark(stream, offset.offset, et, false)
                .await;
            // the fetcher watches the OT bucket, give it a chance to see every entry
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// A backlog of `count` messages in one buffer, whose watermarks were all published before
    /// anything is read. The message at offset `i` has event time `base + i * 1_000`.
    async fn create_backlog(
        ot_bucket: &'static str,
        stream: &Stream,
        count: i64,
        tracker: &Tracker,
        cancel: &CancellationToken,
    ) -> (InMemoryFactory, ISBWatermarkHandle, i64) {
        let factory = InMemoryFactory::new();
        let bucket = BucketConfig {
            vertex: stream.from_vertex,
            partitions: vec![0],
            ot_bucket,
            delay: None,
        };
        let ot_store = factory
            .create_kv_store(ot_bucket.to_string())
            .await
            .unwrap();
        let mut publisher = ISBWatermarkPublisher::new(
            format!("{}-0", stream.from_vertex),
            HashMap::from([(TO_VERTEX, ot_store)]),
            &[BucketConfig {
                vertex: TO_VERTEX,
                ..bucket.clone()
            }],
            false,
        );
        let base = Utc
            .with_ymd_and_hms(2024, 1, 1, 0, 0, 0)
            .unwrap()
            .timestamp_millis();
        publisher.publish_watermark(stream, 0, base, false).await;

        let watermark_handle = ISBWatermarkHandle::new(
            "backlog-reduce",
            0,
            VertexType::ReduceUDF,
            &factory,
            HashMap::new(),
            &EdgeWatermarkConfig {
                from_vertex_config: vec![bucket],
                to_vertex_config: vec![],
            },
            &[],
            cancel.clone(),
            None,
            tracker.clone(),
        )
        .await
        .unwrap();

        let event_times: Vec<i64> = (1..=count).map(|i| base + i * 1_000).collect();
        // wait for the watcher to start before publishing the rest
        tokio::time::sleep(Duration::from_millis(50)).await;
        write_with_watermarks(&factory, &mut publisher, stream, &event_times, cancel).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while watermark_handle
                .fetch_head_watermark(None, 0)
                .await
                .timestamp_millis()
                != base + count * 1_000
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the timeline did not reach the last message");

        (factory, watermark_handle, base)
    }

    /// The watermark has to progress while a backlog is read, however old its offsets are compared
    /// to the head of the timeline.
    #[tokio::test]
    async fn watermark_progresses_while_reading_a_backlog() {
        const COUNT: i64 = 60;
        let cancel = CancellationToken::new();
        let tracker = Tracker::new(cancel.clone());
        let stream = Stream::new("backlog-in-reduce-0", TO_VERTEX, 0).with_from_vertex("in");
        let (factory, watermark_handle, base) =
            create_backlog("backlog-in_OT", &stream, COUNT, &tracker, &cancel).await;

        let readers = factory
            .create_readers(vec![(stream.clone(), reader_config(&stream))], None)
            .await
            .unwrap();
        let orchestrator = ISBReaderOrchestrator::<WithoutRateLimiter>::new(
            components(&tracker, 3, Some(watermark_handle)),
            readers,
            None,
        )
        .await
        .unwrap();
        let (mut rx, handle) = orchestrator
            .streaming_read(std::slice::from_ref(&stream), cancel.clone())
            .await
            .unwrap();

        for i in 1..=COUNT {
            let read = tokio::time::timeout(Duration::from_secs(5), rx.next())
                .await
                .expect("timed out waiting for messages")
                .expect("stream ended early");
            let message = read.message();
            assert_eq!(
                message.event_time.timestamp_millis(),
                base + i * 1_000,
                "messages are read in order"
            );
            // the newest watermark published before this message was written
            assert_eq!(
                message
                    .watermark
                    .expect("watermark is set")
                    .timestamp_millis(),
                base + (i - 1) * 1_000,
                "message {i}"
            );
            mark_success!(read);
        }

        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
    }

    /// The timelines are pruned up to the ack floor of the buffer, which is held back by a message
    /// that is not acked yet even if the ones after it are.
    #[tokio::test]
    async fn timelines_are_pruned_up_to_the_ack_floor() {
        const COUNT: i64 = 30;
        let cancel = CancellationToken::new();
        let tracker = Tracker::new(cancel.clone());
        let stream = Stream::new("prune-in-reduce-0", TO_VERTEX, 0).with_from_vertex("in");
        let (factory, watermark_handle, base) =
            create_backlog("prune-in_OT", &stream, COUNT, &tracker, &cancel).await;
        let reader = factory
            .create_readers(vec![(stream.clone(), reader_config(&stream))], None)
            .await
            .unwrap()
            .remove(0)
            .reader;

        // everything is acked except message 20
        let mut offsets = Vec::new();
        while offsets.len() < COUNT as usize {
            let batch = reader
                .fetch(COUNT as usize, Duration::from_millis(20))
                .await
                .unwrap();
            offsets.extend(batch.into_iter().map(|m| m.offset));
        }
        let pending = offsets.remove(19);
        for offset in &offsets {
            reader.ack(offset).await.unwrap();
        }
        assert_eq!(reader.ack_floor().await.unwrap(), Some(19));

        // the first prune is immediate
        let _ = tokio::time::timeout(
            Duration::from_millis(200),
            prune_timelines(watermark_handle.clone(), vec![(stream.clone(), reader)]),
        )
        .await;

        let first = offsets.first().cloned().unwrap();
        let wm = watermark_handle.fetch_watermark(&stream, first).await;
        assert_eq!(wm.timestamp_millis(), -1, "acked offsets are pruned");
        let wm = watermark_handle.fetch_watermark(&stream, pending).await;
        assert_eq!(wm.timestamp_millis(), base + 19 * 1_000);
    }

    /// A diamond: two branches with a backlog join on a reduce vertex, and one of the branches has
    /// two pods. The timelines are pruned while the backlog is read. The watermark has to follow the
    /// slowest pod up to the end, without going backwards or passing the event time of a message.
    #[tokio::test]
    async fn watermark_progresses_when_branches_with_a_backlog_join() {
        const COUNT: i64 = 40;
        let cancel = CancellationToken::new();
        let factory = InMemoryFactory::new();
        let tracker = Tracker::new(cancel.clone());
        let base = Utc
            .with_ymd_and_hms(2024, 1, 1, 0, 0, 0)
            .unwrap()
            .timestamp_millis();

        let left = Stream::new("join-left-reduce-0", TO_VERTEX, 0).with_from_vertex("left");
        let right = Stream::new("join-right-reduce-0", TO_VERTEX, 0).with_from_vertex("right");
        let mut from_buckets = Vec::new();
        let mut branches = Vec::new();
        for (stream, ot_bucket, pods) in [(&left, "join-left_OT", 1), (&right, "join-right_OT", 2)]
        {
            let bucket = BucketConfig {
                vertex: stream.from_vertex,
                partitions: vec![0],
                ot_bucket,
                delay: None,
            };
            let ot_store = factory
                .create_kv_store(ot_bucket.to_string())
                .await
                .unwrap();
            let mut publishers = Vec::new();
            for pod in 0..pods {
                let mut publisher = ISBWatermarkPublisher::new(
                    format!("{}-{pod}", stream.from_vertex),
                    HashMap::from([(TO_VERTEX, Arc::clone(&ot_store))]),
                    &[BucketConfig {
                        vertex: TO_VERTEX,
                        ..bucket.clone()
                    }],
                    false,
                );
                publisher.publish_watermark(stream, 0, base, false).await;
                publishers.push(publisher);
            }
            from_buckets.push(bucket);
            branches.push((stream, publishers));
        }

        let watermark_handle = ISBWatermarkHandle::new(
            "join-reduce",
            0,
            VertexType::ReduceUDF,
            &factory,
            HashMap::new(),
            &EdgeWatermarkConfig {
                from_vertex_config: from_buckets,
                to_vertex_config: vec![],
            },
            &[],
            cancel.clone(),
            None,
            tracker.clone(),
        )
        .await
        .unwrap();
        // wait for the watchers to start before publishing the rest
        tokio::time::sleep(Duration::from_millis(50)).await;

        // the pods of a branch take turns to write
        for i in 1..=COUNT {
            for (stream, publishers) in &mut branches {
                let pod = i as usize % publishers.len();
                let event_time = base + i * 1_000;
                write_with_watermarks(
                    &factory,
                    &mut publishers[pod],
                    stream,
                    &[event_time],
                    &cancel,
                )
                .await;
            }
        }

        let readers = factory
            .create_readers(
                vec![
                    (left.clone(), reader_config(&left)),
                    (right.clone(), reader_config(&right)),
                ],
                None,
            )
            .await
            .unwrap();
        let buffers: Vec<_> = readers
            .iter()
            .map(|r| (r.stream.clone(), Arc::clone(&r.reader)))
            .collect();
        let orchestrator = ISBReaderOrchestrator::<WithoutRateLimiter>::new(
            components(&tracker, 3, Some(watermark_handle.clone())),
            readers,
            None,
        )
        .await
        .unwrap();
        let (mut rx, handle) = orchestrator
            .streaming_read(&[left.clone(), right.clone()], cancel.clone())
            .await
            .unwrap();

        let mut seen = HashSet::new();
        let mut current_watermark = i64::MIN;
        for _ in 0..2 * COUNT {
            let read = tokio::time::timeout(Duration::from_secs(5), rx.next())
                .await
                .expect("timed out waiting for messages")
                .expect("stream ended early");
            let message = read.message();
            let watermark = message
                .watermark
                .expect("watermark is set")
                .timestamp_millis();
            // the watermark is not known until every branch has been read
            if seen.len() == buffers.len() {
                assert!(watermark >= base, "no watermark for {:?}", message.offset);
            }
            seen.insert(message.offset.stream());
            assert!(watermark >= current_watermark, "watermark went backwards");
            assert!(
                watermark <= message.event_time.timestamp_millis(),
                "the reducer would drop the message as late"
            );
            current_watermark = watermark;
            mark_success!(read);

            for (stream, reader) in &buffers {
                let ack_floor = reader.ack_floor().await.unwrap().unwrap();
                watermark_handle.prune_timelines(stream, ack_floor).await;
            }
        }
        // the last message of the slowest pod is two behind the last one of its branch
        assert!(
            current_watermark >= base + (COUNT - 3) * 1_000,
            "stopped at {}",
            current_watermark - base
        );

        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
    }

    /// The two sides of a reduce join are read from separate buffers. The single output must
    /// carry watermarks that never go backwards, and no message may come after a watermark
    /// greater than its event time (the reducer would drop it as late).
    #[tokio::test]
    async fn multi_stream_read_watermarks_never_go_backwards() {
        let cancel = CancellationToken::new();
        let factory = InMemoryFactory::new();
        let tracker = Tracker::new(cancel.clone());

        let in_one = Stream::new("merged-in-one-reduce-0", TO_VERTEX, 0).with_from_vertex("in-one");
        let in_two = Stream::new("merged-in-two-reduce-0", TO_VERTEX, 0).with_from_vertex("in-two");

        // fetcher side: one OT bucket per incoming edge
        let from_buckets = vec![
            BucketConfig {
                vertex: "in-one",
                partitions: vec![0],
                ot_bucket: "merged-in-one_OT",
                delay: None,
            },
            BucketConfig {
                vertex: "in-two",
                partitions: vec![0],
                ot_bucket: "merged-in-two_OT",
                delay: None,
            },
        ];

        // upstream pods publishing their timelines (fewer entries than the timeline holds)
        let base = Utc
            .with_ymd_and_hms(2024, 1, 1, 0, 0, 0)
            .unwrap()
            .timestamp_millis();
        // in-one lags in event time, in-two is far ahead: the case where a stamp taken for an
        // in-two message must be held back by in-one messages that are not consumed yet.
        let in_one_ets: Vec<i64> = (1..=8).map(|i| base + i * 1_000).collect();
        let in_two_ets: Vec<i64> = (1..=8).map(|i| base + 100_000 + i * 1_000).collect();
        let mut publishers = Vec::new();
        for (bucket, stream) in [(&from_buckets[0], &in_one), (&from_buckets[1], &in_two)] {
            let ot_store = factory
                .create_kv_store(bucket.ot_bucket.to_string())
                .await
                .unwrap();
            let publisher_bucket = BucketConfig {
                vertex: TO_VERTEX,
                ..bucket.clone()
            };
            publishers.push(ISBWatermarkPublisher::new(
                format!("{}-0", stream.from_vertex),
                HashMap::from([(TO_VERTEX, ot_store)]),
                std::slice::from_ref(&publisher_bucket),
                false,
            ));
        }
        let [mut in_one_publisher, mut in_two_publisher] =
            <[ISBWatermarkPublisher; 2]>::try_from(publishers)
                .ok()
                .unwrap();

        // both upstream pods announce themselves before any data is written
        in_one_publisher
            .publish_watermark(&in_one, 0, base, false)
            .await;
        in_two_publisher
            .publish_watermark(&in_two, 0, base + 100_000, false)
            .await;

        let watermark_handle = ISBWatermarkHandle::new(
            "merged-reduce",
            0,
            VertexType::ReduceUDF,
            &factory,
            HashMap::new(),
            &EdgeWatermarkConfig {
                from_vertex_config: from_buckets,
                to_vertex_config: vec![],
            },
            &[],
            cancel.clone(),
            None,
            tracker.clone(),
        )
        .await
        .unwrap();

        // wait until both upstream processors are discovered
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let one = watermark_handle
                    .fetch_head_watermark(Some("in-one"), 0)
                    .await;
                let two = watermark_handle
                    .fetch_head_watermark(Some("in-two"), 0)
                    .await;
                if one.timestamp_millis() != -1 && two.timestamp_millis() != -1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("upstream processors were not discovered");

        // in-one has data from the start, in-two's data shows up later
        write_with_watermarks(
            &factory,
            &mut in_one_publisher,
            &in_one,
            &in_one_ets,
            &cancel,
        )
        .await;

        // small batches so that every stream is fetched several times
        let readers = factory
            .create_readers(
                vec![
                    (in_one.clone(), reader_config(&in_one)),
                    (in_two.clone(), reader_config(&in_two)),
                ],
                None,
            )
            .await
            .unwrap();
        let orchestrator = ISBReaderOrchestrator::<WithoutRateLimiter>::new(
            components(&tracker, 3, Some(watermark_handle)),
            readers,
            None,
        )
        .await
        .unwrap();

        let streams: Vec<Stream> = orchestrator.streams().cloned().collect();
        let (mut rx, handle) = orchestrator
            .streaming_read(&streams, cancel.clone())
            .await
            .unwrap();

        // Let in-one read as far ahead as it can before in-two's data shows up, so in-two's
        // messages are read while in-one messages are fetched but not yet consumed.
        tokio::time::sleep(Duration::from_millis(300)).await;
        write_with_watermarks(
            &factory,
            &mut in_two_publisher,
            &in_two,
            &in_two_ets,
            &cancel,
        )
        .await;

        let mut current_watermark = i64::MIN;
        let mut received = HashMap::<&str, usize>::new();
        let mut last_seen = HashMap::<&str, i64>::new();
        while received.values().sum::<usize>() < in_one_ets.len() + in_two_ets.len() {
            let read = tokio::time::timeout(Duration::from_secs(5), rx.next())
                .await
                .expect("timed out waiting for messages")
                .expect("stream ended early");
            let message = read.message().clone();
            if message.typ != MessageType::Data {
                continue;
            }

            let stream = message.offset.stream();
            let event_time = message.event_time.timestamp_millis();
            let watermark = message
                .watermark
                .expect("watermark is set")
                .timestamp_millis();

            assert!(
                watermark >= current_watermark,
                "watermark went backwards: {watermark} after {current_watermark}"
            );
            current_watermark = watermark;
            assert!(
                event_time >= current_watermark,
                "message from {stream} with event time {event_time} is behind watermark {current_watermark}"
            );

            // order within a stream is preserved
            if let Some(prev) = last_seen.insert(stream, event_time) {
                assert!(event_time > prev, "{stream} out of order");
            }
            *received.entry(stream).or_default() += 1;
            mark_success!(read);
        }

        assert_eq!(received.get(in_one.name), Some(&in_one_ets.len()));
        assert_eq!(received.get(in_two.name), Some(&in_two_ets.len()));
        // the watermark moved with the data, and in-one held it back: it never passes in-one's
        // last event time even though in-two is far ahead.
        assert!(
            current_watermark >= in_one_ets[0],
            "watermark never advanced"
        );
        assert!(current_watermark <= *in_one_ets.last().unwrap());

        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("reader did not stop")
            .unwrap()
            .unwrap();
    }

    /// With a max watermark skew, an edge far ahead of the slowest one is left in the ISB while
    /// the slowest one keeps being read.
    #[tokio::test]
    async fn multi_stream_read_holds_back_an_edge_ahead_of_the_skew() {
        let cancel = CancellationToken::new();
        let factory = InMemoryFactory::new();
        let tracker = Tracker::new(cancel.clone());

        let slow = Stream::new("skew-slow-reduce-0", TO_VERTEX, 0).with_from_vertex("slow");
        let fast = Stream::new("skew-fast-reduce-0", TO_VERTEX, 0).with_from_vertex("fast");
        let from_buckets = vec![
            BucketConfig {
                vertex: "slow",
                partitions: vec![0],
                ot_bucket: "skew-slow_OT",
                delay: None,
            },
            BucketConfig {
                vertex: "fast",
                partitions: vec![0],
                ot_bucket: "skew-fast_OT",
                delay: None,
            },
        ];

        // the fast edge is 100s ahead of the slow one in event time, the skew is 10s
        let base = Utc
            .with_ymd_and_hms(2024, 1, 1, 0, 0, 0)
            .unwrap()
            .timestamp_millis();
        let slow_ets: Vec<i64> = (1..=8).map(|i| base + i * 1_000).collect();
        let fast_ets: Vec<i64> = (1..=8).map(|i| base + 100_000 + i * 1_000).collect();
        let mut publishers = Vec::new();
        for (bucket, stream) in [(&from_buckets[0], &slow), (&from_buckets[1], &fast)] {
            let ot_store = factory
                .create_kv_store(bucket.ot_bucket.to_string())
                .await
                .unwrap();
            let publisher_bucket = BucketConfig {
                vertex: TO_VERTEX,
                ..bucket.clone()
            };
            publishers.push(ISBWatermarkPublisher::new(
                format!("{}-0", stream.from_vertex),
                HashMap::from([(TO_VERTEX, ot_store)]),
                std::slice::from_ref(&publisher_bucket),
                false,
            ));
        }
        let [mut slow_publisher, mut fast_publisher] =
            <[ISBWatermarkPublisher; 2]>::try_from(publishers)
                .ok()
                .unwrap();
        slow_publisher
            .publish_watermark(&slow, 0, base, false)
            .await;
        fast_publisher
            .publish_watermark(&fast, 0, base + 100_000, false)
            .await;

        let watermark_handle = ISBWatermarkHandle::new(
            "skew-reduce",
            0,
            VertexType::ReduceUDF,
            &factory,
            HashMap::new(),
            &EdgeWatermarkConfig {
                from_vertex_config: from_buckets,
                to_vertex_config: vec![],
            },
            &[],
            cancel.clone(),
            None,
            tracker.clone(),
        )
        .await
        .unwrap();

        // wait until both upstream processors are discovered
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let slow_wm = watermark_handle.fetch_head_watermark(Some("slow"), 0).await;
                let fast_wm = watermark_handle.fetch_head_watermark(Some("fast"), 0).await;
                if slow_wm.timestamp_millis() != -1 && fast_wm.timestamp_millis() != -1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("upstream processors were not discovered");

        // both edges have all their data before the read starts
        write_with_watermarks(&factory, &mut slow_publisher, &slow, &slow_ets, &cancel).await;
        write_with_watermarks(&factory, &mut fast_publisher, &fast, &fast_ets, &cancel).await;

        let batch_size = 3;
        let readers = factory
            .create_readers(
                vec![
                    (slow.clone(), reader_config(&slow)),
                    (fast.clone(), reader_config(&fast)),
                ],
                None,
            )
            .await
            .unwrap();
        let orchestrator = ISBReaderOrchestrator::<WithoutRateLimiter>::new(
            components(&tracker, batch_size, Some(watermark_handle)),
            readers,
            None,
        )
        .await
        .unwrap()
        .with_max_watermark_skew(Some(Duration::from_secs(10)));

        let streams: Vec<Stream> = orchestrator.streams().cloned().collect();
        let (mut rx, handle) = orchestrator
            .streaming_read(&streams, cancel.clone())
            .await
            .unwrap();

        // Read until the read goes quiet. Neither watermark is known in the first round, so both
        // edges are read once; after that the fast edge is too far ahead and only the slow edge
        // is read.
        let mut received = HashMap::<&str, usize>::new();
        while let Ok(Some(read)) = tokio::time::timeout(Duration::from_millis(500), rx.next()).await
        {
            let message = read.message().clone();
            if message.typ == MessageType::Data {
                *received.entry(message.offset.stream()).or_default() += 1;
            }
            mark_success!(read);
        }

        assert_eq!(received.get(slow.name), Some(&slow_ets.len()));
        let fast_read = received.get(fast.name).copied().unwrap_or(0);
        assert!(
            fast_read <= batch_size,
            "the fast edge was read past the skew: {fast_read} messages"
        );

        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("reader did not stop")
            .unwrap()
            .unwrap();
    }

    /// An edge with no data must not stall the read: the other edge keeps flowing.
    #[tokio::test]
    async fn multi_stream_read_does_not_block_on_an_empty_stream() {
        let cancel = CancellationToken::new();
        let factory = InMemoryFactory::new();
        let tracker = Tracker::new(cancel.clone());

        let busy = Stream::new("merged-busy-reduce-0", TO_VERTEX, 0).with_from_vertex("busy");
        let empty = Stream::new("merged-empty-reduce-0", TO_VERTEX, 0).with_from_vertex("empty");

        let writer = factory
            .create_writer(
                busy.clone(),
                BufferWriterConfig {
                    streams: vec![busy.clone()],
                    ..Default::default()
                },
                None,
                cancel.clone(),
            )
            .await
            .unwrap();
        for i in 0..10 {
            writer
                .write(Message {
                    value: format!("m-{i}").into(),
                    offset: Offset::Int(IntOffset::new(0, 0)),
                    id: MessageID {
                        vertex_name: "busy".into(),
                        offset: i.to_string().into(),
                        index: i,
                    },
                    ..Default::default()
                })
                .await
                .unwrap();
        }

        let readers = factory
            .create_readers(
                vec![
                    (empty.clone(), reader_config(&empty)),
                    (busy.clone(), reader_config(&busy)),
                ],
                None,
            )
            .await
            .unwrap();
        let orchestrator = ISBReaderOrchestrator::<WithoutRateLimiter>::new(
            components(&tracker, 4, None),
            readers,
            None,
        )
        .await
        .unwrap();

        let streams: Vec<Stream> = orchestrator.streams().cloned().collect();
        let (mut rx, handle) = orchestrator
            .streaming_read(&streams, cancel.clone())
            .await
            .unwrap();

        for _ in 0..10 {
            let read = tokio::time::timeout(Duration::from_secs(2), rx.next())
                .await
                .expect("read stalled on the empty stream")
                .expect("stream ended early");
            assert_eq!(read.message().offset.stream(), busy.name);
            mark_success!(read);
        }

        // everything read was acked through its own reader
        tokio::time::timeout(Duration::from_secs(2), async {
            while !tracker.is_empty().await.unwrap() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("tracker is not empty");

        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("reader did not stop")
            .unwrap()
            .unwrap();
    }
}
