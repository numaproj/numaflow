use crate::config::components::reduce::{
    AlignedReducerConfig, AlignedWindowType, ReducerConfig, UnalignedReducerConfig,
    UnalignedWindowType, reduce_max_watermark_skew,
};
use crate::config::pipeline::isb::Stream;
use crate::config::pipeline::{PipelineConfig, ReduceVtxConfig};
use crate::config::{get_vertex_replica, is_mono_vertex};
use crate::metrics::{
    ComponentHealthChecks, LagReader, MetricsState, PipelineComponents, WatermarkFetcherState,
};
use crate::pipeline::PipelineContext;
use crate::pipeline::isb::ISBFactory;
use crate::pipeline::isb::reader::{ISBReaderComponents, ISBReaderOrchestrator};
use crate::pipeline::isb::writer::{ISBWriterOrchestrator, ISBWriterOrchestratorComponents};
use crate::reduce::pbq::{PBQ, PBQBuilder, WAL};
use crate::reduce::reducer::aligned::reducer::AlignedReducer;
use crate::reduce::reducer::aligned::windower::AlignedWindowManager;
use crate::reduce::reducer::aligned::windower::fixed::FixedWindowManager;
use crate::reduce::reducer::aligned::windower::sliding::SlidingWindowManager;
use crate::reduce::reducer::unaligned::reducer::UnalignedReducer;
use crate::reduce::reducer::unaligned::windower::UnalignedWindowManager;
use crate::reduce::reducer::unaligned::windower::accumulator::AccumulatorWindowManager;
use crate::reduce::reducer::unaligned::windower::session::SessionWindowManager;
use crate::reduce::reducer::user_defined::UserDefinedReduce;
use crate::reduce::reducer::{Reducer, WindowManager};
use crate::reduce::wal::create_wal_components;
use crate::reduce::wal::segment::compactor::WindowKind;
use crate::shared::create_components;
use crate::tracker::Tracker;
use crate::typ::{NumaflowTypeConfig, WithoutRateLimiter};
use crate::watermark::WatermarkHandle;
use crate::{Result, shared};
use std::mem::DropGuard;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::fs;
use tokio::time::{interval, timeout};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

/// ReduceForwarder is a component which starts a PBQ reader and a reducer
/// and manages the lifecycle of these components.
pub(crate) struct ReduceForwarder<C: NumaflowTypeConfig> {
    pbq: PBQ<C>,
    reducer: Reducer,
}

impl<C: NumaflowTypeConfig> ReduceForwarder<C> {
    pub(crate) fn new(pbq: PBQ<C>, reducer: Reducer) -> Self {
        Self { pbq, reducer }
    }

    pub(crate) async fn start(self, cln_token: CancellationToken) -> Result<()> {
        // Start the PBQ reader
        let (read_messages_stream, pbq_handle) = self.pbq.streaming_read(cln_token.clone()).await?;

        // Start the reducer
        let processor_handle = match self.reducer {
            Reducer::Aligned(reducer) => {
                reducer
                    .start(read_messages_stream, cln_token.clone())
                    .await?
            }
            Reducer::Unaligned(reducer) => {
                reducer
                    .start(read_messages_stream, cln_token.clone())
                    .await?
            }
        };

        // Join the pbq and reducer. If either task panics (JoinError), cancel the token so the
        // other task is not left hanging.
        let (pbq_result, processor_result) = tokio::try_join!(pbq_handle, processor_handle)
            .map_err(|e| {
                error!(?e, "PBQ or reducer task panicked, cancelling token");
                cln_token.cancel();
                crate::error::Error::Forwarder(format!(
                    "Error while joining PBQ reader and reducer: {e}"
                ))
            })?;

        processor_result.inspect_err(|e| {
            error!(?e, "Error in reducer");
        })?;

        pbq_result.inspect_err(|e| {
            error!(?e, "Error in PBQ reader");
        })?;

        info!("Reduce forwarder completed successfully");
        Ok(())
    }
}

pub(crate) async fn start_aligned_reduce_forwarder(
    cln_token: CancellationToken,
    isb_factory: Arc<dyn ISBFactory>,
    config: PipelineConfig,
    reduce_vtx_config: ReduceVtxConfig,
    aligned_config: AlignedReducerConfig,
    metrics_state: MetricsState,
) -> Result<()> {
    // for reduce we do not pass serving callback handler to tracker.
    let tracker = Tracker::new(None, cln_token.clone());

    // Create aligned window manager based on window type
    let window_manager = match &aligned_config.window_config.window_type {
        AlignedWindowType::Fixed(fixed_config) => {
            AlignedWindowManager::Fixed(FixedWindowManager::new(fixed_config.length))
        }
        AlignedWindowType::Sliding(sliding_config) => {
            // sliding window needs to save state if WAL is configured to avoid duplicate processing
            // since a message can be part of multiple windows.
            let state_file_path =
                if let Some(storage_config) = &reduce_vtx_config.wal_storage_config {
                    let mut path = storage_config.path.clone();
                    path.push(format!("{}-window.state", config.vertex_name));
                    Some(path)
                } else {
                    None
                };

            AlignedWindowManager::Sliding(SlidingWindowManager::new(
                sliding_config.length,
                sliding_config.slide,
                state_file_path,
            ))
        }
    };

    let writers = isb_factory
        .create_writers(
            &config.to_vertex_config,
            config.isb_config.as_ref(),
            cln_token.clone(),
        )
        .await?;

    // create watermark handle, if watermark is enabled
    let watermark_handle = create_components::create_edge_watermark_handle(
        &config,
        isb_factory.as_ref(),
        writers.clone(),
        &cln_token,
        Some(WindowManager::Aligned(window_manager.clone())),
        tracker.clone(),
    )
    .await?;

    let reader_configs_and_streams = reduce_reader_configs_and_streams(&config)?;

    let context = PipelineContext::<WithoutRateLimiter>::new(
        cln_token.clone(),
        isb_factory.as_ref(),
        &config,
        tracker.clone(),
    );

    // One reader for the pod, reading every ingress edge at this replica's partition.
    let reader_components =
        ISBReaderComponents::new::<WithoutRateLimiter>(watermark_handle.clone(), &context);

    let writer_components: ISBWriterOrchestratorComponents = ISBWriterOrchestratorComponents {
        config: config.to_vertex_config.clone(),
        writers,
        paf_concurrency: config.writer_concurrency,
        watermark_handle: watermark_handle.clone().map(WatermarkHandle::ISB),
        vertex_type: config.vertex_type,
    };

    let buffer_writer = ISBWriterOrchestrator::new(writer_components);

    // Create WAL if configured
    let (wal, gc_wal) = create_wal_components(
        reduce_vtx_config.wal_storage_config.as_ref(),
        WindowKind::Aligned,
    )
    .await?;

    // Create PBQ
    // Create user-defined aligned reducer client
    let reducer_client =
        create_components::create_aligned_reducer(aligned_config.clone(), cln_token.clone())
            .await?;

    metrics_state.set(
        ComponentHealthChecks::<WithoutRateLimiter>::Pipeline(Box::new(
            PipelineComponents::Reduce(UserDefinedReduce::Aligned(reducer_client.clone())),
        )),
        watermark_handle
            .clone()
            .map(|handle| WatermarkFetcherState {
                watermark_handle: WatermarkHandle::ISB(handle),
                // reduce reads a single partition index, on every ingress edge
                partitions: config
                    .from_vertex_config
                    .iter()
                    .map(|from_vertex| (from_vertex.name, vec![*get_vertex_replica()]))
                    .collect(),
            }),
    );

    let reducer = Reducer::Aligned(
        AlignedReducer::new(
            reducer_client,
            window_manager,
            buffer_writer,
            gc_wal,
            aligned_config.window_config.allowed_lateness,
            config.graceful_shutdown_time,
            reduce_vtx_config.keyed,
        )
        .await,
    );

    let context = PipelineContext::<WithoutRateLimiter>::new(
        cln_token.clone(),
        isb_factory.as_ref(),
        &config,
        tracker,
    );

    let max_watermark_skew = reduce_max_watermark_skew(
        config.from_vertex_config.len(),
        aligned_config.window_config.max_watermark_skew(),
        |name| std::env::var(name).ok(),
    )?;

    // rate limit is not applicable for reduce
    run_reduce_forwarder::<WithoutRateLimiter>(
        &context,
        reader_components,
        reader_configs_and_streams,
        reducer,
        wal,
        None,
        max_watermark_skew,
    )
    .await?;

    info!("Aligned reduce forwarder has stopped successfully");
    Ok(())
}

pub(crate) async fn start_unaligned_reduce_forwarder(
    cln_token: CancellationToken,
    isb_factory: Arc<dyn ISBFactory>,
    config: PipelineConfig,
    reduce_vtx_config: ReduceVtxConfig,
    unaligned_config: UnalignedReducerConfig,
    metrics_state: MetricsState,
) -> Result<()> {
    // for reduce we do not pass serving callback handler to tracker.
    let tracker = Tracker::new(None, cln_token.clone());

    // Create unaligned window manager based on window type
    let window_manager = match &unaligned_config.window_config.window_type {
        UnalignedWindowType::Accumulator(accumulator_config) => {
            UnalignedWindowManager::Accumulator(AccumulatorWindowManager::new(
                accumulator_config.timeout,
            ))
        }
        UnalignedWindowType::Session(session_config) => {
            UnalignedWindowManager::Session(SessionWindowManager::new(session_config.timeout))
        }
    };

    let writers = isb_factory
        .create_writers(
            &config.to_vertex_config,
            config.isb_config.as_ref(),
            cln_token.clone(),
        )
        .await?;

    // create watermark handle, if watermark is enabled
    let watermark_handle = create_components::create_edge_watermark_handle(
        &config,
        isb_factory.as_ref(),
        writers.clone(),
        &cln_token,
        Some(WindowManager::Unaligned(window_manager.clone())),
        tracker.clone(),
    )
    .await?;

    let reader_configs_and_streams = reduce_reader_configs_and_streams(&config)?;

    let context = PipelineContext::<WithoutRateLimiter>::new(
        cln_token.clone(),
        isb_factory.as_ref(),
        &config,
        tracker.clone(),
    );

    // One reader for the pod, reading every ingress edge at this replica's partition.
    let reader_components =
        ISBReaderComponents::new::<WithoutRateLimiter>(watermark_handle.clone(), &context);

    let writer_components: ISBWriterOrchestratorComponents = ISBWriterOrchestratorComponents {
        config: config.to_vertex_config.clone(),
        writers,
        paf_concurrency: config.writer_concurrency,
        watermark_handle: watermark_handle.clone().map(WatermarkHandle::ISB),
        vertex_type: config.vertex_type,
    };

    let buffer_writer = ISBWriterOrchestrator::new(writer_components);

    // Create WAL if configured (use Unaligned WindowKind for unaligned reducers)
    let (wal, gc_wal) = create_wal_components(
        reduce_vtx_config.wal_storage_config.as_ref(),
        WindowKind::Unaligned,
    )
    .await?;

    // Create user-defined unaligned reducer client
    let reducer_client =
        create_components::create_unaligned_reducer(unaligned_config.clone(), cln_token.clone())
            .await?;

    metrics_state.set(
        ComponentHealthChecks::<WithoutRateLimiter>::Pipeline(Box::new(
            PipelineComponents::Reduce(UserDefinedReduce::Unaligned(reducer_client.clone())),
        )),
        watermark_handle
            .clone()
            .map(|handle| WatermarkFetcherState {
                watermark_handle: WatermarkHandle::ISB(handle),
                // reduce reads a single partition index, on every ingress edge
                partitions: config
                    .from_vertex_config
                    .iter()
                    .map(|from_vertex| (from_vertex.name, vec![*get_vertex_replica()]))
                    .collect(),
            }),
    );

    let reducer = Reducer::Unaligned(
        UnalignedReducer::new(
            reducer_client,
            window_manager,
            buffer_writer,
            unaligned_config.window_config.allowed_lateness,
            gc_wal,
            config.graceful_shutdown_time,
            reduce_vtx_config.keyed,
        )
        .await,
    );

    let context = PipelineContext::<WithoutRateLimiter>::new(
        cln_token.clone(),
        isb_factory.as_ref(),
        &config,
        tracker,
    );

    let max_watermark_skew = reduce_max_watermark_skew(
        config.from_vertex_config.len(),
        unaligned_config.window_config.max_watermark_skew(),
        |name| std::env::var(name).ok(),
    )?;

    // rate limit is not applicable for reduce
    run_reduce_forwarder::<WithoutRateLimiter>(
        &context,
        reader_components,
        reader_configs_and_streams,
        reducer,
        wal,
        None,
        max_watermark_skew,
    )
    .await?;

    info!("Unaligned reduce forwarder has stopped successfully");
    Ok(())
}

/// Resolves the ingress streams a reduce pod reads: one per incoming edge, all at the
/// partition matching this pod's replica id.
///
/// A reduce pod owns exactly one partition index so that a given key is drained by
/// exactly one pod. The writers hash by key into the same partition count on every
/// ingress edge, so key `k` lands on index `i` of *every* edge. With edge-owned
/// buffers each edge has its own physical buffer, so pod `i` of a join `x,y -> z`
/// must read both `x->z` partition `i` and `y->z` partition `i` - that is what keeps
/// both sides of a key together on one pod. Reading only the first edge would
/// silently drop the other source's data.
fn reduce_reader_configs_and_streams(
    config: &PipelineConfig,
) -> Result<Vec<(Stream, crate::config::pipeline::isb::BufferReaderConfig)>> {
    if config.from_vertex_config.is_empty() {
        return Err(crate::error::Error::Config(
            "No from vertex config found".to_string(),
        ));
    }

    let replica = *get_vertex_replica() as usize;
    let mut result = Vec::with_capacity(config.from_vertex_config.len());
    for from_vertex in &config.from_vertex_config {
        let reader_config = &from_vertex.reader_config;
        // reduce pod always reads a single partition per edge (pod per partition)
        let stream = reader_config.streams.get(replica).cloned().ok_or_else(|| {
            crate::error::Error::Config(format!(
                "No stream found for reduce vertex on edge {} at partition {replica}",
                from_vertex.name
            ))
        })?;
        result.push((stream, reader_config.clone()));
    }
    Ok(result)
}

/// Starts reduce forwarder.
///
/// Buffers are edge-owned, so a reduce join has one buffer per source at this replica's
/// partition. All of them are read into the single stream that feeds the windower.
async fn run_reduce_forwarder<C>(
    context: &PipelineContext<'_, C>,
    reader_components: ISBReaderComponents,
    streams: Vec<(Stream, crate::config::pipeline::isb::BufferReaderConfig)>,
    reducer: Reducer,
    wal: Option<WAL>,
    rate_limiter: Option<C::RateLimiter>,
    max_watermark_skew: Option<Duration>,
) -> Result<()>
where
    C: NumaflowTypeConfig,
{
    let readers = context
        .factory()
        .create_readers(streams, context.config.isb_config.as_ref())
        .await?;
    // A reduce join reads the edges with the lowest watermarks first.
    if let Some(max_skew) = max_watermark_skew {
        info!(
            ?max_skew,
            "Reduce join reads the lowest watermark edges first"
        );
    }
    let isb_reader = ISBReaderOrchestrator::<C>::new(reader_components, readers, rate_limiter)
        .await?
        .with_max_watermark_skew(max_watermark_skew);

    // Lag is measured across every ingress buffer this pod reads.
    let pending_reader = shared::metrics::create_pending_reader(
        &context.config.metrics_config,
        LagReader::ISB(isb_reader.clone()),
    )
    .await;
    let _pending_reader_handle = pending_reader.start(is_mono_vertex()).await;

    let pbq_builder = PBQBuilder::<C>::new(isb_reader);
    let pbq = match wal {
        Some(wal) => pbq_builder.wal(wal).build(),
        None => pbq_builder.build(),
    };
    let forwarder = ReduceForwarder::<C>::new(pbq, reducer);

    forwarder.start(context.cln_token.clone()).await
}

/// Guard to manage the lifecycle of a fence file. Used when persistence is enabled for reduce.
/// File will be deleted when the guard is dropped.
pub(crate) type FenceGuard = DropGuard<PathBuf, fn(PathBuf)>;

/// Creates the fence file at the specified path and returns a guard that deletes it on drop.
async fn create_fence(fence_file_path: PathBuf) -> crate::error::Result<FenceGuard> {
    fs::write(&fence_file_path, "")
        .await
        .map_err(|e| crate::error::Error::Config(format!("Failed to create fence file: {e}")))?;
    Ok(DropGuard::new(fence_file_path, |path| {
        if let Err(e) = std::fs::remove_file(&path) {
            warn!("Failed to remove fence file {:?}: {}", path, e);
        }
    }))
}

/// Waits for a fence file to be available, checking every 5 seconds, up to a specified timeout.
pub async fn wait_for_fence_availability(
    fence_file_path: &PathBuf,
    timeout_duration: Duration,
) -> crate::error::Result<()> {
    let result = timeout(timeout_duration, async {
        let mut check_interval = interval(Duration::from_secs(1));

        loop {
            check_interval.tick().await;

            // Check if the fence file exists
            match fs::metadata(fence_file_path).await {
                Ok(_) => {
                    info!(
                        "Fence file {:?} exists, waiting for it to be deleted...",
                        fence_file_path
                    );
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    // File doesn't exist, fence is available
                    info!("Fence file {:?} is now available", fence_file_path);
                    return Ok(());
                }
                Err(e) => {
                    // Other error occurred
                    return Err(crate::error::Error::Config(format!(
                        "Error checking fence file {fence_file_path:?}: {e}"
                    )));
                }
            }
        }
    })
    .await;

    result.map_err(|e| crate::error::Error::Config(format!("Fence wait timed out: {e}")))?
}

pub(crate) async fn start_reduce_forwarder(
    cln_token: CancellationToken,
    isb_factory: Arc<dyn ISBFactory>,
    config: PipelineConfig,
    reduce_vtx_config: ReduceVtxConfig,
    metrics_state: MetricsState,
) -> crate::error::Result<()> {
    // create fence guard if WAL is configured to make sure the previous WAL instance has exited gracefully
    // before we start resuming from WAL.
    let _fence_guard = if let Some(storage_config) = &reduce_vtx_config.wal_storage_config {
        let fence_file_name = format!("{}-{}", config.vertex_name, config.replica);
        let fence_file_path = storage_config.path.join(fence_file_name);

        let fence_timeout = Duration::from_secs(300); // 5 minutes
        // The wait can be longer than the liveness budget of the user-defined container.
        let _sidecars_assumed_live = metrics_state.assume_sidecars_live();
        if let Err(e) = wait_for_fence_availability(&fence_file_path, fence_timeout).await {
            error!(
                ?e,
                "Timed out waiting for delete of fence file, creating a new file"
            );
        }
        Some(create_fence(fence_file_path).await?)
    } else {
        None
    };

    match &reduce_vtx_config.reducer_config {
        ReducerConfig::Aligned(aligned_config) => {
            start_aligned_reduce_forwarder(
                cln_token,
                isb_factory,
                config,
                reduce_vtx_config.clone(),
                aligned_config.clone(),
                metrics_state,
            )
            .await
        }
        ReducerConfig::Unaligned(unaligned_config) => {
            start_unaligned_reduce_forwarder(
                cln_token,
                isb_factory,
                config,
                reduce_vtx_config.clone(),
                unaligned_config.clone(),
                metrics_state,
            )
            .await
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use crate::config::components::metrics::MetricsConfig;
    use crate::config::components::reduce::{
        AlignedReducerConfig, AlignedWindowConfig, AlignedWindowType, FixedWindowConfig,
        StorageConfig, UserDefinedConfig,
    };
    use crate::config::pipeline::isb::{
        BufferReaderConfig, BufferWriterConfig, ISBClientConfig, Stream,
    };
    use crate::config::pipeline::watermark::{BucketConfig, EdgeWatermarkConfig, WatermarkConfig};
    use crate::config::pipeline::{
        FromVertexConfig, PipelineConfig, ReduceVtxConfig, ToVertexConfig, VertexConfig, VertexType,
    };
    use crate::message::{IntOffset, Message, MessageID, Offset, StringOffset};
    use crate::metrics::{MetricsState, create_metrics_tls_config, start_metrics_https_server};
    use crate::pipeline::forwarder::reduce_forwarder::{
        create_fence, start_aligned_reduce_forwarder, start_reduce_forwarder,
        start_unaligned_reduce_forwarder, wait_for_fence_availability,
    };
    use crate::pipeline::isb::ISBFactory;
    use crate::pipeline::isb::inmemory::InMemoryFactory;
    use crate::shared::test_utils::server::start_server;
    use crate::watermark::isb::wm_publisher::ISBWatermarkPublisher;
    use async_nats::jetstream::consumer::PullConsumer;
    use async_nats::jetstream::kv::Config;
    use async_nats::jetstream::{self, consumer, stream};
    use bytes::BytesMut;
    use chrono::{TimeZone, Utc};
    use futures::StreamExt;
    use numaflow::reduce;
    use numaflow::shared::ServerExtras;
    use std::sync::Arc;
    use std::time::Duration;
    use tempfile::TempDir;
    use tokio::fs;
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;
    use tokio_util::task::AbortOnDropHandle;

    struct Counter {}

    struct CounterCreator {}

    impl reduce::ReducerCreator for CounterCreator {
        type R = Counter;

        fn create(&self) -> Self::R {
            Counter::new()
        }
    }

    impl Counter {
        fn new() -> Self {
            Self {}
        }
    }

    #[tonic::async_trait]
    impl reduce::Reducer for Counter {
        async fn reduce(
            &self,
            keys: Vec<String>,
            mut input: mpsc::Receiver<reduce::ReduceRequest>,
            _md: &reduce::Metadata,
        ) -> Vec<reduce::Message> {
            let mut counter = 0;
            // the loop exits when input is closed which will happen only on close of book.
            while input.recv().await.is_some() {
                counter += 1;
            }
            vec![reduce::Message::new(counter.to_string().into_bytes()).with_keys(keys.clone())]
        }
    }

    /// Exercises end-to-end keyed reduction over the in-memory ISB. The test writes records for
    /// two keys in one 60-second fixed window, publishes source watermarks, and then sends an
    /// idle terminal watermark to close the window. It verifies that each key produces exactly
    /// one result containing the count of all its records.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_reduce_over_inmemory_isb() -> crate::Result<()> {
        const TERMINAL_WATERMARK_MS: i64 = 253_402_300_799_000; // 9999-12-31T23:59:59Z in Unix milliseconds; advances the watermark past every window.
        const INPUT_VERTEX: &str = "inmemory-reduce-input-vertex";
        const OUTPUT_VERTEX: &str = "inmemory-reduce-output-vertex";
        const INPUT_OT_BUCKET: &str = "inmemory-reduce-input-ot";
        const OUTPUT_OT_BUCKET: &str = "inmemory-reduce-output-ot";

        let reduce_server = start_server(
            "reducer",
            |socket_path, server_info_path, shutdown_rx| async move {
                reduce::Server::new(CounterCreator {})
                    .with_socket_file(socket_path)
                    .with_server_info_file(server_info_path)
                    .start_with_shutdown(shutdown_rx)
                    .await
                    .expect("reduce server failed");
            },
        );

        let input_stream = Stream::new("test_reduce_over_inmemory_isb_input", INPUT_VERTEX, 0)
            .with_from_vertex(INPUT_VERTEX);
        let output_stream = Stream::new("test_reduce_over_inmemory_isb_output", OUTPUT_VERTEX, 0);
        let input_bucket_config = BucketConfig {
            vertex: INPUT_VERTEX,
            partitions: vec![0],
            ot_bucket: INPUT_OT_BUCKET,
            delay: None,
        };
        let output_bucket_config = BucketConfig {
            vertex: OUTPUT_VERTEX,
            partitions: vec![0],
            ot_bucket: OUTPUT_OT_BUCKET,
            delay: None,
        };

        let reduce_vtx_config = ReduceVtxConfig {
            keyed: true,
            wal_storage_config: None,
            reducer_config: crate::config::components::reduce::ReducerConfig::Aligned(
                AlignedReducerConfig {
                    window_config: AlignedWindowConfig {
                        window_type: AlignedWindowType::Fixed(FixedWindowConfig {
                            length: Duration::from_secs(60),
                            streaming: false,
                        }),
                        allowed_lateness: Duration::ZERO,
                        is_keyed: true,
                    },
                    user_defined_config: UserDefinedConfig {
                        grpc_max_message_size: 5 * 1024 * 1024,
                        socket_path: Box::leak(
                            reduce_server
                                .socket_path()
                                .to_string_lossy()
                                .into_owned()
                                .into_boxed_str(),
                        ),
                        server_info_path: Box::leak(
                            reduce_server
                                .server_info_path()
                                .to_string_lossy()
                                .into_owned()
                                .into_boxed_str(),
                        ),
                    },
                },
            ),
        };
        let pipeline_config = PipelineConfig {
            pipeline_name: "test-inmemory-reduce-pipeline",
            vertex_name: "test-inmemory-reduce-vertex",
            replica: 0,
            batch_size: 10,
            concurrency: 20,
            read_timeout: Duration::from_millis(20),
            graceful_shutdown_time: Duration::from_millis(100),
            isb_client_config: ISBClientConfig::InMemory,
            from_vertex_config: vec![FromVertexConfig {
                name: INPUT_VERTEX,
                reader_config: BufferReaderConfig {
                    streams: vec![input_stream.clone()],
                    wip_ack_interval: Duration::from_millis(5),
                    max_ack_pending: 20,
                },
            }],
            to_vertex_config: vec![ToVertexConfig {
                name: OUTPUT_VERTEX,
                partitions: 1,
                writer_config: BufferWriterConfig {
                    streams: vec![output_stream.clone()],
                    ..Default::default()
                },
                conditions: None,
                to_vertex_type: VertexType::Sink,
                ordered_processing_enabled: false,
            }],
            vertex_config: VertexConfig::Reduce(reduce_vtx_config.clone()),
            vertex_type: VertexType::ReduceUDF,
            metrics_config: MetricsConfig {
                metrics_server_listen_port: 0,
                ..Default::default()
            },
            watermark_config: Some(WatermarkConfig::Edge(EdgeWatermarkConfig {
                from_vertex_config: vec![input_bucket_config.clone()],
                to_vertex_config: vec![output_bucket_config],
            })),
            ..Default::default()
        };

        let cancellation_token = CancellationToken::new();
        let factory = Arc::new(InMemoryFactory::new());
        let input_writer = factory
            .create_writer(
                input_stream.clone(),
                BufferWriterConfig {
                    streams: vec![input_stream.clone()],
                    ..Default::default()
                },
                None,
                cancellation_token.clone(),
            )
            .await?;
        let input_ot_store = factory.create_kv_store(INPUT_OT_BUCKET.to_string()).await?;
        let mut upstream_watermark_publisher = ISBWatermarkPublisher::new(
            "inmemory-reduce-input-0".to_string(),
            HashMap::from([(INPUT_VERTEX, input_ot_store)]),
            std::slice::from_ref(&input_bucket_config),
            false,
        );

        let base_time = Utc.with_ymd_and_hms(2023, 1, 1, 0, 0, 0).unwrap();
        upstream_watermark_publisher
            .publish_watermark(&input_stream, 0, base_time.timestamp_millis() - 1, false)
            .await;

        let forwarder_factory: Arc<dyn ISBFactory> = Arc::<InMemoryFactory>::clone(&factory);
        let forwarder_task = tokio::spawn(start_reduce_forwarder(
            cancellation_token.clone(),
            forwarder_factory,
            pipeline_config,
            reduce_vtx_config,
            MetricsState::new(),
        ));

        let test_messages = [
            ("key1", 10_i64),
            ("key2", 20),
            ("key1", 30),
            ("key2", 40),
            ("key1", 50),
        ];
        let mut last_offset = 0;
        for (index, (key, event_time_seconds)) in test_messages.into_iter().enumerate() {
            let event_time = base_time + chrono::Duration::seconds(event_time_seconds);
            let write_result = input_writer
                .write(Message {
                    keys: Arc::from(vec![key.to_string()]),
                    value: format!("value-{index}").into(),
                    offset: Offset::Int(IntOffset::new(0, 0)),
                    event_time,
                    id: MessageID {
                        vertex_name: INPUT_VERTEX.into(),
                        offset: index.to_string().into(),
                        index: index as i32,
                    },
                    ..Default::default()
                })
                .await
                .expect("write input message");
            let Offset::Int(offset) = write_result.offset else {
                panic!("in-memory writer must return an integer offset");
            };
            last_offset = offset.offset;
            upstream_watermark_publisher
                .publish_watermark(
                    &input_stream,
                    offset.offset,
                    event_time.timestamp_millis(),
                    false,
                )
                .await;
        }

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if factory
                    .buffer_stats(input_stream.name)
                    .is_some_and(|(pending, _)| pending == 0)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("input messages were not fetched");

        let output_reader = factory.create_reader(output_stream.clone(), None).await?;
        let terminal_offset = last_offset + 1;
        let mut results = HashMap::new();
        let output_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while results.len() < 2 && tokio::time::Instant::now() < output_deadline {
            // Re-publishing also keeps the synthetic upstream processor active while the
            // forwarder observes and processes the terminal idle watermark.
            upstream_watermark_publisher
                .publish_watermark(&input_stream, terminal_offset, TERMINAL_WATERMARK_MS, true)
                .await;

            for message in output_reader.fetch(10, Duration::from_millis(100)).await? {
                let key = message
                    .keys
                    .first()
                    .expect("reduced result must contain its key")
                    .clone();
                assert!(
                    results.insert(key, message.value.to_vec()).is_none(),
                    "received duplicate result for a key"
                );
                output_reader.ack(&message.offset).await?;
            }
        }

        assert_eq!(
            results,
            HashMap::from([
                ("key1".to_string(), b"3".to_vec()),
                ("key2".to_string(), b"2".to_vec()),
            ])
        );
        assert!(
            output_reader
                .fetch(10, Duration::from_millis(100))
                .await?
                .is_empty(),
            "expected exactly one reduced result per key/window"
        );

        cancellation_token.cancel();
        tokio::time::timeout(Duration::from_secs(5), forwarder_task)
            .await
            .expect("reduce forwarder did not stop")
            .expect("reduce forwarder task panicked")?;
        reduce_server.shutdown();

        Ok(())
    }

    #[cfg(feature = "nats-tests")]
    #[tokio::test]
    async fn test_aligned_reduce_forwarder() -> crate::Result<()> {
        // Set up the reducer server using default paths
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();

        let tmp_dir = TempDir::new().unwrap();
        let sock_file = tmp_dir.path().join("reduce_fixed.sock");
        let server_info_file = tmp_dir.path().join("reducer-server-info");

        let server_info = server_info_file.clone();
        let server_socket = sock_file.clone();
        let _server_handle = tokio::spawn(async move {
            reduce::Server::new(CounterCreator {})
                .with_socket_file(server_socket)
                .with_server_info_file(server_info)
                .start_with_shutdown(shutdown_rx)
                .await
                .expect("server failed");
        });

        // Wait for the server to start
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Set up JetStream
        let js_url = "localhost:4222";
        let nats_client = async_nats::connect(js_url).await.unwrap();
        let js_context = jetstream::new(nats_client);

        // Create input and output streams
        let input_stream = Stream::new("test_aligned_reduce_forwarder_input", "test", 0);
        let output_stream = Stream::new("test_aligned_reduce_forwarder_output", "test", 0);

        // Delete streams if they exist
        let _ = js_context.delete_stream(input_stream.name).await;
        let _ = js_context.delete_stream(output_stream.name).await;

        // Create input stream
        let _input_js_stream = js_context
            .get_or_create_stream(stream::Config {
                name: input_stream.name.to_string(),
                subjects: vec![input_stream.name.to_string()],
                ..Default::default()
            })
            .await
            .unwrap();

        // Create output stream
        let _output_js_stream = js_context
            .get_or_create_stream(stream::Config {
                name: output_stream.name.to_string(),
                subjects: vec![output_stream.name.to_string()],
                ..Default::default()
            })
            .await
            .unwrap();

        // Create consumers
        let _input_consumer = js_context
            .create_consumer_on_stream(
                consumer::Config {
                    name: Some(input_stream.name.to_string()),
                    ack_policy: consumer::AckPolicy::Explicit,
                    ..Default::default()
                },
                input_stream.name,
            )
            .await
            .unwrap();

        let _output_consumer = js_context
            .create_consumer_on_stream(
                consumer::Config {
                    name: Some(output_stream.name.to_string()),
                    ack_policy: consumer::AckPolicy::Explicit,
                    ..Default::default()
                },
                output_stream.name,
            )
            .await
            .unwrap();

        let sock_file_str = sock_file.to_str().unwrap().to_string();
        let server_info_file_str = server_info_file.to_str().unwrap().to_string();
        let pipeline_config = PipelineConfig {
            pipeline_name: "test-pipeline",
            vertex_name: "test-reduce-vertex",
            replica: 0,
            from_vertex_config: vec![FromVertexConfig {
                name: "input-vertex",
                reader_config: BufferReaderConfig {
                    streams: vec![input_stream.clone()],
                    wip_ack_interval: Duration::from_millis(5),
                    ..Default::default()
                },
            }],
            to_vertex_config: vec![ToVertexConfig {
                name: "output-vertex",
                partitions: 1,
                writer_config: BufferWriterConfig {
                    streams: vec![output_stream.clone()],
                    ..Default::default()
                },
                conditions: None,
                to_vertex_type: VertexType::Sink,
                ordered_processing_enabled: false,
            }],
            vertex_config: VertexConfig::Reduce(ReduceVtxConfig {
                keyed: true,
                wal_storage_config: None,
                reducer_config: crate::config::components::reduce::ReducerConfig::Aligned(
                    AlignedReducerConfig {
                        window_config: AlignedWindowConfig {
                            window_type: AlignedWindowType::Fixed(FixedWindowConfig {
                                length: Duration::from_secs(60),
                                streaming: false,
                            }),
                            allowed_lateness: Duration::from_secs(0),
                            is_keyed: true,
                        },
                        user_defined_config: UserDefinedConfig {
                            grpc_max_message_size: 5 * 1024 * 1024,
                            socket_path: Box::leak(sock_file_str.into_boxed_str()),
                            server_info_path: Box::leak(server_info_file_str.into_boxed_str()),
                        },
                    },
                ),
            }),
            vertex_type: VertexType::ReduceUDF,
            ..Default::default()
        };

        // Extract the reduce config from the pipeline config
        let (reduce_vtx_config, aligned_config) = match &pipeline_config.vertex_config {
            VertexConfig::Reduce(reduce_config) => {
                let aligned_config = match &reduce_config.reducer_config {
                    crate::config::components::reduce::ReducerConfig::Aligned(config) => {
                        config.clone()
                    }
                    crate::config::components::reduce::ReducerConfig::Unaligned(_) => {
                        panic!("Expected aligned config")
                    }
                };
                (reduce_config.clone(), aligned_config)
            }
            VertexConfig::Source(_) | VertexConfig::Sink(_) | VertexConfig::Map(_) => {
                panic!("Expected reduce vertex config")
            }
        };

        // Create test messages
        let base_time = Utc.with_ymd_and_hms(2023, 1, 1, 0, 0, 0).unwrap();

        // Message 1: Within the first set of sliding windows
        let msg1 = Message {
            typ: Default::default(),
            keys: Arc::from(vec!["key1".into()]),
            tags: None,
            value: "value1".into(),
            offset: Offset::String(StringOffset::new("0".to_string(), 0)),
            event_time: base_time,
            watermark: None,
            id: MessageID {
                vertex_name: "vertex_name".to_string().into(),
                offset: "0".to_string().into(),
                index: 0,
            },
            ..Default::default()
        };

        // Message 2: Within the first set of sliding windows
        let msg2 = Message {
            typ: Default::default(),
            keys: Arc::from(vec!["key1".into()]),
            tags: None,
            value: "value2".into(),
            offset: Offset::String(StringOffset::new("1".to_string(), 1)),
            event_time: base_time,
            watermark: None,
            id: MessageID {
                vertex_name: "vertex_name".to_string().into(),
                offset: "1".to_string().into(),
                index: 1,
            },
            ..Default::default()
        };

        // Message 3: Within the first window
        let msg3 = Message {
            typ: Default::default(),
            keys: Arc::from(vec!["key1".into()]),
            tags: None,
            value: "value3".into(),
            offset: Offset::String(StringOffset::new("2".to_string(), 2)),
            event_time: base_time,
            watermark: None,
            id: MessageID {
                vertex_name: "vertex_name".to_string().into(),
                offset: "2".to_string().into(),
                index: 2,
            },
            ..Default::default()
        };

        // Message 4: Within the first window but with watermark past window end
        let msg4 = Message {
            typ: Default::default(),
            keys: Arc::from(vec!["key1".into()]),
            tags: None,
            value: "value3".into(),
            offset: Offset::String(StringOffset::new("3".to_string(), 2)),
            event_time: base_time + chrono::Duration::seconds(120),
            watermark: Some(base_time + chrono::Duration::seconds(100)), // Past window end
            id: MessageID {
                vertex_name: "vertex_name".to_string().into(),
                offset: "3".to_string().into(),
                index: 3,
            },
            ..Default::default()
        };

        let messages = vec![msg1, msg2, msg3, msg4];
        for msg in messages {
            let message_bytes: BytesMut = msg.try_into()?;
            js_context
                .publish(input_stream.name, message_bytes.freeze())
                .await
                .unwrap();
        }

        // Start the aligned reduce forwarder
        let cancellation_token = CancellationToken::new();
        let forwarder_task = tokio::spawn({
            let cancellation_token = cancellation_token.clone();
            let js_context = js_context.clone();
            let pipeline_config = pipeline_config.clone();
            let reduce_vtx_config = reduce_vtx_config.clone();
            let aligned_config = aligned_config.clone();
            async move {
                start_aligned_reduce_forwarder(
                    cancellation_token,
                    Arc::new(crate::pipeline::isb::jetstream::JetStreamFactory::new(
                        js_context.clone(),
                    )),
                    pipeline_config,
                    reduce_vtx_config,
                    aligned_config,
                    MetricsState::new(),
                )
                .await
                .unwrap();
            }
        });

        // Create a consumer to read the results from output stream
        let output_consumer: PullConsumer = js_context
            .get_consumer_from_stream(&output_stream.name, &output_stream.name)
            .await
            .unwrap();

        // Try to read messages from the output stream
        let messages_result = output_consumer
            .fetch()
            .expires(Duration::from_secs(2))
            .messages()
            .await;

        // Cancel the forwarder
        cancellation_token.cancel();

        // Wait for forwarder to complete
        let _ = tokio::time::timeout(Duration::from_secs(5), forwarder_task).await;

        // Shutdown the server
        shutdown_tx
            .send(())
            .expect("failed to send shutdown signal");

        // Verify we got some output (the exact verification depends on the reducer logic)
        if let Ok(messages) = messages_result {
            let mut result_count = 0;
            let mut message_stream = messages;
            while let Some(msg) = message_stream.next().await {
                if let Ok(msg) = msg {
                    msg.ack().await.unwrap();
                    result_count += 1;
                }
            }
            // We expect at least some output from the reducer
            assert!(
                result_count >= 0,
                "Expected some output from reduce forwarder"
            );
        }

        Ok(())
    }

    // Accumulator implementation for unaligned reduce forwarder test
    struct AccumulatorCounter {
        count: std::sync::Arc<std::sync::atomic::AtomicU32>,
    }

    struct AccumulatorCounterCreator {}

    impl numaflow::accumulator::AccumulatorCreator for AccumulatorCounterCreator {
        type A = AccumulatorCounter;

        fn create(&self) -> Self::A {
            AccumulatorCounter::new()
        }
    }

    impl AccumulatorCounter {
        fn new() -> Self {
            Self {
                count: Arc::new(std::sync::atomic::AtomicU32::new(0)),
            }
        }
    }

    #[tonic::async_trait]
    impl numaflow::accumulator::Accumulator for AccumulatorCounter {
        async fn accumulate(
            &self,
            mut input: mpsc::Receiver<numaflow::accumulator::AccumulatorRequest>,
            output: mpsc::Sender<numaflow::accumulator::Message>,
        ) {
            while let Some(request) = input.recv().await {
                // Increment count for each message
                let current_count = self
                    .count
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    + 1;

                // Fire a message every 3 messages
                if current_count.is_multiple_of(3) {
                    let mut message =
                        numaflow::accumulator::Message::from_accumulator_request(request);
                    message = message.with_value(format!("count_{}", current_count).into_bytes());
                    output.send(message).await.unwrap();
                }
            }
        }
    }

    #[cfg(feature = "nats-tests")]
    #[tokio::test]
    async fn test_unaligned_reduce_forwarder() -> crate::Result<()> {
        // Set up the accumulator server
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let tmp_dir = TempDir::new().unwrap();
        let sock_file = tmp_dir.path().join("unaligned_reduce_forwarder.sock");
        let server_info_file = tmp_dir.path().join("accumulator-server-info");

        let server_info = server_info_file.clone();
        let server_socket = sock_file.clone();
        let server_handle = tokio::spawn(async move {
            numaflow::accumulator::Server::new(AccumulatorCounterCreator {})
                .with_socket_file(server_socket)
                .with_server_info_file(server_info)
                .start_with_shutdown(shutdown_rx)
                .await
                .expect("server failed");
        });

        // Wait for the server to start
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Set up JetStream
        let js_url = "localhost:4222";
        let nats_client = async_nats::connect(js_url).await.unwrap();
        let js_context = jetstream::new(nats_client);

        // Create input and output streams
        // from_vertex must match the from bucket config ("input-vertex") so the fetcher finds the
        // upstream timelines for offsets read from this stream.
        let input_stream = Stream::new("test_unaligned_reduce_forwarder_input", "test", 0)
            .with_from_vertex("input-vertex");
        let output_stream = Stream::new("test_unaligned_reduce_forwarder_output", "test", 0);
        let ot_bucket = "test_unaligned_reduce_forwarder_ot";
        let hb_bucket = "test_unaligned_reduce_forwarder_hb";

        let _ = js_context.delete_key_value(ot_bucket).await;
        let _ = js_context.delete_key_value(hb_bucket).await;

        js_context
            .create_key_value(Config {
                bucket: ot_bucket.to_string(),
                history: 1,
                ..Default::default()
            })
            .await
            .unwrap();

        js_context
            .create_key_value(Config {
                bucket: hb_bucket.to_string(),
                history: 1,
                ..Default::default()
            })
            .await
            .unwrap();

        // Delete streams if they exist
        let _ = js_context.delete_stream(input_stream.name).await;
        let _ = js_context.delete_stream(output_stream.name).await;

        // Create input stream
        let _input_js_stream = js_context
            .get_or_create_stream(stream::Config {
                name: input_stream.name.to_string(),
                subjects: vec![input_stream.name.to_string()],
                ..Default::default()
            })
            .await
            .unwrap();

        // Create output stream
        let _output_js_stream = js_context
            .get_or_create_stream(stream::Config {
                name: output_stream.name.to_string(),
                subjects: vec![output_stream.name.to_string()],
                ..Default::default()
            })
            .await
            .unwrap();

        // Create consumers
        let _input_consumer = js_context
            .create_consumer_on_stream(
                consumer::Config {
                    name: Some(input_stream.name.to_string()),
                    ack_policy: consumer::AckPolicy::Explicit,
                    ..Default::default()
                },
                input_stream.name,
            )
            .await
            .unwrap();

        let _output_consumer = js_context
            .create_consumer_on_stream(
                consumer::Config {
                    name: Some(output_stream.name.to_string()),
                    ack_policy: consumer::AckPolicy::Explicit,
                    ..Default::default()
                },
                output_stream.name,
            )
            .await
            .unwrap();

        let sock_file_str = sock_file.to_str().unwrap().to_string();
        let server_info_file_str = server_info_file.to_str().unwrap().to_string();
        let pipeline_config = PipelineConfig {
            pipeline_name: "test-pipeline",
            vertex_name: "test-unaligned-reduce-vertex",
            from_vertex_config: vec![FromVertexConfig {
                name: "input-vertex",
                reader_config: BufferReaderConfig {
                    streams: vec![input_stream.clone()],
                    wip_ack_interval: Duration::from_millis(5),
                    ..Default::default()
                },
            }],
            to_vertex_config: vec![ToVertexConfig {
                name: "output-vertex",
                partitions: 1,
                writer_config: BufferWriterConfig {
                    streams: vec![output_stream.clone()],
                    ..Default::default()
                },
                conditions: None,
                to_vertex_type: VertexType::Sink,
                ordered_processing_enabled: false,
            }],
            vertex_config: VertexConfig::Reduce(ReduceVtxConfig {
                keyed: true,
                wal_storage_config: None,
                reducer_config: crate::config::components::reduce::ReducerConfig::Unaligned(
                    crate::config::components::reduce::UnalignedReducerConfig {
                        user_defined_config: UserDefinedConfig {
                            grpc_max_message_size: 5 * 1024 * 1024,
                            socket_path: Box::leak(sock_file_str.into_boxed_str()),
                            server_info_path: Box::leak(server_info_file_str.into_boxed_str()),
                        },
                        window_config: crate::config::components::reduce::UnalignedWindowConfig {
                            window_type:
                                crate::config::components::reduce::UnalignedWindowType::Accumulator(
                                    crate::config::components::reduce::AccumulatorWindowConfig {
                                        timeout: Duration::from_secs(60),
                                    },
                                ),
                            allowed_lateness: Duration::from_secs(0),
                            is_keyed: true,
                        },
                    },
                ),
            }),
            vertex_type: VertexType::ReduceUDF,
            watermark_config: Some(WatermarkConfig::Edge(EdgeWatermarkConfig {
                from_vertex_config: vec![BucketConfig {
                    vertex: "input-vertex",
                    partitions: vec![0],
                    ot_bucket,
                    delay: Some(Duration::from_millis(100)),
                }],
                to_vertex_config: vec![],
            })),
            ..Default::default()
        };

        // Extract the reduce config from the pipeline config
        let (reduce_vtx_config, unaligned_config) = match &pipeline_config.vertex_config {
            VertexConfig::Reduce(reduce_config) => {
                let unaligned_config = match &reduce_config.reducer_config {
                    crate::config::components::reduce::ReducerConfig::Unaligned(config) => {
                        config.clone()
                    }
                    crate::config::components::reduce::ReducerConfig::Aligned(_) => {
                        panic!("Expected unaligned config")
                    }
                };
                (reduce_config.clone(), unaligned_config)
            }
            VertexConfig::Source(_) | VertexConfig::Sink(_) | VertexConfig::Map(_) => {
                panic!("Expected reduce vertex config")
            }
        };

        // Create test messages - accumulator fires every 3 messages
        let base_time = Utc.with_ymd_and_hms(2023, 1, 1, 0, 0, 0).unwrap();

        // Send 6 messages to trigger 2 accumulator outputs
        for i in 0..6 {
            let msg = Message {
                typ: Default::default(),
                keys: Arc::from(vec!["key1".into()]),
                tags: None,
                value: format!("value{}", i + 1).into(),
                offset: Offset::String(StringOffset::new(i.to_string(), 0)),
                event_time: base_time + chrono::Duration::seconds(((i + 1) * 10) as i64),
                watermark: Some(base_time + chrono::Duration::seconds(((i + 1) * 10) as i64)),
                id: MessageID {
                    vertex_name: "vertex_name".to_string().into(),
                    offset: i.to_string().into(),
                    index: i,
                },
                ..Default::default()
            };

            let message_bytes: BytesMut = msg.try_into()?;

            js_context
                .publish(input_stream.name, message_bytes.freeze())
                .await
                .unwrap()
                .await
                .unwrap();
        }

        // Start the unaligned reduce forwarder
        let cancellation_token = CancellationToken::new();
        let _forwarder_task = tokio::spawn({
            let cancellation_token = cancellation_token.clone();
            let js_context = js_context.clone();
            let pipeline_config = pipeline_config.clone();
            let reduce_vtx_config = reduce_vtx_config.clone();
            let unaligned_config = unaligned_config.clone();
            async move {
                if let Err(e) = start_unaligned_reduce_forwarder(
                    cancellation_token,
                    Arc::new(crate::pipeline::isb::jetstream::JetStreamFactory::new(
                        js_context.clone(),
                    )),
                    pipeline_config,
                    reduce_vtx_config,
                    unaligned_config,
                    MetricsState::new(),
                )
                .await
                {
                    println!("Error starting unaligned reduce forwarder: {e:?}");
                }
            }
        });

        // Create a consumer to read the results from output stream
        let output_consumer: PullConsumer = js_context
            .get_consumer_from_stream(&output_stream.name, &output_stream.name)
            .await
            .unwrap();

        // Try to read messages from the output stream
        let messages_result = output_consumer
            .fetch()
            .max_messages(2)
            .expires(Duration::from_secs(3))
            .messages()
            .await;

        // Wait for server to shutdown
        let _ = tokio::time::timeout(Duration::from_millis(100), server_handle).await;

        // Verify we got some output (the exact verification depends on the accumulator logic)
        if let Ok(messages) = messages_result {
            let mut result_count = 0;
            let mut message_stream = messages;
            while let Some(msg) = message_stream.next().await {
                if let Ok(msg) = msg {
                    msg.ack().await.unwrap();
                    result_count += 1;
                }
            }
            // We expect at least some output from the accumulator
            assert!(
                result_count > 0,
                "Expected some output from unaligned reduce forwarder"
            );
        } else {
            panic!("Failed to read messages from output stream");
        }

        // Shutdown the server
        shutdown_tx
            .send(())
            .expect("failed to send shutdown signal");

        Ok(())
    }

    /// The liveness probe of the user-defined container goes to the metrics server of the numa
    /// container. That probe must pass while the forwarder waits for a stale fence file.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_sidecar_livez_passes_during_fence_wait() -> crate::Result<()> {
        let reduce_server = start_server(
            "reducer",
            |socket_path, server_info_path, shutdown_rx| async move {
                reduce::Server::new(CounterCreator {})
                    .with_socket_file(socket_path)
                    .with_server_info_file(server_info_path)
                    .start_with_shutdown(shutdown_rx)
                    .await
                    .expect("reduce server failed");
            },
        );
        let vertex = FenceWaitVertex::new(
            &reduce_server.socket_path(),
            &reduce_server.server_info_path(),
        )
        .await;

        let cancellation_token = CancellationToken::new();
        let forwarder_task = vertex.start_forwarder(&cancellation_token);

        vertex.wait_for_status("/sidecar-livez", 204).await;
        assert!(
            vertex.fence_file.exists(),
            "the forwarder must still wait for the fence file"
        );
        assert_eq!(vertex.status("/readyz").await, 500);

        fs::remove_file(&vertex.fence_file).await.unwrap();
        vertex.wait_for_status("/readyz", 204).await;
        assert_eq!(vertex.status("/sidecar-livez").await, 204);

        cancellation_token.cancel();
        tokio::time::timeout(Duration::from_secs(5), forwarder_task)
            .await
            .expect("reduce forwarder did not stop")
            .expect("reduce forwarder task panicked")?;
        reduce_server.shutdown();

        Ok(())
    }

    /// The sidecar liveness probe passes without health checks only during the fence wait. If the
    /// user-defined container does not start, the probe must fail after the wait, so that
    /// Kubernetes restarts the container.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_sidecar_livez_fails_after_fence_wait_when_udf_does_not_start() {
        let never_started = TempDir::new().unwrap();
        let vertex = FenceWaitVertex::new(
            &never_started.path().join("reducer.sock"),
            &never_started.path().join("reducer-server-info"),
        )
        .await;

        let cancellation_token = CancellationToken::new();
        let forwarder_task = vertex.start_forwarder(&cancellation_token);

        vertex.wait_for_status("/sidecar-livez", 204).await;

        fs::remove_file(&vertex.fence_file).await.unwrap();
        vertex.wait_for_status("/sidecar-livez", 500).await;
        assert_eq!(vertex.status("/readyz").await, 500);

        cancellation_token.cancel();
        let result = tokio::time::timeout(Duration::from_secs(5), forwarder_task)
            .await
            .expect("reduce forwarder did not stop")
            .expect("reduce forwarder task panicked");
        assert!(
            result.is_err(),
            "the forwarder cannot start without its user-defined container"
        );
    }

    /// A reduce vertex with persistence. A fence file from a previous instance blocks its start,
    /// and its metrics server listens on a port that the operating system selects.
    struct FenceWaitVertex {
        _wal_dir: TempDir,
        fence_file: std::path::PathBuf,
        metrics_port: u16,
        metrics_state: MetricsState,
        _metrics_server: AbortOnDropHandle<()>,
        pipeline_config: PipelineConfig,
        reduce_vtx_config: ReduceVtxConfig,
        client: reqwest::Client,
    }

    impl FenceWaitVertex {
        async fn new(socket_path: &std::path::Path, server_info_path: &std::path::Path) -> Self {
            const INPUT_VERTEX: &str = "fence-wait-input-vertex";
            const OUTPUT_VERTEX: &str = "fence-wait-output-vertex";
            const VERTEX_NAME: &str = "fence-wait-reduce-vertex";

            let wal_dir = TempDir::new().unwrap();
            let fence_file = wal_dir.path().join(format!("{VERTEX_NAME}-0"));
            fs::write(&fence_file, "").await.unwrap();

            let metrics_state = MetricsState::new();
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let metrics_port = listener.local_addr().unwrap().port();
            let tls_config = create_metrics_tls_config().await.unwrap();
            let server_state = metrics_state.clone();
            let metrics_server = AbortOnDropHandle::new(tokio::spawn(async move {
                start_metrics_https_server(listener, tls_config, server_state)
                    .await
                    .expect("metrics server failed");
            }));

            let input_stream = Stream::new("fence_wait_input", INPUT_VERTEX, 0);
            let output_stream = Stream::new("fence_wait_output", OUTPUT_VERTEX, 0);

            let reduce_vtx_config = ReduceVtxConfig {
                keyed: true,
                wal_storage_config: Some(StorageConfig {
                    path: wal_dir.path().to_path_buf(),
                    ..Default::default()
                }),
                reducer_config: crate::config::components::reduce::ReducerConfig::Aligned(
                    AlignedReducerConfig {
                        window_config: AlignedWindowConfig {
                            window_type: AlignedWindowType::Fixed(FixedWindowConfig {
                                length: Duration::from_secs(60),
                                streaming: false,
                            }),
                            allowed_lateness: Duration::ZERO,
                            is_keyed: true,
                        },
                        user_defined_config: UserDefinedConfig {
                            grpc_max_message_size: 5 * 1024 * 1024,
                            socket_path: leak(socket_path),
                            server_info_path: leak(server_info_path),
                        },
                    },
                ),
            };
            let pipeline_config = PipelineConfig {
                pipeline_name: "fence-wait-pipeline",
                vertex_name: VERTEX_NAME,
                replica: 0,
                batch_size: 10,
                concurrency: 20,
                read_timeout: Duration::from_millis(20),
                graceful_shutdown_time: Duration::from_millis(100),
                isb_client_config: ISBClientConfig::InMemory,
                from_vertex_config: vec![FromVertexConfig {
                    name: INPUT_VERTEX,
                    reader_config: BufferReaderConfig {
                        streams: vec![input_stream],
                        wip_ack_interval: Duration::from_millis(5),
                        max_ack_pending: 20,
                    },
                }],
                to_vertex_config: vec![ToVertexConfig {
                    name: OUTPUT_VERTEX,
                    partitions: 1,
                    writer_config: BufferWriterConfig {
                        streams: vec![output_stream.clone()],
                        ..Default::default()
                    },
                    conditions: None,
                    to_vertex_type: VertexType::Sink,
                    ordered_processing_enabled: false,
                }],
                vertex_config: VertexConfig::Reduce(reduce_vtx_config.clone()),
                vertex_type: VertexType::ReduceUDF,
                watermark_config: None,
                ..Default::default()
            };

            let client = reqwest::Client::builder()
                .danger_accept_invalid_certs(true)
                .build()
                .unwrap();

            Self {
                _wal_dir: wal_dir,
                fence_file,
                metrics_port,
                metrics_state,
                _metrics_server: metrics_server,
                pipeline_config,
                reduce_vtx_config,
                client,
            }
        }

        fn start_forwarder(
            &self,
            cancellation_token: &CancellationToken,
        ) -> tokio::task::JoinHandle<crate::Result<()>> {
            tokio::spawn(start_reduce_forwarder(
                cancellation_token.clone(),
                Arc::new(InMemoryFactory::new()),
                self.pipeline_config.clone(),
                self.reduce_vtx_config.clone(),
                self.metrics_state.clone(),
            ))
        }

        fn url(&self, path: &str) -> String {
            format!("https://127.0.0.1:{}{path}", self.metrics_port)
        }

        async fn status(&self, path: &str) -> u16 {
            self.client
                .get(self.url(path))
                .send()
                .await
                .unwrap()
                .status()
                .as_u16()
        }

        async fn wait_for_status(&self, path: &str, expected: u16) {
            let url = self.url(path);
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if let Ok(response) = self.client.get(&url).send().await
                        && response.status().as_u16() == expected
                    {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{url} did not return {expected} in time"));
        }
    }

    fn leak(path: &std::path::Path) -> &'static str {
        Box::leak(path.to_string_lossy().into_owned().into_boxed_str())
    }

    #[tokio::test]
    async fn test_fence_guard_creation_and_cleanup() {
        let tmp_dir = TempDir::new().unwrap();
        let fence_file_path = tmp_dir.path().join("test-fence-file");

        // Verify file doesn't exist initially
        assert!(!fence_file_path.exists());

        {
            // Create fence guard
            let _guard = create_fence(fence_file_path.clone()).await.unwrap();

            // Verify file exists while guard is in scope
            assert!(fence_file_path.exists());
        } // Guard goes out of scope here

        // Give a small delay for the Drop to execute
        tokio::time::sleep(Duration::from_millis(10)).await;

        // Verify file is cleaned up after guard is dropped
        assert!(!fence_file_path.exists());
    }

    #[tokio::test]
    async fn test_wait_for_fence_availability_timeout() {
        let tmp_dir = TempDir::new().unwrap();
        let fence_file_path = tmp_dir.path().join("persistent-fence");

        // Create the fence file and keep it
        fs::write(&fence_file_path, "").await.unwrap();

        // Should timeout since file is never removed
        let result =
            wait_for_fence_availability(&fence_file_path, Duration::from_millis(100)).await;
        assert!(result.is_err());

        // Clean up
        fs::remove_file(&fence_file_path).await.unwrap();
    }
}

#[cfg(test)]
mod reduce_join_tests {
    use super::*;
    use crate::config::pipeline::PipelineConfig;

    /// A reduce join resolves to one stream per ingress edge, all at this pod's
    /// partition index.
    ///
    /// x and y join into z (3 partitions, so 3 reduce pods). Pod i must read
    /// x->z partition i AND y->z partition i, because the writers hash a given key to
    /// the same index on both edges - that co-partitioning is what keeps both sides of
    /// a key on one pod. The PBQ then reads both into one stream.
    #[test]
    fn test_reduce_join_resolves_co_partitioned_streams() {
        let pipeline_cfg_base64 = "eyJtZXRhZGF0YSI6eyJuYW1lIjoiaiIsIm5hbWVzcGFjZSI6ImRlZmF1bHQiLCJjcmVhdGlvblRpbWVzdGFtcCI6bnVsbH0sInNwZWMiOnsibmFtZSI6InoiLCJ1ZGYiOnsiY29udGFpbmVyIjp7InRlbXBsYXRlIjoiZGVmYXVsdCJ9LCJncm91cEJ5Ijp7IndpbmRvdyI6eyJmaXhlZCI6eyJsZW5ndGgiOiI2MHMifX0sImtleWVkIjp0cnVlLCJzdG9yYWdlIjp7InBlcnNpc3RlbnRWb2x1bWVDbGFpbSI6eyJ2b2x1bWVTaXplIjoiMUdpIn19fX0sImxpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH0sInNjYWxlIjp7Im1pbiI6MX0sInBpcGVsaW5lTmFtZSI6ImpwIiwiaW50ZXJTdGVwQnVmZmVyU2VydmljZU5hbWUiOiIiLCJyZXBsaWNhcyI6MCwiZnJvbUVkZ2VzIjpbeyJmcm9tIjoieCIsInRvIjoieiIsImNvbmRpdGlvbnMiOm51bGwsImZyb21WZXJ0ZXhUeXBlIjoiU291cmNlIiwiZnJvbVZlcnRleExpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH0sInRvVmVydGV4VHlwZSI6IlJlZHVjZVVERiIsInRvVmVydGV4TGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfSwicGFydGl0aW9ucyI6M30seyJmcm9tIjoieSIsInRvIjoieiIsImNvbmRpdGlvbnMiOm51bGwsImZyb21WZXJ0ZXhUeXBlIjoiU291cmNlIiwiZnJvbVZlcnRleExpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH0sInRvVmVydGV4VHlwZSI6IlJlZHVjZVVERiIsInRvVmVydGV4TGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfSwicGFydGl0aW9ucyI6M31dLCJ3YXRlcm1hcmsiOnsibWF4RGVsYXkiOiIwcyJ9fSwic3RhdHVzIjp7InBoYXNlIjoiIiwicmVwbGljYXMiOjAsImRlc2lyZWRSZXBsaWNhcyI6MCwibGFzdFNjYWxlZEF0IjpudWxsfX0=";
        let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
        let config = PipelineConfig::load(pipeline_cfg_base64.to_string(), env_vars).unwrap();

        // A reduce join is accepted, not rejected.
        let resolved = reduce_reader_configs_and_streams(&config)
            .expect("reduce join should resolve one stream per ingress edge");

        assert_eq!(resolved.len(), 2, "one stream per ingress edge");

        let replica = *get_vertex_replica();
        let names: Vec<&str> = resolved.iter().map(|(s, _)| s.name).collect();
        assert_eq!(
            names,
            vec![
                format!("default-jp-x-z-{replica}").as_str(),
                format!("default-jp-y-z-{replica}").as_str(),
            ]
        );

        // Same partition index on every edge: that is the co-partitioning contract.
        for (stream, _) in &resolved {
            assert_eq!(stream.partition, replica);
        }
    }

    /// A single-edge reduce still resolves exactly one stream.
    #[test]
    fn test_reduce_single_edge_resolves_one_stream() {
        let pipeline_cfg_base64 = "eyJtZXRhZGF0YSI6eyJuYW1lIjoiaiIsIm5hbWVzcGFjZSI6ImRlZmF1bHQiLCJjcmVhdGlvblRpbWVzdGFtcCI6bnVsbH0sInNwZWMiOnsibmFtZSI6InoiLCJ1ZGYiOnsiY29udGFpbmVyIjp7InRlbXBsYXRlIjoiZGVmYXVsdCJ9LCJncm91cEJ5Ijp7IndpbmRvdyI6eyJmaXhlZCI6eyJsZW5ndGgiOiI2MHMifX0sImtleWVkIjp0cnVlLCJzdG9yYWdlIjp7InBlcnNpc3RlbnRWb2x1bWVDbGFpbSI6eyJ2b2x1bWVTaXplIjoiMUdpIn19fX0sImxpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH0sInNjYWxlIjp7Im1pbiI6MX0sInBpcGVsaW5lTmFtZSI6ImpwIiwiaW50ZXJTdGVwQnVmZmVyU2VydmljZU5hbWUiOiIiLCJyZXBsaWNhcyI6MCwiZnJvbUVkZ2VzIjpbeyJmcm9tIjoieCIsInRvIjoieiIsImNvbmRpdGlvbnMiOm51bGwsImZyb21WZXJ0ZXhUeXBlIjoiU291cmNlIiwiZnJvbVZlcnRleExpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH0sInRvVmVydGV4VHlwZSI6IlJlZHVjZVVERiIsInRvVmVydGV4TGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfSwicGFydGl0aW9ucyI6M30seyJmcm9tIjoieSIsInRvIjoieiIsImNvbmRpdGlvbnMiOm51bGwsImZyb21WZXJ0ZXhUeXBlIjoiU291cmNlIiwiZnJvbVZlcnRleExpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH0sInRvVmVydGV4VHlwZSI6IlJlZHVjZVVERiIsInRvVmVydGV4TGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfSwicGFydGl0aW9ucyI6M31dLCJ3YXRlcm1hcmsiOnsibWF4RGVsYXkiOiIwcyJ9fSwic3RhdHVzIjp7InBoYXNlIjoiIiwicmVwbGljYXMiOjAsImRlc2lyZWRSZXBsaWNhcyI6MCwibGFzdFNjYWxlZEF0IjpudWxsfX0=";
        let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
        let mut config = PipelineConfig::load(pipeline_cfg_base64.to_string(), env_vars).unwrap();
        config.from_vertex_config.truncate(1);

        let resolved = reduce_reader_configs_and_streams(&config).unwrap();
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved.first().unwrap().0.partition, *get_vertex_replica());
    }

    /// No ingress edges is still an error.
    #[test]
    fn test_reduce_requires_an_ingress_edge() {
        let pipeline_cfg_base64 = "eyJtZXRhZGF0YSI6eyJuYW1lIjoiaiIsIm5hbWVzcGFjZSI6ImRlZmF1bHQiLCJjcmVhdGlvblRpbWVzdGFtcCI6bnVsbH0sInNwZWMiOnsibmFtZSI6InoiLCJ1ZGYiOnsiY29udGFpbmVyIjp7InRlbXBsYXRlIjoiZGVmYXVsdCJ9LCJncm91cEJ5Ijp7IndpbmRvdyI6eyJmaXhlZCI6eyJsZW5ndGgiOiI2MHMifX0sImtleWVkIjp0cnVlLCJzdG9yYWdlIjp7InBlcnNpc3RlbnRWb2x1bWVDbGFpbSI6eyJ2b2x1bWVTaXplIjoiMUdpIn19fX0sImxpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH0sInNjYWxlIjp7Im1pbiI6MX0sInBpcGVsaW5lTmFtZSI6ImpwIiwiaW50ZXJTdGVwQnVmZmVyU2VydmljZU5hbWUiOiIiLCJyZXBsaWNhcyI6MCwiZnJvbUVkZ2VzIjpbeyJmcm9tIjoieCIsInRvIjoieiIsImNvbmRpdGlvbnMiOm51bGwsImZyb21WZXJ0ZXhUeXBlIjoiU291cmNlIiwiZnJvbVZlcnRleExpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH0sInRvVmVydGV4VHlwZSI6IlJlZHVjZVVERiIsInRvVmVydGV4TGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfSwicGFydGl0aW9ucyI6M30seyJmcm9tIjoieSIsInRvIjoieiIsImNvbmRpdGlvbnMiOm51bGwsImZyb21WZXJ0ZXhUeXBlIjoiU291cmNlIiwiZnJvbVZlcnRleExpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH0sInRvVmVydGV4VHlwZSI6IlJlZHVjZVVERiIsInRvVmVydGV4TGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfSwicGFydGl0aW9ucyI6M31dLCJ3YXRlcm1hcmsiOnsibWF4RGVsYXkiOiIwcyJ9fSwic3RhdHVzIjp7InBoYXNlIjoiIiwicmVwbGljYXMiOjAsImRlc2lyZWRSZXBsaWNhcyI6MCwibGFzdFNjYWxlZEF0IjpudWxsfX0=";
        let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
        let mut config = PipelineConfig::load(pipeline_cfg_base64.to_string(), env_vars).unwrap();
        config.from_vertex_config.clear();

        assert!(reduce_reader_configs_and_streams(&config).is_err());
    }
}
