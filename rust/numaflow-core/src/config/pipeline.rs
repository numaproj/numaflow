use std::collections::HashMap;
use std::env;
use std::time::Duration;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use numaflow_models::models::{ForwardConditions, Vertex};
use serde::Deserialize;
use serde_json::from_slice;
use tracing::info;

use super::{
    DEFAULT_CALLBACK_CONCURRENCY, ENV_CALLBACK_CONCURRENCY, ENV_CALLBACK_ENABLED,
    ENV_NUMAFLOW_SERVING_RESPONSE_STORE, ENV_READ_AHEAD,
};
use crate::Result;
use crate::config::ENV_NUMAFLOW_SERVING_CALLBACK_STORE;
use crate::config::ENV_NUMAFLOW_SERVING_SPEC;
use crate::config::components::metrics::MetricsConfig;
use crate::config::components::ratelimit::RateLimitConfig;
use crate::config::components::reduce::{ReducerConfig, StorageConfig};
use crate::config::components::sink::SinkType;
use crate::config::components::sink::{RetryConfig, SinkConfig};
use crate::config::components::source::SourceConfig;
use crate::config::components::source::SourceSpec;
use crate::config::components::source::SourceType;
use crate::config::components::transformer::{TransformerConfig, TransformerType};
use crate::config::get_vertex_replica;
use crate::config::pipeline::isb::{BufferReaderConfig, BufferWriterConfig, Stream};
use crate::config::pipeline::map::MapVtxConfig;
use crate::config::pipeline::watermark::WatermarkConfig;
use crate::error::Error;
use numaflow_shared::isb::ENV_NUMAFLOW_ISBSVC_TYPE;

const DEFAULT_BATCH_SIZE: u64 = 500;
const DEFAULT_TIMEOUT_IN_MS: u32 = 100;
const DEFAULT_LOOKBACK_WINDOW_IN_SECS: u16 = 120;
const DEFAULT_GRACEFUL_SHUTDOWN_TIME_SECS: u64 = 20; // time we will wait for UDFs to finish before shutting down
const ENV_NUMAFLOW_ISBSVC_JETSTREAM_URL: &str = "NUMAFLOW_ISBSVC_JETSTREAM_URL";
const ENV_NUMAFLOW_ISBSVC_JETSTREAM_USER: &str = "NUMAFLOW_ISBSVC_JETSTREAM_USER";
const ENV_NUMAFLOW_ISBSVC_JETSTREAM_PASSWORD: &str = "NUMAFLOW_ISBSVC_JETSTREAM_PASSWORD";
const ENV_NUMAFLOW_ISBSVC_JETSTREAM_TLS_ENABLED: &str = "NUMAFLOW_ISBSVC_JETSTREAM_TLS_ENABLED";
const ENV_WRITE_CONCURRENCY_SIZE: &str = "WRITE_CONCURRENCY_SIZE";
const ENV_NUMAFLOW_GRACEFUL_TIMEOUT_SECS: &str = "NUMAFLOW_GRACEFUL_TIMEOUT_SECS";
const DEFAULT_GRPC_MAX_MESSAGE_SIZE: usize = 64 * 1024 * 1024; // 64 MB
const DEFAULT_MAP_SOCKET: &str = "/var/run/numaflow/map.sock";
pub(crate) const DEFAULT_BATCH_MAP_SOCKET: &str = "/var/run/numaflow/batchmap.sock";
pub(crate) const DEFAULT_STREAM_MAP_SOCKET: &str = "/var/run/numaflow/mapstream.sock";
const DEFAULT_MAP_SERVER_INFO_FILE: &str = "/var/run/numaflow/mapper-server-info";
const DEFAULT_SERVING_STORE_SOCKET: &str = "/var/run/numaflow/serving.sock";
const DEFAULT_SERVING_STORE_SERVER_INFO_FILE: &str = "/var/run/numaflow/serving-server-info";
pub(crate) const VERTEX_TYPE_SOURCE: &str = "Source";
pub(crate) const VERTEX_TYPE_SINK: &str = "Sink";
pub(crate) const VERTEX_TYPE_MAP_UDF: &str = "MapUDF";
pub(crate) const VERTEX_TYPE_REDUCE_UDF: &str = "ReduceUDF";

pub(crate) mod isb;
pub(crate) mod watermark;

#[derive(Debug, Clone)]
pub(crate) struct PipelineConfig {
    #[allow(dead_code)]
    pub(crate) pipeline_name: &'static str,
    pub(crate) vertex_name: &'static str,
    pub(crate) replica: u16,
    pub(crate) batch_size: usize,
    /// Cap on in-flight (read-but-not-acked) messages on this vertex, sourced from
    /// `spec.limits.concurrency` (with vertex-level overriding pipeline-level).
    pub(crate) concurrency: usize,
    pub(crate) writer_concurrency: usize,
    pub(crate) read_timeout: Duration,
    pub(crate) graceful_shutdown_time: Duration,
    pub(crate) isb_client_config: isb::ISBClientConfig,
    pub(crate) from_vertex_config: Vec<FromVertexConfig>,
    pub(crate) to_vertex_config: Vec<ToVertexConfig>,
    pub(crate) vertex_config: VertexConfig,
    pub(crate) vertex_type: VertexType,
    pub(crate) metrics_config: MetricsConfig,
    pub(crate) watermark_config: Option<WatermarkConfig>,
    pub(crate) callback_config: Option<ServingCallbackConfig>,
    pub(crate) isb_config: Option<isb::ISBConfig>,
    pub(crate) rate_limit: Option<RateLimitConfig>,
    // Read by tests. Per-edge ordering lives on `ToVertexConfig`.
    #[allow(dead_code)]
    pub(crate) ordered_processing_enabled: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ServingCallbackConfig {
    pub(crate) callback_store: &'static str,
    pub(crate) callback_concurrency: usize,
}

impl Default for PipelineConfig {
    fn default() -> Self {
        PipelineConfig {
            pipeline_name: Default::default(),
            vertex_name: Default::default(),
            replica: 0,
            batch_size: DEFAULT_BATCH_SIZE as usize,
            concurrency: DEFAULT_BATCH_SIZE as usize,
            writer_concurrency: DEFAULT_BATCH_SIZE as usize,
            read_timeout: Duration::from_millis(DEFAULT_TIMEOUT_IN_MS as u64),
            graceful_shutdown_time: Duration::from_secs(DEFAULT_GRACEFUL_SHUTDOWN_TIME_SECS),
            isb_client_config: isb::ISBClientConfig::Jetstream(
                isb::jetstream::ClientConfig::default(),
            ),
            from_vertex_config: vec![],
            to_vertex_config: vec![],
            vertex_config: VertexConfig::Source(SourceVtxConfig {
                source_config: Default::default(),
                transformer_config: None,
            }),
            vertex_type: VertexType::Source,
            metrics_config: Default::default(),
            watermark_config: None,
            callback_config: None,
            isb_config: None,
            rate_limit: None,
            ordered_processing_enabled: false,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct SourceVtxConfig {
    pub(crate) source_config: SourceConfig,
    pub(crate) transformer_config: Option<TransformerConfig>,
}

pub(crate) mod map {
    use numaflow_models::models::Udf;

    use crate::config::pipeline::{
        DEFAULT_GRPC_MAX_MESSAGE_SIZE, DEFAULT_MAP_SERVER_INFO_FILE, DEFAULT_MAP_SOCKET,
    };
    use crate::error::Error;

    use crate::config::components::sink::RetryConfig;
    /// re-export MapMode from shared.
    pub use numaflow_shared::server_info::MapMode;

    #[derive(Debug, Clone, PartialEq)]
    pub(crate) struct MapVtxConfig {
        pub(crate) concurrency: usize,
        pub(crate) map_type: MapType,
    }

    #[derive(Debug, Clone, PartialEq)]
    pub(crate) enum MapType {
        UserDefined(UserDefinedConfig),
    }

    impl TryFrom<Box<Udf>> for MapType {
        type Error = Error;
        fn try_from(udf: Box<Udf>) -> Result<Self, Self::Error> {
            if let Some(_container) = udf.container {
                Ok(MapType::UserDefined(UserDefinedConfig {
                    grpc_max_message_size: DEFAULT_GRPC_MAX_MESSAGE_SIZE,
                    socket_path: DEFAULT_MAP_SOCKET.to_string(),
                    server_info_path: DEFAULT_MAP_SERVER_INFO_FILE.to_string(),
                    retry_config: udf.retry_strategy.map(RetryConfig::from),
                }))
            } else {
                Err(Error::Config("Invalid UDF".to_string()))
            }
        }
    }

    #[derive(Debug, Clone, PartialEq)]
    pub(crate) struct UserDefinedConfig {
        pub grpc_max_message_size: usize,
        pub socket_path: String,
        pub server_info_path: String,
        pub retry_config: Option<RetryConfig>,
    }
}

#[derive(Debug, Clone)]
pub(crate) struct SinkVtxConfig {
    pub(crate) sink_config: SinkConfig,
    pub(crate) fb_sink_config: Option<SinkConfig>,
    pub(crate) on_success_sink_config: Option<SinkConfig>,
    pub(crate) serving_store_config: Option<ServingStoreType>,
}

#[derive(Debug, Clone)]
pub(crate) enum VertexConfig {
    Source(SourceVtxConfig),
    Sink(Box<SinkVtxConfig>),
    Map(MapVtxConfig),
    Reduce(ReduceVtxConfig),
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ReduceVtxConfig {
    pub(crate) keyed: bool,
    pub(crate) reducer_config: ReducerConfig,
    pub(crate) wal_storage_config: Option<StorageConfig>,
}

#[derive(Debug, Deserialize, Clone, PartialEq)]
pub(crate) enum ServingStoreType {
    UserDefined(UserDefinedStoreConfig),
    Nats(NatsStoreConfig),
}

#[derive(Debug, Deserialize, Clone, PartialEq)]
pub(crate) struct UserDefinedStoreConfig {
    pub(crate) grpc_max_message_size: usize,
    pub(crate) socket_path: String,
    pub(crate) server_info_path: String,
}

#[derive(Debug, Deserialize, Clone, PartialEq)]
pub(crate) struct NatsStoreConfig {
    /// Response (or result) Store Name.
    pub(crate) rs_store_name: String,
}

impl Default for UserDefinedStoreConfig {
    fn default() -> Self {
        Self {
            grpc_max_message_size: DEFAULT_GRPC_MAX_MESSAGE_SIZE,
            socket_path: DEFAULT_SERVING_STORE_SOCKET.to_string(),
            server_info_path: DEFAULT_SERVING_STORE_SERVER_INFO_FILE.to_string(),
        }
    }
}

impl std::fmt::Display for VertexConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::result::Result<(), std::fmt::Error> {
        match self {
            VertexConfig::Source(_) => write!(f, "{VERTEX_TYPE_SOURCE}"),
            VertexConfig::Sink(_) => write!(f, "{VERTEX_TYPE_SINK}"),
            VertexConfig::Map(_) => write!(f, "{VERTEX_TYPE_MAP_UDF}"),
            VertexConfig::Reduce(_) => write!(f, "{VERTEX_TYPE_REDUCE_UDF}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct FromVertexConfig {
    pub(crate) name: &'static str,
    pub(crate) reader_config: BufferReaderConfig,
    pub(crate) partitions: u16,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum VertexType {
    Source,
    Sink,
    MapUDF,
    ReduceUDF,
}

impl VertexType {
    pub(crate) fn from_str(s: &str) -> Result<Self> {
        match s {
            VERTEX_TYPE_SOURCE => Ok(VertexType::Source),
            VERTEX_TYPE_SINK => Ok(VertexType::Sink),
            VERTEX_TYPE_MAP_UDF => Ok(VertexType::MapUDF),
            VERTEX_TYPE_REDUCE_UDF => Ok(VertexType::ReduceUDF),
            _ => Err(Error::Config(format!("Unknown vertex type: {s}"))),
        }
    }

    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            VertexType::Source => VERTEX_TYPE_SOURCE,
            VertexType::Sink => VERTEX_TYPE_SINK,
            VertexType::MapUDF => VERTEX_TYPE_MAP_UDF,
            VertexType::ReduceUDF => VERTEX_TYPE_REDUCE_UDF,
        }
    }
}

impl std::fmt::Display for VertexType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::result::Result<(), std::fmt::Error> {
        write!(f, "{}", self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ToVertexConfig {
    pub(crate) name: &'static str,
    pub(crate) partitions: u16,
    pub(crate) writer_config: BufferWriterConfig,
    pub(crate) conditions: Option<Box<ForwardConditions>>,
    pub(crate) to_vertex_type: VertexType,
    /// Whether ordered processing is enabled for this vertex.
    /// When enabled, messages are shuffled based on keys instead of offset
    /// to ensure messages with the same keys land on the same partition.
    pub(crate) ordered_processing_enabled: bool,
}

impl PipelineConfig {
    pub(crate) fn load(
        pipeline_spec_obj: String,
        env_vars: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Result<Self> {
        let env_vars: HashMap<String, String> = env_vars
            .into_iter()
            .map(|(key, val)| (key.into(), val.into()))
            .filter(|(key, _val)| {
                [
                    ENV_NUMAFLOW_ISBSVC_TYPE, // shared: numaflow_shared::isb::ENV_NUMAFLOW_ISBSVC_TYPE
                    ENV_NUMAFLOW_ISBSVC_JETSTREAM_URL,
                    ENV_NUMAFLOW_ISBSVC_JETSTREAM_USER,
                    ENV_NUMAFLOW_ISBSVC_JETSTREAM_PASSWORD,
                    ENV_NUMAFLOW_ISBSVC_JETSTREAM_TLS_ENABLED,
                    ENV_WRITE_CONCURRENCY_SIZE,
                    ENV_CALLBACK_ENABLED,
                    ENV_CALLBACK_CONCURRENCY,
                    ENV_NUMAFLOW_SERVING_SPEC,
                    ENV_NUMAFLOW_SERVING_CALLBACK_STORE,
                    ENV_NUMAFLOW_SERVING_RESPONSE_STORE,
                    ENV_NUMAFLOW_GRACEFUL_TIMEOUT_SECS,
                    ENV_READ_AHEAD,
                ]
                .contains(&key.as_str())
            })
            .collect();

        let get_var = |var: &str| -> Result<String> {
            Ok(env_vars
                .get(var)
                .ok_or_else(|| Error::Config(format!("Environment variable {var} is not set")))?
                .to_string())
        };

        // controller sets this env var.
        let decoded_spec = BASE64_STANDARD
            .decode(pipeline_spec_obj.as_bytes())
            .map_err(|e| Error::Config(format!("Failed to decode pipeline spec: {e:?}")))?;

        let vertex_obj: Vertex = from_slice(&decoded_spec)
            .map_err(|e| Error::Config(format!("Failed to parse pipeline spec: {e:?}")))?;

        info!("Loaded pipeline spec: {:?}", vertex_obj);

        let pipeline_name = vertex_obj.spec.pipeline_name;
        let vertex_name = vertex_obj.spec.name;
        let replica = get_vertex_replica();

        let namespace = vertex_obj
            .metadata
            .ok_or_else(|| Error::Config("Missing metadata in vertex spec".to_string()))?
            .namespace
            .ok_or_else(|| Error::Config("Missing namespace in vertex spec".to_string()))?;

        let batch_size = vertex_obj
            .spec
            .limits
            .as_ref()
            .and_then(|limits| limits.read_batch_size.map(|x| x as u64))
            .unwrap_or(DEFAULT_BATCH_SIZE);

        // Concurrency caps the number of in-flight (read-but-not-acked) messages on this vertex.
        // It is sourced from `spec.limits.concurrency` and falls back to `batch_size` to preserve
        // historical behavior where concurrency was implicitly bounded by the read batch size.
        let concurrency = vertex_obj
            .spec
            .limits
            .as_ref()
            .and_then(|limits| limits.concurrency.map(|x| x as usize))
            .unwrap_or(batch_size as usize);

        let timeout_in_ms = vertex_obj
            .spec
            .limits
            .as_ref()
            .and_then(|limits| {
                limits
                    .read_timeout
                    .map(|x| Duration::from(x).as_millis() as u32)
            })
            .unwrap_or(DEFAULT_TIMEOUT_IN_MS);

        let from_edges = vertex_obj.spec.from_edges.unwrap_or_default();

        let to_edges = vertex_obj.spec.to_edges.unwrap_or_default();

        let (vertex, vertex_type): (VertexConfig, VertexType) = if let Some(source) =
            vertex_obj.spec.source
        {
            let transformer_config = source.transformer.as_ref().map(|t| TransformerConfig {
                concurrency,
                transformer_type: TransformerType::UserDefined(Default::default()),
                retry_config: t
                    .retry_strategy
                    .clone()
                    .map(|retry_strategy| Box::new(RetryConfig::from(retry_strategy))),
            });

            let source = SourceSpec::new(pipeline_name.clone(), vertex_name.clone(), source);
            let source_type: SourceType = source.try_into()?;

            (
                VertexConfig::Source(SourceVtxConfig {
                    source_config: SourceConfig {
                        // Read-ahead defaults to false for source vertices (the controller injects
                        // this default; we mirror it here for completeness if the env is missing).
                        read_ahead: env_vars
                            .get(ENV_READ_AHEAD)
                            .map(String::as_str)
                            .unwrap_or("false")
                            .parse()
                            .unwrap_or(false),
                        source_type,
                    },
                    transformer_config,
                }),
                VertexType::Source,
            )
        } else if let Some(sink) = vertex_obj.spec.sink {
            let fb_sink_config = if sink.fallback.as_ref().is_some() {
                Some(SinkConfig {
                    sink_type: SinkType::fallback_sinktype(&sink)?,
                    retry_config: None,
                })
            } else {
                None
            };

            let on_success_sink_config = if sink.on_success.as_ref().is_some() {
                Some(SinkConfig {
                    sink_type: SinkType::on_success_sinktype(&sink)?,
                    retry_config: None,
                })
            } else {
                None
            };

            let serving_store_config = if let Some(serving_spec) =
                env_vars.get(ENV_NUMAFLOW_SERVING_SPEC)
            {
                let serving_spec_decoded = BASE64_STANDARD
                    .decode(serving_spec.as_bytes())
                    .map_err(|e| {
                        Error::Config(
                            format!(
                                "Failed to base64 decode value of environment variable '{ENV_NUMAFLOW_SERVING_SPEC}'. value='{serving_spec}'. Err={e:?}"
                            )
                        )
                    })?;
                let serving_spec: numaflow_models::models::ServingSpec =
                    from_slice(serving_spec_decoded.as_slice()).map_err(|e| {
                        Error::Config(
                            format!(
                                "Failed to base64 decode value of environment variable '{ENV_NUMAFLOW_SERVING_SPEC}'. value='{serving_spec}'. Err={e:?}"
                            )
                        )
                    })?;

                if serving_spec.store.is_none() {
                    let rs_kv_store = get_var(ENV_NUMAFLOW_SERVING_RESPONSE_STORE)?;
                    Some(ServingStoreType::Nats(NatsStoreConfig {
                        rs_store_name: rs_kv_store,
                    }))
                } else {
                    Some(ServingStoreType::UserDefined(
                        UserDefinedStoreConfig::default(),
                    ))
                }
            } else {
                None
            };

            (
                VertexConfig::Sink(Box::new(SinkVtxConfig {
                    sink_config: SinkConfig {
                        sink_type: SinkType::primary_sinktype(&sink)?,
                        retry_config: sink.retry_strategy.clone().map(|retry| retry.into()),
                    },
                    fb_sink_config,
                    on_success_sink_config,
                    serving_store_config,
                })),
                VertexType::Sink,
            )
        } else if let Some(udf) = vertex_obj.spec.udf {
            if let Some(group_by) = &udf.group_by {
                // This is a reduce vertex
                let storage_config = group_by.storage.as_ref().and_then(|storage| {
                    if storage.no_store.is_some() {
                        None
                    } else {
                        Some(Default::default())
                    }
                });

                (
                    VertexConfig::Reduce(ReduceVtxConfig {
                        keyed: group_by.keyed.unwrap_or(true),
                        reducer_config: group_by.try_into()?,
                        wal_storage_config: storage_config,
                    }),
                    VertexType::ReduceUDF,
                )
            } else {
                // This is a map vertex
                (
                    VertexConfig::Map(MapVtxConfig {
                        concurrency,
                        map_type: udf.try_into()?,
                    }),
                    VertexType::MapUDF,
                )
            }
        } else {
            return Err(Error::Config(
                "Only source, sink, map, and reduce are supported".to_string(),
            ));
        };

        let rate_limit: Option<RateLimitConfig> = if vertex_type == VertexType::ReduceUDF {
            None
        } else {
            vertex_obj
                .spec
                .limits
                .as_ref()
                .and_then(|limits| limits.rate_limit.clone())
                .map(|rate_limit| {
                    RateLimitConfig::new(
                        batch_size as usize,
                        vertex_type == VertexType::Source,
                        *rate_limit,
                    )
                })
        };

        let isb_client_config = isb::ISBClientConfig::from_env(&env_vars)?;

        // Determine if ordered processing is enabled for this vertex
        // Logic follows Go's GetEffectiveOrderedConfig():
        // - Source vertices are always ordered (no partitions to read from)
        // - Reduce vertices always return false (already partitioned by replica ID)
        // - For Map/Sink vertices, use vertex-level ordered config if present
        // Note: Pipeline-level config would be resolved by the controller before
        // setting the vertex spec, so we only need to check vertex-level here
        let ordered_processing_enabled =
            if vertex_type == VertexType::Source || vertex_type == VertexType::ReduceUDF {
                false
            } else {
                vertex_obj
                    .spec
                    .ordered
                    .as_ref()
                    .and_then(|o| o.enabled)
                    .unwrap_or(false)
            };

        let mut from_vertex_config = vec![];
        for edge in from_edges {
            // The controller resolves the partitions of each edge; older specs only carry the
            // partitions of the to vertex.
            let partition_count = edge
                .partitions
                .or(edge.to_vertex_partition_count)
                .unwrap_or_default() as u16;
            let from_partition_count = edge.from_vertex_partition_count.unwrap_or_default() as u16;

            // Buffers are edge-owned, so the stream name embeds both ends of the edge
            // ({ns}-{pl}-{from}-{to}-{i}) and each source of a join reads its own
            // physical buffer. This must match the Go controller's GenerateBufferName,
            // which is what actually creates the streams.
            //
            // If ordered processing is enabled, only create the stream for the partition matching replica ID
            // Otherwise, create streams for all partitions
            let streams: Vec<Stream> = if ordered_processing_enabled {
                let i = *replica;
                let ns: &'static str = Box::leak(namespace.clone().into_boxed_str());
                let pl: &'static str = Box::leak(pipeline_name.clone().into_boxed_str());
                let from: &'static str = Box::leak(edge.from.clone().into_boxed_str());
                let to: &'static str = Box::leak(edge.to.clone().into_boxed_str());
                let name: &'static str =
                    Box::leak(format!("{ns}-{pl}-{from}-{to}-{i}").into_boxed_str());
                vec![Stream::new(name, to, i).with_from_vertex(from)]
            } else {
                (0..partition_count)
                    .map(|i| {
                        let ns: &'static str = Box::leak(namespace.clone().into_boxed_str());
                        let pl: &'static str = Box::leak(pipeline_name.clone().into_boxed_str());
                        let from: &'static str = Box::leak(edge.from.clone().into_boxed_str());
                        let to: &'static str = Box::leak(edge.to.clone().into_boxed_str());
                        let name: &'static str =
                            Box::leak(format!("{ns}-{pl}-{from}-{to}-{i}").into_boxed_str());
                        Stream::new(name, to, i).with_from_vertex(from)
                    })
                    .collect()
            };

            from_vertex_config.push(FromVertexConfig {
                name: Box::leak(edge.from.clone().into_boxed_str()),
                reader_config: BufferReaderConfig {
                    streams,
                    // `concurrency` is a per-buffer cap, not a per-vertex one. Each reader
                    // holds its own semaphore of this size, so with read-ahead a single
                    // buffer never exceeds `concurrency + read_batch_size` in flight.
                    //
                    // A vertex reading B buffers therefore allows up to B times that. B is
                    // the number of (ingress edge, partition) pairs this pod reads: 1 for a
                    // single-edge ordered/reduce replica, one per ingress edge for a join,
                    // and edges times partitions for an unordered map/sink pod. This is
                    // deliberate - per-buffer budgets keep the sources of a join
                    // independent, and ordered processing relies on it (the controller
                    // forces `concurrency: 1` to mean one in-flight message *per
                    // partition*, since ordering is only guaranteed within a partition).
                    // Do not collapse these into one shared semaphore: edges would contend
                    // for permits and the loser would stall.
                    max_ack_pending: concurrency,
                    ..Default::default()
                },
                partitions: from_partition_count,
            });
        }

        let mut to_vertex_config = vec![];
        for edge in to_edges {
            let partition_count = edge
                .partitions
                .or(edge.to_vertex_partition_count)
                .unwrap_or_default() as u16;

            let streams: Vec<Stream> = (0..partition_count)
                .map(|i| {
                    let ns: &'static str = Box::leak(namespace.clone().into_boxed_str());
                    let pl: &'static str = Box::leak(pipeline_name.clone().into_boxed_str());
                    // For an outgoing edge the "from" end is this vertex itself.
                    let from: &'static str = Box::leak(edge.from.clone().into_boxed_str());
                    let to: &'static str = Box::leak(edge.to.clone().into_boxed_str());
                    let name: &'static str =
                        Box::leak(format!("{ns}-{pl}-{from}-{to}-{i}").into_boxed_str());
                    Stream::new(name, to, i).with_from_vertex(from)
                })
                .collect();

            let default_writer_config = BufferWriterConfig::default();
            to_vertex_config.push(ToVertexConfig {
                name: Box::leak(edge.to.clone().into_boxed_str()),
                partitions: partition_count,
                writer_config: BufferWriterConfig {
                    streams,
                    max_length: edge
                        .to_vertex_limits
                        .as_ref()
                        .and_then(|l| l.buffer_max_length)
                        .unwrap_or(default_writer_config.max_length as i64)
                        as usize,
                    usage_limit: edge
                        .to_vertex_limits
                        .as_ref()
                        .and_then(|l| l.buffer_usage_limit)
                        .unwrap_or(default_writer_config.usage_limit as i64)
                        as f64
                        / 100.0,
                    buffer_full_strategy: edge
                        .on_full
                        .and_then(|s| s.clone().try_into().ok())
                        .unwrap_or(default_writer_config.buffer_full_strategy),
                },
                conditions: edge.conditions,
                to_vertex_type: VertexType::from_str(&edge.to_vertex_type)?,
                ordered_processing_enabled: edge
                    .to_vertex_ordered
                    .as_ref()
                    .and_then(|o| o.enabled)
                    .unwrap_or(false),
            });
        }

        let watermark_config = if vertex_obj
            .spec
            .watermark
            .clone()
            .is_none_or(|w| !w.disabled.unwrap_or(false))
        {
            WatermarkConfig::new(
                vertex_obj.spec.watermark.clone(),
                &namespace,
                &pipeline_name,
                &vertex_name,
                &vertex,
                &from_vertex_config,
                &to_vertex_config,
                ordered_processing_enabled,
            )
        } else {
            None
        };

        let look_back_window = vertex_obj
            .spec
            .scale
            .as_ref()
            .and_then(|scale| scale.lookback_seconds.map(|x| x as u16))
            .unwrap_or(DEFAULT_LOOKBACK_WINDOW_IN_SECS);

        let mut callback_config = None;
        if get_var(ENV_CALLBACK_ENABLED)
            .map(|v| v == "true")
            .unwrap_or(false)
        {
            let callback_concurrency: usize = get_var(ENV_CALLBACK_CONCURRENCY)
                .unwrap_or_else(|_| format!("{DEFAULT_CALLBACK_CONCURRENCY}"))
                .parse()
                .map_err(|e| {
                    Error::Config(format!(
                        "Parsing value of {ENV_CALLBACK_CONCURRENCY}: {e:?}"
                    ))
                })?;

            let kv_store = env::var(ENV_NUMAFLOW_SERVING_CALLBACK_STORE).map_err(|_| {
                Error::Config("Serving store is default, but environment variable NUMAFLOW_SERVING_CALLBACK_STORE is not set".into())
            })?;
            callback_config = Some(ServingCallbackConfig {
                callback_store: Box::leak(kv_store.into_boxed_str()),
                callback_concurrency,
            });
        }

        let isb_config: Option<isb::ISBConfig> = match vertex_obj.spec.inter_step_buffer.as_ref() {
            None => None,
            Some(isb_spec) => {
                let compress_type = match isb_spec.compression.as_ref() {
                    None => isb::CompressionType::None,
                    Some(t) => match &t.r#type {
                        None => isb::CompressionType::None,
                        Some(t) => match t.as_str() {
                            "gzip" => isb::CompressionType::Gzip,
                            "zstd" => isb::CompressionType::Zstd,
                            "lz4" => isb::CompressionType::LZ4,
                            _ => {
                                return Err(Error::Config(format!(
                                    "Invalid compression type setting: {t}"
                                )));
                            }
                        },
                    },
                };
                Some(isb::ISBConfig {
                    compression: isb::Compression { compress_type },
                })
            }
        };

        let graceful_shutdown_time_secs = env_vars
            .get(ENV_NUMAFLOW_GRACEFUL_TIMEOUT_SECS)
            .and_then(|s| s.parse().ok())
            .unwrap_or(DEFAULT_GRACEFUL_SHUTDOWN_TIME_SECS);

        Ok(PipelineConfig {
            batch_size: batch_size as usize,
            concurrency,
            writer_concurrency: get_var(ENV_WRITE_CONCURRENCY_SIZE)
                .and_then(|s| {
                    s.parse().map_err(|e| {
                        Error::Config(format!(
                            "Parsing value of {ENV_WRITE_CONCURRENCY_SIZE}: {e:?}"
                        ))
                    })
                })
                .unwrap_or(concurrency),
            read_timeout: Duration::from_millis(timeout_in_ms as u64),
            graceful_shutdown_time: Duration::from_secs(graceful_shutdown_time_secs),
            pipeline_name: Box::leak(pipeline_name.into_boxed_str()),
            vertex_name: Box::leak(vertex_name.into_boxed_str()),
            replica: *replica,
            isb_client_config,
            from_vertex_config,
            to_vertex_config,
            vertex_type,
            vertex_config: vertex,
            metrics_config: MetricsConfig::with_lookback_window_in_secs(look_back_window),
            watermark_config,
            callback_config,
            isb_config,
            rate_limit,
            ordered_processing_enabled,
        })
    }
}

#[cfg(test)]
mod tests {
    use numaflow_models::models::{Container, Udf};
    use numaflow_nats::jetstream::ConsumerDeliverPolicy;
    use numaflow_pulsar::source::PulsarSourceConfig;
    use numaflow_shared::redacted_url::RedactedUrl;

    use super::*;
    use crate::config::components::sink::{BlackholeConfig, LogConfig, RetryConfig, SinkType};
    use crate::config::components::source::{GeneratorConfig, SourceType};
    use crate::config::pipeline::map::{MapType, UserDefinedConfig};
    use crate::config::pipeline::watermark::{
        BucketConfig, EdgeWatermarkConfig, IdleConfig, SourceWatermarkConfig,
    };

    // Test-only equivalence comparison of `VertexConfig`, which may contains secrets
    // that don't implement `PartialEq`. Not a complete equality implementation;
    // if tests are added with source/sink types that were not previously used
    // in calls to this function, the function may panic due to unimplemented
    // comparisons between secret-carrying types. You may then need to
    // extend the implementation.
    fn assert_vertex_config(actual: VertexConfig, expected: VertexConfig) {
        match (actual, expected) {
            (VertexConfig::Source(actual), VertexConfig::Source(expected)) => {
                assert_eq!(actual.transformer_config, expected.transformer_config);
                assert_eq!(
                    actual.source_config.read_ahead,
                    expected.source_config.read_ahead
                );
                match (
                    actual.source_config.source_type,
                    expected.source_config.source_type,
                ) {
                    (SourceType::Generator(actual), SourceType::Generator(expected)) => {
                        assert_eq!(actual, expected)
                    }
                    (SourceType::Pulsar(actual), SourceType::Pulsar(expected)) => {
                        assert_eq!(actual.pulsar_server_addr, expected.pulsar_server_addr);
                        assert_eq!(actual.topic, expected.topic);
                        assert_eq!(actual.consumer_name, expected.consumer_name);
                        assert_eq!(actual.subscription, expected.subscription);
                        assert_eq!(actual.max_unack, expected.max_unack);
                        assert_eq!(actual.dead_letter_policy, expected.dead_letter_policy);
                        // Not comparing secrets
                        assert!(actual.auth.is_none() && expected.auth.is_none());
                        assert!(actual.tls.is_none() && expected.tls.is_none());
                    }
                    (SourceType::Jetstream(actual), SourceType::Jetstream(expected)) => {
                        assert_eq!(actual.addr, expected.addr);
                        assert_eq!(actual.stream, expected.stream);
                        assert_eq!(actual.consumer, expected.consumer);
                        assert_eq!(actual.filter_subjects, expected.filter_subjects);
                        assert_eq!(actual.deliver_policy, expected.deliver_policy);
                        // Not comparing secrets
                        assert!(actual.auth.is_none() && expected.auth.is_none());
                        assert!(actual.tls.is_none() && expected.tls.is_none());
                    }
                    (actual, expected) => {
                        panic!("Unexpected source configs: {actual:?}, {expected:?}")
                    }
                }
            }
            (VertexConfig::Sink(actual), VertexConfig::Sink(expected)) => {
                fn assert_sink(actual: SinkConfig, expected: SinkConfig) {
                    assert_eq!(actual.retry_config, expected.retry_config);
                    match (actual.sink_type, expected.sink_type) {
                        (SinkType::Log(actual), SinkType::Log(expected)) => {
                            assert_eq!(actual, expected)
                        }
                        (SinkType::Blackhole(actual), SinkType::Blackhole(expected)) => {
                            assert_eq!(actual, expected)
                        }
                        (SinkType::Serve, SinkType::Serve) => {}
                        (SinkType::UserDefined(actual), SinkType::UserDefined(expected)) => {
                            assert_eq!(actual, expected)
                        }
                        (SinkType::Sqs(actual), SinkType::Sqs(expected)) => {
                            assert_eq!(actual, expected)
                        }
                        (SinkType::Kafka(actual), SinkType::Kafka(expected)) => {
                            unimplemented!(
                                "comparison between secret-carrying sink types: {actual:?}, {expected:?}"
                            )
                        }
                        (SinkType::Pulsar(actual), SinkType::Pulsar(expected)) => {
                            assert_eq!(actual.addr, expected.addr);
                            assert_eq!(actual.topic, expected.topic);
                            assert_eq!(actual.producer_name, expected.producer_name);
                            // Not comparing secrets
                            assert!(actual.auth.is_none() && expected.auth.is_none());
                            assert!(actual.tls.is_none() && expected.tls.is_none());
                        }
                        (actual, expected) => {
                            panic!("Unexpected sink configs: {actual:?}, {expected:?}")
                        }
                    }
                }
                assert_sink(actual.sink_config, expected.sink_config);
                for (actual, expected) in [
                    (actual.fb_sink_config, expected.fb_sink_config),
                    (
                        actual.on_success_sink_config,
                        expected.on_success_sink_config,
                    ),
                ] {
                    match (actual, expected) {
                        (Some(actual), Some(expected)) => assert_sink(actual, expected),
                        (None, None) => {}
                        (actual, expected) => {
                            panic!("Unexpected optional sink configs: {actual:?}, {expected:?}")
                        }
                    }
                }
                assert_eq!(actual.serving_store_config, expected.serving_store_config);
            }
            (VertexConfig::Map(actual), VertexConfig::Map(expected)) => {
                assert_eq!(actual, expected)
            }
            (VertexConfig::Reduce(actual), VertexConfig::Reduce(expected)) => {
                assert_eq!(actual, expected)
            }
            (actual, expected) => panic!("Unexpected vertex configs: {actual:?}, {expected:?}"),
        }
    }

    fn assert_pipeline_config(actual: PipelineConfig, expected: PipelineConfig) {
        assert_eq!(actual.pipeline_name, expected.pipeline_name);
        assert_eq!(actual.vertex_name, expected.vertex_name);
        assert_eq!(actual.replica, expected.replica);
        assert_eq!(actual.batch_size, expected.batch_size);
        assert_eq!(actual.concurrency, expected.concurrency);
        assert_eq!(actual.writer_concurrency, expected.writer_concurrency);
        assert_eq!(actual.read_timeout, expected.read_timeout);
        assert_eq!(
            actual.graceful_shutdown_time,
            expected.graceful_shutdown_time
        );
        match (actual.isb_client_config, expected.isb_client_config) {
            (
                isb::ISBClientConfig::Jetstream(actual),
                isb::ISBClientConfig::Jetstream(expected),
            ) => {
                assert_eq!(actual.url, expected.url);
                assert_eq!(actual.user, expected.user);
                assert!(actual.password.is_none() && expected.password.is_none());
                assert_eq!(actual.tls_enabled, expected.tls_enabled);
            }
            (isb::ISBClientConfig::InMemory, isb::ISBClientConfig::InMemory) => {}
            (actual, expected) => panic!("Unexpected ISB configs: {actual:?}, {expected:?}"),
        }
        assert_eq!(actual.from_vertex_config, expected.from_vertex_config);
        assert_eq!(actual.to_vertex_config, expected.to_vertex_config);
        assert_vertex_config(actual.vertex_config, expected.vertex_config);
        assert_eq!(actual.vertex_type, expected.vertex_type);
        assert_eq!(actual.metrics_config, expected.metrics_config);
        assert_eq!(actual.watermark_config, expected.watermark_config);
        assert_eq!(actual.callback_config, expected.callback_config);
        assert_eq!(actual.isb_config, expected.isb_config);
        assert_eq!(actual.rate_limit, expected.rate_limit);
        assert_eq!(
            actual.ordered_processing_enabled,
            expected.ordered_processing_enabled
        );
    }

    #[test]
    fn test_default_pipeline_config() {
        let expected = PipelineConfig {
            pipeline_name: Default::default(),
            vertex_name: Default::default(),
            replica: 0,
            batch_size: DEFAULT_BATCH_SIZE as usize,
            concurrency: DEFAULT_BATCH_SIZE as usize,
            writer_concurrency: DEFAULT_BATCH_SIZE as usize,
            read_timeout: Duration::from_millis(DEFAULT_TIMEOUT_IN_MS as u64),
            graceful_shutdown_time: Duration::from_secs(DEFAULT_GRACEFUL_SHUTDOWN_TIME_SECS),
            isb_client_config: isb::ISBClientConfig::Jetstream(
                isb::jetstream::ClientConfig::default(),
            ),
            from_vertex_config: vec![],
            to_vertex_config: vec![],
            vertex_type: VertexType::Source,
            vertex_config: VertexConfig::Source(SourceVtxConfig {
                source_config: Default::default(),
                transformer_config: None,
            }),
            metrics_config: Default::default(),
            watermark_config: None,
            callback_config: None,
            isb_config: None,
            rate_limit: None,
            ordered_processing_enabled: false,
        };

        let config = PipelineConfig::default();
        assert_pipeline_config(config, expected);
    }

    #[test]
    fn test_vertex_type_display() {
        let src_type = VertexConfig::Source(SourceVtxConfig {
            source_config: SourceConfig::default(),
            transformer_config: None,
        });
        assert_eq!(src_type.to_string(), "Source");

        let sink_type = VertexConfig::Sink(Box::new(SinkVtxConfig {
            sink_config: SinkConfig {
                sink_type: SinkType::Log(LogConfig {}),
                retry_config: None,
            },
            fb_sink_config: None,
            on_success_sink_config: None,
            serving_store_config: None,
        }));
        assert_eq!(sink_type.to_string(), "Sink");
    }

    #[test]
    fn test_to_vertex_type_conversion() {
        // Test from_str
        assert_eq!(VertexType::from_str("Source").unwrap(), VertexType::Source);
        assert_eq!(VertexType::from_str("Sink").unwrap(), VertexType::Sink);
        assert_eq!(VertexType::from_str("MapUDF").unwrap(), VertexType::MapUDF);
        assert_eq!(
            VertexType::from_str("ReduceUDF").unwrap(),
            VertexType::ReduceUDF
        );

        // Test invalid string
        assert!(VertexType::from_str("Invalid").is_err());

        // Test as_str
        assert_eq!(VertexType::Source.as_str(), "Source");
        assert_eq!(VertexType::Sink.as_str(), "Sink");
        assert_eq!(VertexType::MapUDF.as_str(), "MapUDF");
        assert_eq!(VertexType::ReduceUDF.as_str(), "ReduceUDF");
    }

    #[test]
    fn test_pipeline_config_load_sink_vertex() {
        let pipeline_cfg_base64 = "eyJtZXRhZGF0YSI6eyJuYW1lIjoic2ltcGxlLXBpcGVsaW5lLW91dCIsIm5hbWVzcGFjZSI6ImRlZmF1bHQiLCJjcmVhdGlvblRpbWVzdGFtcCI6bnVsbH0sInNwZWMiOnsibmFtZSI6Im91dCIsInNpbmsiOnsiYmxhY2tob2xlIjp7fSwicmV0cnlTdHJhdGVneSI6eyJvbkZhaWx1cmUiOiJyZXRyeSJ9fSwibGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfSwic2NhbGUiOnsibWluIjoxfSwidXBkYXRlU3RyYXRlZ3kiOnsidHlwZSI6IlJvbGxpbmdVcGRhdGUiLCJyb2xsaW5nVXBkYXRlIjp7Im1heFVuYXZhaWxhYmxlIjoiMjUlIn19LCJwaXBlbGluZU5hbWUiOiJzaW1wbGUtcGlwZWxpbmUiLCJpbnRlclN0ZXBCdWZmZXJTZXJ2aWNlTmFtZSI6IiIsInJlcGxpY2FzIjowLCJmcm9tRWRnZXMiOlt7ImZyb20iOiJpbiIsInRvIjoib3V0IiwiY29uZGl0aW9ucyI6bnVsbCwiZnJvbVZlcnRleFR5cGUiOiJTb3VyY2UiLCJmcm9tVmVydGV4UGFydGl0aW9uQ291bnQiOjEsImZyb21WZXJ0ZXhMaW1pdHMiOnsicmVhZEJhdGNoU2l6ZSI6NTAwLCJyZWFkVGltZW91dCI6IjFzIiwiYnVmZmVyTWF4TGVuZ3RoIjozMDAwMCwiYnVmZmVyVXNhZ2VMaW1pdCI6ODB9LCJ0b1ZlcnRleFR5cGUiOiJTaW5rIiwidG9WZXJ0ZXhQYXJ0aXRpb25Db3VudCI6MSwidG9WZXJ0ZXhMaW1pdHMiOnsicmVhZEJhdGNoU2l6ZSI6NTAwLCJyZWFkVGltZW91dCI6IjFzIiwiYnVmZmVyTWF4TGVuZ3RoIjozMDAwMCwiYnVmZmVyVXNhZ2VMaW1pdCI6ODB9fV0sIndhdGVybWFyayI6eyJtYXhEZWxheSI6IjBzIn19LCJzdGF0dXMiOnsicGhhc2UiOiIiLCJyZXBsaWNhcyI6MCwiZGVzaXJlZFJlcGxpY2FzIjowLCJsYXN0U2NhbGVkQXQiOm51bGx9fQ==".to_string();

        let env_vars = [
            ("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222"),
            (
                "NUMAFLOW_SERVING_SPEC",
                "eyJhdXRoIjpudWxsLCJzZXJ2aWNlIjp0cnVlLCJtc2dJREhlYWRlcktleSI6IlgtTnVtYWZsb3ctSWQifQ==",
            ),
            ("NUMAFLOW_SERVING_CALLBACK_STORE", "test-kv-store"),
            ("NUMAFLOW_SERVING_RESPONSE_STORE", "test-kv-store"),
        ];
        let pipeline_config = PipelineConfig::load(pipeline_cfg_base64, env_vars).unwrap();

        let expected = PipelineConfig {
            pipeline_name: "simple-pipeline",
            vertex_name: "out",
            replica: 0,
            batch_size: 500,
            concurrency: 500,
            writer_concurrency: 500,
            read_timeout: Duration::from_secs(1),
            graceful_shutdown_time: Duration::from_secs(DEFAULT_GRACEFUL_SHUTDOWN_TIME_SECS),
            isb_client_config: isb::ISBClientConfig::Jetstream(isb::jetstream::ClientConfig {
                url: "nats://localhost:4222".parse().unwrap(),
                user: None,
                password: None,
                tls_enabled: false,
            }),
            from_vertex_config: vec![FromVertexConfig {
                name: "in",
                reader_config: BufferReaderConfig {
                    streams: vec![
                        Stream::new("default-simple-pipeline-in-out-0", "out", 0)
                            .with_from_vertex("in"),
                    ],
                    wip_ack_interval: Duration::from_secs(1),
                    ..Default::default()
                },
                partitions: 1,
            }],
            to_vertex_config: vec![],
            vertex_config: VertexConfig::Sink(Box::new(SinkVtxConfig {
                sink_config: SinkConfig {
                    sink_type: SinkType::Blackhole(BlackholeConfig {}),
                    retry_config: Some(RetryConfig::default()),
                },
                fb_sink_config: None,
                on_success_sink_config: None,
                serving_store_config: Some(ServingStoreType::Nats(NatsStoreConfig {
                    rs_store_name: "test-kv-store".into(),
                })),
            })),
            vertex_type: VertexType::Sink,
            metrics_config: MetricsConfig {
                metrics_server_listen_port: 2469,
                lag_check_interval_in_secs: 5,
                lag_refresh_interval_in_secs: 3,
                lookback_window_in_secs: 120,
            },
            watermark_config: Some(WatermarkConfig::Edge(EdgeWatermarkConfig {
                from_vertex_config: vec![BucketConfig {
                    vertex: "in",
                    partitions: vec![0],
                    ot_bucket: "default-simple-pipeline-in-out_OT",
                    delay: Some(Duration::from_millis(100)),
                }],
                to_vertex_config: vec![],
            })),
            ..Default::default()
        };
        assert_pipeline_config(pipeline_config, expected);
    }

    #[test]
    fn test_pipeline_config_load_jetstream_source() {
        let pipeline_cfg = r#"
        {
            "metadata": {
                "name": "rust-pipeline-in",
                "namespace": "default",
                "creationTimestamp": null
            },
            "spec": {
                "name": "in",
                "source": {
                "jetstream": {
                    "url": "jetstream-server.internal",
                    "stream": "testing-numaflow",
                    "consumer": "",
                    "tls": null
                }
                },
                "containerTemplate": {
                "resources": {},
                "env": [
                    {
                    "name": "NUMAFLOW_RUNTIME",
                    "value": "rust"
                    }
                ]
                },
                "limits": {
                "readBatchSize": 500,
                "readTimeout": "1s",
                "bufferMaxLength": 30000,
                "bufferUsageLimit": 80
                },
                "scale": {
                "min": 1,
                "max": 1
                },
                "updateStrategy": {},
                "pipelineName": "rust-pipeline",
                "interStepBufferServiceName": "",
                "replicas": 0,
                "toEdges": [
                {
                    "from": "in",
                    "to": "out",
                    "conditions": null,
                    "fromVertexType": "Source",
                    "fromVertexPartitionCount": 1,
                    "fromVertexLimits": {
                    "readBatchSize": 500,
                    "readTimeout": "1s",
                    "bufferMaxLength": 30000,
                    "bufferUsageLimit": 80
                    },
                    "toVertexType": "Sink",
                    "toVertexPartitionCount": 1,
                    "toVertexLimits": {
                    "readBatchSize": 500,
                    "readTimeout": "1s",
                    "bufferMaxLength": 30000,
                    "bufferUsageLimit": 80
                    }
                }
                ],
                "watermark": {
                "maxDelay": "0s"
                },
                "lifecycle": {}
            },
            "status": {
                "phase": "",
                "replicas": 0,
                "desiredReplicas": 0,
                "lastScaledAt": null
            }
        }"#;

        let pipeline_cfg_base64 = BASE64_STANDARD.encode(pipeline_cfg);

        let pipeline_config = PipelineConfig::load(
            pipeline_cfg_base64.to_string(),
            vec![("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")],
        )
        .unwrap();

        // We are verifying the consumer name is in the format: numaflow-<pipeline_name>-<vertex_name>-<stream_name>
        let expected_vertex_config = VertexConfig::Source(SourceVtxConfig {
            source_config: SourceConfig {
                read_ahead: false,
                source_type: SourceType::Jetstream(
                    numaflow_nats::jetstream::JetstreamSourceConfig {
                        addr: RedactedUrl::comma_separated_with_default_scheme(
                            "nats://jetstream-server.internal",
                            "nats",
                        )
                        .unwrap(),
                        stream: "testing-numaflow".to_string(),
                        consumer: "numaflow-rust-pipeline-in-testing-numaflow".to_string(),
                        filter_subjects: vec![],
                        deliver_policy: ConsumerDeliverPolicy::ALL,
                        auth: None,
                        tls: None,
                    },
                ),
            },
            transformer_config: None,
        });

        assert_vertex_config(pipeline_config.vertex_config, expected_vertex_config);
    }

    #[test]
    fn test_pipeline_config_load_all() {
        let pipeline_cfg_base64 = "eyJtZXRhZGF0YSI6eyJuYW1lIjoic2ltcGxlLXBpcGVsaW5lLWluIiwibmFtZXNwYWNlIjoiZGVmYXVsdCIsImNyZWF0aW9uVGltZXN0YW1wIjpudWxsfSwic3BlYyI6eyJuYW1lIjoiaW4iLCJzb3VyY2UiOnsiZ2VuZXJhdG9yIjp7InJwdSI6MTAwMDAwLCJkdXJhdGlvbiI6IjFzIiwibXNnU2l6ZSI6OCwiaml0dGVyIjoiMHMifX0sImNvbnRhaW5lclRlbXBsYXRlIjp7InJlc291cmNlcyI6e30sImVudiI6W3sibmFtZSI6IlBBRl9CQVRDSF9TSVpFIiwidmFsdWUiOiIxMDAwMDAifV19LCJsaW1pdHMiOnsicmVhZEJhdGNoU2l6ZSI6MTAwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MTUwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4NX0sInNjYWxlIjp7Im1pbiI6MX0sInVwZGF0ZVN0cmF0ZWd5Ijp7InR5cGUiOiJSb2xsaW5nVXBkYXRlIiwicm9sbGluZ1VwZGF0ZSI6eyJtYXhVbmF2YWlsYWJsZSI6IjI1JSJ9fSwicGlwZWxpbmVOYW1lIjoic2ltcGxlLXBpcGVsaW5lIiwiaW50ZXJTdGVwQnVmZmVyU2VydmljZU5hbWUiOiIiLCJyZXBsaWNhcyI6MCwidG9FZGdlcyI6W3siZnJvbSI6ImluIiwidG8iOiJvdXQiLCJjb25kaXRpb25zIjpudWxsLCJmcm9tVmVydGV4VHlwZSI6IlNvdXJjZSIsImZyb21WZXJ0ZXhQYXJ0aXRpb25Db3VudCI6MSwiZnJvbVZlcnRleExpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjoxMDAwLCJyZWFkVGltZW91dCI6IjFzIiwiYnVmZmVyTWF4TGVuZ3RoIjoxNTAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjg1fSwidG9WZXJ0ZXhUeXBlIjoiU2luayIsInRvVmVydGV4UGFydGl0aW9uQ291bnQiOjEsInRvVmVydGV4TGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjEwMDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjE1MDAwMCwiYnVmZmVyVXNhZ2VMaW1pdCI6ODV9fV0sIndhdGVybWFyayI6eyJkaXNhYmxlZCI6dHJ1ZSwibWF4RGVsYXkiOiIwcyJ9fSwic3RhdHVzIjp7InBoYXNlIjoiIiwicmVwbGljYXMiOjAsImRlc2lyZWRSZXBsaWNhcyI6MCwibGFzdFNjYWxlZEF0IjpudWxsfX0=";

        let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
        let pipeline_config =
            PipelineConfig::load(pipeline_cfg_base64.to_string(), env_vars).unwrap();

        let expected = PipelineConfig {
            pipeline_name: "simple-pipeline",
            vertex_name: "in",
            replica: 0,
            batch_size: 1000,
            concurrency: 1000,
            writer_concurrency: 1000,
            read_timeout: Duration::from_secs(1),
            graceful_shutdown_time: Duration::from_secs(DEFAULT_GRACEFUL_SHUTDOWN_TIME_SECS),
            isb_client_config: isb::ISBClientConfig::Jetstream(isb::jetstream::ClientConfig {
                url: "nats://localhost:4222".parse().unwrap(),
                user: None,
                password: None,
                tls_enabled: false,
            }),
            from_vertex_config: vec![],
            to_vertex_config: vec![ToVertexConfig {
                name: "out",
                partitions: 1,
                writer_config: BufferWriterConfig {
                    streams: vec![
                        Stream::new("default-simple-pipeline-in-out-0", "out", 0)
                            .with_from_vertex("in"),
                    ],
                    max_length: 150000,
                    usage_limit: 0.85,
                    ..Default::default()
                },
                conditions: None,
                to_vertex_type: VertexType::Sink,
                ordered_processing_enabled: false,
            }],
            vertex_config: VertexConfig::Source(SourceVtxConfig {
                source_config: SourceConfig {
                    read_ahead: false,
                    source_type: SourceType::Generator(GeneratorConfig {
                        rpu: 100000,
                        content: Default::default(),
                        duration: Duration::from_millis(1000),
                        value: None,
                        key_count: 0,
                        msg_size_bytes: 8,
                        jitter: Duration::from_secs(0),
                    }),
                },
                transformer_config: None,
            }),
            metrics_config: Default::default(),
            watermark_config: None,
            ..Default::default()
        };

        assert_pipeline_config(pipeline_config, expected);
    }

    #[test]
    fn test_pipeline_config_pulsar_source() {
        let pipeline_cfg_base64 = "eyJtZXRhZGF0YSI6eyJuYW1lIjoic2ltcGxlLXBpcGVsaW5lLWluIiwibmFtZXNwYWNlIjoiZGVmYXVsdCIsImNyZWF0aW9uVGltZXN0YW1wIjpudWxsfSwic3BlYyI6eyJuYW1lIjoiaW4iLCJzb3VyY2UiOnsicHVsc2FyIjp7InNlcnZlckFkZHIiOiJwdWxzYXI6Ly9wdWxzYXItc2VydmljZTo2NjUwIiwidG9waWMiOiJ0ZXN0X3BlcnNpc3RlbnQiLCJjb25zdW1lck5hbWUiOiJteV9wZXJzaXN0ZW50X2NvbnN1bWVyIiwic3Vic2NyaXB0aW9uTmFtZSI6Im15X3BlcnNpc3RlbnRfc3Vic2NyaXB0aW9uIn19LCJsaW1pdHMiOnsicmVhZEJhdGNoU2l6ZSI6NTAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH0sInNjYWxlIjp7Im1pbiI6MSwibWF4IjoxfSwidXBkYXRlU3RyYXRlZ3kiOnsidHlwZSI6IlJvbGxpbmdVcGRhdGUiLCJyb2xsaW5nVXBkYXRlIjp7Im1heFVuYXZhaWxhYmxlIjoiMjUlIn19LCJwaXBlbGluZU5hbWUiOiJzaW1wbGUtcGlwZWxpbmUiLCJpbnRlclN0ZXBCdWZmZXJTZXJ2aWNlTmFtZSI6IiIsInJlcGxpY2FzIjowLCJ0b0VkZ2VzIjpbeyJmcm9tIjoiaW4iLCJ0byI6Im91dCIsImNvbmRpdGlvbnMiOm51bGwsImZyb21WZXJ0ZXhUeXBlIjoiU291cmNlIiwiZnJvbVZlcnRleFBhcnRpdGlvbkNvdW50IjoxLCJmcm9tVmVydGV4TGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwLCJyZWFkVGltZW91dCI6IjFzIiwiYnVmZmVyTWF4TGVuZ3RoIjozMDAwMCwiYnVmZmVyVXNhZ2VMaW1pdCI6ODB9LCJ0b1ZlcnRleFR5cGUiOiJTaW5rIiwidG9WZXJ0ZXhQYXJ0aXRpb25Db3VudCI6MSwidG9WZXJ0ZXhMaW1pdHMiOnsicmVhZEJhdGNoU2l6ZSI6NTAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH19XSwid2F0ZXJtYXJrIjp7Im1heERlbGF5IjoiMHMifX0sInN0YXR1cyI6eyJwaGFzZSI6IiIsInJlcGxpY2FzIjowLCJkZXNpcmVkUmVwbGljYXMiOjAsImxhc3RTY2FsZWRBdCI6bnVsbH19";

        let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
        let pipeline_config =
            PipelineConfig::load(pipeline_cfg_base64.to_string(), env_vars).unwrap();

        let expected = PipelineConfig {
            pipeline_name: "simple-pipeline",
            vertex_name: "in",
            replica: 0,
            batch_size: 50,
            concurrency: 50,
            writer_concurrency: 50,
            read_timeout: Duration::from_secs(1),
            graceful_shutdown_time: Duration::from_secs(DEFAULT_GRACEFUL_SHUTDOWN_TIME_SECS),
            isb_client_config: isb::ISBClientConfig::Jetstream(isb::jetstream::ClientConfig {
                url: "nats://localhost:4222".parse().unwrap(),
                user: None,
                password: None,
                tls_enabled: false,
            }),
            from_vertex_config: vec![],
            to_vertex_config: vec![ToVertexConfig {
                name: "out",
                partitions: 1,
                writer_config: BufferWriterConfig {
                    streams: vec![
                        Stream::new("default-simple-pipeline-in-out-0", "out", 0)
                            .with_from_vertex("in"),
                    ],
                    max_length: 30000,
                    usage_limit: 0.8,
                    ..Default::default()
                },
                conditions: None,
                to_vertex_type: VertexType::Sink,
                ordered_processing_enabled: false,
            }],
            vertex_config: VertexConfig::Source(SourceVtxConfig {
                source_config: SourceConfig {
                    read_ahead: false,
                    source_type: SourceType::Pulsar(PulsarSourceConfig {
                        pulsar_server_addr: "pulsar://pulsar-service:6650".parse().unwrap(),
                        topic: "test_persistent".to_string(),
                        consumer_name: "my_persistent_consumer".to_string(),
                        subscription: "my_persistent_subscription".to_string(),
                        max_unack: 1000,
                        dead_letter_policy: None,
                        auth: None,
                        tls: None,
                    }),
                },
                transformer_config: None,
            }),
            metrics_config: Default::default(),
            watermark_config: Some(WatermarkConfig::Source(SourceWatermarkConfig {
                max_delay: Default::default(),
                source_bucket_config: BucketConfig {
                    vertex: "in",
                    partitions: vec![0],
                    ot_bucket: "default-simple-pipeline-in_SOURCE_OT",
                    delay: Some(Duration::from_millis(100)),
                },
                to_vertex_bucket_config: vec![BucketConfig {
                    vertex: "out",
                    partitions: vec![0],
                    ot_bucket: "default-simple-pipeline-in-out_OT",
                    delay: Some(Duration::from_millis(100)),
                }],
                idle_config: IdleConfig::default(),
            })),
            ..Default::default()
        };

        assert_pipeline_config(pipeline_config, expected);
    }

    #[test]
    fn test_map_vertex_config_user_defined() {
        let udf = Udf {
            container: Some(Box::from(Container {
                args: None,
                command: None,
                env: None,
                env_from: None,
                image: None,
                image_pull_policy: None,
                liveness_probe: None,
                ports: None,
                readiness_probe: None,
                resources: None,
                security_context: None,
                volume_mounts: None,
            })),
            group_by: None,
            retry_strategy: None,
        };

        let map_type = MapType::try_from(Box::new(udf)).unwrap();
        assert!(matches!(map_type, MapType::UserDefined(_)));

        let map_vtx_config = MapVtxConfig {
            concurrency: 10,
            map_type,
        };

        assert_eq!(map_vtx_config.concurrency, 10);
        let MapType::UserDefined(config) = map_vtx_config.map_type;
        assert_eq!(config.grpc_max_message_size, DEFAULT_GRPC_MAX_MESSAGE_SIZE);
        assert_eq!(config.socket_path, DEFAULT_MAP_SOCKET);
        assert_eq!(config.server_info_path, DEFAULT_MAP_SERVER_INFO_FILE);
    }

    #[test]
    fn test_pipeline_config_load_map_vertex() {
        let pipeline_cfg_base64 = "eyJtZXRhZGF0YSI6eyJuYW1lIjoic2ltcGxlLXBpcGVsaW5lLW1hcCIsIm5hbWVzcGFjZSI6ImRlZmF1bHQiLCJjcmVhdGlvblRpbWVzdGFtcCI6bnVsbH0sInNwZWMiOnsibmFtZSI6Im1hcCIsInVkZiI6eyJjb250YWluZXIiOnsidGVtcGxhdGUiOiJkZWZhdWx0In19LCJsaW1pdHMiOnsicmVhZEJhdGNoU2l6ZSI6NTAwLCJyZWFkVGltZW91dCI6IjFzIiwiYnVmZmVyTWF4TGVuZ3RoIjozMDAwMCwiYnVmZmVyVXNhZ2VMaW1pdCI6ODB9LCJzY2FsZSI6eyJtaW4iOjF9LCJwaXBlbGluZU5hbWUiOiJzaW1wbGUtcGlwZWxpbmUiLCJpbnRlclN0ZXBCdWZmZXJTZXJ2aWNlTmFtZSI6IiIsInJlcGxpY2FzIjowLCJmcm9tRWRnZXMiOlt7ImZyb20iOiJpbiIsInRvIjoibWFwIiwiY29uZGl0aW9ucyI6bnVsbCwiZnJvbVZlcnRleFR5cGUiOiJTb3VyY2UiLCJmcm9tVmVydGV4UGFydGl0aW9uQ291bnQiOjEsImZyb21WZXJ0ZXhMaW1pdHMiOnsicmVhZEJhdGNoU2l6ZSI6NTAwLCJyZWFkVGltZW91dCI6IjFzIiwiYnVmZmVyTWF4TGVuZ3RoIjozMDAwMCwiYnVmZmVyVXNhZ2VMaW1pdCI6ODB9LCJ0b1ZlcnRleFR5cGUiOiJNYXAiLCJ0b1ZlcnRleFBhcnRpdGlvbkNvdW50IjoxLCJ0b1ZlcnRleExpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH19XSwid2F0ZXJtYXJrIjp7Im1heERlbGF5IjoiMHMifX0sInN0YXR1cyI6eyJwaGFzZSI6IiIsInJlcGxpY2FzIjowLCJkZXNpcmVkUmVwbGljYXMiOjAsImxhc3RTY2FsZWRBdCI6bnVsbH19";

        let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
        let pipeline_config =
            PipelineConfig::load(pipeline_cfg_base64.to_string(), env_vars).unwrap();

        let expected = PipelineConfig {
            pipeline_name: "simple-pipeline",
            vertex_name: "map",
            replica: 0,
            batch_size: 500,
            concurrency: 500,
            writer_concurrency: 500,
            read_timeout: Duration::from_secs(1),
            graceful_shutdown_time: Duration::from_secs(DEFAULT_GRACEFUL_SHUTDOWN_TIME_SECS),
            isb_client_config: isb::ISBClientConfig::Jetstream(isb::jetstream::ClientConfig {
                url: "nats://localhost:4222".parse().unwrap(),
                user: None,
                password: None,
                tls_enabled: false,
            }),
            from_vertex_config: vec![FromVertexConfig {
                name: "in",
                reader_config: BufferReaderConfig {
                    streams: vec![
                        Stream::new("default-simple-pipeline-in-map-0", "map", 0)
                            .with_from_vertex("in"),
                    ],
                    wip_ack_interval: Duration::from_secs(1),
                    ..Default::default()
                },
                partitions: 1,
            }],
            to_vertex_config: vec![],
            vertex_type: VertexType::MapUDF,
            vertex_config: VertexConfig::Map(MapVtxConfig {
                concurrency: 500,
                map_type: MapType::UserDefined(UserDefinedConfig {
                    grpc_max_message_size: DEFAULT_GRPC_MAX_MESSAGE_SIZE,
                    socket_path: DEFAULT_MAP_SOCKET.to_string(),
                    server_info_path: DEFAULT_MAP_SERVER_INFO_FILE.to_string(),
                    retry_config: None,
                }),
            }),
            metrics_config: MetricsConfig::default(),
            watermark_config: Some(WatermarkConfig::Edge(EdgeWatermarkConfig {
                from_vertex_config: vec![BucketConfig {
                    vertex: "in",
                    partitions: vec![0],
                    ot_bucket: "default-simple-pipeline-in-map_OT",
                    delay: Some(Duration::from_millis(100)),
                }],
                to_vertex_config: vec![],
            })),
            ..Default::default()
        };

        assert_pipeline_config(pipeline_config, expected);
    }

    #[test]
    fn test_graceful_timeout_env_var() {
        let pipeline_cfg_base64 = "eyJtZXRhZGF0YSI6eyJuYW1lIjoic2ltcGxlLXBpcGVsaW5lLW1hcCIsIm5hbWVzcGFjZSI6ImRlZmF1bHQiLCJjcmVhdGlvblRpbWVzdGFtcCI6bnVsbH0sInNwZWMiOnsibmFtZSI6Im1hcCIsInVkZiI6eyJjb250YWluZXIiOnsidGVtcGxhdGUiOiJkZWZhdWx0In19LCJsaW1pdHMiOnsicmVhZEJhdGNoU2l6ZSI6NTAwLCJyZWFkVGltZW91dCI6IjFzIiwiYnVmZmVyTWF4TGVuZ3RoIjozMDAwMCwiYnVmZmVyVXNhZ2VMaW1pdCI6ODB9LCJzY2FsZSI6eyJtaW4iOjF9LCJwaXBlbGluZU5hbWUiOiJzaW1wbGUtcGlwZWxpbmUiLCJpbnRlclN0ZXBCdWZmZXJTZXJ2aWNlTmFtZSI6IiIsInJlcGxpY2FzIjowLCJmcm9tRWRnZXMiOlt7ImZyb20iOiJpbiIsInRvIjoibWFwIiwiY29uZGl0aW9ucyI6bnVsbCwiZnJvbVZlcnRleFR5cGUiOiJTb3VyY2UiLCJmcm9tVmVydGV4UGFydGl0aW9uQ291bnQiOjEsImZyb21WZXJ0ZXhMaW1pdHMiOnsicmVhZEJhdGNoU2l6ZSI6NTAwLCJyZWFkVGltZW91dCI6IjFzIiwiYnVmZmVyTWF4TGVuZ3RoIjozMDAwMCwiYnVmZmVyVXNhZ2VMaW1pdCI6ODB9LCJ0b1ZlcnRleFR5cGUiOiJNYXAiLCJ0b1ZlcnRleFBhcnRpdGlvbkNvdW50IjoxLCJ0b1ZlcnRleExpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH19XSwid2F0ZXJtYXJrIjp7Im1heERlbGF5IjoiMHMifX0sInN0YXR1cyI6eyJwaGFzZSI6IiIsInJlcGxpY2FzIjowLCJkZXNpcmVkUmVwbGljYXMiOjAsImxhc3RTY2FsZWRBdCI6bnVsbH19";

        // Test with custom graceful timeout
        let env_vars = [
            ("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222"),
            ("NUMAFLOW_GRACEFUL_TIMEOUT_SECS", "30"),
        ];
        let pipeline_config =
            PipelineConfig::load(pipeline_cfg_base64.to_string(), env_vars).unwrap();

        assert_eq!(
            pipeline_config.graceful_shutdown_time,
            Duration::from_secs(30)
        );

        // Test with default graceful timeout (no env var)
        let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
        let pipeline_config =
            PipelineConfig::load(pipeline_cfg_base64.to_string(), env_vars).unwrap();

        assert_eq!(
            pipeline_config.graceful_shutdown_time,
            Duration::from_secs(DEFAULT_GRACEFUL_SHUTDOWN_TIME_SECS)
        );
    }

    #[test]
    fn test_ordered_processing_always_disabled_for_source_and_reduce() {
        // Test that Source and Reduce vertices always have ordered_processing_enabled = false
        // even when ordered.enabled is set to true
        let test_cases = vec![
            (
                "Source vertex",
                r#"{
                    "metadata": {"name": "test-source", "namespace": "default", "creationTimestamp": null},
                    "spec": {
                        "name": "in",
                        "source": {"generator": {"rpu": 100000, "duration": "1s", "msgSize": 8}},
                        "ordered": {"enabled": true},
                        "pipelineName": "test-pipeline",
                        "interStepBufferServiceName": "",
                        "replicas": 0,
                        "toEdges": []
                    },
                    "status": {"phase": "", "replicas": 0, "desiredReplicas": 0, "lastScaledAt": null}
                }"#,
                VertexType::Source,
            ),
            (
                "Reduce vertex",
                r#"{
                    "metadata": {"name": "test-reduce", "namespace": "default", "creationTimestamp": null},
                    "spec": {
                        "name": "reduce-vertex",
                        "udf": {
                            "container": {"image": "test-image"},
                            "groupBy": {
                                "window": {"fixed": {"length": "60s"}},
                                "keyed": true,
                                "storage": {"persistentVolumeClaim": {"volumeSize": "10Gi", "accessMode": "ReadWriteOnce"}}
                            }
                        },
                        "ordered": {"enabled": true},
                        "pipelineName": "test-pipeline",
                        "interStepBufferServiceName": "",
                        "replicas": 0,
                        "fromEdges": [{
                            "from": "in", "to": "reduce-vertex",
                            "fromVertexType": "Source", "fromVertexPartitionCount": 2,
                            "toVertexType": "ReduceUDF", "toVertexPartitionCount": 2
                        }],
                        "toEdges": []
                    },
                    "status": {"phase": "", "replicas": 0, "desiredReplicas": 0, "lastScaledAt": null}
                }"#,
                VertexType::ReduceUDF,
            ),
        ];

        for (name, pipeline_cfg, expected_vertex_type) in test_cases {
            let pipeline_cfg_base64 = BASE64_STANDARD.encode(pipeline_cfg);
            let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
            let pipeline_config =
                PipelineConfig::load(pipeline_cfg_base64.to_string(), env_vars).unwrap();

            assert!(
                !pipeline_config.ordered_processing_enabled,
                "{} should have ordered_processing_enabled = false",
                name
            );
            assert_eq!(
                pipeline_config.vertex_type, expected_vertex_type,
                "{} vertex type mismatch",
                name
            );
        }
    }

    #[test]
    fn test_ordered_processing_for_map_vertices() {
        // Test that Map vertices respect the ordered.enabled flag
        let test_cases = vec![
            (
                "Map with ordered enabled",
                r#","ordered": {"enabled": true}"#,
                true,
            ),
            ("Map without ordered flag", "", false),
        ];

        for (name, ordered_field, expected_enabled) in test_cases {
            let ordered_suffix = if ordered_field.is_empty() {
                ",".to_string()
            } else {
                format!("{},", ordered_field)
            };

            let pipeline_cfg = format!(
                r#"{{
                    "metadata": {{"name": "test-map", "namespace": "default", "creationTimestamp": null}},
                    "spec": {{
                        "name": "map-vertex",
                        "udf": {{"container": {{"image": "test-image"}}}}{}
                        "pipelineName": "test-pipeline",
                        "interStepBufferServiceName": "",
                        "replicas": 0,
                        "fromEdges": [{{
                            "from": "in", "to": "map-vertex",
                            "fromVertexType": "Source", "fromVertexPartitionCount": 3,
                            "toVertexType": "MapUDF", "toVertexPartitionCount": 1
                        }}],
                        "toEdges": []
                    }},
                    "status": {{"phase": "", "replicas": 0, "desiredReplicas": 0, "lastScaledAt": null}}
                }}"#,
                ordered_suffix
            );

            let pipeline_cfg_base64 = BASE64_STANDARD.encode(&pipeline_cfg);
            let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
            let pipeline_config =
                PipelineConfig::load(pipeline_cfg_base64.to_string(), env_vars).unwrap();

            assert_eq!(
                pipeline_config.ordered_processing_enabled, expected_enabled,
                "{} failed",
                name
            );
            assert_eq!(pipeline_config.vertex_type, VertexType::MapUDF);
        }
    }

    #[test]
    fn test_ordered_processing_for_sink_vertices() {
        // Test that Sink vertices respect the ordered.enabled flag and watermark config is correct
        let test_cases = vec![
            (
                "Sink with ordered enabled",
                r#","ordered": {"enabled": true}"#,
                true,
                vec![0], // Only partition 0 when ordered processing is enabled
            ),
            (
                "Sink without ordered flag",
                "",
                false,
                // One partition per reader stream on this edge (toVertexPartitionCount=1 in the
                // fixture below), not one per the from-vertex's own partition count (3) - the
                // sink only ever reads a single stream from "in" here.
                vec![0],
            ),
        ];

        for (name, ordered_field, expected_enabled, expected_partitions) in test_cases {
            let ordered_suffix = if ordered_field.is_empty() {
                ",".to_string()
            } else {
                format!("{},", ordered_field)
            };

            let pipeline_cfg = format!(
                r#"{{
                    "metadata": {{"name": "test-sink", "namespace": "default", "creationTimestamp": null}},
                    "spec": {{
                        "name": "out",
                        "sink": {{"log": {{}}}}{}
                        "limits": {{"readBatchSize": 500, "readTimeout": "1s"}},
                        "pipelineName": "test-pipeline",
                        "interStepBufferServiceName": "",
                        "replicas": 0,
                        "fromEdges": [{{
                            "from": "in", "to": "out",
                            "fromVertexType": "Source", "fromVertexPartitionCount": 3,
                            "toVertexType": "Sink", "toVertexPartitionCount": 1
                        }}],
                        "watermark": {{"maxDelay": "0s"}}
                    }},
                    "status": {{"phase": "", "replicas": 0, "desiredReplicas": 0, "lastScaledAt": null}}
                }}"#,
                ordered_suffix
            );

            let pipeline_cfg_base64 = BASE64_STANDARD.encode(&pipeline_cfg);
            let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
            let pipeline_config =
                PipelineConfig::load(pipeline_cfg_base64.to_string(), env_vars).unwrap();

            assert_eq!(
                pipeline_config.ordered_processing_enabled, expected_enabled,
                "{} failed",
                name
            );
            assert_eq!(pipeline_config.vertex_type, VertexType::Sink);

            // Verify watermark config has the expected partitions
            if let Some(WatermarkConfig::Edge(edge_config)) = &pipeline_config.watermark_config {
                assert_eq!(edge_config.from_vertex_config.len(), 1);
                let partitions = &edge_config
                    .from_vertex_config
                    .first()
                    .expect("Expected at least one from_vertex_config")
                    .partitions;
                assert_eq!(
                    partitions, &expected_partitions,
                    "{} watermark partitions mismatch",
                    name
                );
            } else {
                panic!("Expected Edge watermark config for {}", name);
            }
        }
    }

    #[test]
    fn test_ordered_processing_from_vertex_single_stream_per_replica() {
        // When ordered processing is enabled, from_vertex_config should have
        // exactly one stream matching the replica ID (replica=0 by default).
        let pipeline_cfg = r#"{
            "metadata": {"name": "test-map", "namespace": "default", "creationTimestamp": null},
            "spec": {
                "name": "map-vertex",
                "udf": {"container": {"image": "test-image"}},
                "ordered": {"enabled": true},
                "pipelineName": "test-pipeline",
                "interStepBufferServiceName": "",
                "replicas": 0,
                "fromEdges": [{
                    "from": "in", "to": "map-vertex",
                    "fromVertexType": "Source", "fromVertexPartitionCount": 3,
                    "toVertexType": "MapUDF", "toVertexPartitionCount": 3
                }],
                "toEdges": [{
                    "from": "map-vertex", "to": "out",
                    "fromVertexType": "MapUDF", "fromVertexPartitionCount": 3,
                    "toVertexType": "Sink", "toVertexPartitionCount": 3
                }]
            },
            "status": {"phase": "", "replicas": 0, "desiredReplicas": 0, "lastScaledAt": null}
        }"#;

        let pipeline_cfg_base64 = BASE64_STANDARD.encode(pipeline_cfg);
        let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
        let config = PipelineConfig::load(pipeline_cfg_base64, env_vars).unwrap();

        assert!(config.ordered_processing_enabled);
        assert_eq!(config.from_vertex_config.len(), 1);

        let from_cfg = &config.from_vertex_config.first().unwrap();
        assert_eq!(
            from_cfg.reader_config.streams.len(),
            1,
            "Ordered mode should have exactly one stream per replica"
        );
        assert_eq!(
            from_cfg.reader_config.streams.first().unwrap().partition,
            0,
            "Replica 0 should read from partition 0"
        );
    }

    #[test]
    fn test_unordered_processing_from_vertex_all_streams() {
        // When ordered processing is disabled, from_vertex_config should have
        // streams for all partitions.
        let pipeline_cfg = r#"{
            "metadata": {"name": "test-map", "namespace": "default", "creationTimestamp": null},
            "spec": {
                "name": "map-vertex",
                "udf": {"container": {"image": "test-image"}},
                "pipelineName": "test-pipeline",
                "interStepBufferServiceName": "",
                "replicas": 0,
                "fromEdges": [{
                    "from": "in", "to": "map-vertex",
                    "fromVertexType": "Source", "fromVertexPartitionCount": 3,
                    "toVertexType": "MapUDF", "toVertexPartitionCount": 3
                }],
                "toEdges": [{
                    "from": "map-vertex", "to": "out",
                    "fromVertexType": "MapUDF", "fromVertexPartitionCount": 3,
                    "toVertexType": "Sink", "toVertexPartitionCount": 3
                }]
            },
            "status": {"phase": "", "replicas": 0, "desiredReplicas": 0, "lastScaledAt": null}
        }"#;

        let pipeline_cfg_base64 = BASE64_STANDARD.encode(pipeline_cfg);
        let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
        let config = PipelineConfig::load(pipeline_cfg_base64, env_vars).unwrap();

        assert!(!config.ordered_processing_enabled);
        assert_eq!(config.from_vertex_config.len(), 1);

        let from_cfg = &config.from_vertex_config.first().unwrap();
        assert_eq!(
            from_cfg.reader_config.streams.len(),
            3,
            "Unordered mode should have streams for all partitions"
        );
        let partitions: Vec<u16> = from_cfg
            .reader_config
            .streams
            .iter()
            .map(|s| s.partition)
            .collect();
        assert_eq!(partitions, vec![0, 1, 2]);
    }

    #[test]
    fn test_ordered_processing_to_vertex_streams() {
        // to_vertex_config streams should always contain all partitions
        // (routing is done at write time, not at config time).
        let pipeline_cfg = r#"{
            "metadata": {"name": "test-map", "namespace": "default", "creationTimestamp": null},
            "spec": {
                "name": "map-vertex",
                "udf": {"container": {"image": "test-image"}},
                "ordered": {"enabled": true},
                "pipelineName": "test-pipeline",
                "interStepBufferServiceName": "",
                "replicas": 0,
                "fromEdges": [{
                    "from": "in", "to": "map-vertex",
                    "fromVertexType": "Source", "fromVertexPartitionCount": 3,
                    "toVertexType": "MapUDF", "toVertexPartitionCount": 3
                }],
                "toEdges": [{
                    "from": "map-vertex", "to": "out",
                    "fromVertexType": "MapUDF", "fromVertexPartitionCount": 3,
                    "toVertexType": "Sink", "toVertexPartitionCount": 3
                }]
            },
            "status": {"phase": "", "replicas": 0, "desiredReplicas": 0, "lastScaledAt": null}
        }"#;

        let pipeline_cfg_base64 = BASE64_STANDARD.encode(pipeline_cfg);
        let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
        let config = PipelineConfig::load(pipeline_cfg_base64, env_vars).unwrap();

        assert!(config.ordered_processing_enabled);
        assert_eq!(config.to_vertex_config.len(), 1);

        let to_cfg = &config.to_vertex_config.first().unwrap();
        // to_vertex_config always has streams for all partitions (writer decides at runtime)
        assert_eq!(
            to_cfg.writer_config.streams.len(),
            3,
            "to_vertex_config should have streams for all partitions even in ordered mode"
        );
        let partitions: Vec<u16> = to_cfg
            .writer_config
            .streams
            .iter()
            .map(|s| s.partition)
            .collect();
        assert_eq!(partitions, vec![0, 1, 2]);
    }

    #[test]
    fn test_isb_client_config_defaults_to_jetstream() {
        let pipeline_cfg_base64 = "eyJtZXRhZGF0YSI6eyJuYW1lIjoic2ltcGxlLXBpcGVsaW5lLW91dCIsIm5hbWVzcGFjZSI6ImRlZmF1bHQiLCJjcmVhdGlvblRpbWVzdGFtcCI6bnVsbH0sInNwZWMiOnsibmFtZSI6Im91dCIsInNpbmsiOnsiYmxhY2tob2xlIjp7fSwicmV0cnlTdHJhdGVneSI6eyJvbkZhaWx1cmUiOiJyZXRyeSJ9fSwibGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfSwic2NhbGUiOnsibWluIjoxfSwidXBkYXRlU3RyYXRlZ3kiOnsidHlwZSI6IlJvbGxpbmdVcGRhdGUiLCJyb2xsaW5nVXBkYXRlIjp7Im1heFVuYXZhaWxhYmxlIjoiMjUlIn19LCJwaXBlbGluZU5hbWUiOiJzaW1wbGUtcGlwZWxpbmUiLCJpbnRlclN0ZXBCdWZmZXJTZXJ2aWNlTmFtZSI6IiIsInJlcGxpY2FzIjowLCJmcm9tRWRnZXMiOlt7ImZyb20iOiJpbiIsInRvIjoib3V0IiwiY29uZGl0aW9ucyI6bnVsbCwiZnJvbVZlcnRleFR5cGUiOiJTb3VyY2UiLCJmcm9tVmVydGV4UGFydGl0aW9uQ291bnQiOjEsImZyb21WZXJ0ZXhMaW1pdHMiOnsicmVhZEJhdGNoU2l6ZSI6NTAwLCJyZWFkVGltZW91dCI6IjFzIiwiYnVmZmVyTWF4TGVuZ3RoIjozMDAwMCwiYnVmZmVyVXNhZ2VMaW1pdCI6ODB9LCJ0b1ZlcnRleFR5cGUiOiJTaW5rIiwidG9WZXJ0ZXhQYXJ0aXRpb25Db3VudCI6MSwidG9WZXJ0ZXhMaW1pdHMiOnsicmVhZEJhdGNoU2l6ZSI6NTAwLCJyZWFkVGltZW91dCI6IjFzIiwiYnVmZmVyTWF4TGVuZ3RoIjozMDAwMCwiYnVmZmVyVXNhZ2VMaW1pdCI6ODB9fV0sIndhdGVybWFyayI6eyJtYXhEZWxheSI6IjBzIn19LCJzdGF0dXMiOnsicGhhc2UiOiIiLCJyZXBsaWNhcyI6MCwiZGVzaXJlZFJlcGxpY2FzIjowLCJsYXN0U2NhbGVkQXQiOm51bGx9fQ==".to_string();

        // No NUMAFLOW_ISBSVC_TYPE — defaults to jetstream
        let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "nats://localhost:4222")];
        let config = PipelineConfig::load(pipeline_cfg_base64.clone(), env_vars).unwrap();
        let isb::ISBClientConfig::Jetstream(config) = config.isb_client_config else {
            panic!("Expected JetStream")
        };
        assert_eq!(config.url.expose_url().as_str(), "nats://localhost:4222");
        assert!(config.user.is_none());
        assert!(config.password.is_none());
        assert!(!config.tls_enabled);

        // Explicit jetstream
        let env_vars = [
            ("NUMAFLOW_ISBSVC_TYPE", "jetstream"),
            ("NUMAFLOW_ISBSVC_JETSTREAM_URL", "nats://localhost:4222"),
        ];
        let config = PipelineConfig::load(pipeline_cfg_base64.clone(), env_vars).unwrap();
        assert!(matches!(
            config.isb_client_config,
            isb::ISBClientConfig::Jetstream(_)
        ));

        // Unsupported type
        let env_vars = [
            ("NUMAFLOW_ISBSVC_TYPE", "pulsar"),
            ("NUMAFLOW_ISBSVC_JETSTREAM_URL", "nats://localhost:4222"),
        ];
        let err = PipelineConfig::load(pipeline_cfg_base64, env_vars).unwrap_err();
        assert!(
            err.to_string()
                .contains("Unsupported ISB service type 'pulsar'"),
            "unexpected error: {err}"
        );
    }

    /// Pins the ISB buffer/stream name format.
    ///
    /// This format is a cross-language contract: the Go controller creates the
    /// buffers (see GenerateBufferName in pkg/apis/numaflow/v1alpha1/vertex_types.go)
    /// and this config derives the JetStream stream names the pod reads and writes.
    /// If the two ever disagree, the controller creates buffers that no pod touches
    /// and the pipeline hangs at startup with no error. There is an equivalent
    /// assertion on the Go side; change both together or not at all.
    #[test]
    fn test_isb_stream_name_format() {
        let pipeline_cfg_base64 = "eyJtZXRhZGF0YSI6eyJuYW1lIjoiam9pbi1waXBlbGluZS1tYXAiLCJuYW1lc3BhY2UiOiJkZWZhdWx0IiwiY3JlYXRpb25UaW1lc3RhbXAiOm51bGx9LCJzcGVjIjp7Im5hbWUiOiJtYXAiLCJ1ZGYiOnsiY29udGFpbmVyIjp7InRlbXBsYXRlIjoiZGVmYXVsdCJ9fSwibGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfSwic2NhbGUiOnsibWluIjoxfSwicGlwZWxpbmVOYW1lIjoiam9pbi1waXBlbGluZSIsImludGVyU3RlcEJ1ZmZlclNlcnZpY2VOYW1lIjoiIiwicmVwbGljYXMiOjAsImZyb21FZGdlcyI6W3siZnJvbSI6InMxIiwidG8iOiJtYXAiLCJjb25kaXRpb25zIjpudWxsLCJmcm9tVmVydGV4VHlwZSI6IlNvdXJjZSIsImZyb21WZXJ0ZXhQYXJ0aXRpb25Db3VudCI6MSwiZnJvbVZlcnRleExpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH0sInRvVmVydGV4VHlwZSI6Ik1hcCIsInRvVmVydGV4UGFydGl0aW9uQ291bnQiOjEsInRvVmVydGV4TGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfX0seyJmcm9tIjoiczIiLCJ0byI6Im1hcCIsImNvbmRpdGlvbnMiOm51bGwsImZyb21WZXJ0ZXhUeXBlIjoiU291cmNlIiwiZnJvbVZlcnRleFBhcnRpdGlvbkNvdW50IjoxLCJmcm9tVmVydGV4TGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfSwidG9WZXJ0ZXhUeXBlIjoiTWFwIiwidG9WZXJ0ZXhQYXJ0aXRpb25Db3VudCI6MSwidG9WZXJ0ZXhMaW1pdHMiOnsicmVhZEJhdGNoU2l6ZSI6NTAwLCJyZWFkVGltZW91dCI6IjFzIiwiYnVmZmVyTWF4TGVuZ3RoIjozMDAwMCwiYnVmZmVyVXNhZ2VMaW1pdCI6ODB9fV0sIndhdGVybWFyayI6eyJtYXhEZWxheSI6IjBzIn19LCJzdGF0dXMiOnsicGhhc2UiOiIiLCJyZXBsaWNhcyI6MCwiZGVzaXJlZFJlcGxpY2FzIjowLCJsYXN0U2NhbGVkQXQiOm51bGx9fQ==";
        let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
        let config = PipelineConfig::load(pipeline_cfg_base64.to_string(), env_vars).unwrap();

        // {namespace}-{pipeline}-{from}-{to}-{partition}
        let names: Vec<&str> = config
            .from_vertex_config
            .iter()
            .flat_map(|f| f.reader_config.streams.iter().map(|s| s.name))
            .collect();
        assert_eq!(
            names,
            vec![
                "default-join-pipeline-s1-map-0",
                "default-join-pipeline-s2-map-0"
            ]
        );
    }

    /// The ordered-processing read path must use the same edge-owned name.
    ///
    /// Ordered processing takes a separate branch that builds only the stream for the
    /// replica's partition. It is easy to rename the unordered branch and miss this
    /// one, which would leave an ordered pipeline reading a buffer the controller
    /// never created.
    #[test]
    fn test_isb_stream_name_format_ordered_processing() {
        let pipeline_cfg_base64 = "eyJtZXRhZGF0YSI6eyJuYW1lIjoib3JkZXJlZC1waXBlbGluZS1tYXAiLCJuYW1lc3BhY2UiOiJkZWZhdWx0IiwiY3JlYXRpb25UaW1lc3RhbXAiOm51bGx9LCJzcGVjIjp7Im5hbWUiOiJtYXAiLCJ1ZGYiOnsiY29udGFpbmVyIjp7InRlbXBsYXRlIjoiZGVmYXVsdCJ9fSwibGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfSwic2NhbGUiOnsibWluIjoxfSwicGlwZWxpbmVOYW1lIjoib3JkZXJlZC1waXBlbGluZSIsImludGVyU3RlcEJ1ZmZlclNlcnZpY2VOYW1lIjoiIiwicmVwbGljYXMiOjAsImZyb21FZGdlcyI6W3siZnJvbSI6ImluIiwidG8iOiJtYXAiLCJjb25kaXRpb25zIjpudWxsLCJmcm9tVmVydGV4VHlwZSI6IlNvdXJjZSIsImZyb21WZXJ0ZXhQYXJ0aXRpb25Db3VudCI6MSwiZnJvbVZlcnRleExpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH0sInRvVmVydGV4VHlwZSI6Ik1hcCIsInRvVmVydGV4UGFydGl0aW9uQ291bnQiOjMsInRvVmVydGV4TGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfX1dLCJ3YXRlcm1hcmsiOnsibWF4RGVsYXkiOiIwcyJ9LCJvcmRlcmVkIjp7ImVuYWJsZWQiOnRydWV9fSwic3RhdHVzIjp7InBoYXNlIjoiIiwicmVwbGljYXMiOjAsImRlc2lyZWRSZXBsaWNhcyI6MCwibGFzdFNjYWxlZEF0IjpudWxsfX0=";
        let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
        let config = PipelineConfig::load(pipeline_cfg_base64.to_string(), env_vars).unwrap();

        assert!(config.ordered_processing_enabled);
        let from_cfg = config.from_vertex_config.first().unwrap();
        // Only the replica's partition, but named for the edge.
        assert_eq!(from_cfg.reader_config.streams.len(), 1);
        assert_eq!(
            from_cfg.reader_config.streams.first().unwrap().name,
            "default-ordered-pipeline-in-map-0"
        );
    }

    /// A join must read from every ingress edge's buffer.
    ///
    /// Before buffers were edge-owned, both sources of a join wrote into one shared
    /// buffer named for the destination, so reading the first ingress edge happened
    /// to read both sources' data. Now each edge has its own physical buffer, so
    /// anything that looks at only the first edge silently drops every other source.
    /// This guards the config layer; the forwarders iterate all of these entries.
    #[test]
    fn test_join_has_a_distinct_buffer_per_ingress_edge() {
        let pipeline_cfg_base64 = "eyJtZXRhZGF0YSI6eyJuYW1lIjoiam9pbi1waXBlbGluZS1tYXAiLCJuYW1lc3BhY2UiOiJkZWZhdWx0IiwiY3JlYXRpb25UaW1lc3RhbXAiOm51bGx9LCJzcGVjIjp7Im5hbWUiOiJtYXAiLCJ1ZGYiOnsiY29udGFpbmVyIjp7InRlbXBsYXRlIjoiZGVmYXVsdCJ9fSwibGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfSwic2NhbGUiOnsibWluIjoxfSwicGlwZWxpbmVOYW1lIjoiam9pbi1waXBlbGluZSIsImludGVyU3RlcEJ1ZmZlclNlcnZpY2VOYW1lIjoiIiwicmVwbGljYXMiOjAsImZyb21FZGdlcyI6W3siZnJvbSI6InMxIiwidG8iOiJtYXAiLCJjb25kaXRpb25zIjpudWxsLCJmcm9tVmVydGV4VHlwZSI6IlNvdXJjZSIsImZyb21WZXJ0ZXhQYXJ0aXRpb25Db3VudCI6MSwiZnJvbVZlcnRleExpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH0sInRvVmVydGV4VHlwZSI6Ik1hcCIsInRvVmVydGV4UGFydGl0aW9uQ291bnQiOjEsInRvVmVydGV4TGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfX0seyJmcm9tIjoiczIiLCJ0byI6Im1hcCIsImNvbmRpdGlvbnMiOm51bGwsImZyb21WZXJ0ZXhUeXBlIjoiU291cmNlIiwiZnJvbVZlcnRleFBhcnRpdGlvbkNvdW50IjoxLCJmcm9tVmVydGV4TGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfSwidG9WZXJ0ZXhUeXBlIjoiTWFwIiwidG9WZXJ0ZXhQYXJ0aXRpb25Db3VudCI6MSwidG9WZXJ0ZXhMaW1pdHMiOnsicmVhZEJhdGNoU2l6ZSI6NTAwLCJyZWFkVGltZW91dCI6IjFzIiwiYnVmZmVyTWF4TGVuZ3RoIjozMDAwMCwiYnVmZmVyVXNhZ2VMaW1pdCI6ODB9fV0sIndhdGVybWFyayI6eyJtYXhEZWxheSI6IjBzIn19LCJzdGF0dXMiOnsicGhhc2UiOiIiLCJyZXBsaWNhcyI6MCwiZGVzaXJlZFJlcGxpY2FzIjowLCJsYXN0U2NhbGVkQXQiOm51bGx9fQ==";
        let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
        let config = PipelineConfig::load(pipeline_cfg_base64.to_string(), env_vars).unwrap();

        // Two sources => two ingress edges, each with its own buffer.
        assert_eq!(config.from_vertex_config.len(), 2);
        let [e1, e2] = config.from_vertex_config.as_slice() else {
            panic!("expected two ingress edges");
        };
        assert_eq!(e1.name, "s1");
        assert_eq!(e2.name, "s2");

        let [s1] = e1.reader_config.streams.as_slice() else {
            panic!("s1 should have one stream");
        };
        let [s2] = e2.reader_config.streams.as_slice() else {
            panic!("s2 should have one stream");
        };
        // The two sources must not collide on one physical buffer.
        assert_ne!(s1.name, s2.name);
        assert_eq!(s1.to_vertex, "map");
        assert_eq!(s2.to_vertex, "map");
    }

    /// An unordered join reads every partition of every ingress edge.
    ///
    /// x and y both join into z, which has 3 partitions, so there are 3+3=6 physical
    /// buffers. The forwarder spawns one independent reader per (edge, partition), so
    /// this count is also the number of forwarders. Reading fewer would strand data
    /// in whichever buffers went unread.
    #[test]
    fn test_unordered_join_reads_every_partition_of_every_edge() {
        let pipeline_cfg_base64 = "eyJtZXRhZGF0YSI6eyJuYW1lIjoiaiIsIm5hbWVzcGFjZSI6ImRlZmF1bHQiLCJjcmVhdGlvblRpbWVzdGFtcCI6bnVsbH0sInNwZWMiOnsibmFtZSI6InoiLCJ1ZGYiOnsiY29udGFpbmVyIjp7InRlbXBsYXRlIjoiZGVmYXVsdCJ9fSwibGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfSwic2NhbGUiOnsibWluIjoxfSwicGlwZWxpbmVOYW1lIjoianAiLCJpbnRlclN0ZXBCdWZmZXJTZXJ2aWNlTmFtZSI6IiIsInJlcGxpY2FzIjowLCJmcm9tRWRnZXMiOlt7ImZyb20iOiJ4IiwidG8iOiJ6IiwiY29uZGl0aW9ucyI6bnVsbCwiZnJvbVZlcnRleFR5cGUiOiJTb3VyY2UiLCJmcm9tVmVydGV4UGFydGl0aW9uQ291bnQiOjEsImZyb21WZXJ0ZXhMaW1pdHMiOnsicmVhZEJhdGNoU2l6ZSI6NTAwLCJyZWFkVGltZW91dCI6IjFzIiwiYnVmZmVyTWF4TGVuZ3RoIjozMDAwMCwiYnVmZmVyVXNhZ2VMaW1pdCI6ODB9LCJ0b1ZlcnRleFR5cGUiOiJNYXAiLCJ0b1ZlcnRleFBhcnRpdGlvbkNvdW50IjozLCJ0b1ZlcnRleExpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH19LHsiZnJvbSI6InkiLCJ0byI6InoiLCJjb25kaXRpb25zIjpudWxsLCJmcm9tVmVydGV4VHlwZSI6IlNvdXJjZSIsImZyb21WZXJ0ZXhQYXJ0aXRpb25Db3VudCI6MSwiZnJvbVZlcnRleExpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH0sInRvVmVydGV4VHlwZSI6Ik1hcCIsInRvVmVydGV4UGFydGl0aW9uQ291bnQiOjMsInRvVmVydGV4TGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfX1dLCJ3YXRlcm1hcmsiOnsibWF4RGVsYXkiOiIwcyJ9fSwic3RhdHVzIjp7InBoYXNlIjoiIiwicmVwbGljYXMiOjAsImRlc2lyZWRSZXBsaWNhcyI6MCwibGFzdFNjYWxlZEF0IjpudWxsfX0=";
        let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
        let config = PipelineConfig::load(pipeline_cfg_base64.to_string(), env_vars).unwrap();

        assert!(!config.ordered_processing_enabled);
        assert_eq!(config.from_vertex_config.len(), 2);

        let [x_edge, y_edge] = config.from_vertex_config.as_slice() else {
            panic!("expected two ingress edges");
        };
        let x: Vec<&str> = x_edge
            .reader_config
            .streams
            .iter()
            .map(|s| s.name)
            .collect();
        let y: Vec<&str> = y_edge
            .reader_config
            .streams
            .iter()
            .map(|s| s.name)
            .collect();

        assert_eq!(
            x,
            vec!["default-jp-x-z-0", "default-jp-x-z-1", "default-jp-x-z-2"]
        );
        assert_eq!(
            y,
            vec!["default-jp-y-z-0", "default-jp-y-z-1", "default-jp-y-z-2"]
        );

        // 3 partitions x 2 ingress edges = 6 readers/forwarders.
        let total: usize = config
            .from_vertex_config
            .iter()
            .map(|f| f.reader_config.streams.len())
            .sum();
        assert_eq!(total, 6);
    }

    /// Each edge can have its own partitions. The edge partitions override the partitions of
    /// the to vertex, so a join of x (2 partitions) and y (3 partitions) reads 2 + 3 = 5 buffers.
    #[test]
    fn test_unordered_join_with_different_edge_partitions() {
        let pipeline_cfg_base64 = "eyJtZXRhZGF0YSI6eyJuYW1lIjoiaiIsIm5hbWVzcGFjZSI6ImRlZmF1bHQiLCJjcmVhdGlvblRpbWVzdGFtcCI6bnVsbH0sInNwZWMiOnsibmFtZSI6InoiLCJ1ZGYiOnsiY29udGFpbmVyIjp7InRlbXBsYXRlIjoiZGVmYXVsdCJ9fSwibGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfSwic2NhbGUiOnsibWluIjoxfSwicGlwZWxpbmVOYW1lIjoianAiLCJpbnRlclN0ZXBCdWZmZXJTZXJ2aWNlTmFtZSI6IiIsInJlcGxpY2FzIjowLCJmcm9tRWRnZXMiOlt7ImZyb20iOiJ4IiwidG8iOiJ6IiwiY29uZGl0aW9ucyI6bnVsbCwiZnJvbVZlcnRleFR5cGUiOiJTb3VyY2UiLCJmcm9tVmVydGV4UGFydGl0aW9uQ291bnQiOjEsImZyb21WZXJ0ZXhMaW1pdHMiOnsicmVhZEJhdGNoU2l6ZSI6NTAwLCJyZWFkVGltZW91dCI6IjFzIiwiYnVmZmVyTWF4TGVuZ3RoIjozMDAwMCwiYnVmZmVyVXNhZ2VMaW1pdCI6ODB9LCJ0b1ZlcnRleFR5cGUiOiJNYXAiLCJ0b1ZlcnRleFBhcnRpdGlvbkNvdW50IjoxLCJ0b1ZlcnRleExpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH0sInBhcnRpdGlvbnMiOjJ9LHsiZnJvbSI6InkiLCJ0byI6InoiLCJjb25kaXRpb25zIjpudWxsLCJmcm9tVmVydGV4VHlwZSI6IlNvdXJjZSIsImZyb21WZXJ0ZXhQYXJ0aXRpb25Db3VudCI6MSwiZnJvbVZlcnRleExpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH0sInRvVmVydGV4VHlwZSI6Ik1hcCIsInRvVmVydGV4UGFydGl0aW9uQ291bnQiOjEsInRvVmVydGV4TGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfSwicGFydGl0aW9ucyI6M31dLCJ3YXRlcm1hcmsiOnsibWF4RGVsYXkiOiIwcyJ9fSwic3RhdHVzIjp7InBoYXNlIjoiIiwicmVwbGljYXMiOjAsImRlc2lyZWRSZXBsaWNhcyI6MCwibGFzdFNjYWxlZEF0IjpudWxsfX0=";
        let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
        let config = PipelineConfig::load(pipeline_cfg_base64.to_string(), env_vars).unwrap();

        let [x_edge, y_edge] = config.from_vertex_config.as_slice() else {
            panic!("expected two ingress edges");
        };
        let names = |f: &FromVertexConfig| -> Vec<&str> {
            f.reader_config.streams.iter().map(|s| s.name).collect()
        };
        assert_eq!(names(x_edge), vec!["default-jp-x-z-0", "default-jp-x-z-1"]);
        assert_eq!(
            names(y_edge),
            vec!["default-jp-y-z-0", "default-jp-y-z-1", "default-jp-y-z-2"]
        );
    }

    /// An ordered join is co-partitioned: replica i reads partition i of every edge.
    ///
    /// The writers hash by key into the same number of partitions on every ingress
    /// edge, so a given key lands on index i of both x->z and y->z. Replica i must
    /// therefore read x_i AND y_i - and nothing else - for both sides of a key to be
    /// processed by one pod. Reading a partition other than the replica's would send
    /// the same key to two pods; reading only one edge would drop the other side.
    ///
    /// This asserts the replica-0 pod. NUMAFLOW_REPLICA is a process-wide OnceLock so
    /// a single test process only observes one replica; the shared partition index is
    /// what makes the pairing hold for every replica.
    #[test]
    fn test_ordered_join_is_co_partitioned_per_replica() {
        let pipeline_cfg_base64 = "eyJtZXRhZGF0YSI6eyJuYW1lIjoiaiIsIm5hbWVzcGFjZSI6ImRlZmF1bHQiLCJjcmVhdGlvblRpbWVzdGFtcCI6bnVsbH0sInNwZWMiOnsibmFtZSI6InoiLCJ1ZGYiOnsiY29udGFpbmVyIjp7InRlbXBsYXRlIjoiZGVmYXVsdCJ9fSwibGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfSwic2NhbGUiOnsibWluIjoxfSwicGlwZWxpbmVOYW1lIjoianAiLCJpbnRlclN0ZXBCdWZmZXJTZXJ2aWNlTmFtZSI6IiIsInJlcGxpY2FzIjowLCJmcm9tRWRnZXMiOlt7ImZyb20iOiJ4IiwidG8iOiJ6IiwiY29uZGl0aW9ucyI6bnVsbCwiZnJvbVZlcnRleFR5cGUiOiJTb3VyY2UiLCJmcm9tVmVydGV4UGFydGl0aW9uQ291bnQiOjEsImZyb21WZXJ0ZXhMaW1pdHMiOnsicmVhZEJhdGNoU2l6ZSI6NTAwLCJyZWFkVGltZW91dCI6IjFzIiwiYnVmZmVyTWF4TGVuZ3RoIjozMDAwMCwiYnVmZmVyVXNhZ2VMaW1pdCI6ODB9LCJ0b1ZlcnRleFR5cGUiOiJNYXAiLCJ0b1ZlcnRleFBhcnRpdGlvbkNvdW50IjozLCJ0b1ZlcnRleExpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH19LHsiZnJvbSI6InkiLCJ0byI6InoiLCJjb25kaXRpb25zIjpudWxsLCJmcm9tVmVydGV4VHlwZSI6IlNvdXJjZSIsImZyb21WZXJ0ZXhQYXJ0aXRpb25Db3VudCI6MSwiZnJvbVZlcnRleExpbWl0cyI6eyJyZWFkQmF0Y2hTaXplIjo1MDAsInJlYWRUaW1lb3V0IjoiMXMiLCJidWZmZXJNYXhMZW5ndGgiOjMwMDAwLCJidWZmZXJVc2FnZUxpbWl0Ijo4MH0sInRvVmVydGV4VHlwZSI6Ik1hcCIsInRvVmVydGV4UGFydGl0aW9uQ291bnQiOjMsInRvVmVydGV4TGltaXRzIjp7InJlYWRCYXRjaFNpemUiOjUwMCwicmVhZFRpbWVvdXQiOiIxcyIsImJ1ZmZlck1heExlbmd0aCI6MzAwMDAsImJ1ZmZlclVzYWdlTGltaXQiOjgwfX1dLCJ3YXRlcm1hcmsiOnsibWF4RGVsYXkiOiIwcyJ9LCJvcmRlcmVkIjp7ImVuYWJsZWQiOnRydWV9fSwic3RhdHVzIjp7InBoYXNlIjoiIiwicmVwbGljYXMiOjAsImRlc2lyZWRSZXBsaWNhcyI6MCwibGFzdFNjYWxlZEF0IjpudWxsfX0=";
        let env_vars = [("NUMAFLOW_ISBSVC_JETSTREAM_URL", "localhost:4222")];
        let config = PipelineConfig::load(pipeline_cfg_base64.to_string(), env_vars).unwrap();

        assert!(config.ordered_processing_enabled);
        assert_eq!(config.from_vertex_config.len(), 2);

        let replica = config.replica;
        for from_vertex in &config.from_vertex_config {
            let streams = &from_vertex.reader_config.streams;
            // Exactly one partition per edge: this replica's.
            assert_eq!(
                streams.len(),
                1,
                "edge {} should read one stream",
                from_vertex.name
            );
            let stream = streams.first().unwrap();
            assert_eq!(stream.partition, replica);
            assert_eq!(
                stream.name,
                format!("default-jp-{}-z-{}", from_vertex.name, replica)
            );
        }

        // Both sides of the join, same partition index: x_i and y_i on one pod.
        let partitions: Vec<u16> = config
            .from_vertex_config
            .iter()
            .map(|f| f.reader_config.streams.first().unwrap().partition)
            .collect();
        assert_eq!(partitions, vec![replica, replica]);
    }
}
