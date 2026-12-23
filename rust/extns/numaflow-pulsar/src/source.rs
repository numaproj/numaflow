use std::collections::{BTreeMap, BTreeSet};
use std::{collections::HashMap, time::Duration};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use pulsar::Authentication;
use pulsar::{Consumer, ConsumerOptions, Pulsar, SubType, TokioExecutor, proto::MessageIdData};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio::{
    sync::{mpsc, oneshot},
    time,
};
use tokio_util::sync::CancellationToken;

use numaflow_shared::redacted_url::RedactedUrl;
use pulsar::consumer::DeadLetterPolicy;
use pulsar::error::ConsumerError;
use secrecy::ExposeSecret;
use tokio_stream::StreamExt;
use tracing::{info, warn};

use crate::{Error, PulsarAuth, Result, TlsConfig};

#[derive(Debug, Clone, PartialEq)]
pub struct PulsarDeadLetterPolicy {
    pub topic: String,
    pub max_redelivery: usize,
}

#[derive(Debug, Clone)]
pub struct PulsarSourceConfig {
    pub pulsar_server_addr: RedactedUrl,
    pub topic: String,
    pub consumer_name: String,
    pub subscription: String,
    pub max_unack: usize,
    pub dead_letter_policy: Option<PulsarDeadLetterPolicy>,
    pub auth: Option<PulsarAuth>,
    /// TLS configuration for connecting to a Pulsar broker.
    ///
    /// Only server-authentication (one-way TLS) is supported: `ca_cert` lets the
    /// client trust a custom/self-signed broker CA via
    /// `PulsarBuilder::with_certificate_chain`. Mutual TLS (presenting a client
    /// certificate) is intentionally not supported here because the underlying
    /// `pulsar` crate's `PulsarBuilder` does not currently expose a way to set a
    /// client certificate/key for the broker connection - see
    /// https://docs.rs/pulsar/latest/pulsar/struct.PulsarBuilder.html.
    ///
    /// `ca_cert`: PEM-encoded custom CA certificate chain used to authenticate the Pulsar
    /// broker's TLS certificate. Required when the broker presents a
    /// certificate that isn't trusted by the process's default trust store
    /// (e.g. a self-signed/internal CA).
    ///
    /// `insecure_skip_verify`: When true, skip TLS server verification entirely. Prefer setting
    /// `ca_cert` instead; this is only for testing against untrusted setups.
    pub tls: Option<TlsConfig>,
}

enum ConsumerActorMessage {
    Read {
        count: usize,
        timeout_at: Instant,
        respond_to: oneshot::Sender<Option<Result<Vec<PulsarMessage>>>>,
    },
    Ack {
        offsets: Vec<PulsarOffset>,
        respond_to: oneshot::Sender<Result<()>>,
    },
    Nack {
        offsets: Vec<PulsarOffset>,
        respond_to: oneshot::Sender<Result<()>>,
    },
    Pending {
        respond_to: oneshot::Sender<Option<usize>>,
    },
}

pub struct PulsarMessage {
    pub key: String,
    pub payload: Bytes,
    pub offset: PulsarOffset,
    pub event_time: DateTime<Utc>,
    pub headers: HashMap<String, String>,
}

/// Pulsar's canonical message identity; mirrors the Java client's
/// `BatchMessageIdImpl` (`ledgerId:entryId:partitionIndex:batchIndex`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PulsarOffset {
    pub ledger_id: u64,
    pub entry_id: u64,
    pub partition: i32,
    pub batch_index: i32,
}

impl From<&MessageIdData> for PulsarOffset {
    fn from(id: &MessageIdData) -> Self {
        Self {
            ledger_id: id.ledger_id,
            entry_id: id.entry_id,
            partition: id.partition.unwrap_or(-1),
            batch_index: id.batch_index.unwrap_or(-1),
        }
    }
}

impl std::fmt::Display for PulsarOffset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}:{}:{}:{}",
            self.ledger_id, self.entry_id, self.partition, self.batch_index
        )
    }
}

impl std::str::FromStr for PulsarOffset {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        let invalid = || {
            Error::Other(format!(
                "invalid Pulsar offset {s:?}, expected <ledger_id>:<entry_id>:<partition>:<batch_index>"
            ))
        };
        let parts: Vec<&str> = s.split(':').collect();
        let [ledger_id, entry_id, partition, batch_index] = parts.as_slice() else {
            return Err(invalid());
        };
        Ok(Self {
            ledger_id: ledger_id.parse().map_err(|_| invalid())?,
            entry_id: entry_id.parse().map_err(|_| invalid())?,
            partition: partition.parse().map_err(|_| invalid())?,
            batch_index: batch_index.parse().map_err(|_| invalid())?,
        })
    }
}

/// A message pending ack/nack: its physical topic and Pulsar's own id for it.
struct PendingMessage {
    topic: String,
    message_id: MessageIdData,
    batched: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct EntryKey {
    ledger_id: u64,
    entry_id: u64,
    partition: i32,
}

impl From<&PulsarOffset> for EntryKey {
    fn from(offset: &PulsarOffset) -> Self {
        Self {
            ledger_id: offset.ledger_id,
            entry_id: offset.entry_id,
            partition: offset.partition,
        }
    }
}

struct BatchEntry {
    settled: Vec<bool>,
    remaining: usize,
}

impl BatchEntry {
    fn is_settled(&self, offset: &PulsarOffset) -> Option<bool> {
        self.settled.get(offset.batch_index as usize).copied()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Settlement {
    Ack,
    Nack,
}

// pulsar-rs acks the whole batch on any ack, so we ack a batch only after all its messages are done.
#[derive(Default)]
struct PendingMessages {
    messages: BTreeMap<PulsarOffset, PendingMessage>,
    batches: HashMap<EntryKey, BatchEntry>,
    /// Read from a consumer that has since been replaced. The broker redelivers these to the
    /// new consumer, so their acks and nacks are dropped.
    stale: BTreeSet<PulsarOffset>,
}

impl PendingMessages {
    fn len(&self) -> usize {
        self.messages.len()
    }

    fn insert(
        &mut self,
        offset: PulsarOffset,
        mut message: PendingMessage,
        batch_size: Option<i32>,
    ) -> bool {
        if offset.batch_index >= 0
            && let Some(size) = batch_size.filter(|&size| size > 1)
        {
            let batch = self
                .batches
                .entry(EntryKey::from(&offset))
                .or_insert(BatchEntry {
                    settled: vec![false; size as usize],
                    remaining: size as usize,
                });
            if batch.is_settled(&offset) == Some(true) || self.messages.contains_key(&offset) {
                return false;
            }
            message.batched = true;
        } else if offset.batch_index >= 0 && batch_size.is_none() {
            warn!(%offset, "Pulsar message has a batch index but no batch size, treating it as unbatched");
        }
        self.messages.insert(offset, message);
        true
    }

    fn plan(
        &self,
        offset: &PulsarOffset,
        settlement: Settlement,
    ) -> Result<Option<(&PendingMessage, Settlement)>> {
        let Some(message) = self.messages.get(offset) else {
            return Err(Error::UnknownOffset(*offset));
        };
        let Some(batch) = self.batches.get(&EntryKey::from(offset)) else {
            if message.batched {
                return Ok(None);
            }
            return Ok(Some((message, settlement)));
        };
        match batch.is_settled(offset) {
            None => {
                warn!(%offset, batch_size = batch.settled.len(), "Pulsar batch index past the batch size, holding the ack");
                return Ok(None);
            }
            Some(true) => return Ok(None),
            Some(false) if settlement == Settlement::Ack && batch.remaining > 1 => {
                return Ok(None);
            }
            Some(false) => {}
        }
        Ok(Some((message, settlement)))
    }

    fn settle(&mut self, offset: &PulsarOffset, settlement: Settlement) {
        if self.messages.remove(offset).is_none() {
            return;
        }
        let key = EntryKey::from(offset);
        let Some(batch) = self.batches.get_mut(&key) else {
            return;
        };
        let Some(settled) = batch.settled.get_mut(offset.batch_index as usize) else {
            return;
        };
        if *settled || settlement == Settlement::Nack {
            return;
        }
        *settled = true;
        batch.remaining -= 1;
        if batch.remaining == 0 {
            self.batches.remove(&key);
            let first = PulsarOffset {
                ledger_id: key.ledger_id,
                entry_id: key.entry_id,
                partition: key.partition,
                batch_index: i32::MIN,
            };
            let last = PulsarOffset {
                batch_index: i32::MAX,
                ..first
            };
            let leftovers: Vec<_> = self
                .messages
                .range(first..=last)
                .map(|(offset, _)| *offset)
                .collect();
            for offset in leftovers {
                self.messages.remove(&offset);
            }
        }
    }

    /// Marks every pending message stale, when the consumer that read them is replaced. The
    /// broker redelivers whole batches to the new consumer, so their progress starts over.
    fn retire_all(&mut self) {
        self.stale
            .extend(std::mem::take(&mut self.messages).into_keys());
        self.batches.clear();
    }

    /// Drops a stale offset, reporting whether it was one.
    fn drop_stale(&mut self, offset: &PulsarOffset) -> bool {
        self.stale.remove(offset)
    }
}

/// Whether an error from the consumer's message stream means the consumer has given up its
/// subscription. The client resubscribes on its own when the broker closes the consumer; if
/// that fails, it puts the connection or lookup error on the stream once and then delivers
/// nothing more, while still looking alive. A per-message error (for example a payload it
/// cannot decode) leaves the subscription in place.
fn subscription_abandoned(e: &pulsar::Error) -> bool {
    matches!(
        e,
        pulsar::Error::Connection(_) | pulsar::Error::ServiceDiscovery(_)
    )
}

/// How long to wait after a failed consumer rebuild before trying again. Acks are retried
/// every 100 ms, so without it each retry would look the topic up on the broker again.
const REBUILD_RETRY_INTERVAL: Duration = Duration::from_secs(1);

/// How long reads and acks wait for a consumer rebuild before going on without it. The rebuild
/// keeps running, since the client retries a subscribe the broker is not ready for without limit.
const REBUILD_WAIT: Duration = Duration::from_secs(1);

/// Spaces out consumer rebuilds while they keep failing.
#[derive(Default)]
struct RebuildBackoff {
    last_failure: Option<Instant>,
}

impl RebuildBackoff {
    fn ready(&self, now: Instant) -> bool {
        self.last_failure
            .is_none_or(|failed_at| now.duration_since(failed_at) >= REBUILD_RETRY_INTERVAL)
    }

    fn failed(&mut self, now: Instant) {
        self.last_failure = Some(now);
    }

    fn succeeded(&mut self) {
        self.last_failure = None;
    }
}

type PulsarConsumer = Consumer<Vec<u8>, TokioExecutor>;

struct ConsumerReaderActor {
    // Kept to build a new consumer when the current one stops.
    pulsar: Pulsar<TokioExecutor>,
    config: PulsarSourceConfig,
    consumer: Consumer<Vec<u8>, TokioExecutor>,
    /// Number of topics (one per partition) the consumer subscribed to when it was built.
    partitions: usize,
    /// Set from the moment a consumer is found to have stopped until it has been replaced.
    needs_rebuild: bool,
    /// The replacement being built. It is never cancelled: dropping a connection attempt part
    /// way leaves the client waiting on it for good.
    building: Option<JoinHandle<Result<PulsarConsumer>>>,
    handler_rx: mpsc::Receiver<ConsumerActorMessage>,
    pending: PendingMessages,
    rebuild: RebuildBackoff,
    max_unack: usize,
    cancel_token: CancellationToken,
}

impl ConsumerReaderActor {
    async fn start(
        config: PulsarSourceConfig,
        handler_rx: mpsc::Receiver<ConsumerActorMessage>,
        cancel_token: CancellationToken,
    ) -> Result<()> {
        info!(
            addr = ?config.pulsar_server_addr,
            "Pulsar connection details"
        );

        // NOTE: `with_allow_insecure_connection()` has historically had no effect against
        // rustls (see https://github.com/streamnative/pulsar-rs/blob/715411cb365932c379d4b5d0a8fde2ac46c54055/src/connection.rs#L912),
        // so `tls.insecure_skip_verify` below is best-effort. To trust a self-signed/custom
        // CA, prefer `tls.ca_cert`, which uses `with_certificate_chain()` - this adds the
        // provided CA to the client's trust root rather than disabling verification, and is
        // confirmed to work as of the `pulsar` crate version pinned in Cargo.toml.
        let mut pulsar = Pulsar::builder(
            config.pulsar_server_addr.expose_url().as_str(),
            TokioExecutor,
        );
        if let Some(tls) = &config.tls {
            if let Some(ca_cert) = &tls.ca_cert {
                pulsar = pulsar.with_certificate_chain(ca_cert.expose_secret().as_bytes().to_vec());
            }
            if tls.insecure_skip_verify {
                pulsar = pulsar.with_allow_insecure_connection(true);
            }
        }
        match &config.auth {
            Some(PulsarAuth::JWT(token)) => {
                let auth_token = Authentication {
                    name: "token".into(),
                    data: token.expose_secret().into(),
                };
                pulsar = pulsar.with_auth(auth_token);
            }
            Some(PulsarAuth::HTTPBasic { username, password }) => {
                let auth_token = Authentication {
                    name: "basic".into(),
                    data: format!("{username}:{}", password.expose_secret()).into(),
                };
                pulsar = pulsar.with_auth(auth_token);
            }
            None => info!("No authentication mechanism specified for Pulsar"),
        }

        let pulsar: Pulsar<_> = pulsar
            .build()
            .await
            .map_err(|e| format!("Creating Pulsar client connection: {e:?}"))?;

        let consumer = Self::build_consumer(&pulsar, &config).await?;

        tokio::spawn(async move {
            let mut consumer_actor = ConsumerReaderActor {
                pulsar,
                max_unack: config.max_unack,
                config,
                partitions: consumer.topics().len(),
                consumer,
                needs_rebuild: false,
                building: None,
                handler_rx,
                pending: PendingMessages::default(),
                rebuild: RebuildBackoff::default(),
                cancel_token,
            };
            consumer_actor.run().await;
        });
        Ok(())
    }

    async fn build_consumer(
        pulsar: &Pulsar<TokioExecutor>,
        config: &PulsarSourceConfig,
    ) -> Result<Consumer<Vec<u8>, TokioExecutor>> {
        let mut builder = pulsar
            .consumer()
            .with_topic(&config.topic)
            .with_consumer_name(&config.consumer_name)
            .with_subscription_type(SubType::Shared)
            .with_subscription(&config.subscription)
            .with_options(ConsumerOptions::default().durable(true));

        if let Some(policy) = &config.dead_letter_policy {
            builder = builder.with_dead_letter_policy(DeadLetterPolicy {
                max_redeliver_count: policy.max_redelivery,
                dead_letter_topic: policy.topic.clone(),
            });
        }

        Ok(builder
            .build()
            .await
            .map_err(|e| format!("Creating a Pulsar consumer: {e:?}"))?)
    }

    /// Replaces a consumer whose task has stopped. Without this the source would retry its
    /// acks forever and never read again. The broker redelivers the old consumer's unacked
    /// messages to the new one, so they are marked stale.
    async fn replace_consumer(&mut self) -> Result<()> {
        self.needs_rebuild = true;
        if self.building.is_none() && !self.rebuild.ready(Instant::now()) {
            return Err(Error::Other(
                "Pulsar consumer stopped, waiting to create a new one".to_string(),
            ));
        }
        let building = self.building.get_or_insert_with(|| {
            warn!(
                pending = self.pending.len(),
                "Pulsar consumer stopped, creating a new one; its unacked messages will be redelivered"
            );
            let (pulsar, config) = (self.pulsar.clone(), self.config.clone());
            tokio::spawn(async move { Self::build_consumer(&pulsar, &config).await })
        });
        let Ok(joined) = time::timeout(REBUILD_WAIT, building).await else {
            return Err(Error::Other(
                "Still creating a new Pulsar consumer".to_string(),
            ));
        };
        self.building = None;
        let built = joined
            .unwrap_or_else(|e| Err(Error::Other(format!("Creating a Pulsar consumer: {e}"))));
        match built {
            Ok(consumer) => {
                self.partitions = consumer.topics().len();
                self.consumer = consumer;
                self.needs_rebuild = false;
                self.pending.retire_all();
                self.rebuild.succeeded();
                Ok(())
            }
            Err(e) => {
                self.rebuild.failed(Instant::now());
                Err(e)
            }
        }
    }

    /// Replaces a consumer that is still waiting for a replacement, or has lost partitions.
    ///
    /// A stopped consumer reports it only once, so a failed replacement has to be retried from
    /// here. On a partitioned topic the client drops a partition whose stream ends or fails
    /// without passing that on, and reading goes on from the others if replacing fails.
    async fn restore_consumer(&mut self) -> Result<()> {
        let remaining = self.consumer.topics().len();
        let lost_partitions = remaining < self.partitions;
        if !(self.needs_rebuild || lost_partitions)
            || (self.building.is_none() && !self.rebuild.ready(Instant::now()))
        {
            return Ok(());
        }
        match self.replace_consumer().await {
            Err(e) if lost_partitions && remaining > 0 => {
                warn!(
                    ?e,
                    remaining,
                    expected = self.partitions,
                    "Reading from the remaining Pulsar partitions"
                );
                Ok(())
            }
            result => result,
        }
    }

    async fn run(&mut self) {
        while let Some(msg) = self.handler_rx.recv().await {
            self.handle_message(msg).await;
        }
    }

    async fn handle_message(&mut self, msg: ConsumerActorMessage) {
        match msg {
            ConsumerActorMessage::Read {
                count,
                timeout_at,
                respond_to,
            } => {
                let messages = self.get_messages(count, timeout_at).await;
                let _ = respond_to.send(messages);
            }
            ConsumerActorMessage::Ack {
                offsets,
                respond_to,
            } => {
                let status = self.settle_messages(offsets, Settlement::Ack).await;
                let _ = respond_to.send(status);
            }
            ConsumerActorMessage::Nack {
                offsets,
                respond_to,
            } => {
                let status = self.settle_messages(offsets, Settlement::Nack).await;
                let _ = respond_to.send(status);
            }
            ConsumerActorMessage::Pending { respond_to } => {
                let _ = respond_to.send(self.pending_count().await);
            }
        }
    }

    async fn pending_count(&mut self) -> Option<usize> {
        match self.consumer.get_stats().await {
            Ok(stats) => stats
                .iter()
                .map(|s| s.msg_backlog.map(|n| n as usize))
                .sum(),
            Err(e) => {
                warn!(?e, "Fetching Pulsar consumer stats");
                None
            }
        }
    }

    async fn get_messages(
        &mut self,
        count: usize,
        timeout_at: Instant,
    ) -> Option<Result<Vec<PulsarMessage>>> {
        if self.cancel_token.is_cancelled() {
            return None;
        }

        if let Err(e) = self.restore_consumer().await {
            return Some(Err(e));
        }

        if self.pending.len() >= self.max_unack {
            return Some(Err(Error::AckPendingExceeded(self.pending.len())));
        }
        let mut messages = vec![];
        for _ in 0..count {
            let remaining_time = timeout_at - Instant::now();
            let Ok(msg) = time::timeout(remaining_time, self.consumer.try_next()).await else {
                return Some(Ok(messages));
            };
            let msg = match msg {
                Ok(Some(msg)) => msg,
                // The consumer's stream ends only when its task has stopped.
                Ok(None) => {
                    if let Err(e) = self.replace_consumer().await {
                        return Some(Err(e));
                    }
                    break;
                }
                Err(e) => {
                    tracing::error!(?e, "Fetching message from Pulsar");
                    if subscription_abandoned(&e) {
                        if let Err(e) = self.replace_consumer().await {
                            return Some(Err(e));
                        }
                        break;
                    }
                    let remaining_time = timeout_at - Instant::now();
                    if remaining_time.as_millis() >= 100 {
                        time::sleep(Duration::from_millis(50)).await; // FIXME: add error metrics. Also, respect the timeout
                        continue;
                    }
                    if !messages.is_empty() {
                        return Some(Ok(messages));
                    }
                    return Some(Err(Error::Pulsar(e)));
                }
            };
            let offset = PulsarOffset::from(msg.message_id());
            let publish_time = msg.metadata().publish_time;
            let event_time = msg
                .metadata()
                .event_time
                .and_then(|t| chrono::DateTime::from_timestamp_millis(t as i64))
                .or_else(|| chrono::DateTime::from_timestamp_millis(publish_time as i64))
                .unwrap_or_else(|| {
                    warn!(
                        event_time = msg.metadata().event_time,
                        publish_time, "Pulsar message has no valid timestamp, using current time"
                    );
                    Utc::now()
                });

            let headers = msg
                .metadata()
                .properties
                .iter()
                .map(|prop| (prop.key.clone(), prop.value.clone()))
                .collect();
            let key = msg.key().unwrap_or_else(|| "".to_string()); // FIXME: This is partition key. Identify the correct option. Also, there is a partition_key_b64_encoded boolean option in Pulsar metadata
            let message_id = msg.message_id().clone();

            // Physical topic (e.g. <topic>-partition-N) that ack/nack must route to.
            if !self.pending.insert(
                offset,
                PendingMessage {
                    topic: msg.topic,
                    message_id,
                    batched: false,
                },
                msg.message_id.batch_size,
            ) {
                continue;
            }

            messages.push(PulsarMessage {
                key,
                payload: msg.payload.data.into(),
                offset,
                event_time,
                headers,
            });

            // stop reading as soon as we hit max_unack
            if messages.len() >= self.max_unack {
                return Some(Ok(messages));
            }
        }
        Some(Ok(messages))
    }

    // TODO: Identify the longest continuous batch and use cumulative_ack_with_id() to ack them all.
    async fn settle_messages(
        &mut self,
        offsets: Vec<PulsarOffset>,
        settlement: Settlement,
    ) -> Result<()> {
        let verb = match settlement {
            Settlement::Ack => "ack",
            Settlement::Nack => "nack",
        };
        let total = offsets.len();
        let mut failed = Vec::new();
        for offset in offsets {
            let Ok(planned) = self.pending.plan(&offset, settlement) else {
                if !self.pending.drop_stale(&offset) {
                    warn!(%offset, "Received {verb} request for unknown offset");
                }
                continue;
            };
            if let Some((message, action)) = planned {
                let topic = &message.topic;
                let message_id = message.message_id.clone();
                let result = match action {
                    Settlement::Ack => self.consumer.ack_with_id(topic, message_id).await,
                    Settlement::Nack => self.consumer.nack_with_id(topic, message_id).await,
                };
                match result {
                    Ok(()) => {}
                    Err(ConsumerError::Closed) => {
                        self.replace_consumer().await?;
                        // Stale now along with the rest, so this one is dropped too.
                        self.pending.drop_stale(&offset);
                        continue;
                    }
                    Err(e) => {
                        failed.push(format!("{offset}: {e}"));
                        continue;
                    }
                }
            }
            self.pending.settle(&offset, settlement);
        }
        if failed.is_empty() {
            return Ok(());
        }
        Err(Error::Other(format!(
            "Failed to {verb} {} of {total} offsets: {}",
            failed.len(),
            failed.join("; ")
        )))
    }
}

#[derive(Clone)]
pub struct PulsarSource {
    batch_size: usize,
    /// timeout for each batch read request
    timeout: Duration,
    actor_tx: mpsc::Sender<ConsumerActorMessage>,
    vertex_replica: u16,
}

impl PulsarSource {
    pub async fn new(
        config: PulsarSourceConfig,
        batch_size: usize,
        timeout: Duration,
        vertex_replica: u16,
        cancel_token: CancellationToken,
    ) -> Result<Self> {
        let (tx, rx) = mpsc::channel(10);
        ConsumerReaderActor::start(config, rx, cancel_token).await?;
        Ok(Self {
            actor_tx: tx,
            batch_size,
            timeout,
            vertex_replica,
        })
    }
}

impl PulsarSource {
    pub async fn read_messages(&self) -> Option<Result<Vec<PulsarMessage>>> {
        let (tx, rx) = oneshot::channel();
        let msg = ConsumerActorMessage::Read {
            count: self.batch_size,
            timeout_at: Instant::now() + self.timeout,
            respond_to: tx,
        };
        let _ = self.actor_tx.send(msg).await;
        rx.await
            .map_err(Error::ActorTaskTerminated)
            .unwrap_or_else(|e| Some(Err(e)))
    }

    pub async fn ack_offsets(&self, offsets: Vec<PulsarOffset>) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        let _ = self
            .actor_tx
            .send(ConsumerActorMessage::Ack {
                offsets,
                respond_to: tx,
            })
            .await;
        rx.await.map_err(Error::ActorTaskTerminated)?
    }

    pub async fn nack_offsets(&self, offsets: Vec<PulsarOffset>) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        let _ = self
            .actor_tx
            .send(ConsumerActorMessage::Nack {
                offsets,
                respond_to: tx,
            })
            .await;
        rx.await.map_err(Error::ActorTaskTerminated)?
    }

    pub async fn pending_count(&self) -> Option<usize> {
        let (tx, rx) = oneshot::channel();
        let _ = self
            .actor_tx
            .send(ConsumerActorMessage::Pending { respond_to: tx })
            .await;
        rx.await.ok().flatten()
    }

    pub fn partitions_vec(&self) -> Vec<u16> {
        vec![self.vertex_replica]
    }
}

#[cfg(test)]
#[allow(clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn offset(entry_id: u64, batch_index: i32) -> PulsarOffset {
        PulsarOffset {
            ledger_id: 7,
            entry_id,
            partition: -1,
            batch_index,
        }
    }

    fn message(offset: &PulsarOffset) -> PendingMessage {
        PendingMessage {
            topic: "persistent://public/default/topic".into(),
            message_id: MessageIdData {
                ledger_id: offset.ledger_id,
                entry_id: offset.entry_id,
                batch_index: (offset.batch_index >= 0).then_some(offset.batch_index),
                ..Default::default()
            },
            batched: false,
        }
    }

    fn insert_batch(pending: &mut PendingMessages, entry_id: u64, size: i32) -> Vec<PulsarOffset> {
        (0..size)
            .map(|i| {
                let offset = offset(entry_id, i);
                pending.insert(offset, message(&offset), Some(size));
                offset
            })
            .collect()
    }

    fn planned(
        pending: &PendingMessages,
        offset: &PulsarOffset,
        s: Settlement,
    ) -> Option<Settlement> {
        pending
            .plan(offset, s)
            .expect("offset is pending")
            .map(|(_, action)| action)
    }

    #[test]
    fn unbatched_message_is_sent_immediately() {
        let mut pending = PendingMessages::default();
        let offset = offset(1, -1);
        pending.insert(offset, message(&offset), None);

        assert_eq!(
            planned(&pending, &offset, Settlement::Ack),
            Some(Settlement::Ack)
        );
        assert_eq!(
            planned(&pending, &offset, Settlement::Nack),
            Some(Settlement::Nack)
        );

        pending.settle(&offset, Settlement::Ack);
        assert_eq!(pending.len(), 0);
        assert!(pending.batches.is_empty());
    }

    #[test]
    fn batch_of_one_is_sent_immediately() {
        let mut pending = PendingMessages::default();
        let offsets = insert_batch(&mut pending, 1, 1);

        assert_eq!(
            planned(&pending, &offsets[0], Settlement::Ack),
            Some(Settlement::Ack)
        );
        assert!(pending.batches.is_empty());
    }

    #[test]
    fn batch_is_acked_once_every_message_is_acked() {
        let mut pending = PendingMessages::default();
        let offsets = insert_batch(&mut pending, 1, 3);

        for offset in [&offsets[2], &offsets[0]] {
            assert_eq!(planned(&pending, offset, Settlement::Ack), None);
            pending.settle(offset, Settlement::Ack);
        }
        assert_eq!(pending.len(), 1);

        assert_eq!(
            planned(&pending, &offsets[1], Settlement::Ack),
            Some(Settlement::Ack)
        );
        pending.settle(&offsets[1], Settlement::Ack);
        assert_eq!(pending.len(), 0);
        assert!(pending.batches.is_empty());
    }

    #[test]
    fn nack_is_sent_right_away_and_batch_waits_for_redelivery() {
        let mut pending = PendingMessages::default();
        let offsets = insert_batch(&mut pending, 1, 3);

        assert_eq!(
            planned(&pending, &offsets[0], Settlement::Nack),
            Some(Settlement::Nack)
        );
        pending.settle(&offsets[0], Settlement::Nack);
        for offset in [&offsets[1], &offsets[2]] {
            assert_eq!(planned(&pending, offset, Settlement::Ack), None);
            pending.settle(offset, Settlement::Ack);
        }
        assert_eq!(pending.len(), 0);
        assert_eq!(pending.batches.len(), 1);

        for offset in &offsets {
            pending.insert(*offset, message(offset), Some(3));
        }
        assert_eq!(pending.len(), 1);
        assert_eq!(
            planned(&pending, &offsets[0], Settlement::Ack),
            Some(Settlement::Ack)
        );
        pending.settle(&offsets[0], Settlement::Ack);
        assert!(pending.batches.is_empty());
    }

    #[test]
    fn batches_in_different_entries_are_independent() {
        let mut pending = PendingMessages::default();
        let first = insert_batch(&mut pending, 1, 2);
        let second = insert_batch(&mut pending, 2, 2);

        pending.settle(&first[0], Settlement::Ack);
        assert_eq!(planned(&pending, &second[0], Settlement::Ack), None);
        assert_eq!(
            planned(&pending, &first[1], Settlement::Ack),
            Some(Settlement::Ack)
        );
    }

    #[test]
    fn plan_does_not_change_state() {
        let mut pending = PendingMessages::default();
        let offsets = insert_batch(&mut pending, 1, 2);
        pending.settle(&offsets[0], Settlement::Ack);

        assert_eq!(
            planned(&pending, &offsets[1], Settlement::Ack),
            Some(Settlement::Ack)
        );
        assert_eq!(
            planned(&pending, &offsets[1], Settlement::Ack),
            Some(Settlement::Ack)
        );
        assert_eq!(pending.len(), 1);
    }

    #[test]
    fn redelivered_copy_does_not_reset_batch() {
        let mut pending = PendingMessages::default();
        let offsets = insert_batch(&mut pending, 1, 2);

        assert!(!pending.insert(offsets[0], message(&offsets[0]), Some(2)));
        pending.settle(&offsets[0], Settlement::Ack);

        assert_eq!(
            planned(&pending, &offsets[1], Settlement::Ack),
            Some(Settlement::Ack)
        );
    }

    #[test]
    fn redelivered_copy_of_settled_message_is_skipped() {
        let mut pending = PendingMessages::default();
        let offsets = insert_batch(&mut pending, 1, 4);
        pending.settle(&offsets[0], Settlement::Ack);

        assert!(!pending.insert(offsets[0], message(&offsets[0]), Some(4)));
        assert_eq!(pending.len(), 3);
        for offset in [&offsets[1], &offsets[2]] {
            assert_eq!(planned(&pending, offset, Settlement::Ack), None);
            pending.settle(offset, Settlement::Ack);
        }

        assert_eq!(
            planned(&pending, &offsets[3], Settlement::Ack),
            Some(Settlement::Ack)
        );
        pending.settle(&offsets[3], Settlement::Ack);
        assert!(pending.batches.is_empty());
        assert_eq!(pending.len(), 0);
    }

    #[test]
    fn redelivered_copy_of_nacked_message_is_read_again() {
        let mut pending = PendingMessages::default();
        let offsets = insert_batch(&mut pending, 1, 2);
        pending.settle(&offsets[0], Settlement::Ack);

        assert!(!pending.insert(offsets[0], message(&offsets[0]), Some(2)));
        assert!(!pending.insert(offsets[1], message(&offsets[1]), Some(2)));

        assert_eq!(
            planned(&pending, &offsets[1], Settlement::Nack),
            Some(Settlement::Nack)
        );
        pending.settle(&offsets[1], Settlement::Nack);
        assert_eq!(pending.batches.len(), 1);
        assert_eq!(pending.len(), 0);

        assert!(!pending.insert(offsets[0], message(&offsets[0]), Some(2)));
        assert!(pending.insert(offsets[1], message(&offsets[1]), Some(2)));
        assert_eq!(
            planned(&pending, &offsets[1], Settlement::Ack),
            Some(Settlement::Ack)
        );
        pending.settle(&offsets[1], Settlement::Ack);
        assert!(pending.batches.is_empty());
    }

    #[test]
    fn batched_message_without_batch_entry_is_not_sent() {
        let mut pending = PendingMessages::default();
        let offsets = insert_batch(&mut pending, 1, 2);
        pending.batches.clear();

        assert_eq!(planned(&pending, &offsets[0], Settlement::Ack), None);
        pending.settle(&offsets[0], Settlement::Ack);
        assert_eq!(pending.len(), 1);
    }

    #[test]
    fn completed_batch_drops_leftover_copies() {
        let mut pending = PendingMessages::default();
        let offsets = insert_batch(&mut pending, 1, 2);
        let other = insert_batch(&mut pending, 2, 2);
        pending.settle(&offsets[0], Settlement::Ack);
        pending.messages.insert(offsets[0], message(&offsets[0]));

        pending.settle(&offsets[1], Settlement::Ack);
        assert!(!pending.messages.contains_key(&offsets[0]));
        assert_eq!(pending.len(), 2);
        assert!(other.iter().all(|o| pending.messages.contains_key(o)));
    }

    #[test]
    fn batch_index_past_batch_size_is_not_sent() {
        let mut pending = PendingMessages::default();
        let offsets = insert_batch(&mut pending, 1, 2);
        let past = offset(1, 5);
        pending.insert(past, message(&past), Some(2));

        assert_eq!(planned(&pending, &past, Settlement::Ack), None);
        pending.settle(&past, Settlement::Ack);
        assert_eq!(planned(&pending, &offsets[0], Settlement::Ack), None);
    }

    #[test]
    fn only_resubscribe_failures_abandon_the_subscription() {
        use pulsar::error::{ConnectionError, ServiceDiscoveryError};

        assert!(subscription_abandoned(&pulsar::Error::Connection(
            ConnectionError::Disconnected
        )));
        assert!(subscription_abandoned(&pulsar::Error::ServiceDiscovery(
            ServiceDiscoveryError::NotFound
        )));
        assert!(!subscription_abandoned(&pulsar::Error::Consumer(
            ConsumerError::MissingPayload("no payload".to_string())
        )));
    }

    #[test]
    fn rebuilds_wait_after_a_failure_until_the_interval_passes() {
        let mut backoff = RebuildBackoff::default();
        let start = Instant::now();
        assert!(backoff.ready(start));

        backoff.failed(start);
        assert!(!backoff.ready(start + Duration::from_millis(100)));
        assert!(backoff.ready(start + REBUILD_RETRY_INTERVAL));

        backoff.failed(start + REBUILD_RETRY_INTERVAL);
        backoff.succeeded();
        assert!(backoff.ready(start + REBUILD_RETRY_INTERVAL));
    }

    #[test]
    fn retired_messages_are_dropped_once_and_free_the_unack_budget() {
        let mut pending = PendingMessages::default();
        let (a, b, c) = (offset(1, -1), offset(2, -1), offset(3, -1));
        pending.insert(a, message(&a), None);
        pending.insert(b, message(&b), None);

        pending.retire_all();
        assert_eq!(pending.len(), 0);

        // A message read by the new consumer is pending alongside the stale ones.
        pending.insert(c, message(&c), None);
        assert_eq!(pending.len(), 1);

        assert!(pending.plan(&a, Settlement::Ack).is_err());
        assert!(pending.drop_stale(&a));
        assert!(!pending.drop_stale(&a));
        assert!(pending.drop_stale(&b));
        assert_eq!(
            planned(&pending, &c, Settlement::Ack),
            Some(Settlement::Ack)
        );
    }

    #[test]
    fn retiring_a_batch_lets_the_redelivered_copy_start_over() {
        let mut pending = PendingMessages::default();
        let first = insert_batch(&mut pending, 1, 2);
        pending.settle(&first[0], Settlement::Ack);

        pending.retire_all();
        assert_eq!(pending.len(), 0);

        // The new consumer reads the whole entry again, including the message acked before.
        let again = insert_batch(&mut pending, 1, 2);
        assert_eq!(pending.len(), 2);
        assert_eq!(planned(&pending, &again[0], Settlement::Ack), None);
        pending.settle(&again[0], Settlement::Ack);
        assert_eq!(
            planned(&pending, &again[1], Settlement::Ack),
            Some(Settlement::Ack)
        );
    }

    #[test]
    fn unknown_offset_is_an_error() {
        let pending = PendingMessages::default();
        let result = pending.plan(&offset(1, 0), Settlement::Ack);
        assert!(matches!(result, Err(Error::UnknownOffset(_))));
    }

    #[cfg(feature = "pulsar-tests")]
    #[tokio::test]
    async fn test_retry_skips_already_settled_offsets() {
        let id = uuid::Uuid::new_v4().simple();
        let topic = format!("persistent://public/default/pulsar_source_{id}");
        let source = PulsarSource::new(
            PulsarSourceConfig {
                pulsar_server_addr: numaflow_shared::redacted_url::RedactedUrl::parse(
                    "pulsar://localhost:6650",
                )
                .unwrap(),
                topic: topic.clone(),
                consumer_name: "test".into(),
                subscription: format!("source_subscription_{id}"),
                max_unack: 100,
                dead_letter_policy: None,
                auth: None,
                tls: None,
            },
            10,
            Duration::from_millis(500),
            0,
            CancellationToken::new(),
        )
        .await
        .unwrap();

        let client = Pulsar::builder("pulsar://localhost:6650", TokioExecutor)
            .build()
            .await
            .unwrap();
        let mut producer = client.producer().with_topic(&topic).build().await.unwrap();
        for i in 0..4 {
            producer
                .send_non_blocking(format!("message {i}"))
                .await
                .unwrap()
                .await
                .unwrap();
        }

        let mut offsets = Vec::new();
        for _ in 0..20 {
            if offsets.len() == 4 {
                break;
            }
            let batch = source.read_messages().await.unwrap().unwrap();
            offsets.extend(batch.into_iter().map(|m| m.offset));
        }
        let [a, b, c, d] = offsets.as_slice() else {
            panic!("expected 4 offsets, got {}", offsets.len());
        };

        source.ack_offsets(vec![*a]).await.unwrap();
        source.ack_offsets(vec![*a, *b]).await.unwrap();
        source.nack_offsets(vec![*c]).await.unwrap();
        source.nack_offsets(vec![*c, *d]).await.unwrap();
    }

    #[cfg(feature = "pulsar-tests")]
    #[tokio::test]
    async fn test_invalid_event_time_does_not_block_batch() {
        let id = uuid::Uuid::new_v4().simple();
        let topic = format!("persistent://public/default/pulsar_source_{id}");
        let config = PulsarSourceConfig {
            pulsar_server_addr: numaflow_shared::redacted_url::RedactedUrl::parse(
                "pulsar://localhost:6650",
            )
            .unwrap(),
            topic: topic.clone(),
            consumer_name: "test".into(),
            subscription: format!("source_subscription_{id}"),
            max_unack: 100,
            dead_letter_policy: None,
            auth: None,
            tls: None,
        };
        let new_source = || {
            PulsarSource::new(
                config.clone(),
                10,
                Duration::from_millis(500),
                0,
                CancellationToken::new(),
            )
        };
        let source = new_source().await.unwrap();

        let client = Pulsar::builder("pulsar://localhost:6650", TokioExecutor)
            .build()
            .await
            .unwrap();
        let mut producer = client
            .producer()
            .with_topic(&topic)
            .with_options(pulsar::producer::ProducerOptions {
                batch_size: Some(3),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let mut receipts = Vec::new();
        for i in 0..3u64 {
            let event_time = if i == 1 {
                9_000_000_000_000_000
            } else {
                1_700_000_000_000
            };
            let msg = pulsar::producer::Message {
                payload: format!("message {i}").into_bytes(),
                event_time: Some(event_time),
                ..Default::default()
            };
            receipts.push(producer.send_non_blocking(msg).await.unwrap());
        }
        for receipt in receipts {
            receipt.await.unwrap();
        }

        let mut read = Vec::new();
        for _ in 0..6 {
            read.extend(source.read_messages().await.unwrap().unwrap());
        }
        assert_eq!(read.len(), 3);
        assert_eq!(
            read.iter()
                .map(|m| m.offset.batch_index)
                .collect::<Vec<_>>(),
            vec![0, 1, 2]
        );

        source
            .ack_offsets(read.iter().map(|m| m.offset).collect())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        drop(source);
        tokio::time::sleep(Duration::from_secs(2)).await;

        let source = new_source().await.unwrap();
        let mut redelivered = Vec::new();
        for _ in 0..6 {
            redelivered.extend(source.read_messages().await.unwrap().unwrap());
        }
        assert_eq!(redelivered.len(), 0);
    }

    #[cfg(feature = "pulsar-tests")]
    #[tokio::test]
    async fn test_redelivered_copies_do_not_ack_a_nacked_batch() {
        use std::io::{Read, Write};
        let id = uuid::Uuid::new_v4().simple();
        let name = format!("pulsar_source_{id}");
        let topic = format!("persistent://public/default/{name}");
        let config = PulsarSourceConfig {
            pulsar_server_addr: numaflow_shared::redacted_url::RedactedUrl::parse(
                "pulsar://localhost:6650",
            )
            .unwrap(),
            topic: topic.clone(),
            consumer_name: "test".into(),
            subscription: format!("source_subscription_{id}"),
            max_unack: 100,
            dead_letter_policy: None,
            auth: None,
            tls: None,
        };
        let new_source = || {
            PulsarSource::new(
                config.clone(),
                10,
                Duration::from_millis(500),
                0,
                CancellationToken::new(),
            )
        };
        let source = new_source().await.unwrap();

        let client = Pulsar::builder("pulsar://localhost:6650", TokioExecutor)
            .build()
            .await
            .unwrap();
        let mut producer = client
            .producer()
            .with_topic(&topic)
            .with_options(pulsar::producer::ProducerOptions {
                batch_size: Some(3),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let mut receipts = Vec::new();
        for i in 0..3 {
            receipts.push(
                producer
                    .send_non_blocking(format!("message {i}"))
                    .await
                    .unwrap(),
            );
        }
        for receipt in receipts {
            receipt.await.unwrap();
        }

        let mut offsets = Vec::new();
        for _ in 0..6 {
            let batch = source.read_messages().await.unwrap().unwrap();
            offsets.extend(batch.into_iter().map(|m| m.offset));
        }
        assert_eq!(offsets.len(), 3);
        source.ack_offsets(vec![offsets[0]]).await.unwrap();

        let mut admin = std::net::TcpStream::connect("localhost:8080").unwrap();
        write!(
            admin,
            "PUT /admin/v2/persistent/public/default/{name}/unload HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut response = String::new();
        admin.read_to_string(&mut response).unwrap();
        assert!(response.starts_with("HTTP/1.1 204"), "{response}");
        tokio::time::sleep(Duration::from_secs(3)).await;

        let mut marker_producer = client.producer().with_topic(&topic).build().await.unwrap();
        marker_producer
            .send_non_blocking("marker".to_string())
            .await
            .unwrap()
            .await
            .unwrap();

        let mut read_after_unload = Vec::new();
        for _ in 0..20 {
            let batch = source.read_messages().await.unwrap().unwrap();
            read_after_unload.extend(batch.into_iter().map(|m| m.offset));
            if read_after_unload
                .iter()
                .any(|o| EntryKey::from(o) != EntryKey::from(&offsets[0]))
            {
                break;
            }
        }
        let (copies, marker): (Vec<_>, Vec<_>) = read_after_unload
            .into_iter()
            .partition(|o| EntryKey::from(o) == EntryKey::from(&offsets[0]));
        assert_eq!(marker.len(), 1);
        assert_eq!(copies.len(), 0);

        source.nack_offsets(vec![offsets[1]]).await.unwrap();
        source.ack_offsets(vec![offsets[2]]).await.unwrap();
        source.ack_offsets(marker).await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        drop(source);
        tokio::time::sleep(Duration::from_secs(2)).await;

        let source = new_source().await.unwrap();
        let mut redelivered = Vec::new();
        for _ in 0..6 {
            redelivered.extend(source.read_messages().await.unwrap().unwrap());
        }
        assert_eq!(redelivered.len(), 3);
    }

    #[cfg(feature = "pulsar-tests")]
    #[tokio::test]
    async fn test_nack_in_batch_is_redelivered_before_siblings_settle() {
        let id = uuid::Uuid::new_v4().simple();
        let topic = format!("persistent://public/default/pulsar_source_{id}");
        let config = PulsarSourceConfig {
            pulsar_server_addr: numaflow_shared::redacted_url::RedactedUrl::parse(
                "pulsar://localhost:6650",
            )
            .unwrap(),
            topic: topic.clone(),
            consumer_name: "test".into(),
            subscription: format!("source_subscription_{id}"),
            max_unack: 100,
            dead_letter_policy: None,
            auth: None,
            tls: None,
        };
        let new_source = || {
            PulsarSource::new(
                config.clone(),
                10,
                Duration::from_millis(500),
                0,
                CancellationToken::new(),
            )
        };
        let source = new_source().await.unwrap();

        let client = Pulsar::builder("pulsar://localhost:6650", TokioExecutor)
            .build()
            .await
            .unwrap();
        let mut producer = client
            .producer()
            .with_topic(&topic)
            .with_options(pulsar::producer::ProducerOptions {
                batch_size: Some(3),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let mut receipts = Vec::new();
        for i in 0..3 {
            receipts.push(
                producer
                    .send_non_blocking(format!("message {i}"))
                    .await
                    .unwrap(),
            );
        }
        for receipt in receipts {
            receipt.await.unwrap();
        }

        let mut offsets = Vec::new();
        for _ in 0..6 {
            let batch = source.read_messages().await.unwrap().unwrap();
            offsets.extend(batch.into_iter().map(|m| m.offset));
        }
        assert_eq!(offsets.len(), 3);

        source.nack_offsets(vec![offsets[1]]).await.unwrap();
        let mut again = Vec::new();
        for _ in 0..20 {
            let batch = source.read_messages().await.unwrap().unwrap();
            again.extend(batch.into_iter().map(|m| m.offset));
            if !again.is_empty() {
                break;
            }
        }
        assert_eq!(again, vec![offsets[1]]);

        source
            .ack_offsets(vec![offsets[0], offsets[2], again[0]])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        drop(source);
        tokio::time::sleep(Duration::from_secs(2)).await;

        let source = new_source().await.unwrap();
        let mut redelivered = Vec::new();
        for _ in 0..6 {
            redelivered.extend(source.read_messages().await.unwrap().unwrap());
        }
        assert_eq!(redelivered.len(), 0);
    }

    /// Calls the broker's admin API and returns once it has answered with success.
    #[cfg(feature = "pulsar-tests")]
    fn admin(method: &str, path: &str, body: &str) {
        use std::io::{Read, Write};
        let mut admin = std::net::TcpStream::connect("localhost:8080").unwrap();
        write!(
            admin,
            "{method} /admin/v2/{path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        let mut response = String::new();
        admin.read_to_string(&mut response).unwrap();
        assert!(
            response.starts_with("HTTP/1.1 204"),
            "{method} {path}: {response}"
        );
    }

    /// Reads until each of the partitions has delivered a message sent after this was called.
    #[cfg(feature = "pulsar-tests")]
    async fn assert_partitions_are_read(source: &PulsarSource, topic: &str, partitions: &[usize]) {
        // A new client each time, since a deleted partition stops the old one's producer.
        let client = Pulsar::builder("pulsar://localhost:6650", TokioExecutor)
            .build()
            .await
            .unwrap();
        let id = uuid::Uuid::new_v4();
        let mut missing = partitions.to_vec();
        let deadline = Instant::now() + Duration::from_secs(30);
        while !missing.is_empty() {
            assert!(
                Instant::now() < deadline,
                "partitions {missing:?} of {partitions:?} are not read"
            );
            // Keep sending: a recreated partition only delivers what is sent after the source
            // has subscribed to it again.
            for partition in &missing {
                client
                    .send(
                        format!("{topic}-partition-{partition}"),
                        format!("{id} {partition}"),
                    )
                    .await
                    .unwrap()
                    .await
                    .unwrap();
            }
            // Reads can fail while the consumer is being replaced.
            let Some(Ok(batch)) = source.read_messages().await else {
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            };
            missing.retain(|partition| {
                let payload = format!("{id} {partition}");
                !batch.iter().any(|m| m.payload == payload.as_bytes())
            });
            let offsets = batch.into_iter().map(|m| m.offset).collect();
            source.ack_offsets(offsets).await.unwrap();
        }
    }

    #[cfg(feature = "pulsar-tests")]
    #[tokio::test]
    async fn test_recreated_partition_is_read_again() {
        let id = uuid::Uuid::new_v4().simple();
        // The broker must not create the deleted partition again when the client resubscribes.
        let namespace = format!("public/pulsar_source_{id}");
        admin("PUT", &format!("namespaces/{namespace}"), "{}");
        admin(
            "POST",
            &format!("namespaces/{namespace}/autoTopicCreation"),
            r#"{"allowAutoTopicCreation":false}"#,
        );
        admin(
            "PUT",
            &format!("persistent/{namespace}/topic/partitions"),
            "3",
        );
        let topic = format!("persistent://{namespace}/topic");
        let source = PulsarSource::new(
            PulsarSourceConfig {
                pulsar_server_addr: numaflow_shared::redacted_url::RedactedUrl::parse(
                    "pulsar://localhost:6650",
                )
                .unwrap(),
                topic: topic.clone(),
                consumer_name: "test".into(),
                subscription: "source_subscription".into(),
                max_unack: 100,
                dead_letter_policy: None,
                auth: None,
                tls: None,
            },
            10,
            Duration::from_millis(500),
            0,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_partitions_are_read(&source, &topic, &[0, 1, 2]).await;

        let partition = format!("persistent/{namespace}/topic-partition-1");
        admin("DELETE", &format!("{partition}?force=true"), "");
        // Long enough for the client to give up on the partition.
        for _ in 0..10 {
            let _ = source.read_messages().await;
        }
        assert_partitions_are_read(&source, &topic, &[0, 2]).await;

        admin("PUT", &partition, "");
        assert_partitions_are_read(&source, &topic, &[0, 1, 2]).await;
    }
}
