use numaflow_sqs::{
    SQS_METADATA_KEY, SQS_SINK_QUEUE_NAMES_KEY,
    sink::{SqsSink, SqsSinkMessage},
};
use std::collections::HashMap;

use crate::error;
use crate::error::Error;
use crate::message::Message;
use crate::metrics::sqs_metrics;
use crate::sinker::sink::{ResponseFromSink, ResponseStatusFromSink, Sink};

impl TryFrom<Message> for SqsSinkMessage {
    type Error = error::Error;

    fn try_from(msg: Message) -> crate::Result<Self> {
        let id = msg.id.to_string();
        let mut headers = (*msg.headers).clone();

        if let Some(metadata) = &msg.metadata
            && let Some(sqs_meta) = metadata.user_metadata.get(SQS_METADATA_KEY)
        {
            for (k, v) in &sqs_meta.key_value {
                match String::from_utf8(v.to_vec()) {
                    Ok(val_str) => {
                        headers.insert(k.clone(), val_str);
                    }
                    Err(_) => {
                        tracing::warn!(
                            key = %k,
                            "Skipping SQS metadata key: value is not valid UTF-8"
                        );
                    }
                }
            }
        }

        let destination = msg
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.user_metadata.get(SQS_METADATA_KEY))
            .and_then(|sqs_meta| sqs_meta.key_value.get(SQS_SINK_QUEUE_NAMES_KEY))
            .cloned();

        Ok(SqsSinkMessage {
            id,
            message_body: msg.value,
            headers,
            destination,
        })
    }
}

impl From<numaflow_sqs::SqsSinkError> for Error {
    fn from(value: numaflow_sqs::SqsSinkError) -> Self {
        match value {
            numaflow_sqs::SqsSinkError::Error(numaflow_sqs::Error::Sqs(e)) => {
                Error::Sink(e.to_string())
            }
            numaflow_sqs::SqsSinkError::Error(numaflow_sqs::Error::ActorTaskTerminated(_)) => {
                Error::ActorPatternRecv(value.to_string())
            }
            numaflow_sqs::SqsSinkError::Error(numaflow_sqs::Error::InvalidConfig(e)) => {
                Error::Sink(e)
            }
            numaflow_sqs::SqsSinkError::Error(numaflow_sqs::Error::Other(e)) => Error::Sink(e),
        }
    }
}

fn queue_labels(queue_name: &str) -> Vec<(String, String)> {
    vec![("queue_name".to_string(), queue_name.to_string())]
}

impl Sink for SqsSink {
    async fn sink(&mut self, messages: Vec<Message>) -> error::Result<Vec<ResponseFromSink>> {
        let mut result = Vec::with_capacity(messages.len());

        let sqs_messages: Vec<SqsSinkMessage> = messages
            .iter()
            .map(|msg| SqsSinkMessage::try_from(msg.clone()))
            .collect::<Result<Vec<_>, _>>()?;

        // Kept to attribute failures, as sending consumes the messages.
        let destinations: Vec<_> = sqs_messages
            .iter()
            .map(|msg| msg.destination.clone())
            .collect();

        let output = match self.sink_messages(sqs_messages).await {
            Ok(output) => output,
            Err(e) => {
                for destination in &destinations {
                    if let Ok(queue_name) = self.destination_for(destination.as_ref()) {
                        sqs_metrics()
                            .producer
                            .publish_failure
                            .get_or_create(&queue_labels(queue_name))
                            .inc();
                    }
                }
                return Err(Error::from(e));
            }
        };

        for (queue_name, latency) in output.publish_latencies {
            sqs_metrics()
                .producer
                .publish_latency
                .get_or_create(&queue_labels(queue_name))
                .observe(latency.as_micros() as f64);
        }

        // (success, failure) per queue
        let mut counts: HashMap<&str, (u64, u64)> = HashMap::new();

        for sqs_response in output.responses {
            let status = match sqs_response.status {
                Ok(_) => ResponseStatusFromSink::Success,
                Err(err) => ResponseStatusFromSink::Failed(err.to_string()),
            };
            if let Some(queue_name) = sqs_response.queue_name {
                let (success, failure) = counts.entry(queue_name).or_default();
                match status {
                    ResponseStatusFromSink::Success => *success += 1,
                    _ => *failure += 1,
                }
            }
            result.push(ResponseFromSink {
                id: sqs_response.id,
                status,
            });
        }

        for (queue_name, (success, failure)) in counts {
            let labels = queue_labels(queue_name);
            sqs_metrics()
                .producer
                .publish_success
                .get_or_create(&labels)
                .inc_by(success);
            sqs_metrics()
                .producer
                .publish_failure
                .get_or_create(&labels)
                .inc_by(failure);
        }

        Ok(result)
    }
}

#[cfg(test)]
mod unit_tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use crate::message::{Message, MessageID, Offset, StringOffset};
    use crate::metadata::{KeyValueGroup, Metadata};
    use aws_sdk_sqs::config::{BehaviorVersion, Credentials, Region};
    use aws_sdk_sqs::operation::get_queue_url::GetQueueUrlOutput;
    use aws_sdk_sqs::operation::send_message_batch::{
        SendMessageBatchError, SendMessageBatchOutput,
    };
    use aws_sdk_sqs::types::SendMessageBatchResultEntry;
    use aws_smithy_mocks::{MockResponseInterceptor, Rule, RuleMode, mock};
    use bytes::Bytes;
    use chrono::Utc;
    use numaflow_sqs::SQS_METADATA_KEY;
    use numaflow_sqs::sink::{
        SqsSink, SqsSinkBuilder, SqsSinkConfig, SqsSinkMessage, SqsSinkQueues,
    };

    use crate::metrics::sqs_metrics;
    use crate::sinker::sink::{ResponseStatusFromSink, Sink};

    #[test]
    fn test_message_to_sqs_sink_message_with_headers_only() {
        let mut headers = HashMap::new();
        headers.insert("SentTimestamp".to_string(), "1677112427387".to_string());
        headers.insert("MessageGroupId".to_string(), "group-1".to_string());

        let msg = Message {
            typ: Default::default(),
            keys: Arc::from(vec!["key".to_string()]),
            tags: None,
            value: Bytes::from("test payload"),
            offset: Offset::String(StringOffset::new("offset".to_string(), 0)),
            event_time: Utc::now(),
            watermark: None,
            id: MessageID {
                vertex_name: "test".to_string().into(),
                offset: "offset".to_string().into(),
                index: 0,
            },
            headers: Arc::new(headers.clone()),
            metadata: None,
            is_late: false,
            nack_options: None,
        };

        let sink_msg: SqsSinkMessage = msg.try_into().unwrap();

        assert_eq!(
            sink_msg.headers.get("SentTimestamp"),
            Some(&"1677112427387".to_string())
        );
        assert_eq!(
            sink_msg.headers.get("MessageGroupId"),
            Some(&"group-1".to_string())
        );
        assert_eq!(sink_msg.message_body, Bytes::from("test payload"));
    }

    #[test]
    fn test_message_to_sqs_sink_message_with_metadata_merge() {
        let mut headers = HashMap::new();
        headers.insert("SentTimestamp".to_string(), "1677112427387".to_string());

        let mut sqs_custom = HashMap::new();
        sqs_custom.insert("MessageGroupId".to_string(), Bytes::from("fifo-group-1"));
        sqs_custom.insert(
            "MessageDeduplicationId".to_string(),
            Bytes::from("dedup-123"),
        );
        sqs_custom.insert("trace_id".to_string(), Bytes::from("trace-abc"));

        let mut user_metadata = HashMap::new();
        user_metadata.insert(
            SQS_METADATA_KEY.to_string(),
            KeyValueGroup {
                key_value: sqs_custom,
            },
        );

        let metadata = Metadata {
            previous_vertex: "".to_string(),
            sys_metadata: HashMap::new(),
            user_metadata,
        };

        let msg = Message {
            typ: Default::default(),
            keys: Arc::from(vec!["key".to_string()]),
            tags: None,
            value: Bytes::from("test payload"),
            offset: Offset::String(StringOffset::new("offset".to_string(), 0)),
            event_time: Utc::now(),
            watermark: None,
            id: MessageID {
                vertex_name: "test".to_string().into(),
                offset: "offset".to_string().into(),
                index: 0,
            },
            headers: Arc::new(headers),
            metadata: Some(Arc::new(metadata)),
            is_late: false,
            nack_options: None,
        };

        let sink_msg: SqsSinkMessage = msg.try_into().unwrap();

        assert_eq!(
            sink_msg.headers.get("SentTimestamp"),
            Some(&"1677112427387".to_string())
        );
        assert_eq!(
            sink_msg.headers.get("MessageGroupId"),
            Some(&"fifo-group-1".to_string())
        );
        assert_eq!(
            sink_msg.headers.get("MessageDeduplicationId"),
            Some(&"dedup-123".to_string())
        );
        assert_eq!(
            sink_msg.headers.get("trace_id"),
            Some(&"trace-abc".to_string())
        );
    }

    #[test]
    fn test_message_to_sqs_sink_message_metadata_overrides_headers() {
        let mut headers = HashMap::new();
        headers.insert("MessageGroupId".to_string(), "original-group".to_string());

        let mut sqs_custom = HashMap::new();
        sqs_custom.insert(
            "MessageGroupId".to_string(),
            Bytes::from("overridden-group"),
        );

        let mut user_metadata = HashMap::new();
        user_metadata.insert(
            SQS_METADATA_KEY.to_string(),
            KeyValueGroup {
                key_value: sqs_custom,
            },
        );

        let metadata = Metadata {
            previous_vertex: "".to_string(),
            sys_metadata: HashMap::new(),
            user_metadata,
        };

        let msg = Message {
            typ: Default::default(),
            keys: Arc::from(vec!["key".to_string()]),
            tags: None,
            value: Bytes::from("test payload"),
            offset: Offset::String(StringOffset::new("offset".to_string(), 0)),
            event_time: Utc::now(),
            watermark: None,
            id: MessageID {
                vertex_name: "test".to_string().into(),
                offset: "offset".to_string().into(),
                index: 0,
            },
            headers: Arc::new(headers),
            metadata: Some(Arc::new(metadata)),
            is_late: false,
            nack_options: None,
        };

        let sink_msg: SqsSinkMessage = msg.try_into().unwrap();

        // Metadata overrides headers
        assert_eq!(
            sink_msg.headers.get("MessageGroupId"),
            Some(&"overridden-group".to_string())
        );
    }

    fn message(index: i32, headers: HashMap<String, String>, metadata: Metadata) -> Message {
        Message {
            value: Bytes::from("test payload"),
            id: MessageID {
                vertex_name: "test".to_string().into(),
                offset: "offset".to_string().into(),
                index,
            },
            headers: Arc::new(headers),
            metadata: Some(Arc::new(metadata)),
            ..Default::default()
        }
    }

    fn sqs_group(key: &str, value: Bytes) -> HashMap<String, KeyValueGroup> {
        HashMap::from([(
            SQS_METADATA_KEY.to_string(),
            KeyValueGroup {
                key_value: HashMap::from([(key.to_string(), value)]),
            },
        )])
    }

    fn routed_message(index: i32, value: Bytes) -> Message {
        let metadata = Metadata {
            user_metadata: sqs_group("queue_names", value),
            ..Default::default()
        };
        message(index, HashMap::new(), metadata)
    }

    #[test]
    fn test_destination_read_from_user_metadata() {
        let msg = routed_message(0, Bytes::from("refunds-out"));
        let sink_msg: SqsSinkMessage = msg.try_into().unwrap();
        assert_eq!(sink_msg.destination, Some(Bytes::from("refunds-out")));
    }

    #[test]
    fn test_destination_ignores_headers_and_sys_metadata() {
        let headers = HashMap::from([("queue_names".to_string(), "from-header".to_string())]);
        let metadata = Metadata {
            sys_metadata: HashMap::from([(
                SQS_METADATA_KEY.to_string(),
                KeyValueGroup {
                    key_value: HashMap::from([
                        ("queue_name".to_string(), Bytes::from("from-sys")),
                        ("queue_names".to_string(), Bytes::from("from-sys")),
                    ]),
                },
            )]),
            ..Default::default()
        };
        let sink_msg: SqsSinkMessage = message(0, headers, metadata).try_into().unwrap();
        assert_eq!(sink_msg.destination, None);
    }

    #[test]
    fn test_destination_preserves_non_utf8_bytes() {
        let msg = routed_message(0, Bytes::from_static(&[0xff]));
        let sink_msg: SqsSinkMessage = msg.try_into().unwrap();
        assert_eq!(sink_msg.destination, Some(Bytes::from_static(&[0xff])));
    }

    async fn routed_sink(queues: Vec<&'static str>, send_rule: Rule) -> SqsSink {
        let url_rule = mock!(aws_sdk_sqs::Client::get_queue_url).then_output(|| {
            GetQueueUrlOutput::builder()
                .queue_url("https://sqs.us-west-2.amazonaws.com/123456789012/q")
                .build()
        });
        let interceptor = MockResponseInterceptor::new()
            .rule_mode(RuleMode::MatchAny)
            .with_rule(&url_rule)
            .with_rule(&send_rule);
        let config = aws_sdk_sqs::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .credentials_provider(Credentials::new("key", "secret", None, None, "test"))
            .region(Region::new("us-west-2"))
            .interceptor(interceptor)
            .build();

        SqsSinkBuilder::new(SqsSinkConfig {
            region: "us-west-2",
            queues: SqsSinkQueues::Routed(queues),
            queue_owner_aws_account_id: "123456789012",
            assume_role_config: None,
        })
        .client(aws_sdk_sqs::Client::from_conf(config))
        .build()
        .await
        .unwrap()
    }

    /// (success, failure) publish counters for a queue; queue names are unique per test.
    fn publish_counts(queue: &str) -> (u64, u64) {
        let labels = vec![("queue_name".to_string(), queue.to_string())];
        let producer = &sqs_metrics().producer;
        (
            producer.publish_success.get_or_create(&labels).get(),
            producer.publish_failure.get_or_create(&labels).get(),
        )
    }

    /// Accepts a request with a single entry.
    fn send_first_ok_rule() -> Rule {
        mock!(aws_sdk_sqs::Client::send_message_batch).then_output(|| {
            let entry = SendMessageBatchResultEntry::builder()
                .id("msg_0")
                .message_id("sent")
                .md5_of_message_body("md5")
                .build()
                .unwrap();
            SendMessageBatchOutput::builder()
                .successful(entry)
                .set_failed(Some(Vec::new()))
                .build()
                .unwrap()
        })
    }

    #[tokio::test]
    async fn test_sink_metrics_use_the_destination_queue() {
        let mut sink = routed_sink(
            vec!["metrics-first-q", "metrics-second-q"],
            send_first_ok_rule(),
        )
        .await;

        let responses = sink
            .sink(vec![routed_message(0, Bytes::from("metrics-second-q"))])
            .await
            .unwrap();

        assert_eq!(responses.len(), 1);
        assert_eq!(publish_counts("metrics-first-q"), (0, 0));
        assert_eq!(publish_counts("metrics-second-q"), (1, 0));
    }

    #[tokio::test]
    async fn test_sink_invalid_destination_fails_only_that_message() {
        let mut sink = routed_sink(vec!["invalid-route-q"], send_first_ok_rule()).await;

        let responses = sink
            .sink(vec![
                routed_message(0, Bytes::from("invalid-route-q")),
                routed_message(1, Bytes::from("elsewhere")),
            ])
            .await
            .unwrap();

        assert_eq!(responses.len(), 2);
        for response in responses {
            match response.status {
                ResponseStatusFromSink::Success => assert!(response.id.ends_with("-0")),
                ResponseStatusFromSink::Failed(reason) => {
                    assert!(response.id.ends_with("-1"));
                    assert!(reason.contains("is not listed in queueNames"), "{reason}");
                }
                _ => panic!("unexpected status"),
            }
        }
        assert_eq!(publish_counts("invalid-route-q"), (1, 0));
    }

    #[tokio::test]
    async fn test_sink_request_error_counts_routable_messages() {
        let send_rule = mock!(aws_sdk_sqs::Client::send_message_batch).then_error(|| {
            SendMessageBatchError::unhandled(std::io::Error::other("request failed"))
        });
        let mut sink = routed_sink(vec!["request-error-q"], send_rule).await;

        let result = sink
            .sink(vec![
                routed_message(0, Bytes::from("request-error-q")),
                routed_message(1, Bytes::from("elsewhere")),
            ])
            .await;

        assert!(result.is_err());
        assert_eq!(publish_counts("request-error-q"), (0, 1));
    }
}

#[cfg(feature = "sqs-tests")]
#[cfg(test)]
pub mod tests {
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use crate::monovertex::forwarder::Forwarder;
    use crate::shared::grpc::create_rpc_channel;
    use crate::sinker::sink::SinkWriter;
    use crate::source::user_defined::new_source;
    use crate::source::{Source, SourceType};
    use crate::tracker::Tracker;
    use aws_sdk_sqs::Config;
    use aws_sdk_sqs::config::BehaviorVersion;
    use aws_sdk_sqs::types::BatchResultErrorEntry;
    use aws_smithy_mocks::{MockResponseInterceptor, Rule, RuleMode, mock};
    use chrono::Utc;
    use numaflow::shared::ServerExtras;
    use numaflow::source;
    use numaflow::source::{Message, Offset, SourceReadRequest};
    use numaflow_pb::clients::source::source_client::SourceClient;
    use numaflow_sqs::sink::{SQS_DEFAULT_REGION, SqsSinkBuilder, SqsSinkConfig, SqsSinkQueues};
    use tempfile::TempDir;
    use tokio::sync::mpsc::Sender;
    use tokio::sync::oneshot;
    use tokio::task::JoinHandle;
    use tokio_util::sync::CancellationToken;

    struct SimpleSource {
        num: usize,
        sent_count: AtomicUsize,
        yet_to_ack: std::sync::RwLock<HashSet<String>>,
    }

    impl SimpleSource {
        fn new(num: usize) -> Self {
            Self {
                num,
                sent_count: AtomicUsize::new(0),
                yet_to_ack: std::sync::RwLock::new(HashSet::new()),
            }
        }
    }

    #[tonic::async_trait]
    impl source::Sourcer for SimpleSource {
        async fn read(&self, request: SourceReadRequest, transmitter: Sender<Message>) {
            let event_time = Utc::now();
            let mut message_offsets = Vec::with_capacity(request.count);

            for i in 0..request.count {
                if self.sent_count.load(Ordering::SeqCst) >= self.num {
                    return;
                }

                // create a unique predictable offset for each message using a fixed prefix
                // and the message index
                let prefix = "source-testsinke2e-";

                let offset = format!("{}-{}", prefix, i);
                transmitter
                    .send(Message {
                        value: b"hello".to_vec(),
                        event_time,
                        offset: Offset {
                            offset: offset.clone().into_bytes(),
                            partition_id: 0,
                        },
                        keys: vec![],
                        headers: Default::default(),
                        user_metadata: None,
                    })
                    .await
                    .unwrap();
                message_offsets.push(offset);
                self.sent_count.fetch_add(1, Ordering::SeqCst);
            }
            self.yet_to_ack.write().unwrap().extend(message_offsets);
        }

        async fn ack(&self, offsets: Vec<Offset>) {
            for offset in offsets {
                self.yet_to_ack
                    .write()
                    .unwrap()
                    .remove(&String::from_utf8(offset.offset).unwrap());
            }
        }

        async fn nack(
            &self,
            _offsets: Vec<Offset>,
            _nack_options: Option<numaflow::shared::NackOptions>,
        ) {
        }

        async fn pending(&self) -> Option<usize> {
            Some(
                self.num - self.sent_count.load(Ordering::SeqCst)
                    + self.yet_to_ack.read().unwrap().len(),
            )
        }

        async fn partitions(&self) -> Option<Vec<i32>> {
            Some(vec![1, 2])
        }
    }

    #[tokio::test]
    async fn test_sqs_sink_e2e() {
        let tracker = Tracker::new(CancellationToken::new());
        let cln_token = CancellationToken::new();

        let (source, src_handle, src_shutdown_tx) =
            get_simple_source(tracker.clone(), cln_token.clone()).await;
        // let source = get_sqs_source().await;
        let sink_writer = get_sqs_sink().await;
        // create the forwarder with the source, transformer, and writer
        let forwarder = Forwarder::new(source.clone(), None, sink_writer, None);

        let cancel_token = cln_token.clone();
        let forwarder_handle: JoinHandle<crate::error::Result<()>> = tokio::spawn(async move {
            forwarder.start(cancel_token).await?;
            Ok(())
        });

        // wait for one sec to check if the pending becomes zero, because all the messages
        // should be read and acked; if it doesn't, then fail the test
        let tokio_result = tokio::time::timeout(Duration::from_secs(1), async move {
            loop {
                let pending = source.pending().await.unwrap();
                if pending == Some(0) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;

        assert!(
            tokio_result.is_ok(),
            "Timeout occurred before pending became zero"
        );
        cln_token.cancel();
        forwarder_handle.await.unwrap().unwrap();
        src_shutdown_tx.send(()).unwrap();
        src_handle.await.unwrap();
    }

    async fn get_simple_source(
        tracker: Tracker,
        cln_token: CancellationToken,
    ) -> (
        Source<crate::typ::WithoutRateLimiter>,
        JoinHandle<()>,
        oneshot::Sender<()>,
    ) {
        let (src_shutdown_tx, src_shutdown_rx) = oneshot::channel();
        let tmp_dir = TempDir::new().unwrap();
        let sock_file = tmp_dir.path().join("source.sock");
        let server_info_file = tmp_dir.path().join("source-server-info");

        let server_info = server_info_file.clone();
        let server_socket = sock_file.clone();
        let source_handle = tokio::spawn(async move {
            // a simple source which generates total of 100 messages
            source::Server::new(SimpleSource::new(5))
                .with_socket_file(server_socket)
                .with_server_info_file(server_info)
                .start_with_shutdown(src_shutdown_rx)
                .await
                .unwrap()
        });

        // wait for the server to start
        // TODO: flaky
        tokio::time::sleep(Duration::from_millis(50)).await;

        let client = SourceClient::new(create_rpc_channel(sock_file.clone()).await.unwrap());

        let (src_read, src_ack, lag_reader) = new_source(
            client,
            5,
            Duration::from_millis(100),
            cln_token.clone(),
            true,
        )
        .await
        .map_err(|e| panic!("failed to create source reader: {:?}", e))
        .unwrap();
        (
            Source::new(
                5,
                5,
                SourceType::UserDefinedSource(Box::new(src_read), Box::new(src_ack), lag_reader),
                tracker.clone(),
                true,
                None,
                None,
                cln_token,
                None,
                false,
            )
            .await,
            source_handle,
            src_shutdown_tx,
        )
    }

    async fn get_sqs_sink() -> SinkWriter {
        let queue_url_output = get_queue_url_output();
        let sqs_operation_mocks = MockResponseInterceptor::new()
            .rule_mode(RuleMode::MatchAny)
            .with_rule(&queue_url_output)
            .with_rule(&get_send_message_output(5));

        let sqs_client =
            aws_sdk_sqs::Client::from_conf(get_test_config_with_interceptor(sqs_operation_mocks));

        let sqs_sink = SqsSinkBuilder::new(SqsSinkConfig {
            region: SQS_DEFAULT_REGION,
            queues: SqsSinkQueues::Fixed("test-q"),
            queue_owner_aws_account_id: "12345678912",
            assume_role_config: None,
        })
        .client(sqs_client)
        .build()
        .await
        .unwrap();

        // create sink writer
        use crate::sinker::sink::{SinkClientType, SinkWriterBuilder};
        SinkWriterBuilder::new(5, Duration::from_millis(100), SinkClientType::Sqs(sqs_sink))
            .build()
            .await
            .unwrap()
    }

    fn get_send_message_output(count: i32) -> Rule {
        let mut successful = vec![];
        for i in 0..count {
            let msg_id = format!("msg-id-source-testsinke2e-{}", i.clone());
            // IMPORTANT: id must match the sink's generated batch entry IDs (e.g., "msg_{i}")
            let id = format!("msg_{}", i.clone());
            let entry = aws_sdk_sqs::types::SendMessageBatchResultEntry::builder()
                .id(id)
                .message_id(msg_id)
                .md5_of_message_body("f11a425906289abf8cce1733622834c8")
                .build()
                .unwrap();

            successful.push(entry);
        }

        mock!(aws_sdk_sqs::Client::send_message_batch)
            .match_requests(|inp| {
                inp.queue_url().unwrap()
                    == "https://sqs.us-west-2.amazonaws.com/926113353675/test-q/"
            })
            .then_output(move || {
                // Create a vector of successful entries
                let successful_entries = successful.clone();

                // Create an empty vector for failed entries
                let failed_entries: Vec<BatchResultErrorEntry> = Vec::new();

                aws_sdk_sqs::operation::send_message_batch::SendMessageBatchOutput::builder()
                    .set_successful(Some(successful_entries))
                    .set_failed(Some(failed_entries))
                    .build()
                    .unwrap()
            })
    }

    fn get_queue_url_output() -> Rule {
        mock!(aws_sdk_sqs::Client::get_queue_url)
            .match_requests(|inp| inp.queue_name().unwrap() == "test-q")
            .then_output(|| {
                aws_sdk_sqs::operation::get_queue_url::GetQueueUrlOutput::builder()
                    .queue_url("https://sqs.us-west-2.amazonaws.com/926113353675/test-q/")
                    .build()
            })
    }

    fn get_test_config_with_interceptor(interceptor: MockResponseInterceptor) -> Config {
        Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .credentials_provider(make_sqs_test_credentials())
            .region(aws_sdk_sqs::config::Region::new("us-west-2"))
            .interceptor(interceptor)
            .build()
    }

    fn make_sqs_test_credentials() -> aws_sdk_sqs::config::Credentials {
        aws_sdk_sqs::config::Credentials::new(
            "ATESTCLIENT",
            "astestsecretkey",
            Some("atestsessiontoken".to_string()),
            None,
            "",
        )
    }
}
