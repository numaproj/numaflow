/// Module for handling AWS SQS sink operations, allowing messages to be sent to SQS queues.
///
/// This module provides functionality to configure and use AWS SQS as a sink for messaging.
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use aws_sdk_sqs::Client;
use aws_sdk_sqs::types::SendMessageBatchRequestEntry;
use bytes::Bytes;
use futures::future::try_join_all;

use crate::{
    AssumeRoleConfig, Error, HEADER_DELAY_SECONDS, HEADER_MESSAGE_DEDUPLICATION_ID,
    HEADER_MESSAGE_GROUP_ID, SqsConfig, SqsSinkError, extract_aws_error, resolve_queue_url,
};

pub const SQS_DEFAULT_REGION: &str = "us-west-2";

pub type Result<T> = std::result::Result<T, SqsSinkError>;

/// Destination queues of the sink.
#[derive(Clone, Debug, PartialEq)]
pub enum SqsSinkQueues {
    /// A single queue; routing metadata is ignored.
    Fixed(&'static str),
    /// Ordered allowlist selected per message; the first is the default.
    Routed(Vec<&'static str>),
}

/// Configuration for the AWS SQS sink.
#[derive(Clone, Debug, PartialEq)]
pub struct SqsSinkConfig {
    /// AWS region where the SQS queue is located
    pub region: &'static str,
    /// Destination queues
    pub queues: SqsSinkQueues,
    /// AWS account ID of the queue owner
    pub queue_owner_aws_account_id: &'static str,
    /// Assume role configuration for AWS credentials
    pub assume_role_config: Option<AssumeRoleConfig>,
}

/// Message to be sent to SQS.
pub struct SqsSinkMessage {
    /// Unique identifier for the message
    pub id: String,
    /// Message body content as bytes
    pub message_body: Bytes,
    /// Headers for the message
    pub headers: HashMap<String, String>,
    /// Raw `sqs/queue_names` user metadata value, `None` if absent
    pub destination: Option<Bytes>,
}

/// Input for converting a sink message to a batch request entry.
struct BatchEntryInput {
    index: usize,
    message: SqsSinkMessage,
}

/// Converts BatchEntryInput into (entry, original_id) tuple.
/// The batch_id can be retrieved from entry.id().
impl TryFrom<BatchEntryInput> for SendMessageBatchRequestEntry {
    type Error = SqsSinkError;

    fn try_from(input: BatchEntryInput) -> std::result::Result<Self, Self::Error> {
        let batch_id = format!("msg_{}", input.index);

        let mut entry = SendMessageBatchRequestEntry::builder()
            .id(&batch_id)
            .message_body(String::from_utf8_lossy(&input.message.message_body).to_string());

        if let Some(delay) = input.message.headers.get(HEADER_DELAY_SECONDS) {
            match delay.parse::<i32>() {
                Ok(delay_val) if delay_val >= 0 => {
                    entry = entry.delay_seconds(delay_val);
                }
                Ok(delay_val) => {
                    tracing::warn!(
                        delay_seconds = delay_val,
                        "Invalid DelaySeconds: must be non-negative, ignoring"
                    );
                }
                Err(_) => {
                    tracing::warn!(
                        delay_seconds = %delay,
                        "Invalid DelaySeconds: failed to parse as integer, ignoring"
                    );
                }
            }
        }

        if let Some(group_id) = input.message.headers.get(HEADER_MESSAGE_GROUP_ID) {
            entry = entry.message_group_id(group_id);
        }

        if let Some(dedup_id) = input.message.headers.get(HEADER_MESSAGE_DEDUPLICATION_ID) {
            entry = entry.message_deduplication_id(dedup_id);
        }

        let entry = entry.build().map_err(|e| {
            SqsSinkError::from(Error::Other(format!("Failed to build entry: {}", e)))
        })?;

        Ok(entry)
    }
}

/// A resolved destination queue.
#[derive(Clone)]
struct SinkQueue {
    name: &'static str,
    url: String,
    client: Client,
}

/// Main SQS sink client that handles sending messages to SQS.
#[derive(Clone)]
pub struct SqsSink {
    /// Queues in configured order.
    queues: Vec<SinkQueue>,
    /// Queue name to position in `queues`.
    queue_indexes: HashMap<&'static str, usize>,
    /// False in fixed mode, where routing metadata is ignored.
    routed: bool,
}

/// Builder for creating and configuring an SQS sink.
#[derive(Clone)]
pub struct SqsSinkBuilder {
    config: SqsSinkConfig,
    client: Option<Client>,
    /// Test hook: one client per queue, as mock interceptors aren't safe for concurrent requests.
    clients: Option<Vec<Client>>,
}
/// Response from sending a message to SQS.
#[derive(Debug)]
pub struct SqsSinkResponse {
    /// ID of the message that was sent
    pub id: String,
    /// Destination queue, `None` if routing failed
    pub queue_name: Option<&'static str>,
    /// Status of the send operation
    pub status: Result<()>,
    /// Error code if any
    pub code: Option<String>,
    /// Indicates if the error was caused by the sender
    pub sender_fault: Option<bool>,
}

impl SqsSinkResponse {
    fn success(id: String) -> Self {
        Self {
            id,
            queue_name: None,
            status: Ok(()),
            code: None,
            sender_fault: None,
        }
    }

    fn failure(id: String, message: String, code: String, sender_fault: bool) -> Self {
        Self {
            id,
            queue_name: None,
            status: Err(SqsSinkError::from(Error::Other(message))),
            code: Some(code),
            sender_fault: Some(sender_fault),
        }
    }
}

/// Result of sending a batch of messages.
#[derive(Debug)]
pub struct SqsSinkOutput {
    /// One response per input message
    pub responses: Vec<SqsSinkResponse>,
    /// Queue name and duration of each `SendMessageBatch` request
    pub publish_latencies: Vec<(&'static str, Duration)>,
}

impl Default for SqsSinkBuilder {
    fn default() -> Self {
        Self::new(SqsSinkConfig {
            region: SQS_DEFAULT_REGION,
            queues: SqsSinkQueues::Fixed(""),
            queue_owner_aws_account_id: "",
            assume_role_config: None,
        })
    }
}

impl SqsSinkBuilder {
    pub fn new(config: SqsSinkConfig) -> Self {
        Self {
            config,
            client: None,
            clients: None,
        }
    }

    pub fn config(mut self, config: SqsSinkConfig) -> Self {
        self.config = config;
        self
    }

    pub fn client(mut self, client: Client) -> Self {
        self.client = Some(client);
        self
    }

    #[cfg(test)]
    fn clients(mut self, clients: Vec<Client>) -> Self {
        self.clients = Some(clients);
        self
    }

    pub async fn build(self) -> Result<SqsSink> {
        let (names, routed) = match &self.config.queues {
            SqsSinkQueues::Fixed(name) => (std::slice::from_ref(name), false),
            SqsSinkQueues::Routed(names) => (names.as_slice(), true),
        };
        validate_queue_names(names)?;

        let shared_client = match self.client {
            Some(client) => Some(client),
            None if self.clients.is_none() => {
                Some(crate::create_sqs_client(SqsConfig::Sink(self.config.clone())).await?)
            }
            None => None,
        };

        let mut queues = Vec::with_capacity(names.len());
        let mut queue_indexes = HashMap::with_capacity(names.len());
        for (index, &name) in names.iter().enumerate() {
            let client = self
                .clients
                .as_ref()
                .and_then(|clients| clients.get(index))
                .or(shared_client.as_ref())
                .cloned()
                .ok_or_else(|| {
                    Error::InvalidConfig(format!("missing SQS client for queue {name}"))
                })?;

            let url =
                resolve_queue_url(&client, name, self.config.queue_owner_aws_account_id).await?;
            tracing::info!(queue_url = url, queue_name = name, "Queue URL found");

            queue_indexes.insert(name, index);
            queues.push(SinkQueue { name, url, client });
        }

        Ok(SqsSink {
            queues,
            queue_indexes,
            routed,
        })
    }
}

fn validate_queue_names(names: &[&str]) -> std::result::Result<(), Error> {
    if names.is_empty() {
        return Err(Error::InvalidConfig(
            "at least one SQS sink queue name must be configured".to_string(),
        ));
    }

    let mut seen = HashSet::with_capacity(names.len());
    for name in names {
        if name.is_empty() {
            return Err(Error::InvalidConfig(
                "SQS queue name must not be empty".to_string(),
            ));
        }
        if !seen.insert(name) {
            return Err(Error::InvalidConfig(format!(
                "duplicate SQS queue name: {name}"
            )));
        }
    }
    Ok(())
}

/// Maximum number of messages per SQS SendMessageBatch request.
/// AWS SQS has a hard limit of 10 messages per batch.
const SQS_MAX_BATCH_SIZE: usize = 10;

impl SqsSink {
    /// Configured queue names, in order.
    pub fn queue_names(&self) -> Vec<&'static str> {
        self.queues.iter().map(|queue| queue.name).collect()
    }

    /// Resolves a raw routing value to a configured queue, or the reason it can't be.
    pub fn destination_for(
        &self,
        destination: Option<&Bytes>,
    ) -> std::result::Result<&'static str, String> {
        let default = self.queues.first().map(|queue| queue.name);
        let value = match destination {
            Some(value) if self.routed => value,
            _ => return default.ok_or_else(|| "no SQS queue configured".to_string()),
        };

        let value = std::str::from_utf8(value)
            .map_err(|_| "sqs/queue_names value is not valid UTF-8".to_string())?
            .trim();
        if value.is_empty() {
            return Err("sqs/queue_names value is empty".to_string());
        }

        self.queue_indexes
            .get_key_value(value)
            .map(|(name, _)| *name)
            .ok_or_else(|| format!("sqs/queue_names value {value:?} is not listed in queueNames"))
    }

    /// Sends each message to its destination queue.
    ///
    /// Returns one response per message. Queues are sent to concurrently, each in
    /// sequential batches of 10 (SQS limit); any failed request fails the whole call.
    pub async fn sink_messages(&self, messages: Vec<SqsSinkMessage>) -> Result<SqsSinkOutput> {
        let mut responses = Vec::with_capacity(messages.len());
        let mut grouped: Vec<Vec<SqsSinkMessage>> =
            self.queues.iter().map(|_| Vec::new()).collect();

        for message in messages {
            let group = self
                .destination_for(message.destination.as_ref())
                .map(|name| self.queue_indexes.get(name).copied());
            match group {
                Ok(index) => {
                    if let Some(group) = index.and_then(|index| grouped.get_mut(index)) {
                        group.push(message);
                    }
                }
                Err(reason) => responses.push(SqsSinkResponse::failure(
                    message.id,
                    reason,
                    "InvalidDestination".to_string(),
                    true,
                )),
            }
        }

        let sent = try_join_all(
            self.queues
                .iter()
                .zip(grouped)
                .map(|(queue, messages)| queue.send(messages)),
        )
        .await?;

        let mut publish_latencies = Vec::new();
        for output in sent {
            responses.extend(output.responses);
            publish_latencies.extend(output.publish_latencies);
        }

        Ok(SqsSinkOutput {
            responses,
            publish_latencies,
        })
    }
}

impl SinkQueue {
    /// Sends messages to this queue in sequential batches.
    async fn send(&self, messages: Vec<SqsSinkMessage>) -> Result<SqsSinkOutput> {
        let mut responses = Vec::with_capacity(messages.len());
        let mut publish_latencies = Vec::with_capacity(messages.len().div_ceil(SQS_MAX_BATCH_SIZE));
        let mut messages = messages.into_iter().peekable();

        while messages.peek().is_some() {
            let mut entries = Vec::with_capacity(SQS_MAX_BATCH_SIZE);
            let mut id_correlation = HashMap::with_capacity(SQS_MAX_BATCH_SIZE);

            for (index, message) in messages.by_ref().take(SQS_MAX_BATCH_SIZE).enumerate() {
                let original_id = message.id.clone();
                let entry: SendMessageBatchRequestEntry =
                    BatchEntryInput { index, message }.try_into()?;

                id_correlation.insert(entry.id().to_string(), original_id);
                entries.push(entry);
            }

            // on error, we will cascade the error to numaflow core which will initiate a shutdown.
            let start = Instant::now();
            let output = self
                .client
                .send_message_batch()
                .queue_url(&self.url)
                .set_entries(Some(entries))
                .send()
                .await
                .map_err(|e| SqsSinkError::from(Error::Sqs(extract_aws_error(&e))))?;
            publish_latencies.push((self.name, start.elapsed()));

            let mut batch: Vec<_> = output
                .successful
                .into_iter()
                .map(|s| {
                    SqsSinkResponse::success(
                        id_correlation
                            .remove(&s.id)
                            .expect("AWS returned unknown batch ID - this should never happen"),
                    )
                })
                .collect();

            batch.extend(output.failed.into_iter().map(|f| {
                SqsSinkResponse::failure(
                    id_correlation
                        .remove(&f.id)
                        .expect("AWS returned unknown batch ID - this should never happen"),
                    f.message.unwrap_or_default(),
                    f.code,
                    f.sender_fault,
                )
            }));

            responses.extend(batch.into_iter().map(|response| SqsSinkResponse {
                queue_name: Some(self.name),
                ..response
            }));
        }

        Ok(SqsSinkOutput {
            responses,
            publish_latencies,
        })
    }
}

#[cfg(test)]
mod tests {
    use aws_sdk_sqs::types::BatchResultErrorEntry;
    use aws_sdk_sqs::{Client, Config};
    use aws_smithy_mocks::{MockResponseInterceptor, Rule, RuleMode, mock};
    use aws_smithy_types::error::ErrorMetadata;
    use bytes::Bytes;
    use test_log::test;

    use aws_sdk_sqs::types::SendMessageBatchRequestEntry;

    use crate::sink::{
        BatchEntryInput, SqsSink, SqsSinkBuilder, SqsSinkConfig, SqsSinkMessage, SqsSinkQueues,
    };
    use crate::source::SQS_DEFAULT_REGION;
    use crate::{
        Error, HEADER_DELAY_SECONDS, HEADER_MESSAGE_DEDUPLICATION_ID, HEADER_MESSAGE_GROUP_ID,
        SqsConfig, SqsSinkError,
    };

    #[test(tokio::test)]
    async fn test_client_creation_with_defaults() {
        let config = SqsSinkConfig {
            region: "us-west-2",
            queues: SqsSinkQueues::Fixed("test-queue"),
            queue_owner_aws_account_id: "123456789012",
            assume_role_config: None,
        };

        let result = crate::create_sqs_client(SqsConfig::Sink(config.clone())).await;
        assert!(result.is_ok());
    }

    #[test(tokio::test)]
    async fn test_sqs_sink_builder() {
        // test default
        let builder = SqsSinkBuilder::default();
        assert_eq!(builder.config.region, SQS_DEFAULT_REGION);
        assert_eq!(builder.config.queues, SqsSinkQueues::Fixed(""));

        let queue_url_output = get_queue_url_output();

        let sqs_operation_mocks = MockResponseInterceptor::new()
            .rule_mode(RuleMode::MatchAny)
            .with_rule(&queue_url_output);

        let sqs_mock_client =
            Client::from_conf(get_test_config_with_interceptor(sqs_operation_mocks));

        let config = SqsSinkConfig {
            region: SQS_DEFAULT_REGION,
            queues: SqsSinkQueues::Fixed("test-q"),
            queue_owner_aws_account_id: "123456789012",
            assume_role_config: None,
        };

        let sink = SqsSinkBuilder::new(config.clone())
            .client(sqs_mock_client)
            .build()
            .await;
        assert!(sink.is_ok());

        let sink = sink.unwrap();
        assert_eq!(sink.queue_names(), vec!["test-q"]);
    }

    #[test(tokio::test)]
    async fn test_sqs_sink_send_messages() {
        let queue_url_output = get_queue_url_output();
        let send_message_output = get_send_message_output();

        let sqs_operation_mocks = MockResponseInterceptor::new()
            .rule_mode(RuleMode::MatchAny)
            .with_rule(&queue_url_output)
            .with_rule(&send_message_output);

        let sqs_mock_client =
            Client::from_conf(get_test_config_with_interceptor(sqs_operation_mocks));

        let config = SqsSinkConfig {
            region: SQS_DEFAULT_REGION,
            queues: SqsSinkQueues::Fixed("test-q"),
            queue_owner_aws_account_id: "123456789012",
            assume_role_config: None,
        };

        let sink = SqsSinkBuilder::new(config.clone())
            .client(sqs_mock_client)
            .build()
            .await;
        assert!(sink.is_ok());

        let sink = sink.unwrap();
        let messages = vec![SqsSinkMessage {
            id: "1".to_string(),
            message_body: Bytes::from("test message"),
            headers: Default::default(),
            destination: None,
        }];

        let result = sink.sink_messages(messages).await;
        assert!(result.is_ok());

        let responses = result.unwrap().responses;
        assert_eq!(responses.len(), 1);
        let resp0 = responses.first().expect("Expected response 0");
        assert_eq!(resp0.id, "1");
        assert!(resp0.status.is_ok());
        assert_eq!(resp0.code, None);
        assert_eq!(resp0.sender_fault, None);
    }

    #[test(tokio::test)]
    async fn test_sqs_sink_send_messages_with_failed() {
        let queue_url_output = get_queue_url_output();
        let send_message_output = get_send_message_output_with_failed();

        let sqs_operation_mocks = MockResponseInterceptor::new()
            .rule_mode(RuleMode::MatchAny)
            .with_rule(&queue_url_output)
            .with_rule(&send_message_output);

        let sqs_mock_client =
            Client::from_conf(get_test_config_with_interceptor(sqs_operation_mocks));

        let config = SqsSinkConfig {
            region: SQS_DEFAULT_REGION,
            queues: SqsSinkQueues::Fixed("test-q"),
            queue_owner_aws_account_id: "123456789012",
            assume_role_config: None,
        };

        let sink = SqsSinkBuilder::new(config.clone())
            .client(sqs_mock_client)
            .build()
            .await;
        assert!(sink.is_ok());

        let sink = sink.unwrap();
        let messages = vec![
            SqsSinkMessage {
                id: "1".to_string(),
                message_body: Bytes::from("test message 1"),
                headers: Default::default(),
                destination: None,
            },
            SqsSinkMessage {
                id: "2".to_string(),
                message_body: Bytes::from("test message 2"),
                headers: Default::default(),
                destination: None,
            },
        ];

        let result = sink.sink_messages(messages).await;
        assert!(result.is_ok());

        let responses = result.unwrap().responses;
        assert_eq!(responses.len(), 2);
        let resp0 = responses.first().expect("Expected response 0");
        assert_eq!(resp0.id, "1");
        assert!(resp0.status.is_ok());
        assert_eq!(resp0.code, None);
        assert_eq!(resp0.sender_fault, None);
        let resp1 = responses.get(1).expect("Expected response 1");
        assert_eq!(resp1.id, "2");
        assert!(resp1.status.is_err());
        assert_eq!(resp1.code, Some("InvalidParameterValue".to_string()));
        assert_eq!(resp1.sender_fault, Some(true));
    }
    #[test(tokio::test)]
    async fn test_sqs_sink_send_messages_all_fail() {
        let queue_url_output = get_queue_url_output();
        let send_message_output = get_send_message_output_all_fail();

        let sqs_operation_mocks = MockResponseInterceptor::new()
            .rule_mode(RuleMode::MatchAny)
            .with_rule(&queue_url_output)
            .with_rule(&send_message_output);

        let sqs_mock_client =
            Client::from_conf(get_test_config_with_interceptor(sqs_operation_mocks));

        let config = SqsSinkConfig {
            region: SQS_DEFAULT_REGION,
            queues: SqsSinkQueues::Fixed("test-q"),
            queue_owner_aws_account_id: "123456789012",
            assume_role_config: None,
        };

        let sink = SqsSinkBuilder::new(config.clone())
            .client(sqs_mock_client)
            .build()
            .await;
        assert!(sink.is_ok());

        let sink = sink.unwrap();
        let messages = vec![SqsSinkMessage {
            id: "1".to_string(),
            message_body: Bytes::from("test message"),
            headers: Default::default(),
            destination: None,
        }];

        let result = sink.sink_messages(messages).await;
        assert!(result.is_err());

        let error = result.unwrap_err();
        // Error now includes both code and message from AWS
        assert!(error.to_string().contains("InvalidParameterValue"));
        assert!(matches!(error, SqsSinkError::Error(Error::Sqs(_))));
    }

    #[test(tokio::test)]
    async fn test_sqs_sink_send_messages_with_headers() {
        let queue_url_output = get_queue_url_output();

        // Custom rule to verify that the headers were correctly applied to the request
        let send_message_output = mock!(aws_sdk_sqs::Client::send_message_batch)
            .match_requests(|inp| {
                let entries = inp.entries();
                if entries.len() != 1 {
                    return false;
                }
                let entry = entries.first().expect("entries has 1 element");

                // Verify all our headers were mapped correctly
                entry.delay_seconds() == Some(10)
                    && entry.message_group_id() == Some("group-1")
                    && entry.message_deduplication_id() == Some("dedup-1")
            })
            .then_output(|| {
                let successful = aws_sdk_sqs::types::SendMessageBatchResultEntry::builder()
                    .id("msg_0")
                    .message_id("msg-id-1")
                    .md5_of_message_body("dummy")
                    .build()
                    .unwrap();

                aws_sdk_sqs::operation::send_message_batch::SendMessageBatchOutput::builder()
                    .set_successful(Some(vec![successful]))
                    .set_failed(Some(vec![]))
                    .build()
                    .unwrap()
            });

        let sqs_operation_mocks = MockResponseInterceptor::new()
            .rule_mode(RuleMode::MatchAny)
            .with_rule(&queue_url_output)
            .with_rule(&send_message_output);

        let sqs_mock_client =
            Client::from_conf(get_test_config_with_interceptor(sqs_operation_mocks));

        let config = SqsSinkConfig {
            region: SQS_DEFAULT_REGION,
            queues: SqsSinkQueues::Fixed("test-q"),
            queue_owner_aws_account_id: "123456789012",
            assume_role_config: None,
        };

        let sink = SqsSinkBuilder::new(config)
            .client(sqs_mock_client)
            .build()
            .await
            .unwrap();

        let mut headers = std::collections::HashMap::new();
        headers.insert(HEADER_DELAY_SECONDS.to_string(), "10".to_string());
        headers.insert(HEADER_MESSAGE_GROUP_ID.to_string(), "group-1".to_string());
        headers.insert(
            HEADER_MESSAGE_DEDUPLICATION_ID.to_string(),
            "dedup-1".to_string(),
        );

        let messages = vec![SqsSinkMessage {
            id: "1".to_string(),
            message_body: Bytes::from("test message"),
            headers,
            destination: None,
        }];

        let result = sink.sink_messages(messages).await;
        assert!(result.is_ok());
    }

    #[test]
    fn test_batch_entry_conversion_basic() {
        let message = SqsSinkMessage {
            id: "original-id-123".to_string(),
            message_body: Bytes::from("test message body"),
            headers: Default::default(),
            destination: None,
        };

        let input = BatchEntryInput { index: 0, message };
        let entry: SendMessageBatchRequestEntry = input.try_into().unwrap();

        assert_eq!(entry.id(), "msg_0");
        assert_eq!(entry.message_body(), "test message body");
        assert_eq!(entry.delay_seconds(), None);
        assert_eq!(entry.message_group_id(), None);
        assert_eq!(entry.message_deduplication_id(), None);
    }

    #[test]
    fn test_batch_entry_conversion_with_valid_delay_seconds() {
        let mut headers = std::collections::HashMap::new();
        headers.insert(HEADER_DELAY_SECONDS.to_string(), "30".to_string());

        let message = SqsSinkMessage {
            id: "test-id".to_string(),
            message_body: Bytes::from("body"),
            headers,
            destination: None,
        };

        let input = BatchEntryInput { index: 0, message };
        let entry: SendMessageBatchRequestEntry = input.try_into().unwrap();

        assert_eq!(entry.delay_seconds(), Some(30));
    }

    #[test]
    fn test_batch_entry_conversion_with_negative_delay_seconds_ignored() {
        let mut headers = std::collections::HashMap::new();
        headers.insert(HEADER_DELAY_SECONDS.to_string(), "-5".to_string());

        let message = SqsSinkMessage {
            id: "test-id".to_string(),
            message_body: Bytes::from("body"),
            headers,
            destination: None,
        };

        let input = BatchEntryInput { index: 0, message };
        let entry: SendMessageBatchRequestEntry = input.try_into().unwrap();

        // Negative delay is ignored (warning logged)
        assert_eq!(entry.delay_seconds(), None);
    }

    #[test]
    fn test_batch_entry_conversion_with_invalid_delay_seconds_ignored() {
        let mut headers = std::collections::HashMap::new();
        headers.insert(HEADER_DELAY_SECONDS.to_string(), "not-a-number".to_string());

        let message = SqsSinkMessage {
            id: "test-id".to_string(),
            message_body: Bytes::from("body"),
            headers,
            destination: None,
        };

        let input = BatchEntryInput { index: 0, message };
        let entry: SendMessageBatchRequestEntry = input.try_into().unwrap();

        // Invalid delay is ignored (warning logged)
        assert_eq!(entry.delay_seconds(), None);
    }

    #[test]
    fn test_batch_entry_conversion_with_message_group_id() {
        let mut headers = std::collections::HashMap::new();
        headers.insert(HEADER_MESSAGE_GROUP_ID.to_string(), "my-group".to_string());

        let message = SqsSinkMessage {
            id: "test-id".to_string(),
            message_body: Bytes::from("body"),
            headers,
            destination: None,
        };

        let input = BatchEntryInput { index: 0, message };
        let entry: SendMessageBatchRequestEntry = input.try_into().unwrap();

        assert_eq!(entry.message_group_id(), Some("my-group"));
    }

    #[test]
    fn test_batch_entry_conversion_with_deduplication_id() {
        let mut headers = std::collections::HashMap::new();
        headers.insert(
            HEADER_MESSAGE_DEDUPLICATION_ID.to_string(),
            "dedup-123".to_string(),
        );

        let message = SqsSinkMessage {
            id: "test-id".to_string(),
            message_body: Bytes::from("body"),
            headers,
            destination: None,
        };

        let input = BatchEntryInput { index: 0, message };
        let entry: SendMessageBatchRequestEntry = input.try_into().unwrap();

        assert_eq!(entry.message_deduplication_id(), Some("dedup-123"));
    }

    #[test(tokio::test)]
    async fn test_build_resolves_all_queue_urls() {
        let sink = build_routed(vec!["a", "b"]).await.unwrap();
        assert_eq!(sink.queue_names(), vec!["a", "b"]);
    }

    #[test(tokio::test)]
    async fn test_build_fails_if_any_queue_missing() {
        let missing = mock!(aws_sdk_sqs::Client::get_queue_url)
            .match_requests(|inp| inp.queue_name() == Some("b"))
            .then_error(|| {
                aws_sdk_sqs::operation::get_queue_url::GetQueueUrlError::QueueDoesNotExist(
                    aws_sdk_sqs::types::error::QueueDoesNotExist::builder().build(),
                )
            });
        let client = mock_client(&[queue_url_rule("a"), missing]);

        let result = SqsSinkBuilder::new(routed_config(vec!["a", "b"]))
            .client(client)
            .build()
            .await;

        let err = result.err().expect("build should fail").to_string();
        assert!(err.contains("failed to resolve SQS queue \"b\""), "{err}");
    }

    #[test(tokio::test)]
    async fn test_build_rejects_empty_and_duplicate_queue_names() {
        for (names, expected) in [
            (
                vec![],
                "at least one SQS sink queue name must be configured",
            ),
            (vec!["a", ""], "SQS queue name must not be empty"),
            (vec!["a", "a"], "duplicate SQS queue name: a"),
        ] {
            let result = SqsSinkBuilder::new(routed_config(names))
                .client(mock_client(&[queue_url_rule("a")]))
                .build()
                .await;
            let err = result.err().expect("build should fail").to_string();
            assert!(err.contains(expected), "{err}");
        }
    }

    #[test(tokio::test)]
    async fn test_destination_for_rules() {
        let sink = build_routed(vec!["orders-out", "refunds-out"])
            .await
            .unwrap();
        let route = |value: &'static [u8]| sink.destination_for(Some(&Bytes::from_static(value)));

        assert_eq!(sink.destination_for(None), Ok("orders-out"));
        assert_eq!(route(b"refunds-out"), Ok("refunds-out"));
        assert_eq!(route(b" refunds-out "), Ok("refunds-out"));
        for empty in [b"".as_slice(), b"  "] {
            assert_eq!(
                route(empty),
                Err("sqs/queue_names value is empty".to_string())
            );
        }
        for unlisted in [b"Refunds-Out".as_slice(), b"orders-out,refunds-out"] {
            assert!(route(unlisted).unwrap_err().contains("is not listed"));
        }
        assert_eq!(
            route(&[0xff, 0xfe]),
            Err("sqs/queue_names value is not valid UTF-8".to_string())
        );
    }

    #[test(tokio::test)]
    async fn test_fixed_mode_ignores_destination() {
        let client = mock_client(&[get_queue_url_output(), get_send_message_output()]);
        let sink = SqsSinkBuilder::new(SqsSinkConfig {
            queues: SqsSinkQueues::Fixed("test-q"),
            ..routed_config(vec![])
        })
        .client(client)
        .build()
        .await
        .unwrap();

        let output = sink
            .sink_messages(vec![message("1", "body", Some("other"))])
            .await
            .unwrap();

        let resp = output.responses.first().expect("one response");
        assert!(resp.status.is_ok());
        assert_eq!(resp.queue_name, Some("test-q"));
    }

    #[test(tokio::test)]
    async fn test_routed_batch_groups_by_queue() {
        let client_a = mock_client(&[
            queue_url_rule("a"),
            send_success_rule("a", 0, 10),
            send_rule("a", 10, 2, Some(1)),
        ]);
        let client_b = mock_client(&[queue_url_rule("b"), send_success_rule("b", 0, 3)]);
        let sink = SqsSinkBuilder::new(routed_config(vec!["a", "b"]))
            .clients(vec![client_a, client_b])
            .build()
            .await
            .unwrap();

        let mut messages = Vec::new();
        for i in 0..12 {
            messages.push(message(&format!("a-{i}"), &format!("a-{i}"), Some("a")));
            if i < 3 {
                messages.push(message(&format!("b-{i}"), &format!("b-{i}"), Some("b")));
            }
        }
        let mut expected: Vec<String> = messages.iter().map(|m| m.id.clone()).collect();

        let output = sink.sink_messages(messages).await.unwrap();

        assert_eq!(output.responses.len(), 15);
        for resp in &output.responses {
            // only msg_1 of the second "a" request fails
            assert_eq!(resp.status.is_err(), resp.id == "a-11");
            assert_eq!(
                resp.queue_name.map(|q| &resp.id[..q.len()]),
                resp.queue_name
            );
        }
        let mut ids: Vec<String> = output.responses.into_iter().map(|r| r.id).collect();
        ids.sort();
        expected.sort();
        assert_eq!(ids, expected);

        let requests = |queue| {
            output
                .publish_latencies
                .iter()
                .filter(|(name, _)| *name == queue)
                .count()
        };
        assert_eq!((requests("a"), requests("b")), (2, 1));
    }

    #[test(tokio::test)]
    async fn test_invalid_destinations_skip_send() {
        // no send_message_batch rule: any send would fail the call
        let sink = build_routed(vec!["orders-out", "refunds-out"])
            .await
            .unwrap();

        let output = sink
            .sink_messages(vec![
                message("1", "body", Some("nope")),
                message("2", "body", Some("Refunds-Out")),
                message("3", "body", Some("")),
            ])
            .await
            .unwrap();

        let ids: Vec<&str> = output.responses.iter().map(|r| r.id.as_str()).collect();
        assert_eq!(ids, vec!["1", "2", "3"]);
        for resp in &output.responses {
            assert!(resp.status.is_err());
            assert_eq!(resp.code.as_deref(), Some("InvalidDestination"));
            assert_eq!(resp.sender_fault, Some(true));
            assert_eq!(resp.queue_name, None);
        }
        assert!(output.publish_latencies.is_empty());
    }

    #[test(tokio::test)]
    async fn test_empty_batch_returns_ok() {
        let sink = build_routed(vec!["a", "b"]).await.unwrap();

        let output = sink.sink_messages(vec![]).await.unwrap();

        assert!(output.responses.is_empty());
        assert!(output.publish_latencies.is_empty());
    }

    #[test(tokio::test)]
    async fn test_request_error_on_one_queue_returns_err() {
        let failing = mock!(aws_sdk_sqs::Client::send_message_batch).then_error(|| {
            aws_sdk_sqs::operation::send_message_batch::SendMessageBatchError::generic(
                ErrorMetadata::builder().code("AccessDenied").build(),
            )
        });
        let client_a = mock_client(&[queue_url_rule("a"), send_success_rule("a", 0, 1)]);
        let client_b = mock_client(&[queue_url_rule("b"), failing]);
        let sink = SqsSinkBuilder::new(routed_config(vec!["a", "b"]))
            .clients(vec![client_a, client_b])
            .build()
            .await
            .unwrap();

        let result = sink
            .sink_messages(vec![
                message("1", "a-0", Some("a")),
                message("2", "b-0", Some("b")),
            ])
            .await;

        let err = result.expect_err("send should fail").to_string();
        assert!(err.contains("AccessDenied"), "{err}");
    }

    fn message(id: &str, body: &str, destination: Option<&str>) -> SqsSinkMessage {
        SqsSinkMessage {
            id: id.to_string(),
            message_body: Bytes::from(body.to_string()),
            headers: Default::default(),
            destination: destination.map(|d| Bytes::from(d.to_string())),
        }
    }

    fn routed_config(names: Vec<&'static str>) -> SqsSinkConfig {
        SqsSinkConfig {
            region: SQS_DEFAULT_REGION,
            queues: SqsSinkQueues::Routed(names),
            queue_owner_aws_account_id: "123456789012",
            assume_role_config: None,
        }
    }

    fn mock_client(rules: &[Rule]) -> Client {
        let interceptor = rules.iter().fold(
            MockResponseInterceptor::new().rule_mode(RuleMode::MatchAny),
            |interceptor, rule| interceptor.with_rule(rule),
        );
        Client::from_conf(get_test_config_with_interceptor(interceptor))
    }

    async fn build_routed(names: Vec<&'static str>) -> crate::sink::Result<SqsSink> {
        let rules: Vec<Rule> = names.iter().map(|name| queue_url_rule(name)).collect();
        SqsSinkBuilder::new(routed_config(names))
            .client(mock_client(&rules))
            .build()
            .await
    }

    fn queue_url(queue_name: &str) -> String {
        format!("https://sqs.us-west-2.amazonaws.com/123456789012/{queue_name}/")
    }

    fn queue_url_rule(queue_name: &'static str) -> Rule {
        mock!(aws_sdk_sqs::Client::get_queue_url)
            .match_requests(move |inp| inp.queue_name() == Some(queue_name))
            .then_output(move || {
                aws_sdk_sqs::operation::get_queue_url::GetQueueUrlOutput::builder()
                    .queue_url(queue_url(queue_name))
                    .build()
            })
    }

    /// Matches a request to `queue_name` starting at body `{queue_name}-{first}`; acks `count` entries.
    fn send_success_rule(queue_name: &'static str, first: usize, count: usize) -> Rule {
        send_rule(queue_name, first, count, None)
    }

    /// Matches one request with bodies `{queue}-{first}..`, in order; entry `failed` is rejected.
    fn send_rule(
        queue_name: &'static str,
        first: usize,
        count: usize,
        failed: Option<usize>,
    ) -> Rule {
        mock!(aws_sdk_sqs::Client::send_message_batch)
            .match_requests(move |inp| {
                inp.queue_url() == Some(queue_url(queue_name).as_str())
                    && inp
                        .entries()
                        .iter()
                        .map(|entry| entry.message_body().to_string())
                        .eq((first..first + count).map(|i| format!("{queue_name}-{i}")))
            })
            .then_output(move || {
                let successful = (0..count)
                    .filter(|i| Some(*i) != failed)
                    .map(|i| {
                        aws_sdk_sqs::types::SendMessageBatchResultEntry::builder()
                            .id(format!("msg_{i}"))
                            .message_id(format!("msg-id-{i}"))
                            .md5_of_message_body("dummy")
                            .build()
                            .unwrap()
                    })
                    .collect();
                let rejected = failed
                    .map(|i| {
                        BatchResultErrorEntry::builder()
                            .id(format!("msg_{i}"))
                            .code("InvalidParameterValue")
                            .sender_fault(true)
                            .build()
                            .unwrap()
                    })
                    .into_iter()
                    .collect();
                aws_sdk_sqs::operation::send_message_batch::SendMessageBatchOutput::builder()
                    .set_successful(Some(successful))
                    .set_failed(Some(rejected))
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

    fn get_send_message_output() -> Rule {
        let successful = aws_sdk_sqs::types::SendMessageBatchResultEntry::builder()
            .id("msg_0")
            .message_id("msg-id-1")
            .md5_of_message_body("f11a425906289abf8cce1733622834c8")
            .build()
            .unwrap();

        mock!(aws_sdk_sqs::Client::send_message_batch)
            .match_requests(|inp| {
                inp.queue_url().unwrap()
                    == "https://sqs.us-west-2.amazonaws.com/926113353675/test-q/"
            })
            .then_output(move || {
                // Create a vector of successful entries
                let successful_entries = vec![successful.clone()];

                // Create an empty vector for failed entries
                let failed_entries: Vec<BatchResultErrorEntry> = Vec::new();

                aws_sdk_sqs::operation::send_message_batch::SendMessageBatchOutput::builder()
                    .set_successful(Some(successful_entries))
                    .set_failed(Some(failed_entries))
                    .build()
                    .unwrap()
            })
    }

    fn get_send_message_output_with_failed() -> Rule {
        let successful = aws_sdk_sqs::types::SendMessageBatchResultEntry::builder()
            .id("msg_0")
            .message_id("msg-id-1")
            .md5_of_message_body("84769b6348524b3317694d80c0ac6df9")
            .build()
            .unwrap();

        let failed = aws_sdk_sqs::types::BatchResultErrorEntry::builder()
            .id("msg_1")
            .code("InvalidParameterValue")
            .message("The message is too large for the queue.")
            .sender_fault(true)
            .build()
            .unwrap();

        mock!(aws_sdk_sqs::Client::send_message_batch)
            .match_requests(|inp| {
                inp.queue_url().unwrap()
                    == "https://sqs.us-west-2.amazonaws.com/926113353675/test-q/"
            })
            .then_output(move || {
                // Create a vector of successful entries
                let successful_entries = vec![successful.clone()];

                // Create an empty vector for failed entries
                let failed_entries: Vec<BatchResultErrorEntry> = vec![failed.clone()];

                aws_sdk_sqs::operation::send_message_batch::SendMessageBatchOutput::builder()
                    .set_successful(Some(successful_entries))
                    .set_failed(Some(failed_entries))
                    .build()
                    .unwrap()
            })
    }

    fn get_send_message_output_all_fail() -> Rule {
        mock!(aws_sdk_sqs::Client::send_message_batch)
            .match_requests(|inp| {
                inp.queue_url().unwrap()
                    == "https://sqs.us-west-2.amazonaws.com/926113353675/test-q/"
            })
            .then_error(|| {
                aws_sdk_sqs::operation::send_message_batch::SendMessageBatchError::generic(
                    ErrorMetadata::builder()
                        .message("The message is too large for the queue.")
                        .code("InvalidParameterValue")
                        .build(),
                )
            })
    }

    fn get_test_config_with_interceptor(interceptor: MockResponseInterceptor) -> Config {
        aws_sdk_sqs::Config::builder()
            .behavior_version(crate::aws_behavior_version())
            .credentials_provider(make_sqs_test_credentials())
            .region(aws_sdk_sqs::config::Region::new(SQS_DEFAULT_REGION))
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
