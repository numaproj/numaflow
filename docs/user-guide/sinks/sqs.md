# SQS Sink

A `SQS` sink is used to forward messages to one or more AWS SQS queues.

## Configuration

```yaml
spec:
  vertices:
    - name: sqs-output
      sink:
        sqs:
          queueName: "your-queue-name"              # Name of your SQS queue (or use queueNames)
          awsRegion: "us-west-2"                    # Required: AWS region
          queueOwnerAWSAccountID: "123456789012"    # Required: AWS account ID
          assumeRole:                               # Optional: For cross-account access
            roleArn: "arn:aws:iam::123456789012:role/CrossAccount-Role"
```

Set exactly one of `queueName` (a single destination) or `queueNames` (see
[Multiple Queues](#multiple-queues)). Source origin (system metadata
group `sqs`, key `queue_name`) does not change the destination. To branch on origin, use a
UDSink or tagged edges; see [Source Queue Origin](../sources/sqs.md#source-queue-origin).

## Authentication

See [SQS Source - Configuring Credentials](../sources/sqs.md#configuring-credentials-to-access-aws) for authentication options including AWS credentials secrets and IAM roles.

## Message Headers

The SQS sink uses message headers to control SQS-specific behavior. Headers can originate from:
1. The source (e.g., SQS system attributes from an SQS source)
2. User metadata under the `sqs` namespace (merged into headers at the sink)

### Supported Headers

| Header | Description |
|--------|-------------|
| `MessageGroupId` | Required for FIFO queues. Messages with the same group ID are processed in order. |
| `MessageDeduplicationId` | Used for FIFO queues to prevent duplicate message delivery. |
| `DelaySeconds` | Delays message delivery by the specified number of seconds (0-900). |

### FIFO Queue Support

For FIFO queues, the sink automatically extracts `MessageGroupId` and `MessageDeduplicationId` from message headers:

```yaml
apiVersion: numaflow.numaproj.io/v1alpha1
kind: Pipeline
metadata:
  name: sqs-to-sqs-fifo
spec:
  vertices:
    - name: in
      source:
        sqs:
          queueName: "source-queue.fifo"
          awsRegion: "us-west-2"
          queueOwnerAWSAccountID: "123456789012"
          attributeNames:
            - MessageGroupId
            - MessageDeduplicationId
    - name: out
      sink:
        sqs:
          queueName: "destination-queue.fifo"
          awsRegion: "us-west-2"
          queueOwnerAWSAccountID: "123456789012"
  edges:
    - from: in
      to: out
```

In this example, `MessageGroupId` and `MessageDeduplicationId` from the source queue are automatically propagated to the destination FIFO queue.

### Setting Headers via Metadata

User-defined functions can set SQS headers by writing to the `sqs` metadata namespace. These values are merged into the message headers at the sink, allowing UDFs to control FIFO ordering or set delay seconds.

=== "Python"

    ```python
    from pynumaflow.mapper import Messages, Message, Datum, Mapper
    
    def my_handler(keys: list[str], datum: Datum) -> Messages:
        # Process the message
        payload = datum.value
        
        # Set SQS-specific metadata
        messages = Messages()
        messages.append(
            Message(
                value=payload,
                keys=keys,
                tags=[],
                metadata={
                    "sqs": {
                        "MessageGroupId": "order-processing",
                        "MessageDeduplicationId": f"dedup-{datum.id}",
                        "DelaySeconds": "10"
                    }
                }
            )
        )
        return messages
    
    if __name__ == "__main__":
        grpc_server = Mapper(handler=my_handler)
        grpc_server.start()
    ```

=== "Go"

    ```go
    package main
    
    import (
        "context"
        "crypto/sha256"
        "encoding/hex"
        "log"
    
        "github.com/numaproj/numaflow-go/pkg/mapper"
    )
    
    func handle(_ context.Context, keys []string, d mapper.Datum) mapper.Messages {
        // Process the message
        payload := d.Value()
        
        // Set SQS-specific metadata
        metadata := mapper.NewUserMetadata()
        metadata.AddKV("sqs", "MessageGroupId", []byte("order-processing"))
        // Hash the payload so a redelivered message keeps the same ID
        hash := sha256.Sum256(payload)
        metadata.AddKV("sqs", "MessageDeduplicationId", []byte(hex.EncodeToString(hash[:])))
        // Standard queues only, as FIFO queues reject it:
        // metadata.AddKV("sqs", "DelaySeconds", []byte("10"))
    
        return mapper.MessagesBuilder().Append(
            mapper.NewMessage(payload).
                WithKeys(keys).
                WithUserMetadata(metadata),
        )
    }
    
    func main() {
        if err := mapper.NewServer(mapper.MapperFunc(handle)).Start(context.Background()); err != nil {
            log.Fatal(err)
        }
    }
    ```

=== "Java"

    ```java
    package io.numaproj.examples;
    
    import io.numaproj.numaflow.mapper.*;
    
    import java.util.HashMap;
    import java.util.Map;
    
    public class SqsMetadataMapper extends Mapper {
    
        @Override
        public MessageList processMessage(String[] keys, Datum datum) {
            // Process the message
            byte[] payload = datum.getValue();
            
            // Set SQS-specific metadata
            Map<String, Map<String, String>> metadata = new HashMap<>();
            Map<String, String> sqsMetadata = new HashMap<>();
            sqsMetadata.put("MessageGroupId", "order-processing");
            sqsMetadata.put("MessageDeduplicationId", "dedup-" + datum.getId());
            sqsMetadata.put("DelaySeconds", "10");
            metadata.put("sqs", sqsMetadata);
            
            return MessageList.newBuilder()
                    .addMessage(
                            Message.newBuilder()
                                    .value(payload)
                                    .keys(keys)
                                    .metadata(metadata)
                                    .build())
                    .build();
        }
    
        public static void main(String[] args) throws Exception {
            Server server = new Server(new SqsMetadataMapper());
            server.start();
            server.awaitTermination();
        }
    }
    ```

## Multiple Queues

A SQS sink can write to several queues. List them in `queueNames` as an ordered,
comma-separated allowlist. All of them must be in the configured `awsRegion` and
`queueOwnerAWSAccountID`, and all are resolved at startup.

```yaml
sink:
  sqs:
    queueNames: "orders-out,refunds-out"
    awsRegion: "us-west-2"
    queueOwnerAWSAccountID: "123456789012"
```

Set exactly one of `queueName` or `queueNames`.

Each message selects its queue with the user metadata key `queue_names` in group
`sqs` (written `sqs/queue_names`). Headers and system metadata are not used for
routing.

| `sqs/queue_names` value | Result |
|-------------------------|--------|
| Absent | Sent to the first queue in `queueNames` |
| A listed queue name (surrounding whitespace is trimmed, case-sensitive) | Sent to that queue |
| Empty, not listed, a comma-separated list, or not valid UTF-8 | That message fails; it is never sent to the default queue |

In a primary SQS sink, a message with a bad value fails again on every retry, which
holds up the sink and eventually stops the vertex. These failures appear in the logs,
not in the per-queue `sqs_producer_*` metrics.

Reordering `queueNames` changes the default queue. A sink configured with
`queueName` ignores routing metadata.

### Fan-out

Each message goes to at most one queue. To send it to several, have a
[source transformer](../sources/transformer/overview.md) or
[map UDF](../user-defined-functions/map/map.md) emit one copy per queue, each with
its own `sqs/queue_names` value:

```go
func handle(_ context.Context, keys []string, d mapper.Datum) mapper.Messages {
    messages := mapper.MessagesBuilder()
    for _, queue := range []string{"orders-out", "refunds-out"} {
        metadata := mapper.NewUserMetadata()
        metadata.AddKV("sqs", "queue_names", []byte(queue))
        messages = messages.Append(
            mapper.NewMessage(d.Value()).
                WithKeys(keys).
                WithUserMetadata(metadata),
        )
    }
    return messages
}
```

### Things to Watch For

- **Shared key:** `sqs/queue_names` is pipeline-wide, so any multi-queue SQS sink
  that receives the message reads it, and a sink whose list lacks the value fails
  the message. Route messages to the intended sink with
  [conditional forwarding](../reference/conditional-forwarding.md) (tags), or
  change or clear the key upstream. The user metadata returned by a transformer
  or map UDF replaces the incoming user metadata.
- **Upstream attributes:** an [SQS source](../sources/sqs.md#custom-attributes)
  turns string message attributes into `sqs` user metadata, so an incoming
  attribute named `queue_names` acts as a routing value.
- **FIFO and `DelaySeconds`:** FIFO queues reject a per-message `DelaySeconds`,
  which fails that message.
- **Fallback and onSuccess:** if the primary SQS sink uses `queueNames`, a
  [fallback](./fallback.md) or [onSuccess](./on-success.md) SQS sink must use
  `queueName`.
- **Failures:** a failed send request (to any queue) stops the vertex. Other
  queues or batches may already have accepted messages, so redelivery can
  produce duplicates (at-least-once).

## Example Pipeline

```yaml
apiVersion: numaflow.numaproj.io/v1alpha1
kind: Pipeline
metadata:
  name: http-to-sqs
spec:
  vertices:
    - name: in
      source:
        http: {}
    - name: process
      udf:
        container:
          image: my-processor:latest
    - name: out
      sink:
        sqs:
          queueName: "output-queue"
          awsRegion: "us-west-2"
          queueOwnerAWSAccountID: "123456789012"
  edges:
    - from: in
      to: process
    - from: process
      to: out
```

