# Multi-partitioned Edges

To achieve higher throughput(> 10K but < 30K tps), users can create [pipelines](../../core-concepts/pipeline.md) with multi-partitioned edges. Multi-partitioned edges are only supported for [pipelines](../../core-concepts/pipeline.md) with JetStream as [Inter-Step Buffer](../../core-concepts/inter-step-buffer.md). Please ensure that the JetStream is provisioned with more nodes to support higher throughput.

Each [edge](../../specifications/edges-buffers-buckets.md#edges) is backed by one or more [buffers](../../specifications/edges-buffers-buckets.md#buffer), one per [partition](../../specifications/edges-buffers-buckets.md#partition). An edge with a single partition has one buffer, and a multi-partitioned edge has one buffer per partition. Each buffer is backed by a separate stream in the [Inter-Step Buffer](../../core-concepts/inter-step-buffer.md), for example a JetStream stream.

## Vertex partitions

The `partitions` of a vertex sets the partition count of every incoming edge of the vertex. The following example configures the `cat` vertex to have 3 partitions, so each of its incoming edges has 3 buffers.

```yaml
apiVersion: numaflow.numaproj.io/v1alpha1
kind: Pipeline
metadata:
  name: my-pipeline
spec:
  vertices:
    - name: cat
      partitions: 3
      udf:
        container:
          image: quay.io/numaio/numaflow-go/map-cat:stable # A UDF which simply cats the message
          imagePullPolicy: Always
```

## Edge partitions

An edge can override the partitions of its `to` vertex with its own `partitions`. If it is not set, the edge uses the `partitions` of the `to` vertex, or 1 if that is not set either.

A Map or Sink vertex reads every partition of every incoming edge, so its incoming edges can have different partition counts. In the following example, `cat` joins `in-one` and `in-two`, and reads 2 + 3 = 5 partitions.

```yaml
spec:
  vertices:
    - name: in-one
      source:
        generator: {}
    - name: in-two
      source:
        generator: {}
    - name: cat
      partitions: 3
      udf:
        container:
          image: quay.io/numaio/numaflow-go/map-cat:stable
  edges:
    - from: in-one
      to: cat
      partitions: 2 # overrides the partitions of cat for this edge
    - from: in-two
      to: cat # uses the partitions of cat, i.e. 3
```

A Reduce vertex, or a Map or Sink vertex with [ordered processing](ordered-processing.md), hashes the keys of a message to a partition index and runs one pod per partition index, which reads that partition on every incoming edge. So all of its incoming edges must have the same partition count, and it must match the `partitions` of the vertex if that is set. The number of pods is that partition count. The partition count of a Reduce vertex cannot be changed after it is created.

The partitions of an edge are always 1 when the `to` vertex is a non-keyed Reduce.

## Effect on limits

The `readBatchSize` and `concurrency` limits apply per buffer, i.e. per partition of an edge, so a vertex's in-flight
message ceiling scales with the partitions of its incoming [edges](../../specifications/edges-buffers-buckets.md#edges). Review
[Multiple partitions and joins](pipeline-tuning.md#multiple-partitions-and-joins) when
increasing partitions on a vertex with a non-default `concurrency`.
