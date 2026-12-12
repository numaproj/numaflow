# Edges, Buffers and Buckets

> This document describes the concepts of `Edge`, `Buffer` and `Bucket` in a pipeline.

## Edges

`Edge` is the connection between the vertices, specifically, `edge` is defined in the pipeline spec under `.spec.edges`. No matter if the `to` vertex is a Map, or a Reduce with multiple partitions, it is considered as one edge.

In the following pipeline, there are 3 edges defined (`in` - `atoi`, `atoi` - `compute-sum`, `compute-sum` - `out`).

```yaml
apiVersion: numaflow.numaproj.io/v1alpha1
kind: Pipeline
metadata:
  name: even-odd-sum
spec:
  vertices:
    - name: in
      source:
        http: {}
    - name: atoi
      scale:
        min: 1
      udf:
        container:
          image: quay.io/numaio/numaflow-go/map-even-odd:v0.5.0
    - name: compute-sum
      partitions: 2
      udf:
        container:
          image: quay.io/numaio/numaflow-go/reduce-sum:v0.5.0
        groupBy:
          window:
            fixed:
              length: 60s
          keyed: true
    - name: out
      scale:
        min: 1
      sink:
        log: {}
  edges:
    - from: in
      to: atoi
    - from: atoi
      to: compute-sum
    - from: compute-sum
      to: out
```

Each `edge` could have a name for internal usage, the naming convention is `{namespace}-{pipeline-name}-{from-vertex-name}-{to-vertex-name}`.

An edge carries its data in its own set of [buffers](#buffers), and its watermarks in its own [bucket](#buckets).

## Buffer

`Buffer` is `InterStepBuffer` behind the [edges](#edges), a FIFO queue that carries messages across one edge. Each buffer is backed by a stream in the ISB.

Buffers are owned by the edge. Each edge `from` -> `to` has its own set of buffers, one per [partition](#partition): an edge with a single partition has one buffer, and a multi-partitioned edge has one buffer per partition. The `from` vertex writes to them and the `to` vertex reads from them. For a vertex, the buffers of its outgoing edges are its to buffers and the buffers of its incoming edges are its from buffers.

- A Source vertex has no from buffers and one set of to buffers for each outgoing edge.
- A Sink vertex has no to buffers.
- A vertex with several outgoing edges writes to one set of buffers per outgoing edge.
- A vertex with several incoming edges (a join) reads one set of buffers per incoming edge. Data from different upstream vertices never shares a buffer, so each upstream vertex gets its own back-pressure. For example, a full `x` -> `z` buffer does not block `y` -> `z`.

### JetStream
With the JetStream ISB Service, each buffer is a JetStream stream.

## Partition

An edge can have more than one partition. An edge with `N` partitions has `N` [buffers](#buffer), indexed `0` to `N-1`. The partition index of a buffer is its index on the edge.

`N` is the `partitions` of the edge if set. Otherwise it is the `partitions` of the `to` vertex, which defaults to 1. It is always 1 when the `to` vertex is a non-keyed Reduce.

```yaml
edges:
  - from: x
    to: z
    partitions: 2 # overrides the partitions of z for this edge
  - from: y
    to: z         # uses the partitions of z
```

A vertex reads the sum of the partitions of its incoming edges, so a Map vertex `z` with `partitions: 3` joining `x` (with `partitions: 2` on the edge) and `y` reads 2 + 3 = 5 buffers. A Reduce, or a Map or Sink with ordered processing, needs the same count on every incoming edge, because a key must land on the same partition index on each edge. The validation rejects a pipeline where they differ.

**Writing.** The writer picks a partition for each message by hashing:

- the message keys, if the `to` vertex is a Reduce, or a Map or Sink with [ordered processing](../user-guide/reference/ordered-processing.md) enabled;
- the message offset otherwise, which spreads messages evenly across the partitions.

Every incoming edge of a Reduce uses the same partition count and the same hash. So a key lands on the same partition index on every incoming edge, and partition `i` of all the incoming edges together makes up one logical partition of the `to` vertex.

**Reading.**

- A Map or Sink pod without ordered processing reads every partition of every incoming edge.
- A Reduce pod, or a Map or Sink pod with ordered processing, reads only the partition matching its replica index, on every incoming edge. For a Reduce join `x, y` -> `z`, pod `i` reads partition `i` of both `x` -> `z` and `y` -> `z`, which keeps both sides of a key on one pod.

**Watermarks.** A vertex tracks the watermark of each (incoming edge, partition) pair. The vertex watermark is the minimum across all of them.

**Limits.** `readBatchSize` and `concurrency` apply per buffer, so a vertex's in-flight message ceiling grows with its partition count and its number of incoming edges. See [Multiple partitions and joins](../user-guide/reference/pipeline-tuning.md#multiple-partitions-and-joins).

### Naming

Each buffer is named `{namespace}-{pipeline-name}-{from-vertex-name}-{to-vertex-name}-{partition-index}`. The partition index starts from 0. This naming convention applies to the buffers of Map, Reduce and Sink `to` vertices alike.

For the `even-odd-sum` pipeline above, deployed in the `default` namespace:

| Edge | Partitions | Buffers |
|---|---|---|
| `in` -> `atoi` | 1 | `default-even-odd-sum-in-atoi-0` |
| `atoi` -> `compute-sum` | 2 | `default-even-odd-sum-atoi-compute-sum-0`, `default-even-odd-sum-atoi-compute-sum-1` |
| `compute-sum` -> `out` | 1 | `default-even-odd-sum-compute-sum-out-0` |

The buffer name is used as is for the JetStream stream name and the durable consumer name. NATS limits both to 255 characters, so a pipeline whose generated buffer names are longer than that is rejected at validation time. If that happens, shorten the namespace, pipeline or vertex names.

!!! note
    Buffers were previously owned by the `to` vertex and named `{namespace}-{pipeline-name}-{to-vertex-name}-{partition-index}`. Under that scheme, all the incoming edges of a vertex wrote to the same buffers.

## Buckets

`Bucket` is a K/V store (or a pair of stores) used for watermark propagation.

There are 3 types of buckets in a pipeline:

- `Edge Bucket`: Each edge has a bucket, used for edge watermark propagation, no matter if the vertex that the edge leads to is a Map or a Reduce. The naming convention of an edge bucket is `{namespace}-{pipeline-name}-{from-vertex-name}-{to-vertex-name}`. One edge bucket covers all the partitions of the edge.
- `Source Bucket`: Each Source vertex has a source bucket, used for source watermark propagation. The naming convention of a source bucket is `{namespace}-{pipeline-name}-{vertex-name}_SOURCE`.
- `Sink Bucket`: Sitting on the right side of a Sink vertex, used for sink watermark. The naming convention of a sink bucket is `{namespace}-{pipeline-name}-{vertex-name}_SINK`.

## Diagrams

**Map**
![Diagram](../assets/map-edges-buffers-buckets.png)

**Reduce**
![Diagram](../assets/reduce-edges-buffers-buckets.png)
