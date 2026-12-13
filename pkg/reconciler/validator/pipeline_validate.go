/*
Copyright 2022 The Numaproj Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package validator

import (
	"fmt"
	"regexp"
	"strings"

	"k8s.io/apimachinery/pkg/util/intstr"
	k8svalidation "k8s.io/apimachinery/pkg/util/validation"

	dfv1 "github.com/numaproj/numaflow/pkg/apis/numaflow/v1alpha1"
)

func ValidatePipeline(pl *dfv1.Pipeline) error {
	if pl == nil {
		return fmt.Errorf("nil pipeline")
	}

	if errs := k8svalidation.IsDNS1035Label(pl.Name); len(errs) > 0 {
		return fmt.Errorf("invalid pipeline name %q, %v", pl.Name, errs)
	}

	if len(pl.Spec.Vertices) == 0 {
		return fmt.Errorf("empty vertices")
	}
	if len(pl.Spec.Edges) == 0 {
		return fmt.Errorf("no edges defined")
	}
	names := make(map[string]bool)
	sources := make(map[string]dfv1.AbstractVertex)
	sinks := make(map[string]dfv1.AbstractVertex)
	for _, v := range pl.Spec.Vertices {
		if names[v.Name] {
			return fmt.Errorf("duplicate vertex name %q", v.Name)
		}
		names[v.Name] = true

		if v.Source == nil && v.Sink == nil && v.UDF == nil {
			return fmt.Errorf("invalid vertex %q, it could only be either a source, or a sink, or a UDF", v.Name)
		}
		if v.Source != nil {
			if v.Sink != nil || v.UDF != nil {
				return fmt.Errorf("invalid vertex %q, only one of 'source', 'sink' and 'udf' can be specified", v.Name)
			}
			if len(pl.GetToEdges(v.Name)) == 0 || len(pl.GetFromEdges(v.Name)) > 0 {
				return fmt.Errorf("invalid vertex %q, source must have 0 from edges and at least 1 to edge", v.Name)
			}
			sources[v.Name] = v
		}
		if v.Sink != nil {
			if v.Source != nil || v.UDF != nil {
				return fmt.Errorf("invalid vertex %q, only one of 'source', 'sink' and 'udf' can be specified", v.Name)
			}
			if len(pl.GetFromEdges(v.Name)) == 0 || len(pl.GetToEdges(v.Name)) > 0 {
				return fmt.Errorf("invalid vertex %q, sink must have 0 to edges and at least 1 from edge", v.Name)
			}
			sinks[v.Name] = v
		}
		if v.UDF != nil {
			if v.Source != nil || v.Sink != nil {
				return fmt.Errorf("invalid vertex %q, only one of 'source', 'sink' and 'udf' can be specified", v.Name)
			}
			if len(pl.GetToEdges(v.Name)) == 0 || len(pl.GetFromEdges(v.Name)) == 0 {
				return fmt.Errorf("invalid vertex %q, UDF must have to and from edges", v.Name)
			}
		}
	}

	if len(sources) == 0 {
		return fmt.Errorf("pipeline has no source, at least one vertex with 'source' defined is required")
	}

	if len(sinks) == 0 {
		return fmt.Errorf("pipeline has no sink, at least one vertex with 'sink' defined is required")
	}

	labels := pl.GetLabels()
	if _, ok := labels[dfv1.KeyServingPipelineName]; !ok {
		for sinkName, sinVtxCfg := range sinks {
			if sinVtxCfg.Sink.Serve != nil {
				return fmt.Errorf("builtin 'serve' sink used in %q vertex is only allowed with ServingPipeline", sinkName)
			}
		}
	}

	var servingSource *dfv1.AbstractVertex
	for _, srcVtx := range sources {
		if srcVtx.Source.Serving != nil {
			servingSource = &srcVtx
			break
		}
	}
	if servingSource != nil {
		for _, v := range pl.Spec.Vertices {
			if v.IsReduceUDF() {
				return fmt.Errorf("pipeline has a Serving source %q and a reduce vertex %q. Reduce is not supported with Serving source", servingSource.Name, v.Name)
			}
		}
	}

	namesInEdges := make(map[string]bool)
	toFromEdge := make(map[string]bool)
	for _, e := range pl.Spec.Edges {
		if e.From == "" || e.To == "" {
			return fmt.Errorf("invalid edge: both from and to need to be specified")
		}
		if !names[e.From] {
			return fmt.Errorf("invalid edge: no vertex named %q", e.From)
		}
		if !names[e.To] {
			return fmt.Errorf("invalid edge: no vertex named %q", e.To)
		}
		namesInEdges[e.From] = true
		namesInEdges[e.To] = true
		// check for redundant edges
		if _, existing := toFromEdge[e.From+e.To]; existing {
			return fmt.Errorf("cannot define multiple edges from vertex %q to vertex %q", e.From, e.To)
		} else {
			toFromEdge[e.From+e.To] = true
		}

		if e.Conditions != nil {
			if len(e.Conditions.Tags.Values) == 0 {
				return fmt.Errorf("invalid edge: conditional forwarding requires at least one tag value")
			}
		}
	}

	if len(namesInEdges) != len(names) {
		return fmt.Errorf("not all the vertex names are defined in edges")
	}

	if isAForest(pl) {
		return fmt.Errorf("invalid pipeline, cannot be disjointed")
	}

	// Prevent pipelines with Cycles in the case that there is a Reduce Vertex at the point of the cycle or to the right of it.
	// Whenever there's a cycle, there will inherently be "late data", and we don't want late data for a Reduce Vertex, which may
	// have already "closed the book" on the data's time window.
	if err := validateCycles(&pl.Spec); err != nil {
		return err
	}

	if pl.Spec.Limits != nil {
		if err := validateRateLimit(pl.Spec.Limits.RateLimit); err != nil {
			return fmt.Errorf("invalid pipeline limits: %w", err)
		}
	}

	for _, v := range pl.Spec.Vertices {
		if err := validateVertex(v); err != nil {
			return err
		}
		// The length of "{pipeline}-{vertex}-headless" can not be longer than 63.
		if errs := k8svalidation.IsDNS1035Label(fmt.Sprintf("%s-%s-headless", pl.Name, v.Name)); len(errs) > 0 {
			return fmt.Errorf("the length of the pipeline name plus the vertex name is over the max limit. (%s-%s), %v", pl.Name, v.Name, errs)
		}
	}

	if err := validateSideInputs(*pl); err != nil {
		return err
	}

	if err := validateIdleSource(*pl); err != nil {
		return err
	}

	if err := validateOrderedProcessing(*pl); err != nil {
		return err
	}

	if err := validateEdgePartitions(*pl); err != nil {
		return err
	}

	if err := validateBufferNameLength(*pl); err != nil {
		return err
	}

	if err := validateUniqueBufferNames(*pl); err != nil {
		return err
	}

	return nil
}

// validateUniqueBufferNames rejects a pipeline in which two edges generate the same
// buffer name or the same watermark bucket name. Both join the vertex names with "-",
// and vertex names can contain "-", so edges such as "a" -> "b-c" and "a-b" -> "c"
// would otherwise silently share one JetStream stream and mix their data. Buffers and
// buckets are separate JetStream resources, so each is only checked against its own kind.
func validateUniqueBufferNames(pl dfv1.Pipeline) error {
	bufferOwners := make(map[string]dfv1.Edge)
	bucketOwners := make(map[string]dfv1.Edge)
	claim := func(owners map[string]dfv1.Edge, kind, name string, e dfv1.Edge) error {
		if other, ok := owners[name]; ok {
			return fmt.Errorf("edges %q -> %q and %q -> %q both generate the %s name %q; rename a vertex so the names differ", other.From, other.To, e.From, e.To, kind, name)
		}
		owners[name] = e
		return nil
	}
	for _, e := range pl.ListAllEdges() {
		for _, b := range dfv1.GenerateBufferNames(pl.Namespace, pl.Name, e.From, e.To, pl.GetEdgePartitionCount(e)) {
			if err := claim(bufferOwners, "buffer", b, e); err != nil {
				return err
			}
		}
		if err := claim(bucketOwners, "watermark bucket", dfv1.GenerateEdgeBucketName(pl.Namespace, pl.Name, e.From, e.To), e); err != nil {
			return err
		}
	}
	return nil
}

// validateBufferNameLength rejects a pipeline whose edges would generate an ISB
// buffer name longer than the NATS limit. A buffer name is used verbatim as the
// JetStream stream name and durable consumer name, so an over-long name fails at
// buffer-creation time with an opaque NATS error; catching it at admission points
// at the offending edge instead. Edge-owned names embed both vertex names, so this
// is reachable with long-but-individually-valid namespace, pipeline, and vertex
// names.
func validateBufferNameLength(pl dfv1.Pipeline) error {
	for _, e := range pl.ListAllEdges() {
		// Partition index only grows the name by a digit or two; the highest index
		// is the longest, so checking it covers every partition of the edge.
		// GetEdgePartitionCount returns 0 for an unknown vertex, so floor the index at 0.
		lastPartition := pl.GetEdgePartitionCount(e) - 1
		if lastPartition < 0 {
			lastPartition = 0
		}
		name := dfv1.GenerateBufferName(pl.Namespace, pl.Name, e.From, e.To, lastPartition)
		if len(name) > dfv1.MaxBufferNameLength {
			return fmt.Errorf("the generated buffer name %q for edge %q -> %q is %d characters, over the max limit of %d; shorten the namespace, pipeline, or vertex names", name, e.From, e.To, len(name), dfv1.MaxBufferNameLength)
		}
	}
	return nil
}

// validateIdleSource validates the idle source watermark config.
// The threshold should be greater than or equal to incrementBy.
func validateIdleSource(pl dfv1.Pipeline) error {
	if pl.Spec.Watermark.IdleSource != nil {
		if pl.Spec.Watermark.IdleSource.Threshold == nil {
			return fmt.Errorf("invalid idle source watermark config, threshold is missing")
		} else if pl.Spec.Watermark.IdleSource.Threshold.Duration <= 0 {
			return fmt.Errorf("invalid idle source watermark config, threshold should be greater than 0")
		} else if pl.Spec.Watermark.IdleSource.IncrementBy == nil {
			return fmt.Errorf("invalid idle source watermark config, incrementBy is missing")
		} else if pl.Spec.Watermark.IdleSource.IncrementBy.Duration <= 0 {
			return fmt.Errorf("invalid idle source watermark config, incrementBy should be greater than 0")
		} else if pl.Spec.Watermark.IdleSource.Threshold.Duration < pl.Spec.Watermark.IdleSource.IncrementBy.Duration {
			return fmt.Errorf("invalid idle source watermark config, threshold should be greater than or equal to incrementBy")
		} else if pl.Spec.Watermark.IdleSource.InitSourceDelay != nil {
			if pl.Spec.Watermark.IdleSource.InitSourceDelay.Duration <= 0 {
				return fmt.Errorf("invalid idle source watermark config, initSourceDelay should be greater than 0")
			} else if pl.Spec.Watermark.IdleSource.InitSourceDelay.Duration < pl.Spec.Watermark.IdleSource.Threshold.Duration {
				return fmt.Errorf("invalid idle source watermark config, initSourceDelay should be greater than or equal to threshold")
			}
		}
	}
	return nil
}

func validateVertex(v dfv1.AbstractVertex) error {
	if errs := k8svalidation.IsDNS1035Label(v.Name); len(errs) > 0 {
		return fmt.Errorf("invalid vertex name %q, %v", v.Name, errs)
	}
	if v.Scale.Cron != nil && !v.IsASource() {
		return fmt.Errorf("vertex %q: cron autoscaling is only supported for source vertices", v.Name)
	}
	if err := validateCronScaling(v.Scale); err != nil {
		return fmt.Errorf("vertex %q: invalid scale.cron: %w", v.Name, err)
	}
	if err := validateScaleBounds(v.Scale); err != nil {
		return fmt.Errorf("vertex %q: %w", v.Name, err)
	}
	if v.Limits != nil {
		if err := validateRateLimit(v.Limits.RateLimit); err != nil {
			return fmt.Errorf("vertex %q: %w", v.Name, err)
		}
	}
	if v.Partitions != nil {
		if *v.Partitions < 0 {
			return fmt.Errorf("vertex %q: number of partitions should not be smaller than 0", v.Name)
		}
		if *v.Partitions > 1 && v.IsReduceUDF() && !v.UDF.GroupBy.Keyed {
			return fmt.Errorf("vertex %q: partitions should not > 1 for non-keyed reduce vertices", v.Name)
		}
		if *v.Partitions > 1 && v.IsASource() {
			return fmt.Errorf("vertex %q: partitions should not > 1 for source vertices", v.Name)
		}
	}
	// Validate the update strategy.
	maxUvail := v.UpdateStrategy.GetRollingUpdateStrategy().GetMaxUnavailable()
	maxUvailVal, err := intstr.GetScaledValueFromIntOrPercent(&maxUvail, 1, true) // maxUnavailable should be an interger or a percentage in string
	if err != nil {
		return fmt.Errorf("vertex %q: invalid maxUnavailable: %w", v.Name, err)
	}
	if maxUvailVal <= 0 { // a non-positive maxUnavailable would never allow the rolling update to progress
		return fmt.Errorf("vertex %q: invalid maxUnavailable %q, it must be greater than 0", v.Name, maxUvail.String())
	}

	for _, ic := range v.InitContainers {
		if isReservedContainerName(ic.Name) {
			return fmt.Errorf("vertex %q: init container name %q is reserved for containers created by numaflow", v.Name, ic.Name)
		}
	}
	if len(v.Sidecars) != 0 && v.Source != nil {
		return fmt.Errorf(`vertex %q: "sidecars" are not supported for source vertices`, v.Name)
	}
	for _, sc := range v.Sidecars {
		if isReservedContainerName(sc.Name) {
			return fmt.Errorf("vertex %q: sidecar container name %q is reserved for containers created by numaflow", v.Name, sc.Name)
		}
	}
	if v.Source != nil {
		if err := validateSource(*v.Source); err != nil {
			return fmt.Errorf("invalid vertex %q: %w", v.Name, err)
		}
		return nil
	}

	if v.UDF != nil {
		if err := validateUDF(*v.UDF); err != nil {
			return fmt.Errorf("invalid vertex %q: %w", v.Name, err)
		}
		return nil
	}

	if v.Sink != nil {
		if err := validateSink(*v.Sink); err != nil {
			return fmt.Errorf("invalid vertex %q: %w", v.Name, err)
		}
		return nil
	}
	return nil
}

func validateUDF(udf dfv1.UDF) error {
	if udf.GroupBy != nil {
		return validateReduceUDF(udf)
	} else {
		return validateMapUDF(udf)
	}
}

func validateMapUDF(udf dfv1.UDF) error {
	if udf.Container == nil || udf.Container.Image == "" {
		return fmt.Errorf("invalid udf spec, a customized image is required")
	}

	if udf.RetryStrategy != nil {
		if err := hasValidNonSinkRetryStrategy(*udf.RetryStrategy); err != nil {
			return err
		}
	}

	return nil
}

func validateReduceUDF(udf dfv1.UDF) error {
	if udf.Container != nil {
		if udf.Container.Image == "" {
			return fmt.Errorf("invalid udf spec, a customized image is required")
		}
	}

	if udf.RetryStrategy != nil {
		return fmt.Errorf("invalid udf spec, retryStrategy not supported for reduce udf")
	}

	f := udf.GroupBy.Window.Fixed
	s := udf.GroupBy.Window.Sliding
	ss := udf.GroupBy.Window.Session
	accum := udf.GroupBy.Window.Accumulator

	storage := udf.GroupBy.Storage
	if f == nil && s == nil && ss == nil && accum == nil {
		return fmt.Errorf(`invalid "groupBy.window", no windowing strategy specified`)
	}
	if f != nil && s != nil {
		return fmt.Errorf(`invalid "groupBy.window", either fixed or sliding is allowed, not both`)
	}
	if f != nil && ss != nil {
		return fmt.Errorf(`invalid "groupBy.window", either fixed or session is allowed, not both`)
	}
	if s != nil && ss != nil {
		return fmt.Errorf(`invalid "groupBy.window", either sliding or session is allowed, not both`)
	}

	if f != nil && f.Length == nil {
		return fmt.Errorf(`invalid "groupBy.window.fixed", "length" is missing`)
	}
	if s != nil && (s.Length == nil) {
		return fmt.Errorf(`invalid "groupBy.window.sliding", "length" is missing`)
	}
	if s != nil && (s.Slide == nil) {
		return fmt.Errorf(`invalid "groupBy.window.sliding", "slide" is missing`)
	}
	if ss != nil && ss.Timeout == nil {
		return fmt.Errorf(`invalid "groupBy.window.session", "timeout" is missing`)
	}
	if accum != nil && accum.Timeout == nil {
		return fmt.Errorf(`invalid "groupBy.window.accumulator", "timeout" is missing`)
	}
	if storage == nil {
		return fmt.Errorf(`invalid "groupBy", "storage" is missing`)
	}
	if storage.PersistentVolumeClaim == nil && storage.EmptyDir == nil && storage.NoStore == nil {
		return fmt.Errorf(`invalid "groupBy.storage", type of storage to use is missing`)
	}
	if storage.PersistentVolumeClaim != nil && storage.EmptyDir != nil {
		return fmt.Errorf(`invalid "groupBy.storage", either emptyDir or persistentVolumeClaim is allowed, not both`)
	}
	if storage.PersistentVolumeClaim != nil && storage.NoStore != nil {
		return fmt.Errorf(`invalid "groupBy.storage", either none or persistentVolumeClaim is allowed, not both`)
	}
	if storage.EmptyDir != nil && storage.NoStore != nil {
		return fmt.Errorf(`invalid "groupBy.storage", either none or emptyDir is allowed, not both`)
	}

	return nil
}

func validateSideInputs(pl dfv1.Pipeline) error {
	sideInputs := make(map[string]bool)
	for _, si := range pl.Spec.SideInputs {
		if si.Name == "" {
			return fmt.Errorf("side input name is missing")
		}
		if _, existing := sideInputs[si.Name]; existing {
			return fmt.Errorf("side input %q is defined more than once", si.Name)
		}
		sideInputs[si.Name] = true
		if si.Container == nil {
			return fmt.Errorf("side input %q: container is missing", si.Name)
		}
		if si.Container.Image == "" {
			return fmt.Errorf("side input %q: image is missing", si.Name)
		}
		if si.Trigger == nil {
			return fmt.Errorf("side input %q: trigger is missing", si.Name)
		}
		if len(si.Trigger.Schedule) == 0 {
			return fmt.Errorf("side input %q: schedule is required", si.Name)
		}
	}
	for _, v := range pl.Spec.Vertices {
		namesInVertex := make(map[string]bool)
		for _, si := range v.SideInputs {
			if _, existing := sideInputs[si]; !existing {
				return fmt.Errorf("vertex %q: side input %q is not defined", v.Name, si)
			}
			if _, existing := namesInVertex[si]; existing {
				return fmt.Errorf("vertex %q: side input %q is defined more than once", v.Name, si)
			}
			namesInVertex[si] = true
		}
	}
	return nil
}

func isReservedContainerName(name string) bool {
	return name == dfv1.CtrInit ||
		name == dfv1.CtrMain ||
		name == dfv1.CtrUdf ||
		name == dfv1.CtrUdsink ||
		name == dfv1.CtrUdtransformer ||
		name == dfv1.CtrUdsource ||
		name == dfv1.CtrUdSideInput ||
		name == dfv1.CtrInitSideInputs ||
		name == dfv1.CtrSideInputsWatcher ||
		name == dfv1.CtrFallbackUdsink ||
		name == dfv1.CtrOnSuccessUdsink
}

// validateCycles verifies that there are no invalid cycles in the pipeline.
// An invalid cycle has a Reduce Vertex at or to the right of the cycle. Whenever there's a cycle,
// there will inherently be "late data", and we don't want late data for a Reduce Vertex, which may
// have already "closed the book" on the data's time window.
func validateCycles(pipelineSpec *dfv1.PipelineSpec) error {
	verticesByName := pipelineSpec.GetVerticesByName()
	edges, err := toVerticesMappedByFrom(pipelineSpec.Edges, verticesByName)
	if err != nil {
		return err
	}

	// first find the cycles, if any
	cycles, err := getCycles(pipelineSpec)
	if err != nil {
		return err
	}
	// need to make sure none of the cycles have a Reduce Vertex at or to the right of the cycle
	for cycleVertexName := range cycles {
		cycleVertex, found := verticesByName[cycleVertexName]
		if !found {
			return fmt.Errorf("something went wrong: no Vertex found with name %q", cycleVertexName)
		}
		invalidReduce := edges.findVertex(cycleVertex, map[string]struct{}{}, func(v *dfv1.AbstractVertex) bool {
			return v.IsReduceUDF()
		})
		if invalidReduce {
			return fmt.Errorf("there's a Reduce Vertex at or to the right of a Cycle occurring at Vertex %q", cycleVertexName)
		}
	}

	return nil
}

// getCycles locates the vertices where there's a Cycle, if any
// eg. if A->B->A, then return A
// Since there are multiple Sources, and since each Source produces a Tree, then we can return multiple Cycles
func getCycles(pipelineSpec *dfv1.PipelineSpec) (map[string]struct{}, error) {
	edges, err := toVerticesMappedByFrom(pipelineSpec.Edges, pipelineSpec.GetVerticesByName())
	if err != nil {
		return nil, err
	}

	sources := pipelineSpec.GetSourcesByName()
	cycles := map[string]struct{}{} // essentially a Set of cycle Vertex names

	// consolidate the Cycles from all Sources
	for _, sourceVertex := range sources {
		cyclesFromSource := edges.getCyclesFromVertex(sourceVertex, map[string]struct{}{})
		for cycleVertex := range cyclesFromSource {
			cycles[cycleVertex] = struct{}{}
		}
	}

	return cycles, nil
}

// getCyclesFromVertex returns the cycles detected if any, starting from startVertex
// This is a recursive function. Each iteration we keep track of the visited Vertices in order to detect a cycle.
func (edges verticesByFrom) getCyclesFromVertex(startVertex *dfv1.AbstractVertex, visited map[string]struct{}) map[string]struct{} {

	toVertices, found := edges[startVertex.Name]
	// base case: no Edges stem from this Vertex
	if !found {
		return map[string]struct{}{}
	}

	// check for cycle
	_, alreadyVisited := visited[startVertex.Name]
	if alreadyVisited {
		return map[string]struct{}{startVertex.Name: {}}
	}
	// add this Vertex to our Set
	visited[startVertex.Name] = struct{}{}

	// recurse the Edges of this Vertex, looking for cycles
	cyclesFound := make(map[string]struct{})
	for _, toVertex := range toVertices {
		newCycles := edges.getCyclesFromVertex(toVertex, visited)
		for cycleVertex := range newCycles {
			cyclesFound[cycleVertex] = struct{}{}
		}
	}

	delete(visited, startVertex.Name) // pop

	return cyclesFound
}

// findVertex determines if any Vertex starting from this one meets some condition
// This is a recursive function. Each iteration we keep track of the visited Vertices in order not to get in an infinite loop
func (edges verticesByFrom) findVertex(startVertex *dfv1.AbstractVertex, visited map[string]struct{}, f func(*dfv1.AbstractVertex) bool) bool {

	// first try the condition on this vertex
	if f(startVertex) {
		return true
	}

	toVertices, found := edges[startVertex.Name]
	// base case: no Edges stem from this Vertex
	if !found {
		return false
	}

	// if we've arrived at a cycle, then stop
	_, alreadyVisited := visited[startVertex.Name]
	if alreadyVisited {
		return false
	}
	// keep track of visited vertices so we don't get into an infinite loop
	visited[startVertex.Name] = struct{}{}

	// recurse
	for _, toVertex := range toVertices {
		if edges.findVertex(toVertex, visited, f) {
			return true
		}
	}

	delete(visited, startVertex.Name) // pop

	return false
}

type verticesByFrom map[string][]*dfv1.AbstractVertex

// toVerticesMappedByFrom is a helper function to create a map of "To Vertices" from their "From Vertex"
func toVerticesMappedByFrom(edges []dfv1.Edge, verticesByName map[string]*dfv1.AbstractVertex) (verticesByFrom, error) {
	mappedEdges := make(verticesByFrom)
	for _, edge := range edges {
		_, found := mappedEdges[edge.From]
		if !found {
			mappedEdges[edge.From] = make([]*dfv1.AbstractVertex, 0)
		}
		toVertex, found := verticesByName[edge.To]
		if !found {
			return nil, fmt.Errorf("no vertex found of name %q", edge.To)
		}
		mappedEdges[edge.From] = append(mappedEdges[edge.From], toVertex)
	}
	return mappedEdges, nil
}

// isAForest determines if the pipeline is a disjointed graph ie. multiple pipelines defined in the spec
func isAForest(pl *dfv1.Pipeline) bool {

	visited := map[string]struct{}{}
	buildVisitedMap(pl.Spec.Vertices[0].Name, visited, pl)

	// if we have not visited every vertex in the graph, it is a forest
	return len(visited) != len(pl.Spec.Vertices)

}

// buildVisitedMap is a helper function that traverses the pipeline using DFS
// This is a recursive function. Each iteration we are building our visited map to check in the parent function.
func buildVisitedMap(vtxName string, visited map[string]struct{}, pl *dfv1.Pipeline) {
	visited[vtxName] = struct{}{}

	// construct list of all to and from vertices
	neighbors := make(map[string]string)
	toEdges := pl.GetToEdges(vtxName)
	fromEdges := pl.GetFromEdges(vtxName)
	for _, e := range toEdges {
		neighbors[e.To] = e.To
	}
	for _, e := range fromEdges {
		neighbors[e.From] = e.From
	}

	// visit all to and from vertices
	for _, v := range neighbors {
		if _, alreadyVisited := visited[v]; !alreadyVisited {
			buildVisitedMap(v, visited, pl)
		}
	}

}

func validateSource(source dfv1.Source) error {
	if err := validateTransformer(source.UDTransformer); err != nil {
		return err
	}
	// TODO: add more validations for each source type
	if source.UDSource != nil {
		if source.UDSource.Container == nil || source.UDSource.Container.Image == "" {
			return fmt.Errorf("invalid user-defined source spec, a customized image is required")
		}
		if source.HTTP != nil || source.Kafka != nil || source.Nats != nil || source.Generator != nil {
			return fmt.Errorf("invalid user-defined source spec, only one of 'http', 'kafka', 'nats', 'generator' and 'udSource' can be specified")
		}
	}

	// SQS source validation
	if source.Sqs != nil {
		if err := validateSQSSource(*source.Sqs); err != nil {
			return fmt.Errorf("invalid SQS source: %w", err)
		}
	}

	// HTTP source validation
	if source.HTTP != nil {
		if err := validateHTTPSource(*source.HTTP); err != nil {
			return fmt.Errorf("invalid HTTP source: %w", err)
		}
	}

	if source.Pulsar != nil {
		if err := validatePulsarSource(*source.Pulsar); err != nil {
			return fmt.Errorf("invalid Pulsar source: %w", err)
		}
	}

	return nil
}

func validatePulsarSource(pulsar dfv1.PulsarSource) error {
	if pulsar.FlowPermits != nil && *pulsar.FlowPermits == 0 {
		return fmt.Errorf("'flowPermits' must be greater than 0")
	}
	if pulsar.ReceiverQueueSize != nil && *pulsar.ReceiverQueueSize == 0 {
		return fmt.Errorf("'receiverQueueSize' must be greater than 0")
	}
	return nil
}

// httpEndpointRegex matches a valid HTTP source endpoint: one or more path
// segments of URL-safe characters separated by single slashes, with no leading
// or trailing slash. This rejects empty values, leading slashes (which would
// produce an unreachable "/vertices//..." route), and path-parameter syntax
// such as "{id}" or ":id" that would panic the Axum router at pod startup.
var httpEndpointRegex = regexp.MustCompile(`^[A-Za-z0-9\-._~]+(/[A-Za-z0-9\-._~]+)*$`)

// validateHTTPSource validates the HTTP source configuration. The endpoint, when
// set, is served under the "/vertices/" prefix by the runtime, so it must be a
// clean relative path. An invalid value would otherwise be accepted at admission
// and then crash-loop the source pod when the router is built.
func validateHTTPSource(http dfv1.HTTPSource) error {
	if http.Endpoint == "" {
		return nil
	}
	if !httpEndpointRegex.MatchString(http.Endpoint) {
		return fmt.Errorf("invalid endpoint %q, must be one or more '/'-separated path segments using characters [A-Za-z0-9-._~], with no leading or trailing slash", http.Endpoint)
	}
	for seg := range strings.SplitSeq(http.Endpoint, "/") {
		if seg == "." || seg == ".." {
			return fmt.Errorf("invalid endpoint %q, path segments '.' and '..' are not allowed", http.Endpoint)
		}
	}
	return nil
}

func validateTransformer(udTransformer *dfv1.UDTransformer) error {
	if transformer := udTransformer; transformer != nil {
		if transformer.Container == nil || transformer.Container.Image == "" {
			return fmt.Errorf("invalid source transformer, specify a customized image")
		}

		if transformer.RetryStrategy != nil {
			if err := hasValidNonSinkRetryStrategy(*transformer.RetryStrategy); err != nil {
				return err
			}
		}
	}

	return nil
}

// validateSink initiates the validation of the sink spec
func validateSink(sink dfv1.Sink) error {
	// check the sinks retry strategy validity.
	if err := hasValidSinkRetryStrategy(sink); err != nil {
		return err
	}
	// TODO: add more validations for each sink type

	// SQS sink validation
	if sink.Sqs != nil {
		if err := validateSQSSink(*sink.Sqs); err != nil {
			return fmt.Errorf("invalid SQS sink: %w", err)
		}
	}

	return nil
}

// HasValidSinkRetryStrategy checks if the provided RetryStrategy is valid based on the sink's configuration.
// This validation ensures that the retry strategy is compatible with the sink's current setup
func hasValidSinkRetryStrategy(s dfv1.Sink) error {
	// If the OnFailure strategy is set to fallback, but no fallback sink is provided in the Sink struct,
	// we return an error
	if s.RetryStrategy.OnFailure != nil && *s.RetryStrategy.OnFailure == dfv1.OnFailureFallback && !hasValidFallbackSink(&s) {
		return fmt.Errorf("given OnFailure strategy is fallback but fallback sink is not provided")
	}

	if err := hasValidBackOff(s.RetryStrategy.BackOff); err != nil {
		return err
	}

	// If no errors are found, the function returns nil indicating the validation passed.
	return nil
}

// hasValidNonSinkRetryStrategy checks if the provided RetryStrategy is valid for non-sink components.
func hasValidNonSinkRetryStrategy(retryStrategy dfv1.RetryStrategy) error {
	// If the OnFailure strategy is set to fallback, but no fallback sink is provided in the Sink struct,
	// we return an error
	if retryStrategy.OnFailure != nil && *retryStrategy.OnFailure == dfv1.OnFailureFallback {
		return fmt.Errorf("given fallback OnFailure strategy is not currently supported")
	}

	if err := hasValidBackOff(retryStrategy.BackOff); err != nil {
		return err
	}

	// If no errors are found, the function returns nil indicating the validation passed.
	return nil
}

// hasValidBackOff checks if the provided backoff in the retry strategy is valid
func hasValidBackOff(backOff *dfv1.Backoff) error {
	if backOff != nil {
		// If steps are provided in the strategy they cannot be 0, as we do not allow no tries for writing
		if backOff.Steps != nil && *backOff.Steps == 0 {
			return fmt.Errorf("steps in backoff strategy cannot be 0")
		}
		// If factor is provided in the strategy it should be greater than or equal to 1
		if backOff.Factor != nil && *backOff.Factor < 1 {
			return fmt.Errorf("factor in backoff strategy cannot be less than 1")
		}

		// If cap and interval are provided, cap must be greater than or equal to interval
		if backOff.Cap != nil && backOff.Interval != nil {
			if backOff.Cap.Duration < backOff.Interval.Duration {
				return fmt.Errorf("cap in backoff strategy cannot be less than interval")
			}
		}

		// If cap is provided but interval isn't, cap must be greater than or equal to default interval value
		if backOff.Cap != nil && backOff.Interval == nil {
			if backOff.Cap.Duration < dfv1.DefaultRetryInterval {
				return fmt.Errorf("cap in backoff strategy cannot be less than default interval value, if interval is not provided")
			}
		}

		// If jitter is provided, it should be greater than or equal to 0 and less than 1
		// Jitter is typically used to introduce small random variations to avoid synchronized retries
		// A jitter value less than 1 ensures that the delay remains within a reasonable range around the base delay.
		if backOff.Jitter != nil && (*backOff.Jitter < 0 || *backOff.Jitter >= 1) {
			return fmt.Errorf("jitter in backoff strategy should be between 0 and 1")
		}
	}

	return nil
}

// HasValidFallbackSink checks if the Sink vertex has a valid fallback sink configured
func hasValidFallbackSink(s *dfv1.Sink) bool {
	return s.Fallback != nil && s.Fallback.IsAnySinkSpecified()
}

// validateAWSAssumeRole validates AWS assume role configuration for any AWS service
func validateAWSAssumeRole(assumeRole *dfv1.AWSAssumeRole) error {
	if assumeRole == nil {
		return nil // optional field
	}

	// RoleARN is required
	if assumeRole.RoleARN == "" {
		return fmt.Errorf("roleArn is required for assume role configuration")
	}

	// Basic ARN validation
	if !strings.HasPrefix(assumeRole.RoleARN, "arn:aws:iam::") || !strings.Contains(assumeRole.RoleARN, ":role/") {
		return fmt.Errorf("roleArn must be a valid AWS IAM role ARN")
	}

	// Validate duration if specified
	if assumeRole.DurationSeconds != nil {
		duration := *assumeRole.DurationSeconds
		if duration < 900 || duration > 43200 { // 15 minutes to 12 hours
			return fmt.Errorf("durationSeconds must be between 900 and 43200 seconds")
		}
	}

	// Validate session name format if specified
	if assumeRole.SessionName != nil {
		sessionName := *assumeRole.SessionName
		if len(sessionName) < 2 || len(sessionName) > 64 {
			return fmt.Errorf("sessionName must be between 2 and 64 characters")
		}
		// AWS session names can contain: alphanumeric characters and =,.@-
		validSessionName := regexp.MustCompile(`^[\w.,@=-]+$`)
		if !validSessionName.MatchString(sessionName) {
			return fmt.Errorf("sessionName contains invalid characters, only alphanumeric and =,.@- are allowed")
		}
	}

	return nil
}

// validateSQSSource validates SQS source configuration.
// Exactly one of queueName or queueNames is required. All names share awsRegion
// and queueOwnerAWSAccountID.
func validateSQSSource(sqs dfv1.SqsSource) error {
	if sqs.QueueName != "" && sqs.QueueNames != "" {
		return fmt.Errorf("'queueNames' is mutually exclusive with 'queueName'")
	}
	if sqs.QueueName == "" && sqs.QueueNames == "" {
		return fmt.Errorf("either 'queueName' or 'queueNames' must be specified")
	}

	var sourceQueueNames []string
	if sqs.QueueNames != "" {
		queueNames, err := parseSQSQueueList("queueNames", sqs.QueueNames)
		if err != nil {
			return err
		}
		sourceQueueNames = queueNames

		seen := make(map[string]struct{}, len(queueNames))
		for i, queueName := range queueNames {
			if _, ok := seen[queueName]; ok {
				return fmt.Errorf("duplicate queue name in 'queueNames': %q", queueName)
			}
			seen[queueName] = struct{}{}

			if err := validateSQSQueueIdentity(sqs.AWSRegion, queueName, sqs.QueueOwnerAWSAccountID); err != nil {
				return fmt.Errorf("invalid queueNames[%d]: %w", i, err)
			}
		}
	} else {
		sourceQueueNames = []string{sqs.QueueName}
		if err := validateSQSQueueIdentity(sqs.AWSRegion, sqs.QueueName, sqs.QueueOwnerAWSAccountID); err != nil {
			return err
		}
	}

	if sqs.DeadLetterQueues == "" {
		if sqs.MaxReceiveCount != nil {
			return fmt.Errorf("'maxReceiveCount' requires 'deadLetterQueues'")
		}
	} else {
		deadLetterQueueNames, err := parseSQSQueueList("deadLetterQueues", sqs.DeadLetterQueues)
		if err != nil {
			return err
		}
		if len(sourceQueueNames) != len(deadLetterQueueNames) {
			return fmt.Errorf("'deadLetterQueues' must contain exactly one entry for each source queue: got %d source queues and %d dead-letter queues", len(sourceQueueNames), len(deadLetterQueueNames))
		}

		for i, deadLetterQueueName := range deadLetterQueueNames {
			if err := validateSQSQueueIdentity(sqs.AWSRegion, deadLetterQueueName, sqs.QueueOwnerAWSAccountID); err != nil {
				return fmt.Errorf("invalid deadLetterQueues[%d]: %w", i, err)
			}
			if sourceQueueNames[i] == deadLetterQueueName {
				return fmt.Errorf("source queue %q cannot be its own dead-letter queue", sourceQueueNames[i])
			}
			if strings.HasSuffix(sourceQueueNames[i], ".fifo") != strings.HasSuffix(deadLetterQueueName, ".fifo") {
				return fmt.Errorf("source queue %q and dead-letter queue %q must both be FIFO queues or both be standard queues", sourceQueueNames[i], deadLetterQueueName)
			}
		}

		if sqs.MaxReceiveCount != nil && (*sqs.MaxReceiveCount < 1 || *sqs.MaxReceiveCount > 1000) {
			return fmt.Errorf("maxReceiveCount must be between 1 and 1000")
		}
	}

	// Validate assume role if present
	if err := validateAWSAssumeRole(sqs.AssumeRole); err != nil {
		return fmt.Errorf("invalid assume role configuration: %w", err)
	}

	return nil
}

// parseSQSQueueList parses a comma-separated SQS queue-name field. Empty
// entries are rejected rather than silently discarded.
func parseSQSQueueList(fieldName, value string) ([]string, error) {
	parts := strings.Split(value, ",")
	names := make([]string, 0, len(parts))
	for i, part := range parts {
		name := strings.TrimSpace(part)
		if name == "" {
			return nil, fmt.Errorf("%s contains empty queue name at position %d", fieldName, i)
		}
		names = append(names, name)
	}
	return names, nil
}

// validateSQSQueueIdentity validates the fields identifying an SQS queue.
func validateSQSQueueIdentity(awsRegion, queueName, queueOwnerAWSAccountID string) error {
	if awsRegion == "" {
		return fmt.Errorf("awsRegion is required")
	}
	if queueName == "" {
		return fmt.Errorf("queueName is required")
	}
	if queueOwnerAWSAccountID == "" {
		return fmt.Errorf("queueOwnerAWSAccountID is required")
	} else {
		// Basic AWS Account ID validation
		// https://docs.aws.amazon.com/organizations/latest/APIReference/API_Account.html
		validAccountID := regexp.MustCompile(`^\d{12}$`)
		if !validAccountID.MatchString(queueOwnerAWSAccountID) {
			return fmt.Errorf("queueOwnerAWSAccountID must be a valid 12-digit AWS account ID")
		}
	}

	return nil
}

// validateSQSSink validates SQS sink configuration
func validateSQSSink(sqs dfv1.SqsSink) error {
	// Basic required field validation
	if sqs.AWSRegion == "" {
		return fmt.Errorf("awsRegion is required")
	}
	if sqs.QueueName == "" {
		return fmt.Errorf("queueName is required")
	}
	if sqs.QueueOwnerAWSAccountID == "" {
		return fmt.Errorf("queueOwnerAWSAccountID is required")
	} else {
		// Basic AWS Account ID validation
		// https://docs.aws.amazon.com/organizations/latest/APIReference/API_Account.html
		validAccountID := regexp.MustCompile(`^\d{12}$`)
		if !validAccountID.MatchString(sqs.QueueOwnerAWSAccountID) {
			return fmt.Errorf("queueOwnerAWSAccountID must be a valid 12-digit AWS account ID")
		}
	}

	// Validate assume role if present
	if err := validateAWSAssumeRole(sqs.AssumeRole); err != nil {
		return fmt.Errorf("invalid assume role configuration: %w", err)
	}

	return nil
}

// validateEdgePartitions validates the partitions set on the edges.
//
// A Map or Sink vertex without ordered processing reads every partition of every incoming edge,
// so its incoming edges can have different partition counts. A Reduce vertex, or a Map or Sink
// vertex with ordered processing, hashes keys to a partition index and runs one replica per
// partition index, reading that partition on every incoming edge. So all of its incoming edges
// must have the same partition count, which must match the vertex's partitions if set.
func validateEdgePartitions(pl dfv1.Pipeline) error {
	for _, e := range pl.ListAllEdges() {
		if e.Partitions == nil {
			continue
		}
		if *e.Partitions < 1 {
			return fmt.Errorf("edge %q -> %q: partitions should not be smaller than 1", e.From, e.To)
		}
		if to := pl.GetVertex(e.To); to != nil && *e.Partitions > 1 && to.IsReduceUDF() && !to.UDF.GroupBy.Keyed {
			return fmt.Errorf("edge %q -> %q: partitions should not > 1 when the to vertex is a non-keyed reduce vertex", e.From, e.To)
		}
	}
	for _, v := range pl.Spec.Vertices {
		if !v.IsReduceUDF() && !isOrderedMapOrSink(pl, v) {
			continue
		}
		want := pl.NumOfPartitions(v.Name)
		for _, e := range pl.GetFromEdges(v.Name) {
			if got := pl.GetEdgePartitionCount(e); got != want {
				return fmt.Errorf("vertex %q: all the incoming edges of a reduce vertex or a vertex with ordered processing should have the same partitions, edge %q -> %q has %d, expected %d", v.Name, e.From, e.To, got, want)
			}
		}
	}
	return nil
}

// isOrderedMapOrSink returns whether ordered processing is enabled for a Map or Sink vertex.
// The vertex-level config takes precedence over the pipeline-level config.
func isOrderedMapOrSink(pl dfv1.Pipeline, v dfv1.AbstractVertex) bool {
	if !v.IsMapUDF() && !v.IsASink() {
		return false
	}
	if v.Ordered != nil {
		return v.Ordered.Enabled
	}
	return pl.Spec.Ordered != nil && pl.Spec.Ordered.Enabled
}

// validateOrderedProcessing validates the ordered processing configuration.
// For map and sink vertices with ordered processing enabled:
// - Scale config (min/max) must not be set by user
// Note: Source vertices are always ordered, and reduce vertices are already partitioned,
// so ordered processing only applies to map and sink vertices.
func validateOrderedProcessing(pl dfv1.Pipeline) error {
	// Iterate through all vertices to validate ordered processing configuration
	for _, v := range pl.Spec.Vertices {
		// Skip source and reduce vertices - ordered processing only applies to map and sink
		// Source vertices are always ordered by nature
		// Reduce vertices are already partitioned and ordered
		if v.IsASource() || v.IsReduceUDF() {
			continue
		}

		// Compute effective ordered config: vertex-level takes precedence over pipeline-level
		var orderedEnabled bool
		if v.Ordered != nil {
			orderedEnabled = v.Ordered.Enabled
		} else if pl.Spec.Ordered != nil {
			orderedEnabled = pl.Spec.Ordered.Enabled
		}

		// Skip if ordered processing is not enabled
		if !orderedEnabled {
			continue
		}

		// For map and sink vertices with ordered processing enabled:
		// Scale config (min/max) must not be set by user
		// Users should not configure autoscaling for ordered processing vertices
		if v.Scale.Min != nil || v.Scale.Max != nil {
			return fmt.Errorf("vertex %q: scale (min/max) should not be set when ordered processing is enabled. Replicas will be fixed to partition count", v.Name)
		}
	}

	return nil
}
