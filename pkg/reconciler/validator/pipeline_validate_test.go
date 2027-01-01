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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"

	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	dfv1 "github.com/numaproj/numaflow/pkg/apis/numaflow/v1alpha1"
)

var (
	testPipeline = &dfv1.Pipeline{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pl",
			Namespace: "test-ns",
		},
		Spec: dfv1.PipelineSpec{
			Vertices: []dfv1.AbstractVertex{
				{
					Name: "input",
					Source: &dfv1.Source{
						UDTransformer: &dfv1.UDTransformer{
							Container: &dfv1.Container{Image: "my-image"},
						}},
				},
				{
					Name: "p1",
					UDF: &dfv1.UDF{
						Container: &dfv1.Container{Image: "test-image"},
					},
				},
				{
					Name: "output",
					Sink: &dfv1.Sink{},
				},
			},
			Edges: []dfv1.Edge{
				{From: "input", To: "p1"},
				{From: "p1", To: "output"},
			},
			Watermark: dfv1.Watermark{
				Disabled: false,
				MaxDelay: &metav1.Duration{Duration: 5 * time.Second},
			},
		},
	}

	testReducePipeline = &dfv1.Pipeline{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pl",
			Namespace: "test-ns",
		},
		Spec: dfv1.PipelineSpec{
			Vertices: []dfv1.AbstractVertex{
				{
					Name:   "input",
					Source: &dfv1.Source{},
				},
				{
					Name: "p1",
					UDF: &dfv1.UDF{
						Container: &dfv1.Container{
							Image: "my-image",
						},
						GroupBy: &dfv1.GroupBy{
							Window: dfv1.Window{
								Fixed: &dfv1.FixedWindow{
									Length: &metav1.Duration{
										Duration: 60 * time.Second,
									},
								},
							},
							Storage: &dfv1.PBQStorage{
								PersistentVolumeClaim: &dfv1.PersistenceStrategy{
									StorageClassName: nil,
									AccessMode:       &dfv1.DefaultAccessMode,
									VolumeSize:       &dfv1.DefaultVolumeSize,
								},
							},
						},
					},
				},
				{
					Name:       "p2",
					Partitions: ptr.To[int32](2),
					UDF: &dfv1.UDF{
						Container: &dfv1.Container{
							Image: "my-image",
						},
						GroupBy: &dfv1.GroupBy{
							Window: dfv1.Window{
								Fixed: &dfv1.FixedWindow{
									Length: &metav1.Duration{
										Duration: 60 * time.Second,
									},
								},
							},
							Keyed: true,
							Storage: &dfv1.PBQStorage{
								EmptyDir: &corev1.EmptyDirVolumeSource{},
							},
						},
					},
				},
				{
					Name: "p3",
					UDF: &dfv1.UDF{
						Container: &dfv1.Container{
							Image: "my-image",
						},
						GroupBy: &dfv1.GroupBy{
							Window: dfv1.Window{
								Sliding: &dfv1.SlidingWindow{
									Length: &metav1.Duration{
										Duration: time.Duration(60 * time.Second),
									},
									Slide: &metav1.Duration{
										Duration: time.Duration(30 * time.Second),
									},
								},
							},
							Storage: &dfv1.PBQStorage{
								PersistentVolumeClaim: &dfv1.PersistenceStrategy{
									StorageClassName: nil,
									AccessMode:       &dfv1.DefaultAccessMode,
									VolumeSize:       &dfv1.DefaultVolumeSize,
								},
							},
						},
					},
				},
				{
					Name: "p4",
					UDF: &dfv1.UDF{
						Container: &dfv1.Container{
							Image: "my-image",
						},
						GroupBy: &dfv1.GroupBy{
							Window: dfv1.Window{
								Session: &dfv1.SessionWindow{
									Timeout: &metav1.Duration{
										Duration: time.Duration(10 * time.Second),
									},
								},
							},
							Storage: &dfv1.PBQStorage{
								PersistentVolumeClaim: &dfv1.PersistenceStrategy{
									StorageClassName: nil,
									AccessMode:       &dfv1.DefaultAccessMode,
									VolumeSize:       &dfv1.DefaultVolumeSize,
								},
							},
						},
					},
				},
				{
					Name: "output",
					Sink: &dfv1.Sink{},
				},
			},
			Edges: []dfv1.Edge{
				{From: "input", To: "p1"},
				{From: "p1", To: "p2"},
				{From: "p2", To: "p3"},
				{From: "p3", To: "p4"},
				{From: "p4", To: "output"},
			},
		},
	}

	testForestPipeline = &dfv1.Pipeline{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pl",
			Namespace: "test-ns",
		},
		Spec: dfv1.PipelineSpec{
			Vertices: []dfv1.AbstractVertex{
				{
					Name: "input",
					Source: &dfv1.Source{
						UDTransformer: &dfv1.UDTransformer{
							Container: &dfv1.Container{Image: "my-image"},
						}},
				},
				{
					Name: "input-1",
					Source: &dfv1.Source{
						UDTransformer: &dfv1.UDTransformer{
							Container: &dfv1.Container{Image: "my-test-image"},
						}},
				},
				{
					Name: "p1",
					UDF: &dfv1.UDF{
						Container: &dfv1.Container{Image: "test-image-1"},
					},
				},
				{
					Name: "p2",
					UDF: &dfv1.UDF{
						Container: &dfv1.Container{Image: "test-image-2"},
					},
				},
				{
					Name: "output",
					Sink: &dfv1.Sink{},
				},
				{
					Name: "output-1",
					Sink: &dfv1.Sink{},
				},
			},
			Edges: []dfv1.Edge{
				{From: "input", To: "p1"},
				{From: "p1", To: "output"},
				{From: "input-1", To: "p2"},
				{From: "p2", To: "output-1"},
			},
		},
	}
)

func TestValidatePipeline(t *testing.T) {
	t.Run("test good pipeline", func(t *testing.T) {
		err := ValidatePipeline(testPipeline)
		assert.NoError(t, err)
	})

	t.Run("rate limit with min above max is rejected", func(t *testing.T) {
		rl := &dfv1.RateLimit{Max: ptr.To[uint64](10), Min: ptr.To[uint64](100)}

		testObj := testPipeline.DeepCopy()
		testObj.Spec.Limits = &dfv1.PipelineLimits{RateLimit: rl}
		err := ValidatePipeline(testObj)
		assert.ErrorContains(t, err, "invalid pipeline limits: rateLimit min (100) must not be greater than max (10)")

		testObj = testPipeline.DeepCopy()
		testObj.Spec.Vertices[1].Limits = &dfv1.VertexLimits{RateLimit: rl}
		err = ValidatePipeline(testObj)
		assert.ErrorContains(t, err, "rateLimit min (100) must not be greater than max (10)")
	})

	t.Run("valid cron autoscaling is accepted for source pipeline vertex", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Vertices[0].Scale.Cron = &dfv1.CronScheduling{
			Schedules: []dfv1.CronSchedule{
				{Start: "0 0 9 * * *", End: "0 0 18 * * *", Min: ptr.To[int32](1), Max: ptr.To[int32](5)},
			},
		}
		err := ValidatePipeline(testObj)
		assert.NoError(t, err)
	})

	t.Run("cron autoscaling on non-source pipeline vertex is rejected", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Vertices[1].Scale.Cron = &dfv1.CronScheduling{
			Schedules: []dfv1.CronSchedule{
				{Start: "0 0 9 * * *", End: "0 0 18 * * *", Min: ptr.To[int32](1), Max: ptr.To[int32](5)},
			},
		}
		err := ValidatePipeline(testObj)
		assert.ErrorContains(t, err, `vertex "p1": cron autoscaling is only supported for source vertices`)
	})

	t.Run("invalid cron config on source pipeline vertex is rejected", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Vertices[0].Scale.Cron = &dfv1.CronScheduling{} // empty schedules → validateCronScaling rejects
		err := ValidatePipeline(testObj)
		assert.ErrorContains(t, err, `vertex "input": invalid scale.cron`)
	})

	t.Run("test nil pipeline", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Name = "invalid.name"
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "invalid pipeline name")
	})

	t.Run("test invalid pipeline name", func(t *testing.T) {
		err := ValidatePipeline(nil)
		assert.Error(t, err)
	})

	t.Run("test pipeline name too long", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Name = "very-very-very-loooooooooooooooooooooooooooooooooooog"
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "over the max limit")
	})

	t.Run("no type", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Vertices = append(testObj.Spec.Vertices, dfv1.AbstractVertex{Name: "abc"})
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "it could only be either a source, or a sink, or a UDF")
	})

	t.Run("duplicate vertex", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Vertices = append(testObj.Spec.Vertices, dfv1.AbstractVertex{Name: "input", Source: &dfv1.Source{}})
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "duplicate vertex name")
	})

	t.Run("source and sink specified", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Vertices[0].Sink = &dfv1.Sink{}
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "only one of")
	})

	t.Run("transformer with customized image", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		err := ValidatePipeline(testObj)
		assert.Nil(t, err)
	})
	t.Run("transformer with no customized image", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Vertices[0].Source.UDTransformer.Container = &dfv1.Container{Image: ""}
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "specify a customized image")
	})

	t.Run("udsource no image specified", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Vertices[0].Source.UDSource = &dfv1.UDSource{}
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "a customized image is required")
		testObj.Spec.Vertices[0].Source.UDSource = &dfv1.UDSource{
			Container: &dfv1.Container{
				Image: "",
			},
		}
		err = ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "a customized image is required")
	})

	t.Run("source vertex having both udsource and built-in source specified ", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Vertices[0].Source.UDSource = &dfv1.UDSource{Container: &dfv1.Container{Image: "xxxx"}}
		testObj.Spec.Vertices[0].Source.Generator = &dfv1.GeneratorSource{}
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "only one of")
	})

	t.Run("udf no image specified", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Vertices[1].UDF.Container = nil
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "invalid udf spec, a customized image is required")
	})

	t.Run("forest - two pipelines with 1 source/sink", func(t *testing.T) {
		testObj := testForestPipeline.DeepCopy()
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "invalid pipeline")
	})

	t.Run("forest - second pipeline has no sink", func(t *testing.T) {
		testObj := testForestPipeline.DeepCopy()
		testObj.Spec.Vertices[5].Sink = nil
		testObj.Spec.Vertices[5].UDF = &dfv1.UDF{}
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "invalid vertex")
	})

	t.Run("forest - two pipelines with multiple sources/sinks", func(t *testing.T) {
		testObj := testForestPipeline.DeepCopy()
		testObj.Spec.Vertices = append(testObj.Spec.Vertices, dfv1.AbstractVertex{Name: "input-2", Source: &dfv1.Source{}})
		testObj.Spec.Vertices = append(testObj.Spec.Vertices, dfv1.AbstractVertex{Name: "output-2", Sink: &dfv1.Sink{}})
		testObj.Spec.Edges = append(testObj.Spec.Edges, dfv1.Edge{From: "input-2", To: "p1"})
		testObj.Spec.Edges = append(testObj.Spec.Edges, dfv1.Edge{From: "p2", To: "output-2"})
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "invalid pipeline")
	})

	t.Run("forest - pipelines have cycles", func(t *testing.T) {
		testObj := testForestPipeline.DeepCopy()
		testObj.Spec.Edges = append(testObj.Spec.Edges, dfv1.Edge{From: "p1", To: "p1"})
		testObj.Spec.Edges = append(testObj.Spec.Edges, dfv1.Edge{From: "p2", To: "p2"})
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "invalid pipeline")
	})

	t.Run("valid pipeline with multiple sinks/sources", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Vertices = append(testObj.Spec.Vertices, dfv1.AbstractVertex{Name: "input-1", Source: &dfv1.Source{}})
		testObj.Spec.Vertices = append(testObj.Spec.Vertices, dfv1.AbstractVertex{Name: "output-1", Sink: &dfv1.Sink{}})
		testObj.Spec.Edges = append(testObj.Spec.Edges, dfv1.Edge{From: "input-1", To: "p1"})
		testObj.Spec.Edges = append(testObj.Spec.Edges, dfv1.Edge{From: "p1", To: "output-1"})
		err := ValidatePipeline(testObj)
		assert.NoError(t, err)
	})

	t.Run("edge - invalid vertex name", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Edges = append(testObj.Spec.Edges, dfv1.Edge{From: "a", To: "b"})
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "no vertex named")
	})

	t.Run("edge - no from", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Edges = append(testObj.Spec.Edges, dfv1.Edge{})
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "both from and to need to be specified")
	})

	t.Run("edge - source as to", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Edges = append(testObj.Spec.Edges, dfv1.Edge{From: "p1", To: "input"})
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "source must have 0 from edges and at least 1 to edge")
	})

	t.Run("edge - sink as from", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Edges = append(testObj.Spec.Edges, dfv1.Edge{From: "output", To: "p1"})
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "sink must have 0 to edges and at least 1 from edge")
	})

	t.Run("edge - duplicate", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Edges = append(testObj.Spec.Edges, dfv1.Edge{From: "input", To: "p1"})
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "cannot define multiple edges")
	})

	t.Run("UDF not connected to pipeline", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Vertices = append(testObj.Spec.Vertices, dfv1.AbstractVertex{Name: "input1", UDF: &dfv1.UDF{Container: &dfv1.Container{Image: "test-image"}}})
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "UDF must have to and from edges")
	})

	t.Run("pipeline has no source", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Vertices[0].Source = nil
		testObj.Spec.Vertices[0].UDF = &dfv1.UDF{Container: &dfv1.Container{Image: "test-image"}}
		testObj.Spec.Edges = append(testObj.Spec.Edges, dfv1.Edge{From: "input", To: "input"})
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "pipeline has no source")
	})

	t.Run("pipeline has no sink", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Vertices[2].Sink = nil
		testObj.Spec.Vertices[2].UDF = &dfv1.UDF{Container: &dfv1.Container{Image: "test-image"}}
		testObj.Spec.Edges = append(testObj.Spec.Edges, dfv1.Edge{From: "output", To: "output"})
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "pipeline has no sink")
	})

	t.Run("last vertex is not sink", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Vertices = append(testObj.Spec.Vertices, dfv1.AbstractVertex{Name: "bad-output", UDF: &dfv1.UDF{Container: &dfv1.Container{Image: "test-image"}}})
		testObj.Spec.Edges[1] = dfv1.Edge{From: "p1", To: "bad-output"}
		testObj.Spec.Edges = append(testObj.Spec.Edges, dfv1.Edge{From: "bad-output", To: "p1"})
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "sink must have 0 to edges and at least 1 from edge")
	})

	t.Run("or conditional forwarding", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		operatorOr := dfv1.LogicOperatorOr
		testObj.Spec.Edges[1].Conditions = &dfv1.ForwardConditions{Tags: dfv1.TagConditions{
			Operator: &operatorOr,
			Values:   []string{"hello"}}}
		err := ValidatePipeline(testObj)
		assert.NoError(t, err)
	})

	t.Run("and conditional forwarding", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		operatorAnd := dfv1.LogicOperatorAnd
		testObj.Spec.Edges[1].Conditions = &dfv1.ForwardConditions{Tags: dfv1.TagConditions{
			Operator: &operatorAnd,
			Values:   []string{"hello"}}}
		err := ValidatePipeline(testObj)
		assert.NoError(t, err)
	})

	t.Run("not conditional forwarding", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		operatorNot := dfv1.LogicOperatorNot
		testObj.Spec.Edges[1].Conditions = &dfv1.ForwardConditions{Tags: dfv1.TagConditions{
			Operator: &operatorNot,
			Values:   []string{"hello"}}}
		err := ValidatePipeline(testObj)
		assert.NoError(t, err)
	})

	t.Run("no operator conditional forwarding", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		testObj.Spec.Edges[1].Conditions = &dfv1.ForwardConditions{Tags: dfv1.TagConditions{
			Values: []string{"hello"}}}
		err := ValidatePipeline(testObj)
		assert.NoError(t, err)
	})

	t.Run("no tag values conditional forwarding", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		operatorOr := dfv1.LogicOperatorOr
		testObj.Spec.Edges[1].Conditions = &dfv1.ForwardConditions{Tags: dfv1.TagConditions{
			Operator: &operatorOr,
			Values:   []string{}}}
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "invalid edge: conditional forwarding requires at least one tag value")
	})

	t.Run("allow conditional forwarding from source vertex or udf vertex", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		operatorOr := dfv1.LogicOperatorOr
		testObj.Spec.Edges[0].Conditions = &dfv1.ForwardConditions{Tags: dfv1.TagConditions{
			Operator: &operatorOr,
			Values:   []string{"hello"}}}
		testObj.Spec.Edges[1].Conditions = &dfv1.ForwardConditions{Tags: dfv1.TagConditions{
			Operator: &operatorOr,
			Values:   []string{"hello"}}}
		err := ValidatePipeline(testObj)
		assert.NoError(t, err)
	})

}

func TestValidateReducePipeline(t *testing.T) {
	t.Run("test good reduce pipeline", func(t *testing.T) {
		err := ValidatePipeline(testReducePipeline)
		assert.NoError(t, err)
	})

	t.Run("test no image in container", func(t *testing.T) {
		testObj := testReducePipeline.DeepCopy()
		testObj.Spec.Vertices[1].UDF.Container.Image = ""
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "a customized image is required")
	})

	t.Run("test partitions", func(t *testing.T) {
		testObj := testReducePipeline.DeepCopy()
		testObj.Spec.Vertices[0].Partitions = ptr.To[int32](2)
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), `partitions should not > 1 for source vertices`)
		testObj.Spec.Vertices[0].Partitions = nil
		testObj.Spec.Vertices[1].Partitions = ptr.To[int32](2)
		err = ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), `partitions should not > 1 for non-keyed reduce vertices`)
	})

	t.Run("no storage", func(t *testing.T) {
		testObj := testReducePipeline.DeepCopy()
		testObj.Spec.Vertices[1].UDF.GroupBy.Storage = nil
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), `"storage" is missing`)
	})

	t.Run("no storage type", func(t *testing.T) {
		testObj := testReducePipeline.DeepCopy()
		testObj.Spec.Vertices[1].UDF.GroupBy.Storage = &dfv1.PBQStorage{}
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), `type of storage to use is missing`)
	})

	t.Run("both pvc and emptyDir", func(t *testing.T) {
		testObj := testReducePipeline.DeepCopy()
		testObj.Spec.Vertices[1].UDF.GroupBy.Storage = &dfv1.PBQStorage{
			PersistentVolumeClaim: &dfv1.PersistenceStrategy{},
			EmptyDir:              &corev1.EmptyDirVolumeSource{},
		}
		err := ValidatePipeline(testObj)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), `either emptyDir or persistentVolumeClaim is allowed, not both`)
	})

}

func TestValidateVertex(t *testing.T) {
	t.Run("test invalid vertex name", func(t *testing.T) {
		v := dfv1.AbstractVertex{
			Name: "invalid.name",
		}
		err := validateVertex(v)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "invalid vertex name")
	})

	goodContainers := []corev1.Container{{Name: "my-test-image", Image: "my-image:latest"}}
	badContainers := []corev1.Container{{Name: dfv1.CtrInit, Image: "my-image:latest"}}

	t.Run("bad min", func(t *testing.T) {
		v := dfv1.AbstractVertex{
			Name: "my-vertex",
			Scale: dfv1.Scale{
				Min: ptr.To[int32](-1),
				Max: ptr.To[int32](1),
			},
		}
		err := validateVertex(v)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "not be smaller than 0")
	})

	t.Run("min > max", func(t *testing.T) {
		v := dfv1.AbstractVertex{
			Name: "my-vertex",
			Scale: dfv1.Scale{
				Min: ptr.To[int32](2),
				Max: ptr.To[int32](1),
			},
		}
		err := validateVertex(v)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "or equal to")
	})

	t.Run("rollingUpdateStrategy - invalid maxUnavailable", func(t *testing.T) {
		v := dfv1.AbstractVertex{
			Name: "my-vertex",
			UpdateStrategy: dfv1.UpdateStrategy{
				RollingUpdate: &dfv1.RollingUpdateStrategy{
					MaxUnavailable: ptr.To[intstr.IntOrString](intstr.FromString("10")),
				},
			},
		}
		err := validateVertex(v)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "string is not a percentage")
	})

	t.Run("rollingUpdateStrategy - non-positive maxUnavailable", func(t *testing.T) {
		for _, mu := range []intstr.IntOrString{intstr.FromInt(0), intstr.FromInt(-1), intstr.FromString("0%"), intstr.FromString("-10%")} {
			v := dfv1.AbstractVertex{
				Name: "my-vertex",
				UpdateStrategy: dfv1.UpdateStrategy{
					RollingUpdate: &dfv1.RollingUpdateStrategy{
						MaxUnavailable: ptr.To(mu),
					},
				},
			}
			err := validateVertex(v)
			assert.Error(t, err, "maxUnavailable %q", mu.String())
			if err != nil {
				assert.Contains(t, err.Error(), "invalid maxUnavailable")
			}
		}
	})

	t.Run("rollingUpdateStrategy - good percentage maxUnavailable", func(t *testing.T) {
		v := dfv1.AbstractVertex{
			Name: "my-vertex",
			UpdateStrategy: dfv1.UpdateStrategy{
				RollingUpdate: &dfv1.RollingUpdateStrategy{
					MaxUnavailable: ptr.To(intstr.FromString("10%")),
				},
			},
		}
		err := validateVertex(v)
		assert.NoError(t, err)
	})

	t.Run("rollingUpdateStrategy - good integer maxUnavailable", func(t *testing.T) {
		v := dfv1.AbstractVertex{
			Name: "my-vertex",
			UpdateStrategy: dfv1.UpdateStrategy{
				RollingUpdate: &dfv1.RollingUpdateStrategy{
					MaxUnavailable: ptr.To(intstr.FromInt(3)),
				},
			},
		}
		err := validateVertex(v)
		assert.NoError(t, err)
	})

	t.Run("good init container", func(t *testing.T) {
		v := dfv1.AbstractVertex{Name: "my-vertex", InitContainers: goodContainers}
		err := validateVertex(v)
		assert.NoError(t, err)
	})

	t.Run("bad init container name", func(t *testing.T) {
		v := dfv1.AbstractVertex{Name: "my-vertex", InitContainers: badContainers}
		err := validateVertex(v)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "is reserved for containers created by numaflow")
	})

	t.Run("good sidecar container", func(t *testing.T) {
		v := dfv1.AbstractVertex{Name: "my-vertex", Sidecars: goodContainers}
		err := validateVertex(v)
		assert.NoError(t, err)
	})

	t.Run("bad sidecar container name", func(t *testing.T) {
		v := dfv1.AbstractVertex{Name: "my-vertex", Sidecars: badContainers}
		err := validateVertex(v)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "is reserved for containers created by numaflow")
	})

	t.Run("sidecar on source vertex", func(t *testing.T) {
		v := dfv1.AbstractVertex{
			Name: "my-vertex",
			Source: &dfv1.Source{
				Generator: &dfv1.GeneratorSource{},
			},
			Sidecars: goodContainers,
		}
		err := validateVertex(v)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), `"sidecars" are not supported for source vertices`)
	})
}

func TestValidateUDF(t *testing.T) {
	t.Run("bad window", func(t *testing.T) {
		udf := dfv1.UDF{
			GroupBy: &dfv1.GroupBy{
				Window: dfv1.Window{},
			},
		}
		err := validateUDF(udf)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "no windowing strategy specified")
	})

	t.Run("bad window length", func(t *testing.T) {
		udf := dfv1.UDF{
			GroupBy: &dfv1.GroupBy{
				Window: dfv1.Window{
					Fixed: &dfv1.FixedWindow{},
				},
			},
		}
		err := validateUDF(udf)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), `"length" is missing`)
	})

	t.Run("bad session timeout", func(t *testing.T) {
		udf := dfv1.UDF{
			GroupBy: &dfv1.GroupBy{
				Window: dfv1.Window{
					Session: &dfv1.SessionWindow{},
				},
			},
		}
		err := validateUDF(udf)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), `"timeout" is missing`)
	})
}

func Test_validateSideInputs(t *testing.T) {
	testObj := testPipeline.DeepCopy()
	err := validateSideInputs(*testObj)
	assert.NoError(t, err)
	testObj.Spec.SideInputs = []dfv1.SideInput{
		{Name: ""},
	}
	err = validateSideInputs(*testObj)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), `name is missing`)

	testObj.Spec.SideInputs = []dfv1.SideInput{
		{Name: "s1"},
	}
	err = validateSideInputs(*testObj)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), `container is missing`)

	testObj.Spec.SideInputs[0].Container = &dfv1.Container{}
	err = validateSideInputs(*testObj)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), `image is missing`)

	testObj.Spec.SideInputs[0].Container.Image = "my-image:latest"
	err = validateSideInputs(*testObj)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), `trigger is missing`)

	testObj.Spec.SideInputs[0].Trigger = &dfv1.SideInputTrigger{}
	err = validateSideInputs(*testObj)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), `schedule is required`)

	testObj.Spec.SideInputs[0].Trigger.Schedule = "@every 200s"
	testObj.Spec.SideInputs = append(testObj.Spec.SideInputs, dfv1.SideInput{
		Name: "s1",
		Container: &dfv1.Container{
			Image: "my-image:latest",
		},
		Trigger: &dfv1.SideInputTrigger{
			Schedule: "@every 200s",
		},
	})
	err = validateSideInputs(*testObj)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), `is defined more than once`)

	testObj.Spec.SideInputs[1].Name = "s2"
	err = validateSideInputs(*testObj)
	assert.NoError(t, err)

	testObj.Spec.Vertices[1].SideInputs = []string{"s1", "s1"}
	err = validateSideInputs(*testObj)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), `is defined more than once`)

	testObj.Spec.Vertices[1].SideInputs = []string{"s1", "s3"}
	err = validateSideInputs(*testObj)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), `is not defined`)

	testObj.Spec.Vertices[1].SideInputs = []string{"s1", "s2"}
	err = validateSideInputs(*testObj)
	assert.NoError(t, err)
}

func Test_getCyclesFromVertex(t *testing.T) {
	tests := []struct {
		name                  string
		edges                 []dfv1.Edge
		startVertex           string
		expectedCycleVertices map[string]struct{}
	}{
		{
			name: "NoCycle",
			edges: []dfv1.Edge{
				{From: "A", To: "B"},
				{From: "B", To: "C"},
				{From: "B", To: "D"},
			},
			startVertex:           "A",
			expectedCycleVertices: map[string]struct{}{},
		},
		{
			name: "CycleToSelf",
			edges: []dfv1.Edge{
				{From: "A", To: "B"},
				{From: "B", To: "B"},
				{From: "B", To: "C"},
			},
			startVertex:           "A",
			expectedCycleVertices: map[string]struct{}{"B": {}},
		},
		{
			name: "CycleBackward",
			edges: []dfv1.Edge{
				{From: "A", To: "B"},
				{From: "B", To: "A"},
				{From: "B", To: "C"},
			},
			startVertex:           "A",
			expectedCycleVertices: map[string]struct{}{"A": {}},
		},
		{
			name: "Complicated",
			edges: []dfv1.Edge{
				{From: "A", To: "B"},
				{From: "B", To: "C"},
				{From: "B", To: "E"},
				{From: "A", To: "D"},
				{From: "D", To: "E"},
				{From: "E", To: "A"}, // this cycles
				{From: "E", To: "F"},
			},
			startVertex:           "A",
			expectedCycleVertices: map[string]struct{}{"A": {}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Logf("running test: %q\n", tt.name)
			mappedEdges, err := toVerticesMappedByFrom(tt.edges, constructVerticesByName(tt.edges))
			assert.NoError(t, err)

			cyclesFound := mappedEdges.getCyclesFromVertex(&dfv1.AbstractVertex{Name: tt.startVertex}, make(map[string]struct{}))

			assert.Equal(t, len(tt.expectedCycleVertices), len(cyclesFound))
			for cycleFound := range cyclesFound {
				assert.Contains(t, tt.expectedCycleVertices, cycleFound)
			}
		})
	}

}

func constructVerticesByName(edges []dfv1.Edge) map[string]*dfv1.AbstractVertex {
	mappedVertices := make(map[string]*dfv1.AbstractVertex)
	for _, edge := range edges {
		mappedVertices[edge.From] = &dfv1.AbstractVertex{Name: edge.From} // fine if we see the same one twice and overwrite
		mappedVertices[edge.To] = &dfv1.AbstractVertex{Name: edge.To}
	}
	return mappedVertices
}

func Test_validateCycles(t *testing.T) {
	tests := []struct {
		name         string
		pipelineSpec *dfv1.PipelineSpec
		success      bool
	}{
		{
			name: "NoCycle",
			pipelineSpec: &dfv1.PipelineSpec{
				Vertices: []dfv1.AbstractVertex{
					{Name: "A", Source: &dfv1.Source{}},
					{Name: "B", UDF: &dfv1.UDF{}},
					{Name: "C", UDF: &dfv1.UDF{}},
					{Name: "D", UDF: &dfv1.UDF{}},
					{Name: "E", UDF: &dfv1.UDF{}},
					{Name: "F", Source: &dfv1.Source{}},
					{Name: "G", UDF: &dfv1.UDF{}},
				},
				Edges: []dfv1.Edge{
					{From: "A", To: "B"},
					{From: "B", To: "C"},
					{From: "A", To: "D"},
					{From: "D", To: "E"},
					{From: "E", To: "B"},
					{From: "F", To: "G"},
					{From: "G", To: "D"},
				},
			},
			success: true,
		},
		{
			name: "CycleToSelf-NoReduce",
			pipelineSpec: &dfv1.PipelineSpec{
				Vertices: []dfv1.AbstractVertex{
					{Name: "A", Source: &dfv1.Source{}},
					{Name: "B", UDF: &dfv1.UDF{GroupBy: &dfv1.GroupBy{}}}, //Reduce vertex
					{Name: "C", UDF: &dfv1.UDF{}},
					{Name: "D", UDF: &dfv1.UDF{}},
					{Name: "E", UDF: &dfv1.UDF{}},
					{Name: "F", Source: &dfv1.Source{}},
					{Name: "G", UDF: &dfv1.UDF{}},
				},
				Edges: []dfv1.Edge{
					{From: "A", To: "B"},
					{From: "B", To: "C"},
					{From: "C", To: "C"}, // cycle to self
					{From: "C", To: "E"},
					{From: "A", To: "D"},
					{From: "D", To: "E"},
					{From: "F", To: "G"},
					{From: "G", To: "D"},
				},
			},
			success: true,
		},
		{
			name: "CycleToSelf-CycleIsReduce",
			pipelineSpec: &dfv1.PipelineSpec{
				Vertices: []dfv1.AbstractVertex{
					{Name: "A", Source: &dfv1.Source{}},
					{Name: "B", UDF: &dfv1.UDF{GroupBy: &dfv1.GroupBy{}}}, //Reduce vertex
					{Name: "C", UDF: &dfv1.UDF{}},
					{Name: "D", UDF: &dfv1.UDF{}},
					{Name: "E", UDF: &dfv1.UDF{}},
					{Name: "F", Source: &dfv1.Source{}},
					{Name: "G", UDF: &dfv1.UDF{}},
				},
				Edges: []dfv1.Edge{
					{From: "A", To: "B"},
					{From: "B", To: "B"}, // cycle to self
					{From: "B", To: "C"},
					{From: "A", To: "D"},
					{From: "D", To: "E"},
					{From: "F", To: "G"},
					{From: "G", To: "D"},
				},
			},
			success: false,
		},
		{
			name: "CycleToSelf-ReduceAhead",
			pipelineSpec: &dfv1.PipelineSpec{
				Vertices: []dfv1.AbstractVertex{
					{Name: "A", Source: &dfv1.Source{}},
					{Name: "B", UDF: &dfv1.UDF{}},
					{Name: "C", UDF: &dfv1.UDF{GroupBy: &dfv1.GroupBy{}}}, //Reduce vertex
					{Name: "D", UDF: &dfv1.UDF{}},
					{Name: "E", UDF: &dfv1.UDF{}},
					{Name: "F", Source: &dfv1.Source{}},
					{Name: "G", UDF: &dfv1.UDF{}},
				},
				Edges: []dfv1.Edge{
					{From: "A", To: "B"},
					{From: "B", To: "B"}, // cycle to self
					{From: "B", To: "C"},
					{From: "A", To: "D"},
					{From: "D", To: "E"},
					{From: "F", To: "G"},
					{From: "G", To: "D"},
				},
			},
			success: false,
		},
		{
			name: "CycleBackward-ReduceAhead",
			pipelineSpec: &dfv1.PipelineSpec{
				Vertices: []dfv1.AbstractVertex{
					{Name: "A", Source: &dfv1.Source{}},
					{Name: "B", UDF: &dfv1.UDF{}}, //Reduce vertex
					{Name: "C", UDF: &dfv1.UDF{}},
					{Name: "D", UDF: &dfv1.UDF{}},
					{Name: "E", UDF: &dfv1.UDF{GroupBy: &dfv1.GroupBy{}}}, //Reduce vertex
					{Name: "F", Source: &dfv1.Source{}},
					{Name: "G", UDF: &dfv1.UDF{}},
					{Name: "H", UDF: &dfv1.UDF{}},
				},
				Edges: []dfv1.Edge{
					{From: "A", To: "B"},
					{From: "B", To: "C"},
					{From: "A", To: "D"},
					{From: "D", To: "E"},
					{From: "F", To: "G"},
					{From: "G", To: "D"},
					{From: "D", To: "G"}, // cycle backward
					{From: "E", To: "H"},
				},
			},
			success: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Logf("running test: %q\n", tt.name)
			err := validateCycles(tt.pipelineSpec)
			if tt.success {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func Test_validateIdleSource(t *testing.T) {
	testObj := testPipeline.DeepCopy()
	testObj.Spec.Watermark.IdleSource = &dfv1.IdleSource{
		Threshold:   &metav1.Duration{Duration: 5 * time.Second},
		IncrementBy: &metav1.Duration{Duration: 5 * time.Second},
	}
	err := validateIdleSource(*testObj)
	assert.NoError(t, err)

	testObj.Spec.Watermark.IdleSource = &dfv1.IdleSource{
		Threshold: nil,
	}
	err = validateIdleSource(*testObj)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), `invalid idle source watermark config, threshold is missing`)

	testObj.Spec.Watermark.IdleSource = &dfv1.IdleSource{
		Threshold: &metav1.Duration{Duration: 0 * time.Second},
	}
	err = validateIdleSource(*testObj)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), `invalid idle source watermark config, threshold should be greater than 0`)

	testObj.Spec.Watermark.IdleSource = &dfv1.IdleSource{
		Threshold:   &metav1.Duration{Duration: 5 * time.Second},
		IncrementBy: nil,
	}
	err = validateIdleSource(*testObj)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), `invalid idle source watermark config, incrementBy is missing`)

	testObj.Spec.Watermark.IdleSource = &dfv1.IdleSource{
		Threshold:   &metav1.Duration{Duration: 5 * time.Second},
		IncrementBy: &metav1.Duration{Duration: 0 * time.Second},
	}
	err = validateIdleSource(*testObj)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), `invalid idle source watermark config, incrementBy should be greater than 0`)

	testObj.Spec.Watermark.IdleSource = &dfv1.IdleSource{
		Threshold:   &metav1.Duration{Duration: 2 * time.Second},
		IncrementBy: &metav1.Duration{Duration: 5 * time.Second},
	}
	err = validateIdleSource(*testObj)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), `invalid idle source watermark config, threshold should be greater than or equal to incrementBy`)
}

func Test_validateHTTPSource(t *testing.T) {
	tests := []struct {
		name          string
		endpoint      string
		expectedError bool
	}{
		{name: "empty endpoint uses default, allowed", endpoint: "", expectedError: false},
		{name: "single segment", endpoint: "ingest", expectedError: false},
		{name: "multiple segments", endpoint: "api/v1/ingest", expectedError: false},
		{name: "url-safe characters", endpoint: "my-endpoint_1.0~test", expectedError: false},
		{name: "leading slash", endpoint: "/ingest", expectedError: true},
		{name: "trailing slash", endpoint: "ingest/", expectedError: true},
		{name: "double slash", endpoint: "api//ingest", expectedError: true},
		{name: "path parameter braces", endpoint: "ingest/{id}", expectedError: true},
		{name: "path parameter colon", endpoint: "ingest/:id", expectedError: true},
		{name: "whitespace", endpoint: "my endpoint", expectedError: true},
		{name: "query character", endpoint: "ingest?x=1", expectedError: true},
		{name: "dot segment", endpoint: "api/./ingest", expectedError: true},
		{name: "dotdot segment", endpoint: "api/../ingest", expectedError: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateHTTPSource(dfv1.HTTPSource{Endpoint: tt.endpoint})
			if tt.expectedError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// TestValidateSink tests the validateSink function with different sink configurations.
func TestValidateSink(t *testing.T) {
	onFailFallback := dfv1.OnFailureFallback
	sqsSink := func(queueName, queueNames string) *dfv1.SqsSink {
		return &dfv1.SqsSink{AWSRegion: "us-east-1", QueueName: queueName, QueueNames: queueNames, QueueOwnerAWSAccountID: "111111111111"}
	}
	tests := []struct {
		name          string
		sink          dfv1.Sink
		expectedError bool
		errContains   string
	}{
		{
			name: "Valid configuration without needing fallback",
			sink: dfv1.Sink{
				RetryStrategy: dfv1.RetryStrategy{OnFailure: nil},
			},
			expectedError: false,
		},
		{
			name: "Valid configuration with valid fallback",
			sink: dfv1.Sink{
				RetryStrategy: dfv1.RetryStrategy{OnFailure: &onFailFallback},
				// represents a valid fallback sink
				Fallback: &dfv1.AbstractSink{
					UDSink: &dfv1.UDSink{},
				},
			},
			expectedError: false,
		},
		{
			name: "Valid configuration with invalid fallback - no UDSink",
			sink: dfv1.Sink{
				RetryStrategy: dfv1.RetryStrategy{OnFailure: &onFailFallback},
				Fallback:      &dfv1.AbstractSink{}, // represents a valid fallback sink
			},
			expectedError: true,
		},
		{
			name: "Invalid configuration, fallback needed but not provided",
			sink: dfv1.Sink{
				RetryStrategy: dfv1.RetryStrategy{OnFailure: &onFailFallback},
				Fallback:      nil,
			},
			expectedError: true,
		},
		{
			name: "SQS queueNames primary with queueName fallback",
			sink: dfv1.Sink{
				AbstractSink: dfv1.AbstractSink{Sqs: sqsSink("", "a,b")},
				Fallback:     &dfv1.AbstractSink{Sqs: sqsSink("c", "")},
			},
		},
		{
			name: "SQS queueNames primary with queueNames fallback",
			sink: dfv1.Sink{
				AbstractSink: dfv1.AbstractSink{Sqs: sqsSink("", "a,b")},
				Fallback:     &dfv1.AbstractSink{Sqs: sqsSink("", "c,d")},
			},
			expectedError: true,
			errContains:   "fallback SQS sink must use 'queueName' when the primary SQS sink uses 'queueNames'",
		},
		{
			name: "SQS queueNames primary with queueNames onSuccess",
			sink: dfv1.Sink{
				AbstractSink: dfv1.AbstractSink{Sqs: sqsSink("", "a,b")},
				OnSuccess:    &dfv1.AbstractSink{Sqs: sqsSink("", "c,d")},
			},
			expectedError: true,
			errContains:   "onSuccess SQS sink must use 'queueName' when the primary SQS sink uses 'queueNames'",
		},
		{
			name: "SQS queueName primary with queueNames fallback",
			sink: dfv1.Sink{
				AbstractSink: dfv1.AbstractSink{Sqs: sqsSink("a", "")},
				Fallback:     &dfv1.AbstractSink{Sqs: sqsSink("", "c,d")},
			},
		},
		{
			name: "UDSink primary with queueNames onSuccess",
			sink: dfv1.Sink{
				AbstractSink: dfv1.AbstractSink{UDSink: &dfv1.UDSink{}},
				OnSuccess:    &dfv1.AbstractSink{Sqs: sqsSink("", "c,d")},
			},
		},
		{
			name: "UDSink primary with SQS fallback missing queue fields",
			sink: dfv1.Sink{
				AbstractSink: dfv1.AbstractSink{UDSink: &dfv1.UDSink{}},
				Fallback:     &dfv1.AbstractSink{Sqs: sqsSink("", "")},
			},
			expectedError: true,
			errContains:   "invalid fallback SQS sink: either 'queueName' or 'queueNames' must be specified",
		},
		{
			name: "UDSink primary with SQS onSuccess bad account",
			sink: dfv1.Sink{
				AbstractSink: dfv1.AbstractSink{UDSink: &dfv1.UDSink{}},
				OnSuccess: &dfv1.AbstractSink{Sqs: &dfv1.SqsSink{
					AWSRegion:              "us-east-1",
					QueueName:              "a",
					QueueOwnerAWSAccountID: "123",
				}},
			},
			expectedError: true,
			errContains:   "invalid onSuccess SQS sink: queueOwnerAWSAccountID must be a valid 12-digit AWS account ID",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Run the validation function
			err := validateSink(tt.sink)
			// Check if an error was expected or not
			if (err != nil) != tt.expectedError {
				t.Errorf("%s: validateSink() error = %v, wantErr %v", tt.name, err, tt.expectedError)
			}
			if tt.errContains != "" {
				assert.ErrorContains(t, err, tt.errContains)
			}
		})
	}
}

// TestValidateTransformerRetryStrategy covers the pointer-typed RetryStrategy on the source
// transformer: the validator must nil-guard the optional field (never deref a nil pointer), accept
// an unset or valid strategy, and reject the unsupported fallback strategy for a non-sink component.
func TestValidateTransformerRetryStrategy(t *testing.T) {
	drop := dfv1.OnFailureDrop
	fallback := dfv1.OnFailureFallback

	t.Run("nil transformer is valid", func(t *testing.T) {
		assert.NoError(t, validateTransformer(nil))
	})
	t.Run("unset retryStrategy is valid", func(t *testing.T) {
		tr := &dfv1.UDTransformer{Container: &dfv1.Container{Image: "img"}}
		assert.NoError(t, validateTransformer(tr))
	})
	t.Run("drop strategy is valid", func(t *testing.T) {
		tr := &dfv1.UDTransformer{Container: &dfv1.Container{Image: "img"}, RetryStrategy: &dfv1.RetryStrategy{OnFailure: &drop}}
		assert.NoError(t, validateTransformer(tr))
	})
	t.Run("fallback strategy is rejected", func(t *testing.T) {
		tr := &dfv1.UDTransformer{Container: &dfv1.Container{Image: "img"}, RetryStrategy: &dfv1.RetryStrategy{OnFailure: &fallback}}
		if err := validateTransformer(tr); assert.Error(t, err) {
			assert.Contains(t, err.Error(), "fallback OnFailure strategy is not currently supported")
		}
	})
}

func TestIsValidSinkRetryStrategy(t *testing.T) {
	zeroSteps := uint32(0)
	invalidFactor := float64(0.5)
	negativeJitter := float64(-0.5)
	greaterThanOneJitter := float64(1.1)
	validJitter := float64(0.5)
	validFactor := float64(2.0)
	validInterval := metav1.Duration{Duration: 1 * time.Millisecond}
	validCap := metav1.Duration{Duration: 10 * time.Millisecond}
	invalidCap := metav1.Duration{Duration: 500 * time.Microsecond}
	tests := []struct {
		name     string
		sink     dfv1.Sink
		strategy dfv1.RetryStrategy
		wantErr  bool
	}{
		{
			name: "valid strategy with cap >= interval",
			sink: dfv1.Sink{},
			strategy: dfv1.RetryStrategy{
				BackOff: &dfv1.Backoff{
					Interval: &validInterval,
					Cap:      &validCap,
				},
			},
			wantErr: false,
		},
		{
			name: "invalid strategy with cap < interval",
			sink: dfv1.Sink{},
			strategy: dfv1.RetryStrategy{
				BackOff: &dfv1.Backoff{
					Interval: &validInterval,
					Cap:      &invalidCap,
				},
			},
			wantErr: true,
		},
		{
			name: "valid strategy with jitter >= 0 and less than 1",
			sink: dfv1.Sink{},
			strategy: dfv1.RetryStrategy{
				BackOff: &dfv1.Backoff{
					Jitter: &validJitter,
				},
			},
			wantErr: false,
		},
		{
			name: "invalid strategy with jitter < 0",
			sink: dfv1.Sink{},
			strategy: dfv1.RetryStrategy{
				BackOff: &dfv1.Backoff{
					Jitter: &negativeJitter,
				},
			},
			wantErr: true,
		},
		{
			name: "invalid strategy with jitter >= 1",
			sink: dfv1.Sink{},
			strategy: dfv1.RetryStrategy{
				BackOff: &dfv1.Backoff{
					Jitter: &greaterThanOneJitter,
				},
			},
			wantErr: true,
		},
		{
			name: "invalid strategy with factor less than 1",
			sink: dfv1.Sink{},
			strategy: dfv1.RetryStrategy{
				BackOff: &dfv1.Backoff{
					Factor: &invalidFactor,
				},
			},
			wantErr: true,
		},
		{
			name: "valid strategy with positive factor",
			sink: dfv1.Sink{},
			strategy: dfv1.RetryStrategy{
				BackOff: &dfv1.Backoff{
					Factor: &validFactor,
				},
			},
			wantErr: false,
		},
		{
			name: "valid strategy with cap but no interval",
			sink: dfv1.Sink{},
			strategy: dfv1.RetryStrategy{
				BackOff: &dfv1.Backoff{
					Cap: &validCap,
				},
			},
			wantErr: false,
		},
		{
			name: "invalid strategy with cap < default interval",
			sink: dfv1.Sink{},
			strategy: dfv1.RetryStrategy{
				BackOff: &dfv1.Backoff{
					Cap: &invalidCap,
				},
			},
			wantErr: true,
		},
		{
			name: "valid strategy with fallback configured",
			sink: dfv1.Sink{Fallback: &dfv1.AbstractSink{
				UDSink: &dfv1.UDSink{},
			}},
			strategy: dfv1.RetryStrategy{
				OnFailure: func() *dfv1.OnFailureRetryStrategy { str := dfv1.OnFailureFallback; return &str }(),
			},
			wantErr: false,
		},
		{
			name: "invalid valid strategy with fallback not configured properly",
			sink: dfv1.Sink{Fallback: &dfv1.AbstractSink{}},
			strategy: dfv1.RetryStrategy{
				OnFailure: func() *dfv1.OnFailureRetryStrategy { str := dfv1.OnFailureFallback; return &str }(),
			},
			wantErr: true,
		},
		{
			name: "invalid strategy with no fallback configured",
			sink: dfv1.Sink{},
			strategy: dfv1.RetryStrategy{
				OnFailure: func() *dfv1.OnFailureRetryStrategy { str := dfv1.OnFailureFallback; return &str }(),
			},
			wantErr: true,
		},
		{
			name: "valid strategy with drop and no fallback needed",
			sink: dfv1.Sink{},
			strategy: dfv1.RetryStrategy{
				OnFailure: func() *dfv1.OnFailureRetryStrategy { str := dfv1.OnFailureDrop; return &str }(),
			},
			wantErr: false,
		},
		{
			name: "invalid strategy with 0 steps",
			sink: dfv1.Sink{},
			strategy: dfv1.RetryStrategy{
				BackOff: &dfv1.Backoff{
					Steps: &zeroSteps,
				},
				OnFailure: func() *dfv1.OnFailureRetryStrategy { str := dfv1.OnFailureDrop; return &str }(),
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.sink.RetryStrategy = tt.strategy
			err := hasValidSinkRetryStrategy(tt.sink)
			if (err == nil) == tt.wantErr {
				t.Errorf("isValidSinkRetryStrategy() got = %v, want %v", (err == nil), tt.wantErr)
			}
		})
	}
}

func TestValidateOrderedProcessing(t *testing.T) {
	tests := []struct {
		name    string
		pl      dfv1.Pipeline
		wantErr bool
	}{
		{
			name: "pipeline with ordered enabled",
			pl: dfv1.Pipeline{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pl",
					Namespace: "test-ns",
				},
				Spec: dfv1.PipelineSpec{
					Ordered: &dfv1.Ordered{Enabled: true},
					Vertices: []dfv1.AbstractVertex{
						{
							Name:   "input",
							Source: &dfv1.Source{Generator: &dfv1.GeneratorSource{}},
						},
						{
							Name:       "output",
							Partitions: ptr.To[int32](2),
							Sink: &dfv1.Sink{
								AbstractSink: dfv1.AbstractSink{Log: &dfv1.Log{}},
							},
						},
					},
					Edges: []dfv1.Edge{
						{From: "input", To: "output"},
					},
				},
			},
			wantErr: false,
		},
		{
			name: "pipeline with ordered disabled",
			pl: dfv1.Pipeline{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pl",
					Namespace: "test-ns",
				},
				Spec: dfv1.PipelineSpec{
					Ordered: &dfv1.Ordered{Enabled: false},
					Vertices: []dfv1.AbstractVertex{
						{
							Name:   "input",
							Source: &dfv1.Source{Generator: &dfv1.GeneratorSource{}},
						},
						{
							Name: "output",
							Sink: &dfv1.Sink{
								AbstractSink: dfv1.AbstractSink{Log: &dfv1.Log{}},
							},
						},
					},
					Edges: []dfv1.Edge{
						{From: "input", To: "output"},
					},
				},
			},
			wantErr: false,
		},
		{
			name: "vertex with ordered override",
			pl: dfv1.Pipeline{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pl",
					Namespace: "test-ns",
				},
				Spec: dfv1.PipelineSpec{
					Ordered: &dfv1.Ordered{Enabled: true},
					Vertices: []dfv1.AbstractVertex{
						{
							Name:   "input",
							Source: &dfv1.Source{Generator: &dfv1.GeneratorSource{}},
						},
						{
							Name:    "process",
							Ordered: &dfv1.Ordered{Enabled: false},
							UDF: &dfv1.UDF{
								Container: &dfv1.Container{Image: "my-image"},
							},
						},
						{
							Name:       "output",
							Partitions: ptr.To[int32](2),
							Sink: &dfv1.Sink{
								AbstractSink: dfv1.AbstractSink{Log: &dfv1.Log{}},
							},
						},
					},
					Edges: []dfv1.Edge{
						{From: "input", To: "process"},
						{From: "process", To: "output"},
					},
				},
			},
			wantErr: false,
		},
		{
			name: "reduce vertex with ordered config (should be ignored)",
			pl: dfv1.Pipeline{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pl",
					Namespace: "test-ns",
				},
				Spec: dfv1.PipelineSpec{
					Ordered: &dfv1.Ordered{Enabled: true},
					Vertices: []dfv1.AbstractVertex{
						{
							Name:   "input",
							Source: &dfv1.Source{Generator: &dfv1.GeneratorSource{}},
						},
						{
							Name:    "reduce",
							Ordered: &dfv1.Ordered{Enabled: true},
							UDF: &dfv1.UDF{
								Container: &dfv1.Container{Image: "my-image"},
								GroupBy: &dfv1.GroupBy{
									Window: dfv1.Window{
										Fixed: &dfv1.FixedWindow{Length: &metav1.Duration{Duration: time.Minute}},
									},
									Keyed: true,
									Storage: &dfv1.PBQStorage{
										PersistentVolumeClaim: &dfv1.PersistenceStrategy{},
									},
								},
							},
						},
						{
							Name:       "output",
							Partitions: ptr.To[int32](2),
							Sink: &dfv1.Sink{
								AbstractSink: dfv1.AbstractSink{Log: &dfv1.Log{}},
							},
						},
					},
					Edges: []dfv1.Edge{
						{From: "input", To: "reduce"},
						{From: "reduce", To: "output"},
					},
				},
			},
			wantErr: false,
		},
		{
			name: "map vertex with ordered but no partitions - should succeed (defaults to 1)",
			pl: dfv1.Pipeline{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pl",
					Namespace: "test-ns",
				},
				Spec: dfv1.PipelineSpec{
					Ordered: &dfv1.Ordered{Enabled: true},
					Vertices: []dfv1.AbstractVertex{
						{
							Name:   "input",
							Source: &dfv1.Source{Generator: &dfv1.GeneratorSource{}},
						},
						{
							Name: "process",
							UDF: &dfv1.UDF{
								Container: &dfv1.Container{Image: "my-image"},
							},
						},
						{
							Name: "output",
							Sink: &dfv1.Sink{
								AbstractSink: dfv1.AbstractSink{Log: &dfv1.Log{}},
							},
						},
					},
					Edges: []dfv1.Edge{
						{From: "input", To: "process"},
						{From: "process", To: "output"},
					},
				},
			},
			wantErr: false,
		},
		{
			name: "sink vertex with ordered but no partitions - should succeed (defaults to 1)",
			pl: dfv1.Pipeline{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pl",
					Namespace: "test-ns",
				},
				Spec: dfv1.PipelineSpec{
					Vertices: []dfv1.AbstractVertex{
						{
							Name:   "input",
							Source: &dfv1.Source{Generator: &dfv1.GeneratorSource{}},
						},
						{
							Name:    "output",
							Ordered: &dfv1.Ordered{Enabled: true},
							Sink: &dfv1.Sink{
								AbstractSink: dfv1.AbstractSink{Log: &dfv1.Log{}},
							},
						},
					},
					Edges: []dfv1.Edge{
						{From: "input", To: "output"},
					},
				},
			},
			wantErr: false,
		},
		{
			name: "map vertex with ordered and partitions - should succeed",
			pl: dfv1.Pipeline{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pl",
					Namespace: "test-ns",
				},
				Spec: dfv1.PipelineSpec{
					Ordered: &dfv1.Ordered{Enabled: true},
					Vertices: []dfv1.AbstractVertex{
						{
							Name:   "input",
							Source: &dfv1.Source{Generator: &dfv1.GeneratorSource{}},
						},
						{
							Name:       "process",
							Partitions: ptr.To[int32](3),
							UDF: &dfv1.UDF{
								Container: &dfv1.Container{Image: "my-image"},
							},
						},
						{
							Name:       "output",
							Partitions: ptr.To[int32](2),
							Sink: &dfv1.Sink{
								AbstractSink: dfv1.AbstractSink{Log: &dfv1.Log{}},
							},
						},
					},
					Edges: []dfv1.Edge{
						{From: "input", To: "process"},
						{From: "process", To: "output"},
					},
				},
			},
			wantErr: false,
		},
		{
			name: "sink vertex with ordered and partitions - should succeed",
			pl: dfv1.Pipeline{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pl",
					Namespace: "test-ns",
				},
				Spec: dfv1.PipelineSpec{
					Vertices: []dfv1.AbstractVertex{
						{
							Name:   "input",
							Source: &dfv1.Source{Generator: &dfv1.GeneratorSource{}},
						},
						{
							Name:       "output",
							Ordered:    &dfv1.Ordered{Enabled: true},
							Partitions: ptr.To[int32](2),
							Sink: &dfv1.Sink{
								AbstractSink: dfv1.AbstractSink{Log: &dfv1.Log{}},
							},
						},
					},
					Edges: []dfv1.Edge{
						{From: "input", To: "output"},
					},
				},
			},
			wantErr: false,
		},
		{
			name: "map vertex with ordered, partitions, and scale config - should fail",
			pl: dfv1.Pipeline{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pl",
					Namespace: "test-ns",
				},
				Spec: dfv1.PipelineSpec{
					Ordered: &dfv1.Ordered{Enabled: true},
					Vertices: []dfv1.AbstractVertex{
						{
							Name:   "input",
							Source: &dfv1.Source{Generator: &dfv1.GeneratorSource{}},
						},
						{
							Name:       "process",
							Partitions: ptr.To[int32](3),
							Scale: dfv1.Scale{
								Min: ptr.To[int32](1),
								Max: ptr.To[int32](5),
							},
							UDF: &dfv1.UDF{
								Container: &dfv1.Container{Image: "my-image"},
							},
						},
						{
							Name: "output",
							Sink: &dfv1.Sink{
								AbstractSink: dfv1.AbstractSink{Log: &dfv1.Log{}},
							},
						},
					},
					Edges: []dfv1.Edge{
						{From: "input", To: "process"},
						{From: "process", To: "output"},
					},
				},
			},
			wantErr: true,
		},
		{
			name: "source vertex with ordered config - should be ignored (always ordered)",
			pl: dfv1.Pipeline{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pl",
					Namespace: "test-ns",
				},
				Spec: dfv1.PipelineSpec{
					Vertices: []dfv1.AbstractVertex{
						{
							Name:    "input",
							Ordered: &dfv1.Ordered{Enabled: true},
							Source:  &dfv1.Source{Generator: &dfv1.GeneratorSource{}},
						},
						{
							Name: "output",
							Sink: &dfv1.Sink{
								AbstractSink: dfv1.AbstractSink{Log: &dfv1.Log{}},
							},
						},
					},
					Edges: []dfv1.Edge{
						{From: "input", To: "output"},
					},
				},
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateOrderedProcessing(tt.pl)
			if (err != nil) != tt.wantErr {
				t.Errorf("validateOrderedProcessing() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func Test_validateSQSSource(t *testing.T) {
	tests := []struct {
		name    string
		sqs     dfv1.SqsSource
		wantErr string
	}{
		{
			name: "valid legacy queueName",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueName:              "orders-queue",
				QueueOwnerAWSAccountID: "111111111111",
			},
		},
		{
			name: "valid queueNames",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueNames:             "orders-queue,refunds-queue,replay-queue",
				QueueOwnerAWSAccountID: "111111111111",
			},
		},
		{
			name: "valid queueNames with whitespace",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueNames:             " orders-queue , refunds-queue ",
				QueueOwnerAWSAccountID: "111111111111",
			},
		},
		{
			name: "valid queueNames and assume role",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueNames:             "orders-queue,refunds-queue",
				QueueOwnerAWSAccountID: "111111111111",
				AssumeRole: &dfv1.AWSAssumeRole{
					RoleARN: "arn:aws:iam::111111111111:role/numaflow-sqs",
				},
			},
		},
		{
			name: "valid legacy queueName with DLQ and explicit max receive count",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueName:              "orders-queue",
				DeadLetterQueues:       "orders-dlq",
				MaxReceiveCount:        ptr.To[int32](5),
				QueueOwnerAWSAccountID: "111111111111",
			},
		},
		{
			name: "valid queueNames with positional DLQs and default max receive count",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueNames:             "orders-queue,refunds-queue,replay-queue",
				DeadLetterQueues:       "orders-dlq,refunds-dlq,replay-dlq",
				QueueOwnerAWSAccountID: "111111111111",
			},
		},
		{
			name: "valid shared DLQ",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueNames:             "orders-queue,refunds-queue",
				DeadLetterQueues:       "shared-dlq,shared-dlq",
				MaxReceiveCount:        ptr.To[int32](1000),
				QueueOwnerAWSAccountID: "111111111111",
			},
		},
		{
			name: "valid FIFO queue and FIFO DLQ",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueName:              "orders.fifo",
				DeadLetterQueues:       "orders-dlq.fifo",
				MaxReceiveCount:        ptr.To[int32](1),
				QueueOwnerAWSAccountID: "111111111111",
			},
		},
		{
			name: "queueName and queueNames are mutually exclusive",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueName:              "orders-queue",
				QueueNames:             "refunds-queue",
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "mutually exclusive",
		},
		{
			name: "queue selector is required",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "either 'queueName' or 'queueNames'",
		},
		{
			name: "queueNames rejects empty entry",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueNames:             "orders-queue,,refunds-queue",
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "empty queue name",
		},
		{
			name: "queueNames rejects whitespace-only entry",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueNames:             "orders-queue,   ,refunds-queue",
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "empty queue name",
		},
		{
			name: "queueNames rejects duplicate trimmed name",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueNames:             "orders-queue, orders-queue",
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "duplicate queue name",
		},
		{
			name: "awsRegion is required",
			sqs: dfv1.SqsSource{
				QueueNames:             "orders-queue",
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "awsRegion is required",
		},
		{
			name: "queueOwnerAWSAccountID is required",
			sqs: dfv1.SqsSource{
				AWSRegion:  "us-east-1",
				QueueNames: "orders-queue",
			},
			wantErr: "queueOwnerAWSAccountID is required",
		},
		{
			name: "queueOwnerAWSAccountID must be valid",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueNames:             "orders-queue",
				QueueOwnerAWSAccountID: "12345",
			},
			wantErr: "valid 12-digit AWS account ID",
		},
		{
			name: "invalid assume role is rejected",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueNames:             "orders-queue",
				QueueOwnerAWSAccountID: "111111111111",
				AssumeRole:             &dfv1.AWSAssumeRole{},
			},
			wantErr: "invalid assume role configuration",
		},
		{
			name: "deadLetterQueues rejects empty entry",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueNames:             "orders-queue,refunds-queue",
				DeadLetterQueues:       "orders-dlq,,refunds-dlq",
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "deadLetterQueues contains empty queue name",
		},
		{
			name: "deadLetterQueues rejects whitespace-only entry",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueNames:             "orders-queue,refunds-queue",
				DeadLetterQueues:       "orders-dlq,   ",
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "deadLetterQueues contains empty queue name",
		},
		{
			name: "deadLetterQueues cardinality must match source queues",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueNames:             "orders-queue,refunds-queue",
				DeadLetterQueues:       "orders-dlq",
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "exactly one entry for each source queue",
		},
		{
			name: "source queue cannot be its own DLQ",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueName:              "orders-queue",
				DeadLetterQueues:       "orders-queue",
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "cannot be its own dead-letter queue",
		},
		{
			name: "standard source rejects FIFO DLQ",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueName:              "orders-queue",
				DeadLetterQueues:       "orders-dlq.fifo",
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "both be FIFO queues or both be standard queues",
		},
		{
			name: "FIFO source rejects standard DLQ",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueName:              "orders.fifo",
				DeadLetterQueues:       "orders-dlq",
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "both be FIFO queues or both be standard queues",
		},
		{
			name: "maxReceiveCount requires deadLetterQueues",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueName:              "orders-queue",
				MaxReceiveCount:        ptr.To[int32](5),
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "requires 'deadLetterQueues'",
		},
		{
			name: "maxReceiveCount below AWS minimum is rejected",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueName:              "orders-queue",
				DeadLetterQueues:       "orders-dlq",
				MaxReceiveCount:        ptr.To[int32](0),
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "between 1 and 1000",
		},
		{
			name: "maxReceiveCount above AWS maximum is rejected",
			sqs: dfv1.SqsSource{
				AWSRegion:              "us-east-1",
				QueueName:              "orders-queue",
				DeadLetterQueues:       "orders-dlq",
				MaxReceiveCount:        ptr.To[int32](1001),
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "between 1 and 1000",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateSQSSource(tt.sqs)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func Test_validateBufferNameLength(t *testing.T) {
	// Vertex and pipeline names are individually valid DNS1035 labels (<=63), but an
	// edge-owned buffer name concatenates namespace, pipeline, and both vertex names,
	// so the sum can exceed the NATS limit even when every part is legal on its own.
	longName := func(n int) string {
		s := make([]byte, n)
		for i := range s {
			s[i] = 'a'
		}
		return string(s)
	}

	build := func(namespace, plName, from, to string) dfv1.Pipeline {
		return dfv1.Pipeline{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: plName},
			Spec: dfv1.PipelineSpec{
				Vertices: []dfv1.AbstractVertex{
					{Name: from, Source: &dfv1.Source{}},
					{Name: to, Sink: &dfv1.Sink{}},
				},
				Edges: []dfv1.Edge{{From: from, To: to}},
			},
		}
	}

	t.Run("ordinary names pass", func(t *testing.T) {
		assert.NoError(t, validateBufferNameLength(build("default", "my-pipeline", "input", "output")))
	})

	t.Run("name exactly at the limit passes", func(t *testing.T) {
		// "{ns}-{pl}-{from}-{to}-{idx}" with 4 separators and a single-digit index.
		to := longName(dfv1.MaxBufferNameLength - len("default") - len("my-pipeline") - len("input") - 4 - 1)
		pl := build("default", "my-pipeline", "input", to)
		name := dfv1.GenerateBufferName("default", "my-pipeline", "input", to, 0)
		assert.Equal(t, dfv1.MaxBufferNameLength, len(name))
		assert.NoError(t, validateBufferNameLength(pl))
	})

	t.Run("one character over the limit is rejected", func(t *testing.T) {
		to := longName(dfv1.MaxBufferNameLength - len("default") - len("my-pipeline") - len("input") - 4)
		pl := build("default", "my-pipeline", "input", to)
		err := validateBufferNameLength(pl)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "over the max limit")
	})

	t.Run("maximum length vertex names are rejected", func(t *testing.T) {
		// Two 63-char vertex names in a 63-char namespace and pipeline: each part is a
		// valid DNS1035 label, but together they blow past the buffer name limit.
		pl := build(longName(63), longName(63), longName(63), longName(63))
		err := validateBufferNameLength(pl)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "over the max limit")
	})

	t.Run("the highest partition index is the one checked", func(t *testing.T) {
		// A name that fits at index 0 but not at index 10 must still be rejected.
		to := longName(dfv1.MaxBufferNameLength - len("default") - len("my-pipeline") - len("input") - 4 - 1)
		pl := build("default", "my-pipeline", "input", to)
		pl.Spec.Vertices[1].Partitions = ptr.To[int32](11)
		err := validateBufferNameLength(pl)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "over the max limit")
	})
}

func Test_validateUniqueBufferNames(t *testing.T) {
	build := func(vertices []dfv1.AbstractVertex, edges []dfv1.Edge) dfv1.Pipeline {
		return dfv1.Pipeline{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "hy"},
			Spec:       dfv1.PipelineSpec{Vertices: vertices, Edges: edges},
		}
	}

	t.Run("hyphenated names that stay distinct pass", func(t *testing.T) {
		pl := build(
			[]dfv1.AbstractVertex{{Name: "in-one"}, {Name: "in-two"}, {Name: "cat", Partitions: ptr.To[int32](3)}, {Name: "out"}},
			[]dfv1.Edge{{From: "in-one", To: "cat"}, {From: "in-two", To: "cat"}, {From: "cat", To: "out"}},
		)
		assert.NoError(t, validateUniqueBufferNames(pl))
	})

	t.Run("edges whose joined names collide are rejected", func(t *testing.T) {
		// "a" -> "b-c" and "a-b" -> "c" both produce default-hy-a-b-c-0.
		pl := build(
			[]dfv1.AbstractVertex{{Name: "a"}, {Name: "a-b"}, {Name: "b-c", Partitions: ptr.To[int32](2)}, {Name: "c"}},
			[]dfv1.Edge{{From: "a", To: "b-c"}, {From: "a-b", To: "c"}},
		)
		err := validateUniqueBufferNames(pl)
		assert.ErrorContains(t, err, `edges "a" -> "b-c" and "a-b" -> "c" both generate the buffer name "default-hy-a-b-c-0"`)
	})

	t.Run("a buffer name equal to another edge's bucket name is not a collision", func(t *testing.T) {
		// Buffer of "a" -> "b" partition 0 and the bucket of "a" -> "b-0" are both
		// default-hy-a-b-0, but they are different JetStream resources.
		pl := build(
			[]dfv1.AbstractVertex{{Name: "a"}, {Name: "b"}, {Name: "b-0"}},
			[]dfv1.Edge{{From: "a", To: "b"}, {From: "a", To: "b-0"}},
		)
		assert.Equal(t, dfv1.GenerateBufferName("default", "hy", "a", "b", 0), dfv1.GenerateEdgeBucketName("default", "hy", "a", "b-0"))
		assert.NoError(t, validateUniqueBufferNames(pl))
	})

	t.Run("rejected through ValidatePipeline", func(t *testing.T) {
		testObj := testPipeline.DeepCopy()
		source, udf, sink := testObj.Spec.Vertices[0], testObj.Spec.Vertices[1], testObj.Spec.Vertices[2]
		source.Name, sink.Name = "a", "c"
		udfAB, udfBC := *udf.DeepCopy(), *udf.DeepCopy()
		udfAB.Name, udfBC.Name = "a-b", "b-c"
		testObj.Spec.Vertices = []dfv1.AbstractVertex{source, udfAB, udfBC, sink}
		testObj.Spec.Edges = []dfv1.Edge{
			{From: "a", To: "a-b"},
			{From: "a", To: "b-c"},
			{From: "a-b", To: "c"},
			{From: "b-c", To: "c"},
		}
		err := ValidatePipeline(testObj)
		assert.ErrorContains(t, err, "both generate the buffer name")
	})
}

func TestValidateEdgePartitions(t *testing.T) {
	join := func(to dfv1.AbstractVertex, ordered *dfv1.Ordered, xPartitions, yPartitions *int32) dfv1.Pipeline {
		to.Name = "z"
		return dfv1.Pipeline{
			ObjectMeta: metav1.ObjectMeta{Name: "pl", Namespace: "ns"},
			Spec: dfv1.PipelineSpec{
				Ordered: ordered,
				Vertices: []dfv1.AbstractVertex{
					{Name: "x", Source: &dfv1.Source{Generator: &dfv1.GeneratorSource{}}},
					{Name: "y", Source: &dfv1.Source{Generator: &dfv1.GeneratorSource{}}},
					to,
				},
				Edges: []dfv1.Edge{
					{From: "x", To: "z", Partitions: xPartitions},
					{From: "y", To: "z", Partitions: yPartitions},
				},
			},
		}
	}
	mapVertex := dfv1.AbstractVertex{UDF: &dfv1.UDF{Container: &dfv1.Container{Image: "test"}}}
	keyedReduce := dfv1.AbstractVertex{UDF: &dfv1.UDF{GroupBy: &dfv1.GroupBy{Keyed: true}}}
	nonKeyedReduce := dfv1.AbstractVertex{UDF: &dfv1.UDF{GroupBy: &dfv1.GroupBy{}}}
	withPartitions := func(v dfv1.AbstractVertex, n int32) dfv1.AbstractVertex {
		v.Partitions = ptr.To(n)
		return v
	}
	ordered := &dfv1.Ordered{Enabled: true}

	tests := []struct {
		name    string
		pl      dfv1.Pipeline
		wantErr string
	}{
		{name: "map join with different edge partitions", pl: join(mapVertex, nil, ptr.To[int32](2), ptr.To[int32](3))},
		{name: "map join with one edge overriding the vertex partitions", pl: join(withPartitions(mapVertex, 3), nil, ptr.To[int32](2), nil)},
		{name: "edge partitions smaller than 1", pl: join(mapVertex, nil, ptr.To[int32](0), nil), wantErr: "partitions should not be smaller than 1"},
		{name: "edge partitions > 1 into a non-keyed reduce", pl: join(nonKeyedReduce, nil, ptr.To[int32](2), nil), wantErr: "non-keyed reduce"},
		{name: "reduce join with the same edge partitions", pl: join(keyedReduce, nil, ptr.To[int32](3), ptr.To[int32](3))},
		{name: "reduce join with edge partitions matching the vertex", pl: join(withPartitions(keyedReduce, 3), nil, ptr.To[int32](3), nil)},
		{name: "reduce join with different edge partitions", pl: join(keyedReduce, nil, ptr.To[int32](2), ptr.To[int32](3)), wantErr: "should have the same partitions"},
		{name: "reduce join with one edge not set", pl: join(keyedReduce, nil, ptr.To[int32](2), nil), wantErr: "should have the same partitions"},
		{name: "reduce join with edge partitions not matching the vertex", pl: join(withPartitions(keyedReduce, 2), nil, ptr.To[int32](3), ptr.To[int32](3)), wantErr: "should have the same partitions"},
		{name: "ordered map join with the same edge partitions", pl: join(mapVertex, ordered, ptr.To[int32](2), ptr.To[int32](2))},
		{name: "ordered map join with different edge partitions", pl: join(mapVertex, ordered, ptr.To[int32](2), ptr.To[int32](3)), wantErr: "should have the same partitions"},
		{name: "vertex level ordered disabled allows different edge partitions", pl: join(func() dfv1.AbstractVertex {
			v := mapVertex
			v.Ordered = &dfv1.Ordered{Enabled: false}
			return v
		}(), ordered, ptr.To[int32](2), ptr.To[int32](3))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateEdgePartitions(tt.pl)
			if tt.wantErr == "" {
				assert.NoError(t, err)
			} else {
				assert.ErrorContains(t, err, tt.wantErr)
			}
		})
	}
}

func Test_validateSQSSink(t *testing.T) {
	tests := []struct {
		name    string
		sqs     dfv1.SqsSink
		wantErr string
	}{
		{
			name: "valid queueName",
			sqs: dfv1.SqsSink{
				AWSRegion:              "us-east-1",
				QueueName:              "orders-out",
				QueueOwnerAWSAccountID: "111111111111",
			},
		},
		{
			name: "valid queueNames",
			sqs: dfv1.SqsSink{
				AWSRegion:              "us-east-1",
				QueueNames:             "orders-out,refunds-out",
				QueueOwnerAWSAccountID: "111111111111",
			},
		},
		{
			name: "valid queueNames with whitespace",
			sqs: dfv1.SqsSink{
				AWSRegion:              "us-east-1",
				QueueNames:             " orders-out , refunds-out ",
				QueueOwnerAWSAccountID: "111111111111",
			},
		},
		{
			name: "both queueName and queueNames",
			sqs: dfv1.SqsSink{
				AWSRegion:              "us-east-1",
				QueueName:              "orders-out",
				QueueNames:             "refunds-out",
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "'queueNames' is mutually exclusive with 'queueName'",
		},
		{
			name: "neither queueName nor queueNames",
			sqs: dfv1.SqsSink{
				AWSRegion:              "us-east-1",
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "either 'queueName' or 'queueNames' must be specified",
		},
		{
			name: "empty queueNames entry",
			sqs: dfv1.SqsSink{
				AWSRegion:              "us-east-1",
				QueueNames:             "orders-out,,refunds-out",
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "queueNames contains empty queue name at position 1",
		},
		{
			name: "duplicate queueNames entry",
			sqs: dfv1.SqsSink{
				AWSRegion:              "us-east-1",
				QueueNames:             "orders-out,orders-out",
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: `duplicate queue name in 'queueNames': "orders-out"`,
		},
		{
			name: "queueNames with bad account",
			sqs: dfv1.SqsSink{
				AWSRegion:              "us-east-1",
				QueueNames:             "a,b",
				QueueOwnerAWSAccountID: "123",
			},
			wantErr: "invalid queueNames[0]: queueOwnerAWSAccountID must be a valid 12-digit AWS account ID",
		},
		{
			name: "missing region",
			sqs: dfv1.SqsSink{
				QueueName:              "orders-out",
				QueueOwnerAWSAccountID: "111111111111",
			},
			wantErr: "awsRegion is required",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateSQSSink(tt.sqs)
			if tt.wantErr == "" {
				assert.NoError(t, err)
			} else {
				assert.ErrorContains(t, err, tt.wantErr)
			}
		})
	}
}
