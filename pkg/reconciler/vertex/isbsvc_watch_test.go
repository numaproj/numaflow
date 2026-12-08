/*
Copyright 2026 The Numaproj Authors.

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

package vertex

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	dfv1 "github.com/numaproj/numaflow/pkg/apis/numaflow/v1alpha1"
)

func isbSvcWithChildrenHealthy(healthy bool) *dfv1.InterStepBufferService {
	isbSvc := testJetStreamIsbSvc.DeepCopy()
	isbSvc.Status.InitConditions()
	isbSvc.Status.MarkConfigured()
	isbSvc.Status.MarkDeployed()
	if healthy {
		isbSvc.Status.MarkChildrenResourceHealthy("RolloutFinished", "healthy")
	} else {
		isbSvc.Status.MarkChildrenResourceUnHealthy("Progressing", "1 of 3 replicas ready")
	}
	return isbSvc
}

func TestISBSvcTurnedHealthy(t *testing.T) {
	p := ISBSvcTurnedHealthy()
	healthy, unhealthy := isbSvcWithChildrenHealthy(true), isbSvcWithChildrenHealthy(false)
	require.True(t, healthy.Status.IsHealthy())
	require.False(t, unhealthy.Status.IsHealthy())

	update := func(old, new *dfv1.InterStepBufferService) bool {
		return p.Update(event.TypedUpdateEvent[*dfv1.InterStepBufferService]{ObjectOld: old, ObjectNew: new})
	}
	assert.True(t, update(unhealthy, healthy), "unhealthy to healthy")
	assert.False(t, update(healthy, healthy), "stays healthy")
	assert.False(t, update(unhealthy, unhealthy), "stays unhealthy")
	assert.False(t, update(healthy, unhealthy), "healthy to unhealthy")
	assert.False(t, p.Create(event.TypedCreateEvent[*dfv1.InterStepBufferService]{Object: healthy}))
	assert.False(t, p.Delete(event.TypedDeleteEvent[*dfv1.InterStepBufferService]{Object: healthy}))
	assert.False(t, p.Generic(event.TypedGenericEvent[*dfv1.InterStepBufferService]{Object: healthy}))
}

func TestVerticesUsingISBSvc(t *testing.T) {
	vertex := func(name, namespace, isbSvcName string) *dfv1.Vertex {
		return &dfv1.Vertex{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
			Spec:       dfv1.VertexSpec{InterStepBufferServiceName: isbSvcName},
		}
	}
	cl := fake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(
		vertex("named", testNamespace, "my-isbsvc"),
		vertex("other-isbsvc", testNamespace, "other"),
		vertex("default", testNamespace, ""),
		vertex("other-namespace", "other-ns", "my-isbsvc"),
	).Build()
	mapFn := VerticesUsingISBSvc(cl)

	named := &dfv1.InterStepBufferService{ObjectMeta: metav1.ObjectMeta{Name: "my-isbsvc", Namespace: testNamespace}}
	assert.Equal(t, []reconcile.Request{
		{NamespacedName: types.NamespacedName{Namespace: testNamespace, Name: "named"}},
	}, mapFn(context.Background(), named))

	defaultISBSvc := &dfv1.InterStepBufferService{ObjectMeta: metav1.ObjectMeta{Name: dfv1.DefaultISBSvcName, Namespace: testNamespace}}
	assert.Equal(t, []reconcile.Request{
		{NamespacedName: types.NamespacedName{Namespace: testNamespace, Name: "default"}},
	}, mapFn(context.Background(), defaultISBSvc))

	unused := &dfv1.InterStepBufferService{ObjectMeta: metav1.ObjectMeta{Name: "unused", Namespace: testNamespace}}
	assert.Empty(t, mapFn(context.Background(), unused))
}
