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

package pipeline

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	dfv1 "github.com/numaproj/numaflow/pkg/apis/numaflow/v1alpha1"
)

func TestPipelinesUsingISBSvc(t *testing.T) {
	pipeline := func(name, namespace, isbSvcName string) *dfv1.Pipeline {
		return &dfv1.Pipeline{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
			Spec:       dfv1.PipelineSpec{InterStepBufferServiceName: isbSvcName},
		}
	}
	cl := fake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(
		pipeline("named", testNamespace, "my-isbsvc"),
		pipeline("other-isbsvc", testNamespace, "other"),
		pipeline("default", testNamespace, ""),
		pipeline("other-namespace", "other-ns", "my-isbsvc"),
	).Build()
	mapFn := PipelinesUsingISBSvc(cl)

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

func TestPipelinesUsingISBSvc_ListError(t *testing.T) {
	cl := fake.NewClientBuilder().WithScheme(scheme.Scheme).WithInterceptorFuncs(interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return errors.New("list failed")
		},
	}).Build()
	isbSvc := &dfv1.InterStepBufferService{ObjectMeta: metav1.ObjectMeta{Name: dfv1.DefaultISBSvcName, Namespace: testNamespace}}
	assert.Empty(t, PipelinesUsingISBSvc(cl)(context.Background(), isbSvc))
}
