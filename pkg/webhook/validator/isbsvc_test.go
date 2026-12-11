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

	"github.com/stretchr/testify/assert"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	dfv1 "github.com/numaproj/numaflow/pkg/apis/numaflow/v1alpha1"
)

func TestValidateISBServiceCreate(t *testing.T) {
	isbsvc := fakeJetStreamISBSvc()
	v := NewISBServiceValidator(nil, isbsvc)
	r := v.ValidateCreate(contextWithLogger(t))
	assert.True(t, r.Allowed)
}

func TestValidateISBServiceCreateExternalJetStream(t *testing.T) {
	isbsvc := fakeJetStreamISBSvc()
	isbsvc.Spec.JetStream.External = &dfv1.JetStreamConfig{URL: "nats://nats.infra.svc:4222"}
	v := NewISBServiceValidator(nil, isbsvc)
	r := v.ValidateCreate(contextWithLogger(t))
	assert.False(t, r.Allowed)
}

func TestValidateISBServiceUpdate(t *testing.T) {
	testCases := []struct {
		name string
		old  *dfv1.InterStepBufferService
		new  *dfv1.InterStepBufferService
		want bool
	}{
		{name: "invalid new ISBSvc spec", old: fakeJetStreamISBSvc(), new: nil, want: false},
		{name: "valid new ISBSvc spec", old: fakeJetStreamISBSvc(), new: fakeJetStreamISBSvc(), want: true},
		{name: "updating instance annotation is not allowed - jetstream", old: fakeJetStreamISBSvc(),
			new: &dfv1.InterStepBufferService{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: testNamespace,
					Name:      dfv1.DefaultISBSvcName,
					Annotations: map[string]string{
						dfv1.KeyInstance: "test",
					},
				},
				Spec: fakeJetStreamISBSvc().Spec}, want: false},
		{name: "removing persistence is not allowed - jetstream", old: fakeJetStreamISBSvc(),
			new: &dfv1.InterStepBufferService{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: testNamespace,
					Name:      dfv1.DefaultISBSvcName,
				},
				Spec: dfv1.InterStepBufferServiceSpec{
					JetStream: &dfv1.JetStreamBufferService{
						Version: "1.1.1",
					}}}, want: false},
		{name: "adding persistence is not allowed - jetstream", old: &dfv1.InterStepBufferService{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: testNamespace,
				Name:      dfv1.DefaultISBSvcName,
			},
			Spec: dfv1.InterStepBufferServiceSpec{
				JetStream: &dfv1.JetStreamBufferService{
					Version: "1.1.1",
				}}},
			new: fakeJetStreamISBSvc(), want: false},
		{name: "changing persistence is not allowed - jetstream", old: fakeJetStreamISBSvc(),
			new: &dfv1.InterStepBufferService{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: testNamespace,
					Name:      dfv1.DefaultISBSvcName,
				},
				Spec: dfv1.InterStepBufferServiceSpec{
					JetStream: &dfv1.JetStreamBufferService{
						Version: "1.1.1",
						Persistence: &dfv1.PersistenceStrategy{
							StorageClassName: &testStorageClassName,
							VolumeSize:       &apiresource.Quantity{},
						},
					},
				},
			}, want: false},
		{name: "scaling up is allowed - jetstream", old: jetStreamISBSvcWithReplicas(3), new: jetStreamISBSvcWithReplicas(5), want: true},
		{name: "keeping replicas is allowed - jetstream", old: jetStreamISBSvcWithReplicas(5), new: jetStreamISBSvcWithReplicas(5), want: true},
		{name: "scaling down is not allowed - jetstream", old: jetStreamISBSvcWithReplicas(12), new: jetStreamISBSvcWithReplicas(5), want: false},
		{name: "scaling down to non-cluster mode is not allowed - jetstream", old: jetStreamISBSvcWithReplicas(3), new: jetStreamISBSvcWithReplicas(1), want: false},
		{name: "setting the default replicas explicitly is allowed - jetstream", old: fakeJetStreamISBSvc(), new: jetStreamISBSvcWithReplicas(3), want: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			v := NewISBServiceValidator(tc.old, tc.new)
			r := v.ValidateUpdate(contextWithLogger(t))
			assert.Equal(t, tc.want, r.Allowed)
		})
	}
}

func jetStreamISBSvcWithReplicas(replicas int32) *dfv1.InterStepBufferService {
	isbsvc := fakeJetStreamISBSvc()
	isbsvc.Spec.JetStream.Replicas = &replicas
	return isbsvc
}

func TestValidateISBServiceUpdateScaleDownMessage(t *testing.T) {
	v := NewISBServiceValidator(jetStreamISBSvcWithReplicas(12), jetStreamISBSvcWithReplicas(5))
	r := v.ValidateUpdate(contextWithLogger(t))
	assert.False(t, r.Allowed)
	assert.Contains(t, r.Result.Message, "from 12 to 5 replicas")
}
