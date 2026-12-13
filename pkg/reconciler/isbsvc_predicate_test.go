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

package reconciler

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/event"

	dfv1 "github.com/numaproj/numaflow/pkg/apis/numaflow/v1alpha1"
)

func isbSvcWithChildrenHealthy(healthy bool) *dfv1.InterStepBufferService {
	isbSvc := &dfv1.InterStepBufferService{}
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
