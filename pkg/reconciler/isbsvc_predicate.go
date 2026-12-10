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
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	dfv1 "github.com/numaproj/numaflow/pkg/apis/numaflow/v1alpha1"
)

// ISBSvcTurnedHealthy passes only the updates where an ISB Service goes from unhealthy to healthy.
// A Pipeline or Vertex reconciled while its ISB Service was unhealthy is left Failed and retried
// with backoff, so without this it can stay Failed long after the ISB Service recovers.
func ISBSvcTurnedHealthy() predicate.TypedPredicate[*dfv1.InterStepBufferService] {
	return predicate.TypedFuncs[*dfv1.InterStepBufferService]{
		CreateFunc: func(event.TypedCreateEvent[*dfv1.InterStepBufferService]) bool { return false },
		UpdateFunc: func(e event.TypedUpdateEvent[*dfv1.InterStepBufferService]) bool {
			return !e.ObjectOld.Status.IsHealthy() && e.ObjectNew.Status.IsHealthy()
		},
		DeleteFunc:  func(event.TypedDeleteEvent[*dfv1.InterStepBufferService]) bool { return false },
		GenericFunc: func(event.TypedGenericEvent[*dfv1.InterStepBufferService]) bool { return false },
	}
}
