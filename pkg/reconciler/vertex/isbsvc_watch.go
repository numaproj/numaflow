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

	"go.uber.org/zap"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	dfv1 "github.com/numaproj/numaflow/pkg/apis/numaflow/v1alpha1"
	"github.com/numaproj/numaflow/pkg/shared/logging"
)

// VerticesUsingISBSvc returns a map function that turns an ISB Service into reconcile requests
// for the Vertices in its namespace that use it.
func VerticesUsingISBSvc(c client.Reader) handler.TypedMapFunc[*dfv1.InterStepBufferService, reconcile.Request] {
	return func(ctx context.Context, isbSvc *dfv1.InterStepBufferService) []reconcile.Request {
		vertices := &dfv1.VertexList{}
		if err := c.List(ctx, vertices, client.InNamespace(isbSvc.Namespace)); err != nil {
			logging.FromContext(ctx).Errorw("Failed to list vertices of an ISB Service", zap.String("namespace", isbSvc.Namespace), zap.String("isbsvc", isbSvc.Name), zap.Error(err))
			return nil
		}
		var requests []reconcile.Request
		for _, v := range vertices.Items {
			name := v.Spec.InterStepBufferServiceName
			if name == "" {
				name = dfv1.DefaultISBSvcName
			}
			if name == isbSvc.Name {
				requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&v)})
			}
		}
		return requests
	}
}

// ISBSvcTurnedHealthy passes only the updates where an ISB Service goes from unhealthy to healthy.
// A Vertex reconciled while its ISB Service was unhealthy is left Failed and retried with backoff,
// so without this it can stay Failed long after the ISB Service recovers.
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
