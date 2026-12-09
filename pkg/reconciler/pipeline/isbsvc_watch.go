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

	"go.uber.org/zap"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	dfv1 "github.com/numaproj/numaflow/pkg/apis/numaflow/v1alpha1"
	"github.com/numaproj/numaflow/pkg/shared/logging"
)

// PipelinesUsingISBSvc returns a map function that turns an ISB Service into reconcile requests
// for the Pipelines in its namespace that use it. A Pipeline reconciled while its ISB Service was
// unhealthy fails in reconcileFixedResources and is retried with backoff, so without this it can
// stay failed long after the ISB Service recovers.
func PipelinesUsingISBSvc(c client.Reader) handler.TypedMapFunc[*dfv1.InterStepBufferService, reconcile.Request] {
	return func(ctx context.Context, isbSvc *dfv1.InterStepBufferService) []reconcile.Request {
		pipelines := &dfv1.PipelineList{}
		if err := c.List(ctx, pipelines, client.InNamespace(isbSvc.Namespace)); err != nil {
			logging.FromContext(ctx).Errorw("Failed to list pipelines of an ISB Service", zap.String("namespace", isbSvc.Namespace), zap.String("isbsvc", isbSvc.Name), zap.Error(err))
			return nil
		}
		var requests []reconcile.Request
		for _, pl := range pipelines.Items {
			name := pl.Spec.InterStepBufferServiceName
			if name == "" {
				name = dfv1.DefaultISBSvcName
			}
			if name == isbSvc.Name {
				requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&pl)})
			}
		}
		return requests
	}
}
