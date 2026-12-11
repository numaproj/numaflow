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

	dfv1 "github.com/numaproj/numaflow/pkg/apis/numaflow/v1alpha1"
)

// validateScaleBounds checks the min and max replicas of a scale spec.
func validateScaleBounds(scale dfv1.Scale) error {
	min, max := int32(0), int32(dfv1.DefaultMaxReplicas)
	if scale.Min != nil {
		min = *scale.Min
	}
	if scale.Max != nil {
		max = *scale.Max
	}
	if min < 0 {
		return fmt.Errorf("min number of replicas should not be smaller than 0")
	}
	if min > max {
		return fmt.Errorf("max number of replicas should be greater than or equal to min")
	}
	return nil
}

// validateRateLimit checks the TPS bounds of a rate limit. The rate limiter
// ramps up from min to max (an unset max is 0), so min must not exceed max.
func validateRateLimit(rl *dfv1.RateLimit) error {
	if rl == nil || rl.Min == nil {
		return nil
	}
	var max uint64
	if rl.Max != nil {
		max = *rl.Max
	}
	if *rl.Min > max {
		return fmt.Errorf("rateLimit min (%d) must not be greater than max (%d)", *rl.Min, max)
	}
	return nil
}
