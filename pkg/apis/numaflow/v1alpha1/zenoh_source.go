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

package v1alpha1

// ZenohSource represents the configuration of a Zenoh key-expression source.
type ZenohSource struct {
	// KeyExpression is the Zenoh key expression to subscribe to, e.g. "robot/sensor/**".
	// Key expressions may contain wildcards ("*", "**") as defined by Zenoh.
	KeyExpression string `json:"keyExpression" protobuf:"bytes,1,opt,name=keyExpression"`

	// Endpoint is the Zenoh connect endpoint of the router or peer to join,
	// e.g. "tcp/localhost:7447". Defaults to "tcp/localhost:7447".
	// +optional
	Endpoint string `json:"endpoint,omitempty" protobuf:"bytes,2,opt,name=endpoint"`

	// Mode is the role this node takes in the Zenoh topology: "client", "peer" or "router".
	// Defaults to "client".
	// +optional
	Mode string `json:"mode,omitempty" protobuf:"bytes,3,opt,name=mode"`

	// ReadTimeoutMs is how long to wait for samples before returning an empty batch,
	// in milliseconds. Defaults to 1000.
	// +optional
	ReadTimeoutMs *int64 `json:"readTimeoutMs,omitempty" protobuf:"varint,4,opt,name=readTimeoutMs"`

	// BatchSize is the maximum number of samples per read batch. Defaults to 500.
	// +optional
	BatchSize *int64 `json:"batchSize,omitempty" protobuf:"varint,5,opt,name=batchSize"`

	// ChannelCapacity is the capacity of the internal channel between the Zenoh
	// subscriber and the async reader. Increase it for bursty publishers. Defaults to 256.
	// +optional
	ChannelCapacity *int64 `json:"channelCapacity,omitempty" protobuf:"varint,6,opt,name=channelCapacity"`
}
