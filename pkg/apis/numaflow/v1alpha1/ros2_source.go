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

// Ros2Source represents the configuration of a ROS 2 topic source.
type Ros2Source struct {
	// Topic is the ROS 2 topic to subscribe to, e.g. "/robot/telemetry".
	Topic string `json:"topic" protobuf:"bytes,1,opt,name=topic"`

	// MsgType is the ROS 2 message type of the topic, e.g. "sensor_msgs/msg/LaserScan".
	// It must match the type advertised by the publisher exactly; a mismatch results in
	// no messages being delivered and no error being reported.
	MsgType string `json:"msgType" protobuf:"bytes,2,opt,name=msgType"`

	// NodeName is the name of the ROS 2 node Numaflow registers.
	// Defaults to "numaflow_source".
	// +optional
	NodeName string `json:"nodeName,omitempty" protobuf:"bytes,3,opt,name=nodeName"`

	// Namespace is the ROS 2 namespace of the registered node.
	// Defaults to the root namespace.
	// +optional
	Namespace string `json:"namespace,omitempty" protobuf:"bytes,4,opt,name=namespace"`

	// ReadTimeoutMs is how long to wait for messages before returning an empty batch,
	// in milliseconds. Defaults to 1000.
	// +optional
	ReadTimeoutMs *int64 `json:"readTimeoutMs,omitempty" protobuf:"varint,5,opt,name=readTimeoutMs"`

	// BatchSize is the maximum number of messages per read batch. Defaults to 500.
	// +optional
	BatchSize *int64 `json:"batchSize,omitempty" protobuf:"varint,6,opt,name=batchSize"`

	// ChannelCapacity is the capacity of the internal channel between the ROS spin thread
	// and the async reader. Increase it for bursty publishers. Defaults to 256.
	// +optional
	ChannelCapacity *int64 `json:"channelCapacity,omitempty" protobuf:"varint,7,opt,name=channelCapacity"`

	// SilenceWarnAfterMs emits a warning when no message has arrived for this many
	// milliseconds, which helps detect silent failures such as discovery never completing.
	// 0 or unset disables the warning.
	// +optional
	SilenceWarnAfterMs *int64 `json:"silenceWarnAfterMs,omitempty" protobuf:"varint,8,opt,name=silenceWarnAfterMs"`
}
