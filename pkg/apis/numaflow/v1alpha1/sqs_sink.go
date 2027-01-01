package v1alpha1

type SqsSink struct {
	// AWSRegion is the AWS Region where the SQS queue is located
	AWSRegion string `json:"awsRegion" protobuf:"bytes,1,name=awsRegion"`

	// QueueName is the name of the SQS queue. Mutually exclusive with queueNames.
	// +optional
	QueueName string `json:"queueName,omitempty" protobuf:"bytes,2,opt,name=queueName"`

	// QueueOwnerAWSAccountID is the queue owner aws account id
	QueueOwnerAWSAccountID string `json:"queueOwnerAWSAccountID" protobuf:"bytes,3,name=queueOwnerAWSAccountID"`

	// AssumeRole contains the configuration for AWS STS assume role.
	// When specified, the SQS client will assume the specified role for authentication.
	// +optional
	AssumeRole *AWSAssumeRole `json:"assumeRole,omitempty" protobuf:"bytes,4,opt,name=assumeRole"`

	// QueueNames is an ordered, comma-separated allowlist of destination queues. A message
	// selects one via user metadata sqs/queue_names; absent selects the first. All queues
	// must live in awsRegion and queueOwnerAWSAccountID. Mutually exclusive with queueName.
	// +optional
	QueueNames string `json:"queueNames,omitempty" protobuf:"bytes,5,opt,name=queueNames"`
}
