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

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	appv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/yaml"
)

func TestJetStreamGetStatefulSetSpec(t *testing.T) {
	req := GetJetStreamStatefulSetSpecReq{
		ServiceName:          "test-svc-name",
		Labels:               map[string]string{"a": "b"},
		NatsImage:            "test-nats-image",
		MetricsExporterImage: "test-m-image",
		ConfigReloaderImage:  "test-c-image",
		MetricsPort:          1234,
		ClusterPort:          3333,
		ClientPort:           4321,
		MonitorPort:          2341,
		PvcNameIfNeeded:      "test-pvc",
		ServerAuthSecretName: "test-s-secret",
		ConfigMapName:        "test-cm",
	}
	t.Run("without persistence", func(t *testing.T) {
		s := &JetStreamBufferService{}
		spec := s.GetStatefulSetSpec(req)
		assert.Equal(t, int32(3), *spec.Replicas)
		assert.Equal(t, "test-svc-name", spec.ServiceName)
		assert.Equal(t, "test-nats-image", spec.Template.Spec.Containers[0].Image)
		assert.Equal(t, "test-c-image", spec.Template.Spec.Containers[1].Image)
		assert.Equal(t, "test-m-image", spec.Template.Spec.Containers[2].Image)
		assert.Equal(t, "b", spec.Selector.MatchLabels["a"])
		assert.Equal(t, 3, int(*spec.Replicas))
		assert.Equal(t, "config-volume", spec.Template.Spec.Volumes[1].Name)
		assert.Equal(t, 1, len(spec.Template.Spec.Volumes[1].Projected.Sources[1].Secret.Items))
		assert.Equal(t, int32(4321), spec.Template.Spec.Containers[0].Ports[0].ContainerPort)
		assert.Equal(t, int32(3333), spec.Template.Spec.Containers[0].Ports[1].ContainerPort)
		assert.Equal(t, int32(2341), spec.Template.Spec.Containers[0].Ports[2].ContainerPort)
		assert.Equal(t, int32(1234), spec.Template.Spec.Containers[2].Ports[0].ContainerPort)
		assert.False(t, len(spec.VolumeClaimTemplates) > 0)
		assert.True(t, len(spec.Template.Spec.Volumes) > 0)
		envNames := []string{}
		for _, e := range spec.Template.Spec.Containers[0].Env {
			envNames = append(envNames, e.Name)
		}
		for _, e := range []string{"POD_NAME", "SERVER_NAME", "POD_NAMESPACE", "CLUSTER_ADVERTISE", "GOMEMLIMIT", "JS_KEY"} {
			assert.Contains(t, envNames, e)
		}
	})

	t.Run("with persistence", func(t *testing.T) {
		st := "test"
		s := &JetStreamBufferService{
			Persistence: &PersistenceStrategy{
				StorageClassName: &st,
			},
		}
		spec := s.GetStatefulSetSpec(req)
		assert.NotNil(t, spec.PersistentVolumeClaimRetentionPolicy)
		assert.Equal(t, appv1.DeletePersistentVolumeClaimRetentionPolicyType, spec.PersistentVolumeClaimRetentionPolicy.WhenDeleted)
		assert.Equal(t, appv1.RetainPersistentVolumeClaimRetentionPolicyType, spec.PersistentVolumeClaimRetentionPolicy.WhenScaled)
		assert.True(t, len(spec.VolumeClaimTemplates) > 0)
	})

	t.Run("with tls", func(t *testing.T) {
		s := &JetStreamBufferService{
			TLS: true,
		}
		spec := s.GetStatefulSetSpec(req)
		assert.Equal(t, "config-volume", spec.Template.Spec.Volumes[1].Name)
		assert.Equal(t, 7, len(spec.Template.Spec.Volumes[1].Projected.Sources[1].Secret.Items))
	})

	t.Run("with customized containers", func(t *testing.T) {
		r := corev1.ResourceRequirements{
			Limits: corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse("100Mi"),
			},
		}
		s := &JetStreamBufferService{
			ContainerTemplate:         &ContainerTemplate{Resources: r, SecurityContext: &corev1.SecurityContext{}, ImagePullPolicy: corev1.PullNever},
			ReloaderContainerTemplate: &ContainerTemplate{Resources: r, SecurityContext: &corev1.SecurityContext{}, ImagePullPolicy: corev1.PullNever},
			MetricsContainerTemplate:  &ContainerTemplate{Resources: r, SecurityContext: &corev1.SecurityContext{}, ImagePullPolicy: corev1.PullNever},
		}
		spec := s.GetStatefulSetSpec(req)
		for _, c := range spec.Template.Spec.Containers {
			assert.Equal(t, c.Resources, r)
			assert.NotNil(t, c.SecurityContext)
			assert.Equal(t, corev1.PullNever, c.ImagePullPolicy)
		}
	})
}

func TestJetStreamGetServiceSpec(t *testing.T) {
	s := JetStreamBufferService{}
	spec := s.GetServiceSpec(GetJetStreamServiceSpecReq{
		Labels:      map[string]string{"a": "b"},
		MetricsPort: 1234,
		ClusterPort: 3333,
		ClientPort:  4321,
		MonitorPort: 2341,
	})
	assert.Equal(t, 4, len(spec.Ports))
	assert.Equal(t, corev1.ClusterIPNone, spec.ClusterIP)
}

func Test_JSBufferGetReplicas(t *testing.T) {
	s := JetStreamBufferService{}
	assert.Equal(t, 3, s.GetReplicas())
	five := int32(5)
	s.Replicas = &five
	assert.Equal(t, 5, s.GetReplicas())
	one := int32(1)
	s.Replicas = &one
	assert.Equal(t, 1, s.GetReplicas())
	two := int32(2)
	s.Replicas = &two
	assert.Equal(t, 3, s.GetReplicas())
}

func TestJetStreamBufferServiceIsExternal(t *testing.T) {
	var nilSvc *JetStreamBufferService
	assert.False(t, nilSvc.IsExternal())
	assert.False(t, (&JetStreamBufferService{Version: "latest"}).IsExternal())
	assert.True(t, (&JetStreamBufferService{External: &JetStreamConfig{}}).IsExternal())
}

func TestJetStreamConfigIsTLSEnabled(t *testing.T) {
	tests := []struct {
		name string
		cfg  JetStreamConfig
		want bool
	}{
		{name: "nothing set", cfg: JetStreamConfig{URL: "nats://nats:4222"}, want: false},
		{name: "tlsEnabled", cfg: JetStreamConfig{URL: "nats://nats:4222", TLSEnabled: true}, want: true},
		{name: "tls config", cfg: JetStreamConfig{URL: "nats://nats:4222", TLS: &TLS{}}, want: true},
		{name: "tls scheme", cfg: JetStreamConfig{URL: "tls://nats:4222"}, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.cfg.IsTLSEnabled())
		})
	}
}

func TestJetStreamExternalUnmarshal(t *testing.T) {
	spec := `
jetstream:
  external:
    url: nats://nats.infra.svc:4222
    auth:
      basic:
        user:
          name: nats-creds
          key: user
        password:
          name: nats-creds
          key: password
    tls:
      caCertSecret:
        name: nats-ca
        key: ca.crt
    streamConfig: |
      stream:
        replicas: 3
`
	var s InterStepBufferServiceSpec
	assert.NoError(t, yaml.Unmarshal([]byte(spec), &s))
	assert.True(t, s.JetStream.IsExternal())
	ext := s.JetStream.External
	assert.Equal(t, "nats://nats.infra.svc:4222", ext.URL)
	assert.Equal(t, "nats-creds", ext.Auth.Basic.User.Name)
	assert.Equal(t, "password", ext.Auth.Basic.Password.Key)
	assert.Equal(t, "ca.crt", ext.TLS.CACertSecret.Key)
	assert.Equal(t, "stream:\n  replicas: 3\n", ext.StreamConfig)
	assert.True(t, ext.IsTLSEnabled())

	b, err := json.Marshal(s)
	assert.NoError(t, err)
	var roundTrip InterStepBufferServiceSpec
	assert.NoError(t, json.Unmarshal(b, &roundTrip))
	assert.Equal(t, s, roundTrip)
}

func TestJetStreamExternalDeepCopy(t *testing.T) {
	s := &JetStreamBufferService{
		External: &JetStreamConfig{
			URL: "nats://nats:4222",
			TLS: &TLS{CACertSecret: &corev1.SecretKeySelector{Key: "ca.crt"}},
		},
	}
	c := s.DeepCopy()
	assert.Equal(t, s, c)
	c.External.URL = "nats://other:4222"
	c.External.TLS.CACertSecret.Key = "other"
	assert.Equal(t, "nats://nats:4222", s.External.URL)
	assert.Equal(t, "ca.crt", s.External.TLS.CACertSecret.Key)
}
