// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package resources

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
)

func secretEnv(name string) corev1.EnvVar {
	return corev1.EnvVar{
		Name: name,
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "minio"},
				Key:                  "key",
			},
		},
	}
}

func TestSpecEnvRendersValueFrom(t *testing.T) {
	t.Parallel()
	dn := relayNode()
	dn.Spec.Env = []corev1.EnvVar{secretEnv("AWS_ACCESS_KEY_ID")}
	env := BuildStatefulSet(dn, RenderOptions{}).Spec.Template.Spec.Containers[0].Env
	var found *corev1.EnvVar
	for i := range env {
		if env[i].Name == "AWS_ACCESS_KEY_ID" {
			found = &env[i]
		}
	}
	require.NotNil(t, found)
	assert.Empty(t, found.Value)
	assert.Equal(t, dn.Spec.Env[0].ValueFrom, found.ValueFrom)
}

func TestValidateSpecEnv(t *testing.T) {
	t.Parallel()
	configMap := corev1.EnvVar{
		Name: "DINGO_PLUGINS_API_BLOCKFROST_CONFIG_TOKEN",
		ValueFrom: &corev1.EnvVarSource{
			ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "cfg"},
				Key:                  "token",
			},
		},
	}
	for _, tc := range []struct {
		name string
		env  []corev1.EnvVar
		want string
	}{
		{name: "secret", env: []corev1.EnvVar{secretEnv("AWS_ACCESS_KEY_ID")}},
		{name: "config map", env: []corev1.EnvVar{configMap}},
		{
			name: "plain value",
			env:  []corev1.EnvVar{{Name: "AWS_REGION", Value: "us-east-1"}},
			want: "spec.env[0] (AWS_REGION) must use valueFrom",
		},
		{
			name: "empty name",
			env:  []corev1.EnvVar{secretEnv("")},
			want: "spec.env[0] needs a name",
		},
		{
			name: "duplicate",
			env: []corev1.EnvVar{
				secretEnv("AWS_ACCESS_KEY_ID"), secretEnv("AWS_ACCESS_KEY_ID"),
			},
			want: "spec.env[1] (AWS_ACCESS_KEY_ID) is listed twice",
		},
		{
			name: "also in environment",
			env:  []corev1.EnvVar{secretEnv("CUSTOM")},
			want: "spec.env[0] (CUSTOM) is also set in spec.environment",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dn := relayNode()
			dn.Spec.Environment = map[string]string{"CUSTOM": "x"}
			dn.Spec.Env = tc.env
			err := ValidateSpecEnv(dn)
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.want)
		})
	}

	// Names the operator sets or reads stay with the operator: their value
	// must be visible to it, which a Secret's is not.
	for _, name := range []string{
		"CARDANO_NETWORK",
		"DINGO_STORAGE_MODE",
		"CARDANO_PORT",
		"DINGO_HEALTH_PORT",
		"CARDANO_SHUTDOWN_TIMEOUT",
		"DINGO_PLUGINS_API_UTXORPC_CONFIG_PORT",
		"DINGO_BARK_HOST",
		"SHELLEY_KES_KEY",
		HistoryExpiryEnabledEnv,
		"CARDANO_HISTORYEXPIRY_" + HistoryExpiryFrequencyEnv,
		VoteKeyEnv,
	} {
		t.Run("reserved "+name, func(t *testing.T) {
			t.Parallel()
			dn := relayNode()
			dn.Spec.Env = []corev1.EnvVar{secretEnv(name)}
			require.ErrorContains(
				t, ValidateSpecEnv(dn), "is managed by the operator",
			)
		})
	}
}

// TestSpecEnvReservesEveryOperatorName covers each way a name becomes the
// operator's: rendered only under a runtime option, read by value, read under
// Dingo's CARDANO_ alias, or a provider setting the operator parses.
func TestSpecEnvReservesEveryOperatorName(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		node func() *dingov1alpha1.DingoNode
	}{
		// Rendered only once the topology ConfigMap exists.
		{"CARDANO_TOPOLOGY", relayNode},
		// Rendered only when the keys mount, on a producer.
		{"DINGO_SLOTS_PER_KES_PERIOD", bpNode},
		{"DINGO_FORGE_SYNC_TOLERANCE_SLOTS", bpNode},
		// Read by value to decide the rendered pod.
		{"DINGO_RUN_MODE", relayNode},
		{"DINGO_API_TLS_MODE", relayNode},
		{"TLS_CERT_FILE_PATH", relayNode},
		{"TLS_KEY_FILE_PATH", relayNode},
		{"DINGO_PLUGINS_API_BLOCKFROST_CONFIG_TLS", relayNode},
		{"DINGO_PLUGINS_API_BLOCKFROST_CONFIG_TLS_MODE", relayNode},
		// Dingo's CARDANO_ alias of any setting.
		{"CARDANO_DINGO_RUN_MODE", relayNode},
		{"CARDANO_NETWORK_MAGIC", relayNode},
		{"CARDANO_ANYTHING", relayNode},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dn := tc.node()
			dn.Spec.Env = []corev1.EnvVar{secretEnv(tc.name)}
			require.ErrorContains(
				t, ValidateSpecEnv(dn), "is managed by the operator",
			)
		})
	}
}

func TestSpecEnvValueFromShape(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		src  *corev1.EnvVarSource
	}{
		{"empty", &corev1.EnvVarSource{}},
		{"two sources", &corev1.EnvVarSource{
			SecretKeyRef: secretEnv("X").ValueFrom.SecretKeyRef,
			FieldRef:     &corev1.ObjectFieldSelector{FieldPath: "metadata.name"},
		}},
		{"secret without key", &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "s"},
			},
		}},
		{"config map without name", &corev1.EnvVarSource{
			ConfigMapKeyRef: &corev1.ConfigMapKeySelector{Key: "k"},
		}},
		{"field without path", &corev1.EnvVarSource{
			FieldRef: &corev1.ObjectFieldSelector{},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dn := relayNode()
			dn.Spec.Env = []corev1.EnvVar{{Name: "X", ValueFrom: tc.src}}
			require.ErrorContains(
				t, ValidateSpecEnv(dn), "spec.env[0] (X) valueFrom",
			)
		})
	}
	dn := relayNode()
	dn.Spec.Env = []corev1.EnvVar{{
		Name: "POD_NAME",
		ValueFrom: &corev1.EnvVarSource{
			FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"},
		},
	}}
	require.NoError(t, ValidateSpecEnv(dn))
}

// TestSpecEnvBlockfrostTokenCountsAsSet pins that a Blockfrost auth token
// supplied by reference is seen as set: Dingo v0.86.0 through v0.92.3 refuse
// a non-loopback Blockfrost host with a token and no server TLS, so the node
// must keep loopback rather than fail to start.
func TestSpecEnvBlockfrostTokenCountsAsSet(t *testing.T) {
	t.Parallel()
	for _, name := range []string{
		"DINGO_PLUGINS_API_BLOCKFROST_CONFIG_AUTH_TOKEN",
		"DINGO_PLUGINS_API_BLOCKFROST_CONFIG_AUTH_TOKEN_FILE",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dn := apiNode()
			dn.Spec.Image.Tag = "0.90.0"
			require.False(t, blockfrostHostRefused(dn))
			dn.Spec.Env = []corev1.EnvVar{secretEnv(name)}
			require.NoError(t, ValidateSpecEnv(dn))
			assert.True(t, blockfrostHostRefused(dn))
		})
	}
}

// TestSpecEnvNeverShadowsAnOperatorValue pins the render-time backstop: an
// entry naming a variable the operator renders is dropped, whatever got past
// validation, so the container carries the operator's value exactly once.
func TestSpecEnvNeverShadowsAnOperatorValue(t *testing.T) {
	t.Parallel()
	dn := bpNode()
	dn.Spec.Env = []corev1.EnvVar{secretEnv("DINGO_SLOTS_PER_KES_PERIOD")}
	env := BuildEnv(dn, RenderOptions{Replicas: 1, MountKeys: true})
	var matches []corev1.EnvVar
	for _, e := range env {
		if e.Name == "DINGO_SLOTS_PER_KES_PERIOD" {
			matches = append(matches, e)
		}
	}
	require.Len(t, matches, 1)
	assert.Equal(t, "129600", matches[0].Value)
	assert.Nil(t, matches[0].ValueFrom)
}
