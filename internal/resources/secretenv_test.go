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
