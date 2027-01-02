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
	"regexp"
	"testing"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
)

func mithrilInitVars(
	t *testing.T,
	dn *dingov1alpha1.DingoNode,
) []corev1.EnvVar {
	t.Helper()
	sts := BuildStatefulSet(dn, RenderOptions{Replicas: 1})
	return mithrilInitContainer(t, sts.Spec.Template.Spec).Env
}

func TestMithrilBootstrapEnvironmentAllowed(t *testing.T) {
	for _, name := range []string{
		"DINGO_STORAGE_MODE",
		"CARDANO_DINGO_STORAGE_MODE",
		"DINGO_HISTORY_EXPIRY_ENABLED",
		"CARDANO_HISTORYEXPIRY_DINGO_HISTORY_EXPIRY_ENABLED",
		"DINGO_MITHRIL_BACKEND",
		"CARDANO_MITHRIL_DINGO_MITHRIL_PINNED_DIGEST",
		"DINGO_PLUGINS_STORAGE_BLOB_PROVIDER",
		"DINGO_PLUGINS_STORAGE_BLOB_CONFIG_MEM_TABLE_SIZE",
		"DINGO_PLUGINS_STORAGE_METADATA_CONFIG_HOST",
		"DINGO_DELEGATOR_INACTIVITY_ENABLED",
		"DINGO_LOGGING_LEVEL",
		"DINGO_METRICS_BIND_ADDR",
		"OTEL_EXPORTER_OTLP_TIMEOUT",
		"CARDANO_VALIDATE_HISTORICAL",
	} {
		t.Run(name, func(t *testing.T) {
			dn := relayNode()
			dn.Spec.Environment = map[string]string{name: "x"}

			assert.Equal(t, "x", mithrilInitEnv(t, dn)[name])
			assert.Equal(t, "x", envMap(dn, RenderOptions{})[name])
		})
	}
}

func TestMithrilBootstrapEnvironmentDenied(t *testing.T) {
	dn := relayNode()
	dn.Spec.Environment = map[string]string{
		"SHELLEY_KES_AGENT_CA_FILE":             "x",
		"CARDANO_SHELLEY_VRF_KEY":               "x",
		"DINGO_MITHRIL_SIGNER_KES_KEY":          "x",
		"DINGO_MITHRIL_SERVER_PORT":             "x",
		"DINGO_PLUGINS_API_UTXORPC_CONFIG_PORT": "x",
		"SOMETHING_ELSE":                        "x",
	}
	dn.Spec.Env = []corev1.EnvVar{{
		Name: "DINGO_PLUGINS_STORAGE_METADATA_CONFIG_PASSWORD",
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{Key: "password"},
		},
	}}

	init := mithrilInitEnv(t, dn)
	for name := range dn.Spec.Environment {
		assert.NotContains(t, init, name)
	}
	assert.NotContains(t, init, dn.Spec.Env[0].Name)
}

func TestMithrilBootstrapKeepsOperatorValues(t *testing.T) {
	dn := relayNode()
	dn.Spec.ConfigRef = "genesis"
	magic := int64(42)
	dn.Spec.NetworkMagic = &magic
	dn.Spec.Environment = map[string]string{
		"CARDANO_NETWORK_MAGIC": "7",
		"CARDANO_NETWORK":       "preview",
		"CARDANO_DATABASE_PATH": "/elsewhere",
		"CARDANO_CONFIG":        "/elsewhere/config.json",
		"FORCE_RESYNC":          "true",
	}

	init := mithrilInitEnv(t, dn)
	assert.Equal(t, "mainnet", init["CARDANO_NETWORK"])
	assert.Equal(t, dataMountPath, init["CARDANO_DATABASE_PATH"])
	assert.Equal(t, "42", init["CARDANO_NETWORK_MAGIC"])
	assert.Equal(
		t,
		configBundleMountPath+"/"+configBundleFileName,
		init["CARDANO_CONFIG"],
	)
	assert.Equal(t, "false", init["FORCE_RESYNC"])
}

func TestMithrilBootstrapEnvironmentOverridesSpec(t *testing.T) {
	dn := relayNode()
	dn.Spec.Logging.Level = "info"
	dn.Spec.Mithril.AggregatorURL = "https://spec.example"
	dn.Spec.Environment = map[string]string{
		"DINGO_LOGGING_LEVEL":          "debug",
		"DINGO_MITHRIL_AGGREGATOR_URL": "https://env.example",
		"DINGO_MITHRIL_VERIFY_CERTS":   "false",
	}

	var got []corev1.EnvVar
	for _, e := range mithrilInitVars(t, dn) {
		if _, ok := dn.Spec.Environment[e.Name]; ok {
			got = append(got, e)
		}
	}
	assert.ElementsMatch(t, []corev1.EnvVar{
		{Name: "DINGO_LOGGING_LEVEL", Value: "debug"},
		{Name: "DINGO_MITHRIL_AGGREGATOR_URL", Value: "https://env.example"},
		{Name: "DINGO_MITHRIL_VERIFY_CERTS", Value: "false"},
	}, got)
}

func TestMithrilBootstrapTypedSettings(t *testing.T) {
	dn := relayNode()
	dn.Spec.Logging.Level = "debug"
	dn.Spec.Tracing.Enabled = true
	dn.Spec.OTLP = &dingov1alpha1.OTLPSpec{Logs: true}

	init := mithrilInitVars(t, dn)
	node := BuildEnv(dn, RenderOptions{})
	for _, e := range sharedSettingsEnv(dn) {
		assert.Contains(t, init, e)
		assert.Contains(t, node, e)
	}
}

func TestMithrilBootstrapEnvironmentUnchangedByDefault(t *testing.T) {
	assert.Equal(t, []corev1.EnvVar{
		{Name: "CARDANO_NETWORK", Value: "mainnet"},
		{Name: "CARDANO_DATABASE_PATH", Value: dataMountPath},
		{Name: "DINGO_STORAGE_MODE", Value: "core"},
		{Name: "FORCE_RESYNC", Value: "false"},
		{Name: "DINGO_MITHRIL_VERIFY_CERTS", Value: "true"},
	}, mithrilInitVars(t, relayNode()))
}

// expandEnv resolves $(NAME) references as the kubelet does: in list order,
// from earlier entries only, leaving unknown names literal.
func expandEnv(env []corev1.EnvVar) map[string]string {
	ref := regexp.MustCompile(`\$\(([^)]+)\)`)
	out := make(map[string]string, len(env))
	for _, e := range env {
		out[e.Name] = ref.ReplaceAllStringFunc(e.Value, func(m string) string {
			if v, ok := out[m[2:len(m)-1]]; ok {
				return v
			}
			return m
		})
	}
	return out
}

func TestMithrilBootstrapEnvironmentExpandsAsNode(t *testing.T) {
	magic := int64(42)
	tests := []struct {
		name string
		spec dingov1alpha1.DingoNodeSpec
		env  map[string]string
		key  string
		want string
	}{
		{
			name: "reference to a forwarded name sorting earlier",
			env: map[string]string{
				"DINGO_MITHRIL_CLEANUP":      "true",
				"DINGO_MITHRIL_VERIFY_CERTS": "$(DINGO_MITHRIL_CLEANUP)",
			},
			key:  "DINGO_MITHRIL_VERIFY_CERTS",
			want: "true",
		},
		{
			name: "override of the typed aggregator URL",
			spec: dingov1alpha1.DingoNodeSpec{
				Mithril: dingov1alpha1.MithrilSpec{
					AggregatorURL: "https://spec.example",
				},
			},
			env: map[string]string{
				"DINGO_LOGGING_LEVEL":          "debug",
				"DINGO_MITHRIL_AGGREGATOR_URL": "$(DINGO_LOGGING_LEVEL)",
			},
			key:  "DINGO_MITHRIL_AGGREGATOR_URL",
			want: "debug",
		},
		{
			name: "reference to an operator value overridden in place",
			env: map[string]string{
				"DINGO_STORAGE_MODE":     "api",
				"DINGO_DATABASE_WORKERS": "$(DINGO_STORAGE_MODE)",
			},
			key:  "DINGO_DATABASE_WORKERS",
			want: "api",
		},
		{
			name: "reference to a node default set before overrides",
			env: map[string]string{
				"DINGO_METRICS_BIND_ADDR": "127.0.0.1",
				"DINGO_DATABASE_WORKERS":  "$(DINGO_METRICS_BIND_ADDR)",
			},
			key:  "DINGO_DATABASE_WORKERS",
			want: "127.0.0.1",
		},
		{
			name: "typed setting referencing the network magic",
			spec: dingov1alpha1.DingoNodeSpec{
				NetworkMagic: &magic,
				Logging:      dingov1alpha1.LoggingSpec{Level: "info"},
			},
			env: map[string]string{
				"DINGO_LOGGING_LEVEL": "$(CARDANO_NETWORK_MAGIC)",
			},
			key:  "DINGO_LOGGING_LEVEL",
			want: "42",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dn := relayNode()
			dn.Spec.NetworkMagic = tt.spec.NetworkMagic
			dn.Spec.Logging = tt.spec.Logging
			dn.Spec.Mithril.AggregatorURL = tt.spec.Mithril.AggregatorURL
			dn.Spec.Environment = tt.env

			init := expandEnv(mithrilInitVars(t, dn))
			node := expandEnv(BuildEnv(dn, RenderOptions{}))
			assert.Equal(t, tt.want, node[tt.key])
			for name := range tt.env {
				assert.Equal(t, node[name], init[name], name)
			}
		})
	}
}
