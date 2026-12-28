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
	"slices"
	"strings"
	"testing"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const testFingerprint = "AB:CD:EF:01:23:45:67:89:ab:cd:ef:01:23:45:67:89:" +
	"ab:cd:ef:01:23:45:67:89:ab:cd:ef:01:23:45:67:89"

// barkNode is a relay serving Bark over TLS with both CA bundles, on an
// image that reads the barkTLS settings.
func barkNode() *dingov1alpha1.DingoNode {
	dn := relayNode()
	dn.Spec.Image.Tag = MinBarkTLSVersion
	dn.Spec.APIs = &dingov1alpha1.APISpec{
		Bark: 3003,
		BarkTLS: &dingov1alpha1.BarkTLSSpec{
			ServerSecretRef: "bark-server",
			ClusterCA: &dingov1alpha1.BarkCASpec{
				CABundle: &dingov1alpha1.CABundleRef{
					ConfigMapName: "cluster-ca",
				},
			},
			ClientsCA: &dingov1alpha1.BarkCASpec{
				CABundle: &dingov1alpha1.CABundleRef{
					SecretName: "clients-ca",
					Key:        "bundle.pem",
				},
			},
		},
	}
	return dn
}

func barkClient(
	name string,
	services ...dingov1alpha1.BarkProtectedService,
) *dingov1alpha1.DingoClient {
	return &dingov1alpha1.DingoClient{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "cardano"},
		Spec: dingov1alpha1.DingoClientSpec{
			NodeRefs: []string{"relay"},
			Services: services,
		},
	}
}

func podVolume(spec corev1.PodSpec, name string) *corev1.Volume {
	for i := range spec.Volumes {
		if spec.Volumes[i].Name == name {
			return &spec.Volumes[i]
		}
	}
	return nil
}

func TestResolveBarkTLSFailsClosedWithoutClients(t *testing.T) {
	dn := barkNode()
	dn.Spec.APIs.BarkTLS.LifecycleEnabled = true
	dn.Spec.APIs.BarkTLS.EventEnabled = true
	dn.Spec.APIs.BarkTLS.EventPublishEnabled = true
	o := ResolveBarkTLS(dn, nil)
	require.NotNil(t, o)
	op := []string{DefaultBarkOperatorCommonName}
	assert.Equal(t, op, o.DatabaseCNs)
	assert.Equal(t, op, o.LifecycleCNs)
	assert.Equal(t, op, o.EventPublishCNs)

	env := envMap(dn, RenderOptions{BarkTLS: o})
	for _, key := range []string{
		barkDatabaseCNEnv, barkLifecycleCNEnv, barkEventPublishCNEnv,
	} {
		assert.Equal(t, DefaultBarkOperatorCommonName, env[key], key)
	}
	assert.Equal(t, "true", env[barkLifecycleEnv])
	assert.Equal(t, "true", env[barkEventEnv])
	assert.Equal(t, "true", env[barkEventPublishEnv])
}

func TestResolveBarkTLSMergesClients(t *testing.T) {
	dn := barkNode()
	dn.Spec.APIs.BarkTLS.LifecycleEnabled = true
	dn.Spec.APIs.BarkTLS.OperatorClient = &dingov1alpha1.BarkOperatorClientSpec{
		CommonName: "ops-operator",
	}
	clients := []BarkClientIdentity{
		{
			CommonName: "zeta",
			Services: []dingov1alpha1.BarkProtectedService{
				dingov1alpha1.BarkServiceDatabase,
			},
		},
		{
			CommonName: "alpha",
			Fingerprints: []string{
				testFingerprint,
				strings.ToLower(testFingerprint),
			},
			Services: []dingov1alpha1.BarkProtectedService{
				dingov1alpha1.BarkServiceDatabase,
				dingov1alpha1.BarkServiceLifecycle,
			},
		},
		{
			CommonName: "zeta",
			Services: []dingov1alpha1.BarkProtectedService{
				dingov1alpha1.BarkServiceDatabase,
			},
		},
	}
	o := ResolveBarkTLS(dn, clients)
	require.NotNil(t, o)
	assert.Equal(t, []string{"alpha", "ops-operator", "zeta"}, o.DatabaseCNs)
	assert.Equal(t, []string{"alpha", "ops-operator"}, o.LifecycleCNs)
	want := strings.ReplaceAll(strings.ToLower(testFingerprint), ":", "")
	assert.Equal(t, []string{want}, o.DatabaseFingerprints)
	assert.Equal(t, []string{want}, o.LifecycleFingerprints)
	assert.Empty(t, o.EventPublishCNs, "eventPublish is not protected")

	env := envMap(dn, RenderOptions{BarkTLS: o})
	assert.Equal(t, "alpha,ops-operator,zeta", env[barkDatabaseCNEnv])
	assert.Equal(t, want, env[barkDatabaseFPEnv])
	_, ok := env[barkEventPublishCNEnv]
	assert.False(t, ok)
}

func TestBarkProtectedServices(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*dingov1alpha1.BarkTLSSpec)
		want   []dingov1alpha1.BarkProtectedService
	}{
		{
			name:   "database by default",
			mutate: func(*dingov1alpha1.BarkTLSSpec) {},
			want: []dingov1alpha1.BarkProtectedService{
				dingov1alpha1.BarkServiceDatabase,
			},
		},
		{
			name: "enabled services by default",
			mutate: func(t *dingov1alpha1.BarkTLSSpec) {
				t.LifecycleEnabled = true
				t.EventEnabled = true
				t.EventPublishEnabled = true
			},
			want: []dingov1alpha1.BarkProtectedService{
				dingov1alpha1.BarkServiceDatabase,
				dingov1alpha1.BarkServiceLifecycle,
				dingov1alpha1.BarkServiceEventPublish,
			},
		},
		{
			name: "explicit list overrides",
			mutate: func(t *dingov1alpha1.BarkTLSSpec) {
				t.LifecycleEnabled = true
				t.ProtectServices = []dingov1alpha1.BarkProtectedService{
					dingov1alpha1.BarkServiceLifecycle,
				}
			},
			want: []dingov1alpha1.BarkProtectedService{
				dingov1alpha1.BarkServiceLifecycle,
			},
		},
		{
			name: "nothing without a client CA",
			mutate: func(t *dingov1alpha1.BarkTLSSpec) {
				t.ClusterCA, t.ClientsCA = nil, nil
				t.EventEnabled = true
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dn := barkNode()
			tc.mutate(dn.Spec.APIs.BarkTLS)
			assert.Equal(t, tc.want, BarkProtectedServices(dn))
		})
	}
}

func TestBarkTLSRendersHotReloadableMounts(t *testing.T) {
	tests := []struct {
		name      string
		mutate    func(*dingov1alpha1.BarkTLSSpec)
		configMap string
		secret    string
		key       string
		mode      int32
	}{
		{
			name:      "merged bundles",
			mutate:    func(*dingov1alpha1.BarkTLSSpec) {},
			configMap: "relay-bark-client-ca",
			key:       BarkCAKey,
			mode:      0o444,
		},
		{
			name:   "one Secret bundle",
			mutate: func(t *dingov1alpha1.BarkTLSSpec) { t.ClusterCA = nil },
			secret: "clients-ca",
			key:    "bundle.pem",
			mode:   0o440,
		},
		{
			name:      "one ConfigMap bundle",
			mutate:    func(t *dingov1alpha1.BarkTLSSpec) { t.ClientsCA = nil },
			configMap: "cluster-ca",
			key:       BarkCAKey,
			mode:      0o444,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dn := barkNode()
			tc.mutate(dn.Spec.APIs.BarkTLS)
			opts := RenderOptions{Replicas: 1, BarkTLS: ResolveBarkTLS(dn, nil)}
			pod := BuildStatefulSet(dn, opts).Spec.Template.Spec
			c, ok := DingoContainer(pod)
			require.True(t, ok)
			for _, path := range []string{barkTLSPath, barkClientCAPath} {
				m := mountByPath(*c, path)
				require.NotNil(t, m, path)
				assert.True(t, m.ReadOnly)
				assert.Empty(
					t,
					m.SubPath,
					"a subPath mount never sees a renewal",
				)
			}
			server := podVolume(pod, barkTLSVolume)
			require.NotNil(t, server)
			require.NotNil(t, server.Secret)
			assert.Equal(t, "bark-server", server.Secret.SecretName)
			assert.Equal(t, int32(0o440), *server.Secret.DefaultMode)

			ca := podVolume(pod, barkClientCAVolume)
			require.NotNil(t, ca)
			var items []corev1.KeyToPath
			var mode *int32
			if tc.secret != "" {
				require.NotNil(t, ca.Secret)
				assert.Equal(t, tc.secret, ca.Secret.SecretName)
				items, mode = ca.Secret.Items, ca.Secret.DefaultMode
			} else {
				require.NotNil(t, ca.ConfigMap)
				assert.Equal(t, tc.configMap, ca.ConfigMap.Name)
				items, mode = ca.ConfigMap.Items, ca.ConfigMap.DefaultMode
			}
			assert.Equal(
				t,
				[]corev1.KeyToPath{{Key: tc.key, Path: BarkCAKey}},
				items,
			)
			assert.Equal(t, tc.mode, *mode)

			env := envMap(dn, opts)
			assert.Equal(t, barkTLSPath+"/tls.crt", env[barkTLSCertEnv])
			assert.Equal(t, barkTLSPath+"/tls.key", env[barkTLSKeyEnv])
			assert.Equal(t, barkClientCAPath+"/ca.crt", env[barkClientCAEnv])
			for k := range sts(t, dn, opts).Annotations {
				assert.NotContains(t, k, "bark", "no checksum rolls Bark TLS")
			}
		})
	}
}

func sts(
	t *testing.T,
	dn *dingov1alpha1.DingoNode,
	opts RenderOptions,
) *corev1.PodTemplateSpec {
	t.Helper()
	return &BuildStatefulSet(dn, opts).Spec.Template
}

func TestBarkTLSRendersNothingUnresolved(t *testing.T) {
	dn := barkNode()
	dn.Spec.APIs.BarkTLS.LifecycleEnabled = true
	env := envMap(dn, RenderOptions{})
	for _, key := range barkTLSManagedEnv {
		_, ok := env[key]
		assert.False(t, ok, key)
	}
	pod := BuildStatefulSet(dn, RenderOptions{Replicas: 1}).Spec.Template.Spec
	assert.Nil(t, podVolume(pod, barkTLSVolume))
	assert.Nil(t, podVolume(pod, barkClientCAVolume))
}

func TestServerOnlyBarkTLSHasNoClientCA(t *testing.T) {
	dn := barkNode()
	dn.Spec.APIs.BarkTLS.ClusterCA = nil
	dn.Spec.APIs.BarkTLS.ClientsCA = nil
	o := ResolveBarkTLS(dn, nil)
	require.NotNil(t, o)
	assert.Nil(t, o.ClientCA)
	env := envMap(dn, RenderOptions{BarkTLS: o})
	assert.Contains(t, env, barkTLSCertEnv)
	assert.NotContains(t, env, barkClientCAEnv)
	assert.NotContains(t, env, barkDatabaseCNEnv)
}

func TestValidateBarkTLS(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*dingov1alpha1.DingoNode)
		want   string
	}{
		{name: "valid", mutate: func(*dingov1alpha1.DingoNode) {}},
		{
			name:   "no Bark port",
			mutate: func(dn *dingov1alpha1.DingoNode) { dn.Spec.APIs.Bark = 0 },
			want:   "requires the Bark API port",
		},
		{
			name: "image older than the CN lists",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.Image.Tag = "0.103.3"
			},
			want: "requires a Dingo image",
		},
		{
			name: "custom image without a capability version",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.Image.Repository = "example.com/dingo"
			},
			want: "requires a Dingo image",
		},
		{
			name: "digest without a capability version",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.Image.Digest = "sha256:" + strings.Repeat("a", 64)
			},
			want: "requires a Dingo image",
		},
		{
			// The suffix after the dash is not read as part of the version,
			// so the tag alone passes for v0.104.0.
			name: "digest embedded in the tag",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.Image.Tag = "0.104.0-1@sha256:" +
					strings.Repeat("a", 64)
			},
			want: "requires a Dingo image",
		},
		{
			name: "digest embedded in the tag with a capability version",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.Image.Tag = "0.104.0-1@sha256:" +
					strings.Repeat("a", 64)
				dn.Spec.Image.CapabilityVersion = MinBarkTLSVersion
			},
			want: "requires a Dingo image",
		},
		{
			name: "digest with a capability version",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.Image.Digest = "sha256:" + strings.Repeat("a", 64)
				dn.Spec.Image.CapabilityVersion = MinBarkTLSVersion
			},
		},
		{
			name: "no server Secret and no issuer",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ServerSecretRef = ""
			},
			want: "serverSecretRef is required",
		},
		{
			name: "issuer stands in for the server Secret",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ServerSecretRef = ""
				dn.Spec.APIs.BarkTLS.ClusterCA.IssuerRef = &dingov1alpha1.CertManagerIssuerRef{
					Name: "cluster",
				}
			},
		},
		{
			name: "operator certificate from a CA Bark does not trust",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ClusterCA = &dingov1alpha1.BarkCASpec{
					IssuerRef: &dingov1alpha1.CertManagerIssuerRef{Name: "c"},
				}
			},
			want: "clusterCA.caBundle is required",
		},
		{
			name: "operator certificate supplied for the clients CA",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ClusterCA = &dingov1alpha1.BarkCASpec{
					IssuerRef: &dingov1alpha1.CertManagerIssuerRef{Name: "c"},
				}
				dn.Spec.APIs.BarkTLS.OperatorClient = &dingov1alpha1.BarkOperatorClientSpec{
					ClientCertSecretRef: "operator-client",
				}
			},
		},
		{
			name: "issuer without any bundle protects nothing",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ClusterCA = &dingov1alpha1.BarkCASpec{
					IssuerRef: &dingov1alpha1.CertManagerIssuerRef{Name: "c"},
				}
				dn.Spec.APIs.BarkTLS.ClientsCA = nil
			},
		},
		{
			name: "extra server names",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ExtraDNSNames = []string{
					"localhost", "bark.example.com",
				}
				dn.Spec.APIs.BarkTLS.ExtraIPAddresses = []string{
					"127.0.0.1", "fd7a::1",
				}
			},
		},
		{
			name: "wildcard extra DNS name",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ExtraDNSNames = []string{
					"ok.example.com", "*.example.com",
				}
			},
			want: "extraDNSNames[1]",
		},
		{
			name: "empty extra DNS name",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ExtraDNSNames = []string{""}
			},
			want: "extraDNSNames[0]",
		},
		{
			name: "IP address as an extra DNS name",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ExtraDNSNames = []string{"127.0.0.1"}
			},
			want: "list it in extraIPAddresses",
		},
		{
			name: "host name as an extra IP address",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ExtraIPAddresses = []string{"localhost"}
			},
			want: "extraIPAddresses[0]",
		},
		{
			name: "CIDR as an extra IP address",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ExtraIPAddresses = []string{"10.0.0.0/8"}
			},
			want: "extraIPAddresses[0]",
		},
		{
			name: "bundle names both sources",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ClusterCA.CABundle.SecretName = "x"
			},
			want: "exactly one of configMapName or secretName",
		},
		{
			name: "cluster CA bundle is the merged ConfigMap",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ClusterCA.CABundle.ConfigMapName = BarkClientCAConfigMapName(
					dn,
				)
			},
			want: "clusterCA.caBundle.configMapName must not be",
		},
		{
			name: "clients CA bundle is the merged ConfigMap",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ClientsCA.CABundle = &dingov1alpha1.CABundleRef{
					ConfigMapName: BarkClientCAConfigMapName(dn),
				}
			},
			want: "clientsCA.caBundle.configMapName must not be",
		},
		{
			name: "publish without events",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.EventPublishEnabled = true
			},
			want: "eventPublishEnabled requires eventEnabled",
		},
		{
			name: "lifecycle without a client CA",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ClusterCA = nil
				dn.Spec.APIs.BarkTLS.ClientsCA = nil
				dn.Spec.APIs.BarkTLS.LifecycleEnabled = true
			},
			want: "lifecycleEnabled requires a client CA bundle",
		},
		{
			name: "publish without a client CA",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ClusterCA = nil
				dn.Spec.APIs.BarkTLS.ClientsCA = nil
				dn.Spec.APIs.BarkTLS.EventEnabled = true
				dn.Spec.APIs.BarkTLS.EventPublishEnabled = true
			},
			want: "eventPublishEnabled requires a client CA bundle",
		},
		{
			name: "lifecycle and publish with one client CA",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ClusterCA = nil
				dn.Spec.APIs.BarkTLS.LifecycleEnabled = true
				dn.Spec.APIs.BarkTLS.EventEnabled = true
				dn.Spec.APIs.BarkTLS.EventPublishEnabled = true
			},
		},
		{
			name: "events over server-only TLS",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ClusterCA = nil
				dn.Spec.APIs.BarkTLS.ClientsCA = nil
				dn.Spec.APIs.BarkTLS.EventEnabled = true
			},
		},
		{
			name: "protection without a client CA",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ClusterCA = nil
				dn.Spec.APIs.BarkTLS.ClientsCA = nil
				dn.Spec.APIs.BarkTLS.ProtectServices = []dingov1alpha1.BarkProtectedService{
					dingov1alpha1.BarkServiceDatabase,
				}
			},
			want: "requires a client CA bundle",
		},
		{
			name: "protecting a disabled service",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.ProtectServices = []dingov1alpha1.BarkProtectedService{
					dingov1alpha1.BarkServiceLifecycle,
				}
			},
			want: "requires lifecycleEnabled",
		},
		{
			name: "operator common name with a comma",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.OperatorClient = &dingov1alpha1.BarkOperatorClientSpec{
					CommonName: "a,b",
				}
			},
			want: "comma",
		},
		{
			name: "operator common name naming a variable",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.APIs.BarkTLS.OperatorClient = &dingov1alpha1.BarkOperatorClientSpec{
					CommonName: "$(" + barkEventPublishCNEnv + ")",
				}
			},
			want: "must not contain '$'",
		},
		{
			name: "managed variable in spec.environment",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.Environment = map[string]string{barkDatabaseCNEnv: "x"}
			},
			want: "managed by apis.barkTLS",
		},
		{
			name: "CARDANO_ alias of a managed list",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.Environment = map[string]string{
					cardanoEnvPrefix + barkDatabaseCNEnv: "",
				}
			},
			want: "managed by apis.barkTLS",
		},
		{
			name: "CARDANO_ alias of a service switch",
			mutate: func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.Environment = map[string]string{
					cardanoEnvPrefix + barkLifecycleEnv: "true",
				}
			},
			want: "managed by apis.barkTLS",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dn := barkNode()
			tc.mutate(dn)
			err := ValidateAPIs(dn)
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.want)
		})
	}
}

// A node that pins Bark fingerprints itself, as Dingo has allowed since
// before barkTLS, keeps doing so; barkTLS takes the names over.
func TestBarkEnvReservedOnlyWithBarkTLS(t *testing.T) {
	ref := corev1.EnvVar{
		Name: barkDatabaseFPEnv,
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "pins"},
				Key:                  "fps",
			},
		},
	}
	dn := relayNode()
	dn.Spec.APIs = &dingov1alpha1.APISpec{Bark: 3003}
	dn.Spec.Env = []corev1.EnvVar{ref}
	dn.Spec.Environment = map[string]string{
		barkLifecycleFPEnv:                   "ab",
		cardanoEnvPrefix + barkDatabaseCNEnv: "x",
	}
	require.NoError(t, ValidateSpecEnv(dn))
	require.NoError(t, ValidateAPIs(dn))

	dn = barkNode()
	dn.Spec.Env = []corev1.EnvVar{ref}
	require.ErrorContains(t, ValidateSpecEnv(dn), "managed by the operator")
}

func TestNormalizeBarkFingerprint(t *testing.T) {
	got, err := NormalizeBarkFingerprint(testFingerprint)
	require.NoError(t, err)
	assert.Equal(
		t,
		strings.ReplaceAll(strings.ToLower(testFingerprint), ":", ""),
		got,
	)
	_, err = NormalizeBarkFingerprint("abcd")
	require.Error(t, err)
	_, err = NormalizeBarkFingerprint(strings.Repeat("zz", 32))
	require.Error(t, err)
}

func TestValidateDingoClient(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*dingov1alpha1.DingoClient)
		want   string
	}{
		{name: "valid", mutate: func(*dingov1alpha1.DingoClient) {}},
		{
			name:   "no target",
			mutate: func(dc *dingov1alpha1.DingoClient) { dc.Spec.NodeRefs = nil },
			want:   "nodeSelector or spec.nodeRefs",
		},
		{
			name: "reserved prefix",
			mutate: func(dc *dingov1alpha1.DingoClient) {
				dc.Spec.CommonName = "system:dingo-operator"
			},
			want: "reserved",
		},
		{
			// The kubelet would expand it to the database service's list.
			name: "common name naming a variable",
			mutate: func(dc *dingov1alpha1.DingoClient) {
				dc.Spec.CommonName = "$(" + barkDatabaseCNEnv + ")"
			},
			want: "must not contain '$'",
		},
		{
			name: "default common name of 64 characters",
			mutate: func(dc *dingov1alpha1.DingoClient) {
				dc.Name = strings.Repeat("a", 64-len("cardano/"))
			},
		},
		{
			name: "default common name too long",
			mutate: func(dc *dingov1alpha1.DingoClient) {
				dc.Name = strings.Repeat("a", 65-len("cardano/"))
			},
			want: "set spec.commonName explicitly",
		},
		{
			name: "long name with an explicit common name",
			mutate: func(dc *dingov1alpha1.DingoClient) {
				dc.Name = strings.Repeat("a", 65)
				dc.Spec.CommonName = "short"
			},
		},
		{
			name: "bad fingerprint",
			mutate: func(dc *dingov1alpha1.DingoClient) {
				dc.Spec.CertificateFingerprints = []string{"nope"}
			},
			want: "certificateFingerprints[0]",
		},
		{
			name: "cert-manager without a common name",
			mutate: func(dc *dingov1alpha1.DingoClient) {
				dc.Spec.CertificateFingerprints = []string{testFingerprint}
				dc.Spec.CertManager = &dingov1alpha1.DingoClientCertManagerSpec{
					SecretName: "s",
					IssuerRef:  dingov1alpha1.CertManagerIssuerRef{Name: "i"},
				}
			},
			want: "requires a commonName",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dc := barkClient("dingoctl", dingov1alpha1.BarkServiceDatabase)
			tc.mutate(dc)
			err := ValidateDingoClient(dc)
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestDingoClientCommonName(t *testing.T) {
	dc := barkClient("dingoctl", dingov1alpha1.BarkServiceDatabase)
	assert.Equal(t, "cardano/dingoctl", DingoClientCommonName(dc))
	dc.Namespace = ""
	assert.Equal(t, "dingoctl", DingoClientCommonName(dc))
	dc.Namespace = "cardano"
	dc.Spec.CertificateFingerprints = []string{testFingerprint}
	assert.Empty(t, DingoClientCommonName(dc), "fingerprint only")
	dc.Spec.CommonName = "named"
	assert.Equal(t, "named", DingoClientCommonName(dc))
}

func TestBarkClientIdentityFor(t *testing.T) {
	dn := barkNode()
	dn.Labels = map[string]string{"tier": "archive"}
	tests := []struct {
		name   string
		client func() *dingov1alpha1.DingoClient
		node   func() *dingov1alpha1.DingoNode
		ok     bool
	}{
		{
			name: "by name",
			client: func() *dingov1alpha1.DingoClient {
				return barkClient("a", dingov1alpha1.BarkServiceDatabase)
			},
			ok: true,
		},
		{
			name: "by own label",
			client: func() *dingov1alpha1.DingoClient {
				dc := barkClient("a", dingov1alpha1.BarkServiceDatabase)
				dc.Spec.NodeRefs = nil
				dc.Spec.NodeSelector = &metav1.LabelSelector{
					MatchLabels: map[string]string{"tier": "archive"},
				}
				return dc
			},
			ok: true,
		},
		{
			name: "by operator label",
			client: func() *dingov1alpha1.DingoClient {
				dc := barkClient("a", dingov1alpha1.BarkServiceDatabase)
				dc.Spec.NodeRefs = nil
				dc.Spec.NodeSelector = &metav1.LabelSelector{
					MatchLabels: map[string]string{NodeLabel: "relay"},
				}
				return dc
			},
			ok: true,
		},
		{
			name: "another namespace",
			client: func() *dingov1alpha1.DingoClient {
				dc := barkClient("a", dingov1alpha1.BarkServiceDatabase)
				dc.Namespace = "other"
				return dc
			},
		},
		{
			name: "only unprotected services",
			client: func() *dingov1alpha1.DingoClient {
				return barkClient("a", dingov1alpha1.BarkServiceLifecycle)
			},
		},
		{
			name: "the node's operator common name",
			client: func() *dingov1alpha1.DingoClient {
				dc := barkClient("a", dingov1alpha1.BarkServiceDatabase)
				dc.Spec.CommonName = "ops"
				return dc
			},
			node: func() *dingov1alpha1.DingoNode {
				n := barkNode()
				n.Spec.APIs.BarkTLS.OperatorClient = &dingov1alpha1.BarkOperatorClientSpec{
					CommonName: "ops",
				}
				return n
			},
		},
		{
			name: "being deleted",
			client: func() *dingov1alpha1.DingoClient {
				dc := barkClient("a", dingov1alpha1.BarkServiceDatabase)
				dc.DeletionTimestamp = &metav1.Time{Time: time.Now()}
				return dc
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			node := dn
			if tc.node != nil {
				node = tc.node()
			}
			id, ok := BarkClientIdentityFor(tc.client(), node)
			assert.Equal(t, tc.ok, ok)
			if ok {
				assert.Equal(t, []dingov1alpha1.BarkProtectedService{
					dingov1alpha1.BarkServiceDatabase,
				}, id.Services)
			}
		})
	}
}

func TestBarkCertificates(t *testing.T) {
	dn := barkNode()
	dn.Spec.APIs.BarkTLS.ServerSecretRef = ""
	dn.Spec.APIs.BarkTLS.ClusterCA.IssuerRef = &dingov1alpha1.CertManagerIssuerRef{
		Name: "cluster",
	}
	assert.True(t, BarkRequestsOperatorClientCert(dn))
	assert.Equal(
		t,
		"relay-bark-operator-client-tls",
		BarkOperatorClientSecretName(dn),
	)

	server := BarkServerCertificate(dn).Map()
	assert.Equal(t, "relay-bark-tls", server["secretName"])
	assert.Equal(t, []any{
		"relay", "relay.cardano.svc", "relay.cardano.svc.cluster.local",
		"relay-headless.cardano.svc",
		"relay-headless.cardano.svc.cluster.local",
		"*.relay-headless.cardano.svc.cluster.local",
	}, server["dnsNames"])
	assert.Contains(t, server["usages"], "server auth")
	assert.NotContains(t, server, "commonName")
	assert.NotContains(t, server, "ipAddresses")
	assert.Equal(t, map[string]any{
		"name": "cluster", "kind": "ClusterIssuer", "group": "cert-manager.io",
	}, server["issuerRef"])
	assert.Equal(t, map[string]any{
		"algorithm": "ECDSA", "size": int64(256), "rotationPolicy": "Always",
	}, server["privateKey"])

	client := BarkOperatorClientCertificate(dn).Map()
	assert.Equal(t, DefaultBarkOperatorCommonName, client["commonName"])
	assert.Contains(t, client["usages"], "client auth")
	assert.NotContains(t, client, "subject", "the subject is the CN alone")
	assert.NotContains(t, client, "dnsNames")

	dn.Spec.APIs.BarkTLS.OperatorClient = &dingov1alpha1.BarkOperatorClientSpec{
		ClientCertSecretRef: "mine",
	}
	assert.False(t, BarkRequestsOperatorClientCert(dn))
	assert.Equal(t, "mine", BarkOperatorClientSecretName(dn))

	dc := barkClient("dingoctl", dingov1alpha1.BarkServiceDatabase)
	dc.Spec.CertManager = &dingov1alpha1.DingoClientCertManagerSpec{
		SecretName: "dingoctl-tls",
		IssuerRef: dingov1alpha1.CertManagerIssuerRef{
			Name: "clients",
			Kind: "Issuer",
		},
		Duration:    &metav1.Duration{Duration: 720 * time.Hour},
		RenewBefore: &metav1.Duration{Duration: 240 * time.Hour},
	}
	m := DingoClientCertificate(dc).Map()
	assert.Equal(t, "cardano/dingoctl", m["commonName"])
	assert.Equal(t, "dingoctl-tls", m["secretName"])
	assert.Equal(t, "720h0m0s", m["duration"])
	assert.Equal(t, "240h0m0s", m["renewBefore"])
	assert.Equal(t, "Issuer", m["issuerRef"].(map[string]any)["kind"])
}

func TestBarkServerCertificateExtraNames(t *testing.T) {
	dn := barkNode()
	builtIn := BarkServerCertificate(dn).DNSNames
	dn.Spec.APIs.BarkTLS.ExtraDNSNames = []string{
		"bark.example.com", "relay.cardano.svc", "localhost",
	}
	dn.Spec.APIs.BarkTLS.ExtraIPAddresses = []string{
		"127.0.0.1", "FD7A:0:0::1", "fd7a::1",
	}
	spec := BarkServerCertificate(dn)
	assert.Equal(
		t,
		append(slices.Clone(builtIn), "bark.example.com", "localhost"),
		spec.DNSNames,
	)
	assert.Equal(
		t, []any{"127.0.0.1", "fd7a::1"}, spec.Map()["ipAddresses"],
	)
	client := BarkOperatorClientCertificate(dn).Map()
	assert.NotContains(t, client, "dnsNames")
	assert.NotContains(t, client, "ipAddresses")
}

func TestReloadsSigningAgentCert(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)
	tests := []struct {
		name  string
		image dingov1alpha1.ImageSpec
		want  bool
	}{
		{"first release", dingov1alpha1.ImageSpec{Tag: "0.104.0"}, true},
		{"v prefix", dingov1alpha1.ImageSpec{Tag: "v0.104.1"}, true},
		{"1.x", dingov1alpha1.ImageSpec{Tag: "1.0.0"}, true},
		{
			"declared digest",
			dingov1alpha1.ImageSpec{
				Digest: digest, CapabilityVersion: "0.104.0",
			},
			true,
		},
		{
			"declared custom image",
			dingov1alpha1.ImageSpec{
				Repository: "example.com/dingo", Digest: digest,
				CapabilityVersion: "0.104.0",
			},
			true,
		},
		{"older release", dingov1alpha1.ImageSpec{Tag: "0.103.3"}, false},
		{
			"older declared digest",
			dingov1alpha1.ImageSpec{
				Tag: "0.104.0", Digest: digest, CapabilityVersion: "0.103.3",
			},
			false,
		},
		{
			"undeclared digest",
			dingov1alpha1.ImageSpec{Tag: "0.104.0", Digest: digest},
			false,
		},
		{"tag that is no version", dingov1alpha1.ImageSpec{Tag: "main"}, false},
		{
			"custom repository",
			dingov1alpha1.ImageSpec{
				Repository: "example.com/dingo", Tag: "0.104.0",
			},
			false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dn := relayNode()
			dn.Spec.Image = tc.image
			assert.Equal(t, tc.want, ReloadsSigningAgentCert(dn))
		})
	}
}

func TestBarkVolumesAreReserved(t *testing.T) {
	dn := barkNode()
	dn.Spec.Volumes = []corev1.Volume{secretVolume(barkTLSVolume, "x")}
	require.ErrorContains(t, ValidateSpecVolumes(dn), barkTLSVolume)

	dn = barkNode()
	dn.Spec.Volumes = []corev1.Volume{emptyDirVolume("scratch")}
	dn.Spec.VolumeMounts = []corev1.VolumeMount{
		mountOf("scratch", barkClientCAPath),
	}
	require.ErrorContains(t, ValidateSpecVolumes(dn), barkClientCAPath)

	dn = barkNode()
	dn.Spec.APIs.BarkTLS.OperatorClient = &dingov1alpha1.BarkOperatorClientSpec{
		ClientCertSecretRef: "operator-client",
	}
	dn.Spec.Volumes = []corev1.Volume{secretVolume("mine", "operator-client")}
	dn.Spec.VolumeMounts = []corev1.VolumeMount{mountOf("mine", "/mnt/x")}
	require.ErrorContains(t, ValidateSpecVolumes(dn), "only the operator reads")
}
