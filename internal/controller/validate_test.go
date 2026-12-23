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

package controller

import (
	"strings"
	"testing"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// validTopology satisfies the block producer topology requirement so fixtures
// can exercise other rules.
var validTopology = dingov1alpha1.TopologySpec{
	RelayRefs: []string{"relay"},
}

func TestValidateSpec(t *testing.T) {
	tests := []struct {
		name    string
		spec    dingov1alpha1.DingoNodeSpec
		wantErr bool
	}{
		{
			name: "valid relay",
			spec: dingov1alpha1.DingoNodeSpec{
				Role:    dingov1alpha1.RoleRelay,
				Network: "mainnet",
			},
		},
		{
			name: "core storage without API listener",
			spec: dingov1alpha1.DingoNodeSpec{
				Role:        dingov1alpha1.RoleRelay,
				Network:     "mainnet",
				StorageMode: dingov1alpha1.StorageModeCore,
				APIs:        &dingov1alpha1.APISpec{},
			},
		},
		{
			name: "digest without tag",
			spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleRelay, Network: "mainnet",
				Image: dingov1alpha1.ImageSpec{
					Digest: "sha256:" + strings.Repeat("a", 64),
				},
			},
		},
		{
			name: "digest with explicit capability version",
			spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleRelay, Network: "mainnet",
				Image: dingov1alpha1.ImageSpec{
					Digest:            "sha256:" + strings.Repeat("a", 64),
					CapabilityVersion: "0.85.0",
				},
			},
		},
		{
			name: "capability version without digest",
			spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleRelay, Network: "mainnet",
				Image: dingov1alpha1.ImageSpec{CapabilityVersion: "0.85.0"},
			},
			wantErr: true,
		},
		{
			// A bare `kind: DingoNode` with no spec must be rejected, not
			// silently reconciled as a relay.
			name:    "empty spec",
			spec:    dingov1alpha1.DingoNodeSpec{},
			wantErr: true,
		},
		{
			name:    "missing network",
			spec:    dingov1alpha1.DingoNodeSpec{Role: dingov1alpha1.RoleRelay},
			wantErr: true,
		},
		{
			name: "invalid load balancer CIDR",
			spec: dingov1alpha1.DingoNodeSpec{
				Role:    dingov1alpha1.RoleRelay,
				Network: "mainnet",
				RelayService: dingov1alpha1.RelayServiceSpec{
					Type:                     corev1.ServiceTypeLoadBalancer,
					LoadBalancerSourceRanges: []string{"not-a-cidr"},
				},
			},
			wantErr: true,
		},
		{
			name: "invalid role",
			spec: dingov1alpha1.DingoNodeSpec{
				Role:    "gateway",
				Network: "mainnet",
			},
			wantErr: true,
		},
		{
			name: "custom network without magic",
			spec: dingov1alpha1.DingoNodeSpec{
				Role:    dingov1alpha1.RoleRelay,
				Network: "custom",
			},
			wantErr: true,
		},
		{
			// Only the native Secret backend is implemented; reserved backends
			// must be rejected rather than silently mounting a plain Secret.
			name: "unsupported keys sourceType",
			spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleBlockProducer, Network: "mainnet",
				BlockProducer: &dingov1alpha1.BlockProducerSpec{
					PoolID: strings.Repeat("ab", 28),
					Keys: dingov1alpha1.KeysSpec{
						SourceType: dingov1alpha1.KeySourceExternalSecret,
						SecretRef:  "keys",
					},
				},
			},
			wantErr: true,
		},
		{
			// custom now also requires a config bundle, and Mithril must be
			// disabled (or given an aggregator) since a custom net has none.
			name: "custom network with magic, configRef, mithril disabled",
			spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleRelay, Network: "custom",
				NetworkMagic: new(int64(42)), ConfigRef: "devnet-config",
				Mithril: dingov1alpha1.MithrilSpec{Enabled: new(false)},
			},
		},
		{
			// custom has no genesis built into Dingo, so configRef is required.
			name: "custom network without configRef",
			spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleRelay, Network: "custom",
				NetworkMagic: new(int64(42)),
			},
			wantErr: true,
		},
		{
			name: "custom network defaults mithril off",
			spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleRelay, Network: "custom",
				NetworkMagic: new(int64(42)), ConfigRef: "devnet-config",
			},
		},
		{
			name: "custom network with mithril enabled but no aggregator",
			spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleRelay, Network: "custom",
				NetworkMagic: new(int64(42)), ConfigRef: "devnet-config",
				Mithril: dingov1alpha1.MithrilSpec{Enabled: new(true)},
			},
			wantErr: true,
		},
		{
			name: "configRef with mithril aggregator set",
			spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleRelay, Network: "custom",
				NetworkMagic: new(int64(42)), ConfigRef: "devnet-config",
				Mithril: dingov1alpha1.MithrilSpec{
					AggregatorURL: "https://aggregator.example/aggregator",
				},
			},
		},
		{
			name: "musashi defaults mithril off",
			spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleRelay, Network: "musashi",
			},
		},
		{
			name: "dijkstra defaults mithril off",
			spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleRelay, Network: "dijkstra",
			},
		},
		{
			name: "musashi explicit mithril needs aggregator",
			spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleRelay, Network: "musashi",
				Mithril: dingov1alpha1.MithrilSpec{Enabled: new(true)},
			},
			wantErr: true,
		},
		{
			name: "dijkstra explicit aggregator enables mithril",
			spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleRelay, Network: "dijkstra",
				Mithril: dingov1alpha1.MithrilSpec{
					AggregatorURL: "https://aggregator.example/aggregator",
				},
			},
		},
		{
			name: "block producer without blockProducer section",
			spec: dingov1alpha1.DingoNodeSpec{
				Role:    dingov1alpha1.RoleBlockProducer,
				Network: "mainnet",
			},
			wantErr: true,
		},
		{
			name: "block producer without secretRef",
			spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleBlockProducer, Network: "mainnet",
				BlockProducer: &dingov1alpha1.BlockProducerSpec{},
			},
			wantErr: true,
		},
		{
			name: "valid block producer monitor only",
			spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleBlockProducer, Network: "mainnet",
				Topology: validTopology,
				BlockProducer: &dingov1alpha1.BlockProducerSpec{
					PoolID: strings.Repeat("ab", 28),
					Keys:   dingov1alpha1.KeysSpec{SecretRef: "keys"},
					Rotation: dingov1alpha1.RotationSpec{
						Mode: dingov1alpha1.RotationModeMonitorOnly,
					},
				},
			},
		},
		{
			name: "valid block producer assisted rotation",
			spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleBlockProducer, Network: "mainnet",
				Topology: validTopology,
				BlockProducer: &dingov1alpha1.BlockProducerSpec{
					PoolID: strings.Repeat("ab", 28),
					Keys:   dingov1alpha1.KeysSpec{SecretRef: "keys"},
					Rotation: dingov1alpha1.RotationSpec{
						Mode: dingov1alpha1.RotationModeAssisted,
					},
				},
			},
		},
		{
			// Auto rotation needs a pool ID, the signer's cold key hash and
			// client credentials; an endpoint alone is not enough.
			name: "auto rotation with only a signer endpoint",
			spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleBlockProducer, Network: "mainnet",
				BlockProducer: &dingov1alpha1.BlockProducerSpec{
					Keys: dingov1alpha1.KeysSpec{SecretRef: "keys"},
					Rotation: dingov1alpha1.RotationSpec{
						Mode: dingov1alpha1.RotationModeAuto,
						ColdSigner: dingov1alpha1.ColdSignerSpec{
							Type:     dingov1alpha1.ColdSignerBursa,
							Endpoint: "https://signer:8443",
						},
					},
				},
			},
			wantErr: true,
		},
		{
			// ActiveStandby HA is not implemented yet; accepting it would give a
			// single-replica node while the user believes they have failover.
			name: "active standby rejected as unsupported",
			spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleBlockProducer, Network: "mainnet",
				BlockProducer: &dingov1alpha1.BlockProducerSpec{
					PoolID: strings.Repeat("ab", 28),
					Keys:   dingov1alpha1.KeysSpec{SecretRef: "keys"},
					HA: dingov1alpha1.HASpec{
						Strategy: dingov1alpha1.HAActiveStandby,
					},
				},
			},
			wantErr: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dn := &dingov1alpha1.DingoNode{Spec: tc.spec}
			err := validateSpec(dn)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			assert.NoError(t, err)
		})
	}
}

func TestValidateSpecRejectsManagedServiceSuffixes(t *testing.T) {
	t.Parallel()
	for _, suffix := range []string{"-private", "-relay", "-metrics", "-headless"} {
		dn := &dingov1alpha1.DingoNode{
			ObjectMeta: metav1.ObjectMeta{Name: "foo" + suffix},
			Spec: dingov1alpha1.DingoNodeSpec{
				Role: dingov1alpha1.RoleRelay, Network: "mainnet",
			},
		}
		require.ErrorContains(t, validateSpec(dn), "managed Service name")
	}
}

func TestValidateSpecRejectsManagedTopologyAsSnapshotSource(t *testing.T) {
	t.Parallel()
	dn := &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: "relay"},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleRelay,
			Network: "musashi",
			Topology: dingov1alpha1.TopologySpec{
				PeerSnapshotRef: "relay-topology",
			},
		},
	}
	require.ErrorContains(t, validateSpec(dn), "operator-managed topology")
}

func TestChecksum(t *testing.T) {
	a := checksum("hello")
	b := checksum("hello")
	c := checksum("world")
	assert.Equal(t, a, b, "checksum must be stable")
	assert.NotEqual(t, a, c, "different input must differ")
	assert.Len(t, a, 16)
}

func TestValidateSpecTracingImage(t *testing.T) {
	spec := func(tag string) *dingov1alpha1.DingoNode {
		dn := &dingov1alpha1.DingoNode{Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleRelay,
			Network: "mainnet",
			Tracing: dingov1alpha1.TracingSpec{Enabled: true},
			Image:   dingov1alpha1.ImageSpec{Tag: tag},
		}}
		return dn
	}

	require.NoError(t, validateSpec(spec("")))
	require.ErrorContains(t, validateSpec(spec("0.81.0")), "v0.82.0")
	require.NoError(t, validateSpec(spec("0.82.0")))

	digest := spec("0.81.0")
	digest.Spec.Image.Digest = "sha256:" + strings.Repeat("a", 64)
	digest.Spec.Image.CapabilityVersion = "0.82.0"
	require.NoError(t, validateSpec(digest))

	digest.Spec.Image.Tag = "0.82.0"
	digest.Spec.Image.CapabilityVersion = "0.81.0"
	require.ErrorContains(t, validateSpec(digest), "v0.82.0")

	disabled := spec("0.81.0")
	disabled.Spec.Tracing.Enabled = false
	require.NoError(t, validateSpec(disabled))
}

func TestValidateRejectsPoolsOnOldImage(t *testing.T) {
	const pool = "0123456789abcdef0123456789abcdef0123456789abcdef01234567"
	pools := func(tag string) *dingov1alpha1.DingoNode {
		return &dingov1alpha1.DingoNode{Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleRelay,
			Network: "mainnet",
			Tracing: dingov1alpha1.TracingSpec{
				Enabled:           true,
				AlwaysSamplePools: []string{pool},
			},
			Image: dingov1alpha1.ImageSpec{Tag: tag},
		}}
	}
	require.ErrorContains(t, validateSpec(pools("0.90.0")), "v0.91.0")
	require.NoError(t, validateSpec(pools("0.91.0")))
	require.NoError(t, validateSpec(pools("main")))

	otlp := func(tag string) *dingov1alpha1.DingoNode {
		return &dingov1alpha1.DingoNode{Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleRelay,
			Network: "mainnet",
			OTLP:    &dingov1alpha1.OTLPSpec{Logs: true},
			Image:   dingov1alpha1.ImageSpec{Tag: tag},
		}}
	}
	require.ErrorContains(t, validateSpec(otlp("0.90.0")), "v0.91.0")
	require.ErrorContains(t, validateSpec(otlp("")), "v0.91.0")
	require.NoError(t, validateSpec(otlp("0.91.0")))

	bad := otlp("0.91.0")
	bad.Spec.OTLP.ResourceAttributes = map[string]string{"k8s.node.name": "x"}
	require.ErrorContains(t, validateSpec(bad), "k8s.node.name")
}

func TestValidateSpecRejectsConflictingVoteKeyEnv(t *testing.T) {
	t.Parallel()

	node := func(env map[string]string) *dingov1alpha1.DingoNode {
		return &dingov1alpha1.DingoNode{
			ObjectMeta: metav1.ObjectMeta{Name: "bp"},
			Spec: dingov1alpha1.DingoNodeSpec{
				Role:     dingov1alpha1.RoleBlockProducer,
				Network:  "preview",
				Topology: validTopology,
				BlockProducer: &dingov1alpha1.BlockProducerSpec{
					PoolID: strings.Repeat("ab", 28),
					Keys:   dingov1alpha1.KeysSpec{SecretRef: "keys"},
				},
				Environment: env,
			},
		}
	}
	require.NoError(t, validateSpec(node(nil)))
	require.NoError(t, validateSpec(node(map[string]string{
		"DINGO_LEIOS_VOTE_SIGNING_KEY_FILE": "/keys/vote.skey",
	})))
	err := validateSpec(node(map[string]string{
		"DINGO_LEIOS_VOTE_SIGNING_KEY_FILE": "/other/vote.skey",
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "DINGO_LEIOS_VOTE_SIGNING_KEY_FILE")
}

func TestValidateSpecRejectsListenerPortEnvOverrides(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		key, value string
		wantErr    bool
	}{
		{"CARDANO_PORT", "4001", true},
		{"CARDANO_PRIVATE_PORT", "4002", true},
		{"CARDANO_METRICS_PORT", "9000", true},
		{"DINGO_HEALTH_PORT", "9001", true},
		{"CARDANO_PORT", "not-a-port", true},
		// Dingo parses these base-zero, so a leading zero is octal: 03001
		// binds 1537 and 0x0BB9 binds 3001.
		{"CARDANO_PORT", "03001", true},
		{"CARDANO_PORT", "0x0BB9", false},
		// Restating the operator's own port moves nothing.
		{"CARDANO_PORT", "3001", false},
		{"CARDANO_PRIVATE_PORT", "3002", false},
		{"CARDANO_METRICS_PORT", "12798", false},
		{"DINGO_HEALTH_PORT", "12799", false},
	} {
		t.Run(tc.key+"="+tc.value, func(t *testing.T) {
			t.Parallel()
			dn := &dingov1alpha1.DingoNode{
				ObjectMeta: metav1.ObjectMeta{Name: "relay"},
				Spec: dingov1alpha1.DingoNodeSpec{
					Role: dingov1alpha1.RoleRelay, Network: "mainnet",
					Environment: map[string]string{tc.key: tc.value},
				},
			}
			err := validateSpec(dn)
			if !tc.wantErr {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.key)
			require.ErrorContains(t, err, "managed by the operator")
		})
	}
}

func TestValidateSpecPodLabels(t *testing.T) {
	t.Parallel()
	dn := &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: "relay"},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role: dingov1alpha1.RoleRelay, Network: "mainnet",
			PodLabels: map[string]string{"alias": "musashi"},
		},
	}
	require.NoError(t, validateSpec(dn))
	dn.Spec.PodLabels["dingo.blinklabs.io/node"] = "other"
	require.ErrorContains(t, validateSpec(dn), "podLabels")
}

func TestValidateSpecAutoRotation(t *testing.T) {
	poolID := strings.Repeat("ab", 28)
	auto := func(
		mutate func(*dingov1alpha1.BlockProducerSpec),
	) *dingov1alpha1.DingoNode {
		bp := &dingov1alpha1.BlockProducerSpec{
			PoolID:       poolID,
			Keys:         dingov1alpha1.KeysSpec{SecretRef: "keys"},
			NodeToClient: dingov1alpha1.NodeToClientSpec{Enabled: true},
			Rotation: dingov1alpha1.RotationSpec{
				Mode: dingov1alpha1.RotationModeAuto,
				ColdSigner: dingov1alpha1.ColdSignerSpec{
					Type:          dingov1alpha1.ColdSignerBursa,
					Endpoint:      "https://signer:8443",
					MTLSSecretRef: "signer-mtls",
					ColdKeyHash:   poolID,
				},
			},
		}
		if mutate != nil {
			mutate(bp)
		}
		return &dingov1alpha1.DingoNode{Spec: dingov1alpha1.DingoNodeSpec{
			Role:          dingov1alpha1.RoleBlockProducer,
			Network:       "preview",
			Topology:      validTopology,
			BlockProducer: bp,
		}}
	}
	tests := []struct {
		name    string
		mutate  func(*dingov1alpha1.BlockProducerSpec)
		wantErr string
	}{
		{name: "bursa signer"},
		{
			name: "bursa is the default signer",
			mutate: func(bp *dingov1alpha1.BlockProducerSpec) {
				bp.Rotation.ColdSigner.Type = ""
			},
		},
		{
			name: "cold key hash in upper case",
			mutate: func(bp *dingov1alpha1.BlockProducerSpec) {
				bp.Rotation.ColdSigner.ColdKeyHash = strings.ToUpper(poolID)
			},
		},
		{
			name: "secret signer",
			mutate: func(bp *dingov1alpha1.BlockProducerSpec) {
				bp.Rotation.ColdSigner = dingov1alpha1.ColdSignerSpec{
					Type:      dingov1alpha1.ColdSignerSecret,
					SecretRef: "cold",
				}
			},
		},
		{
			name: "no pool id",
			mutate: func(bp *dingov1alpha1.BlockProducerSpec) {
				bp.PoolID = ""
			},
			wantErr: "poolId",
		},
		{
			name: "node-to-client disabled",
			mutate: func(bp *dingov1alpha1.BlockProducerSpec) {
				bp.NodeToClient.Enabled = false
			},
			wantErr: "nodeToClient",
		},
		{
			name: "signer none",
			mutate: func(bp *dingov1alpha1.BlockProducerSpec) {
				bp.Rotation.ColdSigner = dingov1alpha1.ColdSignerSpec{
					Type: dingov1alpha1.ColdSignerNone,
				}
			},
			wantErr: "coldSigner",
		},
		{
			name: "bursa without endpoint",
			mutate: func(bp *dingov1alpha1.BlockProducerSpec) {
				bp.Rotation.ColdSigner.Endpoint = ""
			},
			wantErr: "endpoint",
		},
		{
			name: "bursa over plain http",
			mutate: func(bp *dingov1alpha1.BlockProducerSpec) {
				bp.Rotation.ColdSigner.Endpoint = "http://signer:8443"
			},
			wantErr: "https",
		},
		{
			name: "bursa without client credentials",
			mutate: func(bp *dingov1alpha1.BlockProducerSpec) {
				bp.Rotation.ColdSigner.MTLSSecretRef = ""
			},
			wantErr: "mtlsSecretRef",
		},
		{
			name: "bursa cold key of another pool",
			mutate: func(bp *dingov1alpha1.BlockProducerSpec) {
				bp.Rotation.ColdSigner.ColdKeyHash = strings.Repeat("cd", 28)
			},
			wantErr: "coldKeyHash",
		},
		{
			name: "bursa profile",
			mutate: func(bp *dingov1alpha1.BlockProducerSpec) {
				bp.Rotation.ColdSigner.Profile = "otg@preview"
			},
		},
		{
			name: "profile with the secret signer",
			mutate: func(bp *dingov1alpha1.BlockProducerSpec) {
				bp.Rotation.ColdSigner = dingov1alpha1.ColdSignerSpec{
					Type:      dingov1alpha1.ColdSignerSecret,
					SecretRef: "cold",
					Profile:   "otg@preview",
				}
			},
			wantErr: "coldSigner.profile",
		},
		{
			name: "secret signer without secret",
			mutate: func(bp *dingov1alpha1.BlockProducerSpec) {
				bp.Rotation.ColdSigner = dingov1alpha1.ColdSignerSpec{
					Type: dingov1alpha1.ColdSignerSecret,
				}
			},
			wantErr: "secretRef",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateSpec(auto(tc.mutate))
			if tc.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

// The secret signer keeps the cold key in the cluster; it is for test
// networks only, so Auto must not issue with it on mainnet.
func TestValidateSpecAutoRotationSecretSignerMainnet(t *testing.T) {
	dn := &dingov1alpha1.DingoNode{Spec: dingov1alpha1.DingoNodeSpec{
		Role:    dingov1alpha1.RoleBlockProducer,
		Network: "mainnet",
		BlockProducer: &dingov1alpha1.BlockProducerSpec{
			PoolID:       strings.Repeat("ab", 28),
			Keys:         dingov1alpha1.KeysSpec{SecretRef: "keys"},
			NodeToClient: dingov1alpha1.NodeToClientSpec{Enabled: true},
			Rotation: dingov1alpha1.RotationSpec{
				Mode: dingov1alpha1.RotationModeAuto,
				ColdSigner: dingov1alpha1.ColdSignerSpec{
					Type:      dingov1alpha1.ColdSignerSecret,
					SecretRef: "cold",
				},
			},
		},
	}}
	err := validateSpec(dn)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "mainnet")

	dn.Spec.Network = "custom"
	dn.Spec.ConfigRef = "custom-config"
	dn.Spec.Mithril.Enabled = new(false)
	dn.Spec.NetworkMagic = new(int64(764824073))
	err = validateSpec(dn)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "mainnet")
}

func TestValidateSpecBlockProducerRequiresTopology(t *testing.T) {
	t.Parallel()

	bp := func(topo dingov1alpha1.TopologySpec) *dingov1alpha1.DingoNode {
		return &dingov1alpha1.DingoNode{
			ObjectMeta: metav1.ObjectMeta{Name: "bp", Namespace: "ns"},
			Spec: dingov1alpha1.DingoNodeSpec{
				Role:     dingov1alpha1.RoleBlockProducer,
				Network:  "mainnet",
				Topology: topo,
				BlockProducer: &dingov1alpha1.BlockProducerSpec{
					PoolID: strings.Repeat("ab", 28),
					Keys:   dingov1alpha1.KeysSpec{SecretRef: "keys"},
				},
			},
		}
	}

	tests := []struct {
		name    string
		topo    dingov1alpha1.TopologySpec
		wantErr bool
	}{
		{name: "no topology", wantErr: true},
		{
			// autoPeerRelays=false drops relayRefs, so nothing is rendered.
			name: "relayRefs with autoPeerRelays disabled",
			topo: dingov1alpha1.TopologySpec{
				AutoPeerRelays: new(false),
				RelayRefs:      []string{"relay"},
			},
			wantErr: true,
		},
		{
			name: "relayRefs",
			topo: dingov1alpha1.TopologySpec{RelayRefs: []string{"relay"}},
		},
		{
			name: "externalRelays",
			topo: dingov1alpha1.TopologySpec{
				ExternalRelays: []dingov1alpha1.ExternalRelay{
					{Address: "relay.example.com", Port: 3001},
				},
			},
		},
		{
			name: "useLedgerAfterSlot",
			topo: dingov1alpha1.TopologySpec{
				UseLedgerAfterSlot: new(int64(-1)),
			},
		},
		{
			name: "peerSnapshotRef",
			topo: dingov1alpha1.TopologySpec{PeerSnapshotRef: "snapshot"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := validateSpec(bp(tt.topo))
			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "topology")
				return
			}
			require.NoError(t, err)
		})
	}
}

// Without a poolId the opcert is not bound to a pool and the on-chain counter
// floor is never read, so every block producer must set it, whatever its
// rotation mode.
func TestValidateSpecBlockProducerRequiresPoolID(t *testing.T) {
	t.Parallel()

	node := func(
		mode dingov1alpha1.RotationMode,
		poolID string,
	) *dingov1alpha1.DingoNode {
		return &dingov1alpha1.DingoNode{Spec: dingov1alpha1.DingoNodeSpec{
			Role:     dingov1alpha1.RoleBlockProducer,
			Network:  "preview",
			Topology: validTopology,
			BlockProducer: &dingov1alpha1.BlockProducerSpec{
				PoolID:   poolID,
				Keys:     dingov1alpha1.KeysSpec{SecretRef: "keys"},
				Rotation: dingov1alpha1.RotationSpec{Mode: mode},
			},
		}}
	}
	for _, mode := range []dingov1alpha1.RotationMode{
		dingov1alpha1.RotationModeMonitorOnly,
		dingov1alpha1.RotationModeAssisted,
	} {
		t.Run(string(mode), func(t *testing.T) {
			t.Parallel()
			err := validateSpec(node(mode, ""))
			require.Error(t, err)
			assert.Contains(t, err.Error(), "spec.blockProducer.poolId")
			require.NoError(
				t,
				validateSpec(node(mode, strings.Repeat("ab", 28))),
			)
		})
	}
}

func TestValidateSpecAutoRotationSecretSignerAllowMainnet(t *testing.T) {
	t.Parallel()

	dn := func(
		network string,
		magic *int64,
		cs dingov1alpha1.ColdSignerSpec,
	) *dingov1alpha1.DingoNode {
		spec := dingov1alpha1.DingoNodeSpec{
			Role:         dingov1alpha1.RoleBlockProducer,
			Network:      network,
			NetworkMagic: magic,
			Topology:     validTopology,
			BlockProducer: &dingov1alpha1.BlockProducerSpec{
				PoolID:       strings.Repeat("ab", 28),
				Keys:         dingov1alpha1.KeysSpec{SecretRef: "keys"},
				NodeToClient: dingov1alpha1.NodeToClientSpec{Enabled: true},
				Rotation: dingov1alpha1.RotationSpec{
					Mode:       dingov1alpha1.RotationModeAuto,
					ColdSigner: cs,
				},
			},
		}
		if network == "custom" {
			spec.ConfigRef = "custom-config"
			spec.Mithril.Enabled = new(false)
		}
		return &dingov1alpha1.DingoNode{Spec: spec}
	}
	secret := func(allow bool) dingov1alpha1.ColdSignerSpec {
		return dingov1alpha1.ColdSignerSpec{
			Type:         dingov1alpha1.ColdSignerSecret,
			SecretRef:    "cold",
			AllowMainnet: allow,
		}
	}
	const refusal = "cannot use the secret cold signer on mainnet"

	tests := []struct {
		name    string
		dn      *dingov1alpha1.DingoNode
		wantErr string
	}{
		{
			name:    "mainnet name refused by default",
			dn:      dn("mainnet", nil, secret(false)),
			wantErr: refusal,
		},
		{
			name:    "mainnet magic refused by default",
			dn:      dn("custom", new(int64(mainnetMagic)), secret(false)),
			wantErr: refusal,
		},
		{
			name: "mainnet name allowed with opt-in",
			dn:   dn("mainnet", nil, secret(true)),
		},
		{
			name: "mainnet magic allowed with opt-in",
			dn:   dn("custom", new(int64(mainnetMagic)), secret(true)),
		},
		{
			name: "opt-in still requires secretRef",
			dn: dn("mainnet", nil, dingov1alpha1.ColdSignerSpec{
				Type:         dingov1alpha1.ColdSignerSecret,
				AllowMainnet: true,
			}),
			wantErr: "secretRef",
		},
		{
			name: "opt-in with bursa refused",
			dn: dn("preview", nil, dingov1alpha1.ColdSignerSpec{
				Type:          dingov1alpha1.ColdSignerBursa,
				Endpoint:      "https://signer:8443",
				MTLSSecretRef: "signer-mtls",
				ColdKeyHash:   strings.Repeat("ab", 28),
				AllowMainnet:  true,
			}),
			wantErr: "coldSigner.allowMainnet",
		},
		{
			name: "opt-in with the default type refused",
			dn: dn("preview", nil, dingov1alpha1.ColdSignerSpec{
				Endpoint:      "https://signer:8443",
				MTLSSecretRef: "signer-mtls",
				ColdKeyHash:   strings.Repeat("ab", 28),
				AllowMainnet:  true,
			}),
			wantErr: "coldSigner.allowMainnet",
		},
		{
			name: "opt-in with none refused",
			dn: dn("preview", nil, dingov1alpha1.ColdSignerSpec{
				Type:         dingov1alpha1.ColdSignerNone,
				AllowMainnet: true,
			}),
			wantErr: "coldSigner.allowMainnet",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := validateSpec(tc.dn)
			if tc.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

func TestValidateSpecMCPImage(t *testing.T) {
	t.Parallel()
	spec := func(tag string) *dingov1alpha1.DingoNode {
		return &dingov1alpha1.DingoNode{Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleRelay,
			Network: "mainnet",
			APIs:    &dingov1alpha1.APISpec{MCP: 8088},
			Image:   dingov1alpha1.ImageSpec{Tag: tag},
		}}
	}
	// The default image predates v0.92.4.
	require.ErrorContains(t, validateSpec(spec("")), "v0.92.4 or later")
	require.NoError(t, validateSpec(spec("0.93.0")))
	// Before v0.92.4 Dingo refuses a non-loopback MCP bind without an auth
	// token and server TLS, and the operator binds MCP on all interfaces.
	require.ErrorContains(
		t,
		validateSpec(spec("0.92.3")),
		"the MCP API requires a Dingo image of v0.92.4 or later",
	)
	require.NoError(t, validateSpec(spec("0.92.4")))

	disabled := spec("0.92.3")
	disabled.Spec.APIs.MCP = 0
	require.NoError(t, validateSpec(disabled))

	for _, key := range []string{
		"DINGO_PLUGINS_API_MCP_CONFIG_PORT",
		"DINGO_MCP_PORT",
	} {
		envOnly := spec("0.92.3")
		envOnly.Spec.APIs = nil
		envOnly.Spec.Environment = map[string]string{key: "8088"}
		require.ErrorContains(
			t, validateSpec(envOnly), "v0.92.4 or later", key,
		)
		envOnly.Spec.Environment[key] = "0"
		require.NoError(t, validateSpec(envOnly), key)
	}
}

func TestValidateSpecHistoryExpiryImage(t *testing.T) {
	spec := func(tag string) *dingov1alpha1.DingoNode {
		return &dingov1alpha1.DingoNode{Spec: dingov1alpha1.DingoNodeSpec{
			Role:          dingov1alpha1.RoleRelay,
			Network:       "mainnet",
			HistoryExpiry: dingov1alpha1.HistoryExpirySpec{Enabled: true},
			Image:         dingov1alpha1.ImageSpec{Tag: tag},
		}}
	}

	require.ErrorContains(t, validateSpec(spec("0.94.2")), "v0.95.0")
	require.NoError(t, validateSpec(spec("0.95.0")))
	// An omitted tag resolves to DefaultDingoTag, which predates the floor.
	require.ErrorContains(t, validateSpec(spec("")), "v0.95.0")

	digest := spec("0.94.2")
	digest.Spec.Image.Digest = "sha256:" + strings.Repeat("a", 64)
	digest.Spec.Image.CapabilityVersion = "0.95.0"
	require.NoError(t, validateSpec(digest))

	disabled := spec("0.94.2")
	disabled.Spec.HistoryExpiry.Enabled = false
	require.NoError(t, validateSpec(disabled))
}

func TestValidateSpecHistoryExpiryEnv(t *testing.T) {
	thirtyMinutes := &metav1.Duration{Duration: 30 * time.Minute}
	tests := []struct {
		name      string
		enabled   bool
		frequency *metav1.Duration
		env       map[string]string
		wantErr   bool
	}{
		{
			name:    "enabled only through the environment",
			env:     map[string]string{"DINGO_HISTORY_EXPIRY_ENABLED": "true"},
			wantErr: true,
		},
		{
			name:    "environment restates the field",
			enabled: true,
			env:     map[string]string{"DINGO_HISTORY_EXPIRY_ENABLED": "true"},
		},
		{
			name:    "environment restates the field in another spelling",
			enabled: true,
			env:     map[string]string{"DINGO_HISTORY_EXPIRY_ENABLED": "1"},
		},
		{
			name:    "environment contradicts the field",
			enabled: true,
			env:     map[string]string{"DINGO_HISTORY_EXPIRY_ENABLED": "false"},
			wantErr: true,
		},
		{
			name: "enabled only through the prefixed name",
			env: map[string]string{
				"CARDANO_HISTORYEXPIRY_DINGO_HISTORY_EXPIRY_ENABLED": "true",
			},
			wantErr: true,
		},
		{
			name:    "prefixed name restates the field",
			enabled: true,
			env: map[string]string{
				"CARDANO_HISTORYEXPIRY_DINGO_HISTORY_EXPIRY_ENABLED": "true",
			},
		},
		{
			name:      "prefixed name contradicts the frequency",
			enabled:   true,
			frequency: thirtyMinutes,
			env: map[string]string{
				"CARDANO_HISTORYEXPIRY_DINGO_HISTORY_EXPIRY_FREQUENCY": "10m",
			},
			wantErr: true,
		},
		{
			name: "environment restates the field being off",
			env:  map[string]string{"DINGO_HISTORY_EXPIRY_ENABLED": "false"},
		},
		{
			name:    "unparseable enabled value",
			enabled: true,
			env:     map[string]string{"DINGO_HISTORY_EXPIRY_ENABLED": "yes"},
			wantErr: true,
		},
		{
			name:      "environment restates the frequency",
			enabled:   true,
			frequency: thirtyMinutes,
			env: map[string]string{
				"DINGO_HISTORY_EXPIRY_FREQUENCY": "30m",
			},
		},
		{
			name:    "frequency only through the environment",
			enabled: true,
			env: map[string]string{
				"DINGO_HISTORY_EXPIRY_FREQUENCY": "10m",
			},
			wantErr: true,
		},
		{
			name:      "environment contradicts the frequency",
			enabled:   true,
			frequency: thirtyMinutes,
			env: map[string]string{
				"DINGO_HISTORY_EXPIRY_FREQUENCY": "10m",
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dn := &dingov1alpha1.DingoNode{Spec: dingov1alpha1.DingoNodeSpec{
				Role:    dingov1alpha1.RoleRelay,
				Network: "mainnet",
				Image:   dingov1alpha1.ImageSpec{Tag: "0.95.0"},
				HistoryExpiry: dingov1alpha1.HistoryExpirySpec{
					Enabled:   tt.enabled,
					Frequency: tt.frequency,
				},
				Environment: tt.env,
			}}
			err := validateSpec(dn)
			if tt.wantErr {
				require.ErrorContains(t, err, "spec.historyExpiry")
				return
			}
			require.NoError(t, err)
		})
	}
}

// Before v0.95.0 the Mithril bootstrap wrote no immutable chunk files, so
// history expiry set through the environment alone worked there, and nodes
// that rely on it must not be refused.
func TestValidateSpecHistoryExpiryEnvOnOldImage(t *testing.T) {
	dn := &dingov1alpha1.DingoNode{Spec: dingov1alpha1.DingoNodeSpec{
		Role:        dingov1alpha1.RoleRelay,
		Network:     "mainnet",
		Image:       dingov1alpha1.ImageSpec{Tag: "0.94.2"},
		Environment: map[string]string{"DINGO_HISTORY_EXPIRY_ENABLED": "true"},
	}}
	require.NoError(t, validateSpec(dn))
}

func TestValidateSpecChecksSpecEnv(t *testing.T) {
	t.Parallel()
	dn := &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: "relay"},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:     dingov1alpha1.RoleRelay,
			Network:  "preview",
			Topology: validTopology,
		},
	}
	require.NoError(t, validateSpec(dn))
	dn.Spec.Env = []corev1.EnvVar{{Name: "AWS_REGION", Value: "x"}}
	require.ErrorContains(t, validateSpec(dn), "must use valueFrom")
}

func TestValidateSpecAutoRotationTopLevelNodeToClient(t *testing.T) {
	t.Parallel()
	poolID := strings.Repeat("ab", 28)
	dn := &dingov1alpha1.DingoNode{Spec: dingov1alpha1.DingoNodeSpec{
		Role:     dingov1alpha1.RoleBlockProducer,
		Network:  "preview",
		Topology: validTopology,
		BlockProducer: &dingov1alpha1.BlockProducerSpec{
			PoolID: poolID,
			Keys:   dingov1alpha1.KeysSpec{SecretRef: "keys"},
			Rotation: dingov1alpha1.RotationSpec{
				Mode: dingov1alpha1.RotationModeAuto,
				ColdSigner: dingov1alpha1.ColdSignerSpec{
					Type:          dingov1alpha1.ColdSignerBursa,
					Endpoint:      "https://signer:8443",
					MTLSSecretRef: "signer-mtls",
					ColdKeyHash:   poolID,
				},
			},
		},
	}}
	require.ErrorContains(t, validateSpec(dn), "nodeToClient")
	dn.Spec.NodeToClient.Enabled = true
	require.NoError(t, validateSpec(dn))
}

func TestValidateSpecChecksSpecVolumesAndServiceAccount(t *testing.T) {
	t.Parallel()
	dn := &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: "relay"},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:     dingov1alpha1.RoleRelay,
			Network:  "preview",
			Topology: validTopology,
		},
	}
	require.NoError(t, validateSpec(dn))
	dn.Spec.Volumes = []corev1.Volume{{
		Name: "host",
		VolumeSource: corev1.VolumeSource{
			HostPath: &corev1.HostPathVolumeSource{Path: "/"},
		},
	}}
	require.ErrorContains(t, validateSpec(dn), "hostPath is not supported")
	dn.Spec.Volumes = nil
	dn.Spec.VolumeMounts = []corev1.VolumeMount{{Name: "x", MountPath: "/x"}}
	require.ErrorContains(t, validateSpec(dn), "names no volume")
	dn.Spec.VolumeMounts = nil
	dn.Spec.ServiceAccountAnnotations = map[string]string{
		"dingo.blinklabs.io/x": "y",
	}
	require.ErrorContains(t, validateSpec(dn), "reserved for the operator")
}
