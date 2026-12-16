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
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func relayNode() *dingov1alpha1.DingoNode {
	return &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: "relay", Namespace: "cardano"},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleRelay,
			Network: "mainnet",
		},
	}
}

func bpNode() *dingov1alpha1.DingoNode {
	return &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: "bp", Namespace: "cardano"},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleBlockProducer,
			Network: "mainnet",
			BlockProducer: &dingov1alpha1.BlockProducerSpec{
				SlotsPerKESPeriod: 129600,
				MaxKESEvolutions:  62,
				Keys: dingov1alpha1.KeysSpec{
					SecretRef: "pool-keys",
				},
			},
		},
	}
}

func envMap(dn *dingov1alpha1.DingoNode, opts RenderOptions) map[string]string {
	m := map[string]string{}
	for _, e := range BuildEnv(dn, opts) {
		m[e.Name] = e.Value
	}
	return m
}

func TestLabelsAndSelector(t *testing.T) {
	dn := bpNode()
	sel := SelectorLabels(dn)
	assert.Equal(t, "dingo", sel["app.kubernetes.io/name"])
	assert.Equal(t, "bp", sel["app.kubernetes.io/instance"])
	assert.Equal(t, "bp", sel[NodeLabel])

	labels := Labels(dn)
	assert.Equal(t, "block-producer", labels["app.kubernetes.io/component"])
	assert.Equal(t, "mainnet", labels["cardano_network"])
	assert.Equal(t, "dingo", labels["cardano_service"])
	// selector labels must be a subset of the full label set
	for k, v := range sel {
		assert.Equal(t, v, labels[k])
	}
}

func TestBuildEnv(t *testing.T) {
	t.Run("relay has no block producer env", func(t *testing.T) {
		env := envMap(relayNode(), RenderOptions{})
		assert.Equal(t, "mainnet", env["CARDANO_NETWORK"])
		assert.Equal(t, "/data", env["CARDANO_DATABASE_PATH"])
		assert.NotContains(t, env, "CARDANO_BLOCK_PRODUCER")
	})

	for _, network := range []string{"musashi", "dijkstra"} {
		t.Run(network+" renders the named network", func(t *testing.T) {
			dn := relayNode()
			dn.Spec.Network = network
			env := envMap(dn, RenderOptions{})
			assert.Equal(t, network, env["CARDANO_NETWORK"])
		})
	}

	t.Run("block producer sets key paths and kes params", func(t *testing.T) {
		env := envMap(bpNode(), RenderOptions{MountKeys: true})
		assert.Equal(t, "true", env["CARDANO_BLOCK_PRODUCER"])
		assert.Equal(t, "/keys/kes.skey", env["CARDANO_SHELLEY_KES_KEY"])
		assert.Equal(t, "/keys/vrf.skey", env["CARDANO_SHELLEY_VRF_KEY"])
		assert.Equal(
			t,
			"/keys/opcert.cert",
			env["CARDANO_SHELLEY_OPERATIONAL_CERTIFICATE"],
		)
		assert.Equal(t, "129600", env["DINGO_SLOTS_PER_KES_PERIOD"])
		assert.Equal(t, "62", env["DINGO_MAX_KES_EVOLUTIONS"])
	})

	t.Run("block producer without config has no key env", func(t *testing.T) {
		dn := bpNode()
		dn.Spec.BlockProducer = nil
		env := envMap(dn, RenderOptions{MountKeys: true})
		// All block-producer env vars are gated behind the same bp != nil
		// condition in BuildEnv, so none of them should be present.
		for _, key := range []string{
			"CARDANO_BLOCK_PRODUCER",
			"CARDANO_SHELLEY_VRF_KEY",
			"CARDANO_SHELLEY_KES_KEY",
			"CARDANO_SHELLEY_OPERATIONAL_CERTIFICATE",
			"DINGO_SLOTS_PER_KES_PERIOD",
			"DINGO_MAX_KES_EVOLUTIONS",
			"DINGO_FORGE_SYNC_TOLERANCE_SLOTS",
			"DINGO_FORGE_STALE_GAP_THRESHOLD_SLOTS",
		} {
			assert.NotContains(t, env, key)
		}
	})

	// Dingo v0.92.3 opens the node-to-client TCP listener only when a port is
	// set. The container port, private Service, NetworkPolicy and on-chain
	// counter query all expect it on PortNodeToClient.
	t.Run("node-to-client port is always set", func(t *testing.T) {
		for name, dn := range map[string]*dingov1alpha1.DingoNode{
			"block producer": bpNode(),
			"relay":          relayNode(),
		} {
			t.Run(name, func(t *testing.T) {
				env := envMap(dn, RenderOptions{})
				assert.Equal(t, "3002", env["CARDANO_PRIVATE_PORT"])
			})
		}
	})

	// Dingo v0.81.0 moved the Prometheus listener to loopback. Without this env
	// var the PodMonitor and the operator's KES scrape both fail across the pod
	// boundary, and the node reports RotationDue=Unknown forever rather than
	// failing loudly. Relays are scraped too, so this is not block-producer only.
	t.Run("metrics bind address is always set", func(t *testing.T) {
		for name, dn := range map[string]*dingov1alpha1.DingoNode{
			"block producer": bpNode(),
			"relay":          relayNode(),
		} {
			t.Run(name, func(t *testing.T) {
				env := envMap(dn, RenderOptions{})
				assert.Equal(t, "0.0.0.0", env["DINGO_METRICS_BIND_ADDR"])
			})
		}
	})

	// Dingo binds node-to-client to 127.0.0.1 by default, so without this env
	// var the operator's on-chain counter query can never connect however
	// permissive the NetworkPolicy is — and the check would be silently inert.
	t.Run("node-to-client bind address is opt-in", func(t *testing.T) {
		env := envMap(bpNode(), RenderOptions{MountKeys: true})
		assert.NotContains(t, env, "CARDANO_PRIVATE_BIND_ADDR")

		dn := bpNode()
		dn.Spec.BlockProducer.NodeToClient.Enabled = true
		env = envMap(dn, RenderOptions{MountKeys: true})
		assert.Equal(t, "0.0.0.0", env["CARDANO_PRIVATE_BIND_ADDR"])

		// A keyless pod (standby) is still queryable.
		env = envMap(dn, RenderOptions{})
		assert.Equal(t, "0.0.0.0", env["CARDANO_PRIVATE_BIND_ADDR"])

		// A relay binds it only through spec.nodeToClient, not by default.
		relay := relayNode()
		assert.NotContains(
			t,
			envMap(relay, RenderOptions{}),
			"CARDANO_PRIVATE_BIND_ADDR",
		)
	})

	t.Run("spec environment overrides defaults", func(t *testing.T) {
		dn := relayNode()
		dn.Spec.Environment = map[string]string{
			"CARDANO_NETWORK":     "preprod",
			"DINGO_LOGGING_LEVEL": "debug",
		}
		env := envMap(dn, RenderOptions{})
		assert.Equal(t, "preprod", env["CARDANO_NETWORK"])
		assert.Equal(t, "debug", env["DINGO_LOGGING_LEVEL"])
	})

	t.Run("topology enables CARDANO_TOPOLOGY", func(t *testing.T) {
		env := envMap(relayNode(), RenderOptions{HasTopology: true})
		assert.Equal(t, "/config/topology.json", env["CARDANO_TOPOLOGY"])
	})

	t.Run("config ref sets CARDANO_CONFIG", func(t *testing.T) {
		dn := relayNode()
		dn.Spec.ConfigRef = "devnet-config"
		env := envMap(dn, RenderOptions{})
		assert.Equal(
			t,
			"/cardano-config/config.json",
			env["CARDANO_CONFIG"],
		)
	})

	t.Run("no config ref omits CARDANO_CONFIG", func(t *testing.T) {
		env := envMap(relayNode(), RenderOptions{})
		assert.NotContains(t, env, "CARDANO_CONFIG")
	})

	t.Run("spec environment overrides CARDANO_CONFIG", func(t *testing.T) {
		dn := relayNode()
		dn.Spec.ConfigRef = "devnet-config"
		dn.Spec.Environment = map[string]string{
			"CARDANO_CONFIG": "/custom/config.json",
		}
		env := envMap(dn, RenderOptions{})
		assert.Equal(t, "/custom/config.json", env["CARDANO_CONFIG"])
	})
}

func TestBuildStatefulSet(t *testing.T) {
	t.Run("relay statefulset basics", func(t *testing.T) {
		dn := relayNode()
		sts := BuildStatefulSet(dn, RenderOptions{Replicas: 2})
		require.NotNil(t, sts.Spec.Replicas)
		assert.Equal(t, int32(2), *sts.Spec.Replicas)
		assert.Equal(t, HeadlessServiceName(dn), sts.Spec.ServiceName)
		require.Len(t, sts.Spec.Template.Spec.Containers, 1)
		assert.Equal(t, "dingo", sts.Spec.Template.Spec.Containers[0].Name)
		require.Len(t, sts.Spec.VolumeClaimTemplates, 1)
		assert.Equal(t, "dingo-data", sts.Spec.VolumeClaimTemplates[0].Name)
	})

	t.Run(
		"default security context matches Dingo image user",
		func(t *testing.T) {
			sts := BuildStatefulSet(relayNode(), RenderOptions{Replicas: 1})
			securityContext := sts.Spec.Template.Spec.SecurityContext
			require.NotNil(t, securityContext)
			require.NotNil(t, securityContext.RunAsNonRoot)
			require.NotNil(t, securityContext.RunAsUser)
			require.NotNil(t, securityContext.RunAsGroup)
			require.NotNil(t, securityContext.FSGroup)
			assert.True(t, *securityContext.RunAsNonRoot)
			assert.Equal(t, int64(1000), *securityContext.RunAsUser)
			assert.Equal(t, int64(1000), *securityContext.RunAsGroup)
			assert.Equal(t, int64(1000), *securityContext.FSGroup)
		},
	)

	t.Run("legacy image retains its ipc user", func(t *testing.T) {
		dn := relayNode()
		dn.Spec.Image.Tag = "0.69.0"
		securityContext := BuildStatefulSet(
			dn,
			RenderOptions{Replicas: 1},
		).Spec.Template.Spec.SecurityContext
		require.NotNil(t, securityContext)
		require.NotNil(t, securityContext.RunAsUser)
		require.NotNil(t, securityContext.RunAsGroup)
		require.NotNil(t, securityContext.FSGroup)
		assert.Equal(t, int64(100), *securityContext.RunAsUser)
		assert.Equal(t, int64(101), *securityContext.RunAsGroup)
		assert.Equal(t, int64(101), *securityContext.FSGroup)
	})

	t.Run(
		"legacy digest and tag retain their selected user",
		func(t *testing.T) {
			dn := relayNode()
			dn.Spec.Image.Tag = "0.85.0"
			dn.Spec.Image.Digest = "sha256:" + strings.Repeat("a", 64)
			securityContext := BuildStatefulSet(
				dn,
				RenderOptions{Replicas: 1},
			).Spec.Template.Spec.SecurityContext
			require.NotNil(t, securityContext)
			assert.Equal(t, int64(1000), *securityContext.RunAsUser)
			assert.Equal(t, int64(1000), *securityContext.RunAsGroup)
			assert.Equal(t, int64(1000), *securityContext.FSGroup)
		},
	)

	t.Run(
		"digest capability version selects the image user",
		func(t *testing.T) {
			dn := relayNode()
			dn.Spec.Image.Tag = "0.85.0"
			dn.Spec.Image.Digest = "sha256:" + strings.Repeat("a", 64)
			dn.Spec.Image.CapabilityVersion = "0.69.0"
			securityContext := BuildStatefulSet(
				dn,
				RenderOptions{Replicas: 1},
			).Spec.Template.Spec.SecurityContext
			require.NotNil(t, securityContext)
			assert.Equal(t, int64(100), *securityContext.RunAsUser)
			assert.Equal(t, int64(101), *securityContext.RunAsGroup)
			assert.Equal(t, int64(101), *securityContext.FSGroup)
		},
	)

	t.Run("custom image retains the safe legacy default", func(t *testing.T) {
		dn := relayNode()
		dn.Spec.Image.Repository = "example/dingo"
		dn.Spec.Image.Tag = "custom"
		securityContext := BuildStatefulSet(
			dn,
			RenderOptions{Replicas: 1},
		).Spec.Template.Spec.SecurityContext
		require.NotNil(t, securityContext)
		require.NotNil(t, securityContext.RunAsUser)
		require.NotNil(t, securityContext.RunAsGroup)
		require.NotNil(t, securityContext.FSGroup)
		assert.Equal(t, int64(100), *securityContext.RunAsUser)
		assert.Equal(t, int64(101), *securityContext.RunAsGroup)
		assert.Equal(t, int64(101), *securityContext.FSGroup)
	})

	t.Run("custom security context retains Secret access", func(t *testing.T) {
		dn := relayNode()
		dn.Spec.Image.Tag = "0.69.0"
		dn.Spec.StorageMode = dingov1alpha1.StorageModeAPI
		dn.Spec.APIs = &dingov1alpha1.APISpec{
			UTxORPC: 9090, UTxORPCTLSSecretRef: "rpc-tls",
		}
		dn.Spec.PodSecurityContext = &corev1.PodSecurityContext{
			RunAsUser: new(int64(2000)),
		}
		statefulSet := BuildStatefulSet(
			dn,
			RenderOptions{Replicas: 1},
		)
		securityContext := statefulSet.Spec.Template.Spec.SecurityContext
		require.NotNil(t, securityContext.FSGroup)
		assert.Equal(t, int64(101), *securityContext.FSGroup)
		assert.Equal(t, int64(2000), *securityContext.RunAsUser)
		assert.Nil(t, dn.Spec.PodSecurityContext.FSGroup)
		var secretVolume *corev1.Volume
		for i := range statefulSet.Spec.Template.Spec.Volumes {
			if statefulSet.Spec.Template.Spec.Volumes[i].Name == apiTLSVolume {
				secretVolume = &statefulSet.Spec.Template.Spec.Volumes[i]
			}
		}
		require.NotNil(t, secretVolume)
		require.NotNil(t, secretVolume.Secret)
		assert.Equal(t, int32(0o440), *secretVolume.Secret.DefaultMode)
	})

	t.Run("block producer stages private key files", func(t *testing.T) {
		dn := bpNode()
		sts := BuildStatefulSet(dn, RenderOptions{Replicas: 1, MountKeys: true})
		var sourceVolume, keysVolume *corev1.Volume
		for i := range sts.Spec.Template.Spec.Volumes {
			volume := &sts.Spec.Template.Spec.Volumes[i]
			switch volume.Name {
			case "block-producer-keys-source":
				sourceVolume = volume
			case keysVolumeName:
				keysVolume = volume
			}
		}
		require.NotNil(t, sourceVolume, "expected an init-only Secret volume")
		require.NotNil(t, sourceVolume.Secret)
		assert.Equal(t, "pool-keys", sourceVolume.Secret.SecretName)
		require.NotNil(t, sourceVolume.Secret.DefaultMode)
		assert.Equal(t, int32(0o400), *sourceVolume.Secret.DefaultMode)
		require.NotNil(t, keysVolume, "expected a private keys volume")
		require.NotNil(t, keysVolume.EmptyDir)
		assert.Equal(t, corev1.StorageMediumMemory, keysVolume.EmptyDir.Medium)

		container := sts.Spec.Template.Spec.Containers[0]
		var destinationMounted bool
		for _, mount := range container.VolumeMounts {
			assert.NotEqual(
				t,
				"block-producer-keys-source",
				mount.Name,
				"the Dingo container must not see the projected Secret",
			)
			if mount.Name == keysVolumeName {
				destinationMounted = true
				assert.Equal(t, keysMountPath, mount.MountPath)
				assert.True(t, mount.ReadOnly)
			}
		}
		assert.True(t, destinationMounted)

		var keyInit *corev1.Container
		for i := range sts.Spec.Template.Spec.InitContainers {
			container := &sts.Spec.Template.Spec.InitContainers[i]
			if container.Name == "prepare-block-producer-keys" {
				keyInit = container
			}
		}
		require.NotNil(t, keyInit, "expected key preparation init container")
		assert.Equal(t, ImageRef(dn), keyInit.Image)
		var sourceMounted, destinationWritable bool
		for _, mount := range keyInit.VolumeMounts {
			switch mount.Name {
			case "block-producer-keys-source":
				sourceMounted = true
				assert.Equal(t, "/var/run/dingo-keys-source", mount.MountPath)
				assert.True(t, mount.ReadOnly)
			case keysVolumeName:
				destinationWritable = true
				assert.Equal(t, keysMountPath, mount.MountPath)
				assert.False(t, mount.ReadOnly)
			}
		}
		assert.True(t, sourceMounted)
		assert.True(t, destinationWritable)
	})

	t.Run(
		"key staging makes fsGroup-widened files private",
		func(t *testing.T) {
			dn := bpNode()
			sts := BuildStatefulSet(
				dn,
				RenderOptions{Replicas: 1, MountKeys: true},
			)
			var keyInit *corev1.Container
			for i := range sts.Spec.Template.Spec.InitContainers {
				container := &sts.Spec.Template.Spec.InitContainers[i]
				if container.Name == "prepare-block-producer-keys" {
					keyInit = container
				}
			}
			require.NotNil(
				t,
				keyInit,
				"expected key preparation init container",
			)
			require.Len(t, keyInit.Command, 3)

			sourceDir := filepath.Join(t.TempDir(), "source")
			destinationDir := filepath.Join(t.TempDir(), "destination")
			require.NoError(t, os.Mkdir(sourceDir, 0o700))
			require.NoError(t, os.Mkdir(destinationDir, 0o700))
			for _, name := range []string{"vrf.skey", "kes.skey", "opcert.cert"} {
				path := filepath.Join(sourceDir, name)
				require.NoError(
					t,
					os.WriteFile(path, []byte("secret-"+name), 0o600),
				)
				require.NoError(t, os.Chmod(path, 0o640))
			}

			command := exec.Command(keyInit.Command[0], keyInit.Command[1:]...)
			command.Env = append(
				os.Environ(),
				"DINGO_KEYS_SOURCE="+sourceDir,
				"DINGO_KEYS_DESTINATION="+destinationDir,
			)
			output, err := command.CombinedOutput()
			require.NoError(t, err, string(output))

			for _, name := range []string{"vrf.skey", "kes.skey", "opcert.cert"} {
				path := filepath.Join(destinationDir, name)
				contents, err := os.ReadFile(path)
				require.NoError(t, err)
				assert.Equal(t, "secret-"+name, string(contents))
				info, err := os.Stat(path)
				require.NoError(t, err)
				assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
			}
		},
	)

	t.Run("legacy image prepares keys as its own user", func(t *testing.T) {
		dn := bpNode()
		dn.Spec.Image.Tag = "0.69.0"
		sts := BuildStatefulSet(dn, RenderOptions{Replicas: 1, MountKeys: true})
		securityContext := sts.Spec.Template.Spec.SecurityContext
		require.NotNil(t, securityContext)
		require.NotNil(t, securityContext.RunAsUser)
		require.NotNil(t, securityContext.RunAsGroup)
		assert.Equal(t, int64(100), *securityContext.RunAsUser)
		assert.Equal(t, int64(101), *securityContext.RunAsGroup)

		var keyInit *corev1.Container
		for i := range sts.Spec.Template.Spec.InitContainers {
			container := &sts.Spec.Template.Spec.InitContainers[i]
			if container.Name == "prepare-block-producer-keys" {
				keyInit = container
			}
		}
		require.NotNil(t, keyInit)
		assert.Equal(t, "ghcr.io/blinklabs-io/dingo:0.69.0", keyInit.Image)
	})

	t.Run("keys checksum stamps a rollout annotation", func(t *testing.T) {
		dn := bpNode()
		anns := func(sum string) map[string]string {
			return BuildStatefulSet(dn, RenderOptions{
				Replicas: 1, MountKeys: true, KeysChecksum: sum,
			}).Spec.Template.Annotations
		}
		// No checksum -> no annotation (no spurious rollout).
		_, present := anns("")[KeysChecksumAnnotation]
		assert.False(t, present, "empty checksum must not set the annotation")
		// A checksum is propagated to the pod template so a key change rolls.
		assert.Equal(t, "abc123", anns("abc123")[KeysChecksumAnnotation])
		// A different checksum changes the template (triggers a new revision).
		assert.NotEqual(
			t,
			anns("abc123")[KeysChecksumAnnotation],
			anns("def456")[KeysChecksumAnnotation],
		)
	})

	t.Run("keys pool is recorded on the pod template", func(t *testing.T) {
		dn := bpNode()
		anns := func(pool string) map[string]string {
			return BuildStatefulSet(dn, RenderOptions{
				Replicas: 1, MountKeys: true, KeysChecksum: "abc123",
				KeysPool: pool,
			}).Spec.Template.Annotations
		}
		_, present := anns("")[KeysPoolAnnotation]
		assert.False(t, present, "empty pool must not set the annotation")
		assert.Equal(t, "beef", anns("beef")[KeysPoolAnnotation])
	})

	t.Run("nil block producer config omits key material", func(t *testing.T) {
		dn := bpNode()
		dn.Spec.BlockProducer = nil
		sts := BuildStatefulSet(
			dn,
			RenderOptions{Replicas: 1, MountKeys: true},
		)
		for _, volume := range sts.Spec.Template.Spec.Volumes {
			assert.NotEqual(t, "block-producer-keys-source", volume.Name)
			assert.NotEqual(t, keysVolumeName, volume.Name)
		}
		for _, container := range sts.Spec.Template.Spec.InitContainers {
			assert.NotEqual(t, "prepare-block-producer-keys", container.Name)
		}
		env := envMap(dn, RenderOptions{MountKeys: true})
		assert.NotContains(t, env, "CARDANO_BLOCK_PRODUCER")
	})

	t.Run("mithril init container present by default", func(t *testing.T) {
		sts := BuildStatefulSet(relayNode(), RenderOptions{Replicas: 1})
		assert.Equal(
			t,
			[]string{dataStickyInitName, ipcInitName, mithrilInitName},
			initContainerNames(sts.Spec.Template.Spec),
		)
	})

	t.Run("config ref mounts config bundle read-only", func(t *testing.T) {
		dn := relayNode()
		dn.Spec.ConfigRef = "devnet-config"
		sts := BuildStatefulSet(dn, RenderOptions{Replicas: 1})

		var vol *corev1.Volume
		for i := range sts.Spec.Template.Spec.Volumes {
			v := &sts.Spec.Template.Spec.Volumes[i]
			if v.Name == configBundleVolumeName {
				vol = v
			}
		}
		require.NotNil(t, vol, "expected cardano-config volume")
		require.NotNil(t, vol.ConfigMap)
		assert.Equal(t, "devnet-config", vol.ConfigMap.Name)

		container := sts.Spec.Template.Spec.Containers[0]
		var mount *corev1.VolumeMount
		for i := range container.VolumeMounts {
			m := &container.VolumeMounts[i]
			if m.Name == configBundleVolumeName {
				mount = m
			}
		}
		require.NotNil(t, mount, "expected cardano-config volume mount")
		assert.Equal(t, configBundleMountPath, mount.MountPath)
		assert.True(t, mount.ReadOnly)
	})

	t.Run("no config ref omits config bundle", func(t *testing.T) {
		sts := BuildStatefulSet(relayNode(), RenderOptions{Replicas: 1})
		for _, v := range sts.Spec.Template.Spec.Volumes {
			assert.NotEqual(t, configBundleVolumeName, v.Name)
		}
		container := sts.Spec.Template.Spec.Containers[0]
		for _, m := range container.VolumeMounts {
			assert.NotEqual(t, configBundleVolumeName, m.Name)
		}
	})

	t.Run("mithril init container gets the config bundle", func(t *testing.T) {
		dn := relayNode()
		dn.Spec.ConfigRef = "devnet-config"
		sts := BuildStatefulSet(dn, RenderOptions{Replicas: 1})
		ic := mithrilInitContainer(t, sts.Spec.Template.Spec)

		var cfg string
		for _, e := range ic.Env {
			if e.Name == "CARDANO_CONFIG" {
				cfg = e.Value
			}
		}
		assert.Equal(
			t,
			configBundleMountPath+"/"+configBundleFileName,
			cfg,
			"init container must point at the mounted config.json",
		)

		var mounted bool
		for _, m := range ic.VolumeMounts {
			if m.Name == configBundleVolumeName {
				mounted = true
				assert.Equal(t, configBundleMountPath, m.MountPath)
				assert.True(t, m.ReadOnly)
			}
		}
		assert.True(t, mounted, "init container must mount the config bundle")
	})

	t.Run(
		"init container omits config bundle without a ref",
		func(t *testing.T) {
			sts := BuildStatefulSet(relayNode(), RenderOptions{Replicas: 1})
			ic := mithrilInitContainer(t, sts.Spec.Template.Spec)
			for _, e := range ic.Env {
				assert.NotEqual(t, "CARDANO_CONFIG", e.Name)
			}
			for _, m := range ic.VolumeMounts {
				assert.NotEqual(t, configBundleVolumeName, m.Name)
			}
		},
	)

	t.Run("config checksum stamps a rollout annotation", func(t *testing.T) {
		dn := relayNode()
		anns := func(sum string) map[string]string {
			return BuildStatefulSet(dn, RenderOptions{
				Replicas: 1, ConfigChecksum: sum,
			}).Spec.Template.Annotations
		}
		// No checksum -> no annotation (no spurious rollout).
		_, present := anns("")[ConfigChecksumAnnotation]
		assert.False(t, present, "empty checksum must not set the annotation")
		// A checksum is propagated so a config-bundle change rolls the pod.
		assert.Equal(t, "cfg123", anns("cfg123")[ConfigChecksumAnnotation])
		assert.NotEqual(
			t,
			anns("cfg123")[ConfigChecksumAnnotation],
			anns("cfg456")[ConfigChecksumAnnotation],
		)
	})
}

// ruleForPort returns the single ingress rule that opens port, failing the test
// if there is not exactly one.
func ruleForPort(
	t *testing.T,
	policy *networkingv1.NetworkPolicy,
	port int,
) networkingv1.NetworkPolicyIngressRule {
	t.Helper()
	var found []networkingv1.NetworkPolicyIngressRule
	for _, rule := range policy.Spec.Ingress {
		for _, p := range rule.Ports {
			if p.Port != nil && p.Port.IntValue() == port {
				found = append(found, rule)
				break
			}
		}
	}
	require.Len(t, found, 1, "expected exactly one rule for port %d", port)
	return found[0]
}

// rulesForPort returns every ingress rule that opens port.
func rulesForPort(
	policy *networkingv1.NetworkPolicy,
	port int,
) []networkingv1.NetworkPolicyIngressRule {
	var found []networkingv1.NetworkPolicyIngressRule
	for _, rule := range policy.Spec.Ingress {
		for _, p := range rule.Ports {
			if p.Port != nil && p.Port.IntValue() == port {
				found = append(found, rule)
				break
			}
		}
	}
	return found
}

func TestBuildNetworkPolicy(t *testing.T) {
	t.Run(
		"relay metrics require labelled clients and peers retain node-to-node access",
		func(t *testing.T) {
			policy := BuildNetworkPolicy(relayNode())
			require.Len(t, policy.Spec.Ingress, 2)
			relayRules := rulesForPort(policy, portRelay)
			require.Len(t, relayRules, 1)
			assert.Empty(
				t,
				relayRules[0].From,
				"relay peer traffic remains available",
			)
			metrics := ruleForPort(t, policy, portMetrics)
			require.Len(t, metrics.From, 2)
			want := map[string]string{MetricsAccessLabel: "allowed"}
			assert.Equal(t, want, metrics.From[0].PodSelector.MatchLabels)
			assert.Equal(t, want, metrics.From[1].PodSelector.MatchLabels)
			assert.Equal(t, want, metrics.From[1].NamespaceSelector.MatchLabels)
		},
	)
	t.Run(
		"a plain block producer only allows labelled metrics clients",
		func(t *testing.T) {
			policy := BuildNetworkPolicy(bpNode())
			require.Len(t, policy.Spec.Ingress, 1)
			assert.Empty(t, rulesForPort(policy, portRelay))
			assert.Empty(t, rulesForPort(policy, PortNodeToClient))
			metrics := ruleForPort(t, policy, portMetrics)
			require.Len(t, metrics.From, 2)
			want := map[string]string{MetricsAccessLabel: "allowed"}
			require.NotNil(t, metrics.From[0].PodSelector)
			assert.Equal(t, want, metrics.From[0].PodSelector.MatchLabels)
			assert.Nil(t, metrics.From[0].NamespaceSelector)
			require.NotNil(t, metrics.From[1].PodSelector)
			require.NotNil(t, metrics.From[1].NamespaceSelector)
			assert.Equal(t, want, metrics.From[1].PodSelector.MatchLabels)
			assert.Equal(t, want, metrics.From[1].NamespaceSelector.MatchLabels)
		},
	)

	t.Run(
		"with relay refs allows the node-to-node port from selected relays",
		func(t *testing.T) {
			dn := bpNode()
			dn.Spec.Topology.RelayRefs = []string{"relay-a", "relay-b"}
			policy := BuildNetworkPolicy(dn)
			require.Len(t, policy.Spec.Ingress, 2)
			require.Len(t, policy.Spec.Ingress[0].From, 1)
			require.NotNil(t, policy.Spec.Ingress[0].From[0].PodSelector)
			require.Len(
				t,
				policy.Spec.Ingress[0].From[0].PodSelector.MatchExpressions,
				1,
			)
			assert.ElementsMatch(
				t,
				[]string{"relay-a", "relay-b"},
				policy.Spec.Ingress[0].From[0].PodSelector.
					MatchExpressions[0].Values,
			)
		},
	)
	t.Run(
		"block producer relay ingress augments relay refs",
		func(t *testing.T) {
			dn := bpNode()
			dn.Spec.Topology.RelayRefs = []string{"relay-a"}
			dn.Spec.RelayService.IngressFrom = []networkingv1.NetworkPolicyPeer{
				{
					NamespaceSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"relay-zone": "edge"},
					},
					PodSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"app": "relay"},
					},
				},
			}

			policy := BuildNetworkPolicy(dn)
			relay := ruleForPort(t, policy, portRelay)
			require.Len(t, relay.From, 2)
			assert.Equal(
				t,
				[]string{"relay-a"},
				relay.From[0].PodSelector.MatchExpressions[0].Values,
			)
			assert.Equal(
				t,
				map[string]string{"relay-zone": "edge"},
				relay.From[1].NamespaceSelector.MatchLabels,
			)
			assert.Equal(
				t,
				map[string]string{"app": "relay"},
				relay.From[1].PodSelector.MatchLabels,
			)

			dn.Spec.RelayService.IngressFrom[0].PodSelector.
				MatchLabels["app"] = "changed"
			assert.Equal(
				t,
				"relay",
				relay.From[1].PodSelector.MatchLabels["app"],
				"the rendered policy must not alias the DingoNode spec",
			)
		},
	)
	t.Run(
		"block producer relay ingress works without relay refs",
		func(t *testing.T) {
			dn := bpNode()
			dn.Spec.RelayService.IngressFrom = []networkingv1.NetworkPolicyPeer{
				{IPBlock: &networkingv1.IPBlock{CIDR: "192.0.2.0/24"}},
			}

			relay := ruleForPort(t, BuildNetworkPolicy(dn), portRelay)
			require.Len(t, relay.From, 1)
			require.NotNil(t, relay.From[0].IPBlock)
			assert.Equal(t, "192.0.2.0/24", relay.From[0].IPBlock.CIDR)
		},
	)
	t.Run("relay ingress can restrict a relay", func(t *testing.T) {
		dn := relayNode()
		dn.Spec.RelayService.IngressFrom = []networkingv1.NetworkPolicyPeer{
			{PodSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": "peer"},
			}},
		}

		relay := ruleForPort(t, BuildNetworkPolicy(dn), portRelay)
		require.Len(t, relay.From, 1)
		assert.Equal(
			t,
			map[string]string{"app": "peer"},
			relay.From[0].PodSelector.MatchLabels,
		)
	})

	// Peering is a node-to-node relationship and must not carry node-to-client
	// with it. This rule used to hand relays port 3002 alongside 3001, which was
	// invisible only because Dingo binds NtC to loopback: any pod carrying this
	// node's NodeLabel value would have got LSQ/tx-submission/mempool access to a
	// forging node the moment the listener was enabled, with no NtC grant.
	t.Run("relay peers never get node-to-client", func(t *testing.T) {
		for _, enabled := range []bool{false, true} {
			dn := bpNode()
			dn.Spec.Topology.RelayRefs = []string{"relay-a"}
			dn.Spec.BlockProducer.NodeToClient.Enabled = enabled
			policy := BuildNetworkPolicy(dn)

			relayRules := rulesForPort(policy, portRelay)
			require.Len(t, relayRules, 1)
			for _, p := range relayRules[0].Ports {
				require.NotNil(t, p.Port)
				assert.NotEqual(
					t,
					PortNodeToClient,
					p.Port.IntValue(),
					"the relay-peer rule must not open node-to-client "+
						"(nodeToClient.enabled=%v)",
					enabled,
				)
			}
			// Any rule that does open 3002 must be the label-gated one.
			for _, rule := range rulesForPort(policy, PortNodeToClient) {
				require.Len(t, rule.From, 2)
				for _, peer := range rule.From {
					require.NotNil(t, peer.PodSelector)
					assert.Equal(
						t,
						NodeToClientAccessAllowed,
						peer.PodSelector.MatchLabels[NodeToClientAccessLabel],
					)
				}
			}
		}
	})

	// The node-to-client port is the one that carries ledger queries,
	// transaction submission and mempool inspection, so who may reach it is the
	// load-bearing property of this policy. It must never be open to a whole
	// namespace: every peer has to name the label explicitly,
	// and a cross-namespace peer has to satisfy the pod *and* the namespace
	// selector.
	t.Run("node-to-client requires an explicit label", func(t *testing.T) {
		for _, refs := range [][]string{nil, {"relay-a"}} {
			dn := bpNode()
			dn.Spec.Topology.RelayRefs = refs
			dn.Spec.BlockProducer.NodeToClient.Enabled = true
			policy := BuildNetworkPolicy(dn)

			ntcRules := rulesForPort(policy, PortNodeToClient)
			require.Len(
				t,
				ntcRules,
				1,
				"expected exactly one NtC rule with relayRefs=%v",
				refs,
			)
			ntc := ntcRules[0]
			require.Len(t, ntc.From, 2)
			want := map[string]string{
				NodeToClientAccessLabel: NodeToClientAccessAllowed,
			}
			// Same namespace: the pod label alone.
			require.NotNil(t, ntc.From[0].PodSelector)
			assert.Equal(t, want, ntc.From[0].PodSelector.MatchLabels)
			assert.Nil(t, ntc.From[0].NamespaceSelector)
			// Cross namespace: pod *and* namespace must both be labelled. An
			// empty namespaceSelector here would silently mean "any namespace".
			require.NotNil(t, ntc.From[1].PodSelector)
			require.NotNil(t, ntc.From[1].NamespaceSelector)
			assert.Equal(t, want, ntc.From[1].PodSelector.MatchLabels)
			assert.Equal(t, want, ntc.From[1].NamespaceSelector.MatchLabels)
		}
	})

	// The policy and the listener must not disagree in the direction that grants
	// access: a hand-set CARDANO_PRIVATE_BIND_ADDR with the spec field off would
	// otherwise expose the port to labelled peers that the operator itself never
	// queries.
	t.Run("no node-to-client rule while disabled", func(t *testing.T) {
		dn := bpNode()
		dn.Spec.Topology.RelayRefs = []string{"relay-a"}
		assert.False(t, dn.Spec.BlockProducer.NodeToClient.Enabled)
		assert.Empty(
			t,
			rulesForPort(BuildNetworkPolicy(dn), PortNodeToClient),
		)
	})
}

func TestImageRef(t *testing.T) {
	dn := relayNode()
	assert.Equal(t, "ghcr.io/blinklabs-io/dingo:"+DefaultDingoTag, ImageRef(dn))
	dn.Spec.Image.Repository = "example/dingo"
	dn.Spec.Image.Tag = "1.2.3"
	assert.Equal(t, "example/dingo:1.2.3", ImageRef(dn))
	dn.Spec.Image.Digest = "sha256:" + strings.Repeat("a", 64)
	sts := BuildStatefulSet(dn, RenderOptions{Replicas: 1})
	for _, container := range append(
		sts.Spec.Template.Spec.Containers,
		sts.Spec.Template.Spec.InitContainers...,
	) {
		assert.Equal(t, "example/dingo@"+dn.Spec.Image.Digest, container.Image)
	}
}

func TestStatefulSetSecurityProfile(t *testing.T) {
	for _, dn := range []*dingov1alpha1.DingoNode{relayNode(), bpNode()} {
		t.Run(dn.Name, func(t *testing.T) {
			sts := BuildStatefulSet(dn, RenderOptions{
				Replicas: 1, MountKeys: IsBlockProducer(dn),
			})
			pod := sts.Spec.Template.Spec
			require.NotNil(t, pod.AutomountServiceAccountToken)
			assert.False(t, *pod.AutomountServiceAccountToken)
			vols := map[string]corev1.Volume{}
			for _, volume := range pod.Volumes {
				vols[volume.Name] = volume
			}
			for _, container := range append(
				pod.Containers, pod.InitContainers...,
			) {
				// TestDataVolumeStickyInitContainer checks its profile.
				if container.Name == dataStickyInitName {
					continue
				}
				security := container.SecurityContext
				require.NotNil(t, security)
				require.NotNil(t, security.ReadOnlyRootFilesystem)
				assert.True(t, *security.ReadOnlyRootFilesystem)
				require.NotNil(t, security.RunAsNonRoot)
				assert.True(t, *security.RunAsNonRoot)
				require.NotNil(t, security.AllowPrivilegeEscalation)
				assert.False(t, *security.AllowPrivilegeEscalation)
				assert.Equal(t, []corev1.Capability{"ALL"},
					security.Capabilities.Drop)
				mounts := map[string]corev1.VolumeMount{}
				for _, mount := range container.VolumeMounts {
					mounts[mount.MountPath] = mount
				}
				if container.Name != keysInitName {
					require.Contains(t, mounts, "/tmp")
					assert.False(t, mounts["/tmp"].ReadOnly)
					require.NotNil(t, vols[mounts["/tmp"].Name].EmptyDir)
				}
				if container.Name == containerName {
					require.Contains(t, mounts, "/ipc")
					assert.False(t, mounts["/ipc"].ReadOnly)
					require.NotNil(t, vols[mounts["/ipc"].Name].EmptyDir)
				}
			}
		})
	}
}

func TestSupportsHealthProbes(t *testing.T) {
	for _, tc := range []struct {
		name              string
		repo              string
		tag               string
		digest            string
		capabilityVersion string
		wants             bool
	}{
		{name: "default tag", wants: true},
		{name: "first release with the listener", tag: "0.70.13", wants: true},
		{name: "v prefix", tag: "v0.70.13", wants: true},
		{name: "one patch below", tag: "0.70.12"},
		{name: "older minor", tag: "0.69.9"},
		{name: "later minor", tag: "0.71.0", wants: true},
		{name: "major above zero", tag: "1.0.0", wants: true},
		{name: "pre-release at boundary", tag: "0.70.13-rc1", wants: true},
		{name: "pre-release below boundary", tag: "0.70.12-rc1"},
		{name: "branch tag", tag: "main"},
		{name: "latest", tag: "latest"},
		{name: "two parts", tag: "0.75"},
		{name: "digest", tag: "sha256:0123456789abcdef"},
		{name: "non-numeric", tag: "a.b.c"},
		{name: "negative part", tag: "0.-70.13"},
		{
			name:  "canonical repository spelled out",
			repo:  "ghcr.io/blinklabs-io/dingo",
			tag:   "0.75.0",
			wants: true,
		},
		{name: "custom repository", repo: "example/dingo", tag: "0.75.0"},
		{
			name:   "legacy digest keeps tag inference",
			tag:    "0.70.13",
			digest: "sha256:" + strings.Repeat("a", 64),
			wants:  true,
		},
		{
			name:              "digest capability version overrides tag",
			tag:               "0.70.13",
			digest:            "sha256:" + strings.Repeat("a", 64),
			capabilityVersion: "0.70.12",
		},
		{
			name:              "digest capability version enables listener",
			tag:               "0.70.12",
			digest:            "sha256:" + strings.Repeat("a", 64),
			capabilityVersion: "0.70.13",
			wants:             true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dn := relayNode()
			dn.Spec.Image.Repository = tc.repo
			dn.Spec.Image.Tag = tc.tag
			dn.Spec.Image.Digest = tc.digest
			dn.Spec.Image.CapabilityVersion = tc.capabilityVersion
			assert.Equal(t, tc.wants, supportsHealthProbes(dn))
		})
	}
}

func TestHealthProbeSelection(t *testing.T) {
	healthPort := func(ports []corev1.ContainerPort) bool {
		for _, p := range ports {
			if p.Name == "health" && p.ContainerPort == portHealth {
				return true
			}
		}
		return false
	}

	t.Run("health listener", func(t *testing.T) {
		dn := relayNode()
		dn.Spec.Image.Tag = "0.70.13"

		for name, probe := range map[string]*corev1.Probe{
			"startup":  startupProbe(dn),
			"liveness": livenessProbe(dn),
		} {
			require.NotNil(t, probe.HTTPGet, name)
			assert.Equal(t, "/healthz", probe.HTTPGet.Path, name)
			assert.EqualValues(t, portHealth, probe.HTTPGet.Port.IntVal, name)
			assert.Nil(t, probe.TCPSocket, name)
		}
		ready := readinessProbe(dn)
		require.NotNil(t, ready.HTTPGet)
		assert.Equal(t, "/readyz", ready.HTTPGet.Path)
		assert.EqualValues(t, portHealth, ready.HTTPGet.Port.IntVal)
		assert.True(t, healthPort(containerPorts(dn)),
			"the health port must be exposed when the probes target it")
	})

	t.Run("tcp fallback", func(t *testing.T) {
		for _, set := range []func(*dingov1alpha1.DingoNode){
			func(dn *dingov1alpha1.DingoNode) { dn.Spec.Image.Tag = "0.70.12" },
			func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.Image.Repository = "example/dingo"
			},
		} {
			dn := relayNode()
			set(dn)

			for name, tc := range map[string]struct {
				probe *corev1.Probe
				port  int32
			}{
				"startup":   {startupProbe(dn), portMetrics},
				"liveness":  {livenessProbe(dn), portMetrics},
				"readiness": {readinessProbe(dn), portRelay},
			} {
				require.NotNil(t, tc.probe.TCPSocket, name)
				assert.EqualValues(
					t,
					tc.port,
					tc.probe.TCPSocket.Port.IntVal,
					name,
				)
				assert.Nil(t, tc.probe.HTTPGet, name)
			}
			assert.False(t, healthPort(containerPorts(dn)),
				"images without the listener must not advertise its port")
		}
	})
}

// TestDefaultDingoTagFloor guards the one property of DefaultDingoTag that is a
// correctness constraint rather than a preference: Dingo releases before 0.68.0
// permanently brick their data volume if the pod is rolled mid-genesis-write
// (dingo #2959, fixed in 0.68.0 by #2975). A DingoNode that omits
// spec.image.tag gets this value, and every rotation, config-bundle change and
// reschedule rolls the pod — so drifting back below the fix would hand block
// producers a default that can be bricked on first boot.
//
// TestImageRef above interpolates the const symbolically and so passes for any
// value, and the e2e suite always sets spec.image explicitly, so without this
// test nothing would catch such a drift.
func TestDefaultDingoTagFloor(t *testing.T) {
	const (
		floorMinor = 68
		floorText  = "0.68.0"
	)

	parts := strings.Split(DefaultDingoTag, ".")
	require.Len(t, parts, 3, "DefaultDingoTag %q is not major.minor.patch",
		DefaultDingoTag)

	major, err := strconv.Atoi(parts[0])
	require.NoError(t, err, "major version in %q", DefaultDingoTag)
	minor, err := strconv.Atoi(parts[1])
	require.NoError(t, err, "minor version in %q", DefaultDingoTag)

	// Dingo is pre-1.0; a future 1.x is unambiguously past the fix.
	if major > 0 {
		return
	}
	assert.GreaterOrEqual(t, minor, floorMinor,
		"DefaultDingoTag %q predates the genesis-restart fix in %s; see dingo "+
			"#2959 before lowering it",
		DefaultDingoTag, floorText)
}

func TestTerminationGracePeriod(t *testing.T) {
	t.Run("default exceeds Kubernetes' own 30s", func(t *testing.T) {
		sts := BuildStatefulSet(relayNode(), RenderOptions{Replicas: 1})
		require.NotNil(t, sts.Spec.Template.Spec.TerminationGracePeriodSeconds)
		grace := *sts.Spec.Template.Spec.TerminationGracePeriodSeconds
		assert.Equal(t, DefaultTerminationGracePeriodSeconds, grace)
		// The whole point of the default: on Kubernetes' 30s, kubelet would
		// SIGKILL exactly as Dingo's own 30s shutdown budget expired.
		assert.Greater(t, grace, int64(30))
	})

	t.Run("spec value is honoured", func(t *testing.T) {
		dn := relayNode()
		dn.Spec.TerminationGracePeriodSeconds = new(int64(120))
		sts := BuildStatefulSet(dn, RenderOptions{Replicas: 1})
		require.NotNil(t, sts.Spec.Template.Spec.TerminationGracePeriodSeconds)
		assert.Equal(
			t,
			int64(120),
			*sts.Spec.Template.Spec.TerminationGracePeriodSeconds,
		)
	})
}

// TestDingoShutdownTimeoutStaysInsideGracePeriod is the invariant that makes the
// grace period worth setting: Dingo must stop on its own terms before kubelet
// kills it. A timeout equal to or above the grace period buys nothing, because
// the SIGKILL lands first.
func TestDingoShutdownTimeoutStaysInsideGracePeriod(t *testing.T) {
	for _, grace := range []int64{0, 15, 60, 120, 3600} {
		t.Run(strconv.FormatInt(grace, 10), func(t *testing.T) {
			dn := relayNode()
			if grace > 0 {
				dn.Spec.TerminationGracePeriodSeconds = new(grace)
			}
			effective := terminationGracePeriod(dn)
			timeout := dingoShutdownTimeout(dn, RenderOptions{})

			assert.Positive(t, timeout, "timeout must be usable")
			assert.Less(
				t,
				int64(timeout.Seconds()),
				effective,
				"Dingo's deadline must fall strictly inside the grace period",
			)

			// And it must actually reach the container, under the CARDANO_
			// prefix Dingo reads for this field.
			env := envMap(dn, RenderOptions{})
			assert.Equal(t, timeout.String(), env["CARDANO_SHUTDOWN_TIMEOUT"])
		})
	}
}

func TestShutdownTimeoutIsOverridable(t *testing.T) {
	dn := relayNode()
	dn.Spec.Environment = map[string]string{
		"CARDANO_SHUTDOWN_TIMEOUT": "5m",
	}
	env := envMap(dn, RenderOptions{})
	assert.Equal(t, "5m", env["CARDANO_SHUTDOWN_TIMEOUT"])
}

func TestBuildEnvTracing(t *testing.T) {
	t.Run("disabled emits nothing", func(t *testing.T) {
		dn := relayNode()
		dn.Spec.Tracing = dingov1alpha1.TracingSpec{
			Endpoint: "http://collector:4318",
		}
		env := envMap(dn, RenderOptions{})
		for name := range env {
			assert.NotContains(t, name, "DINGO_TRACING")
		}
	})

	t.Run("enabled defaults the service name to the node", func(t *testing.T) {
		dn := relayNode()
		dn.Spec.Tracing.Enabled = true
		env := envMap(dn, RenderOptions{})
		assert.Equal(t, "true", env["DINGO_TRACING_ENABLED"])
		assert.Equal(t, "relay", env["DINGO_TRACING_SERVICE_NAME"])
		assert.NotContains(t, env, "DINGO_TRACING_ENDPOINT")
		assert.NotContains(t, env, "DINGO_TRACING_SAMPLE_RATIO")
	})

	t.Run("explicit settings pass through", func(t *testing.T) {
		dn := relayNode()
		dn.Spec.Tracing = dingov1alpha1.TracingSpec{
			Enabled:     true,
			Endpoint:    "http://otel.observability:4318",
			ServiceName: "mainnet-relay",
			SampleRatio: "0.25",
		}
		env := envMap(dn, RenderOptions{})
		assert.Equal(t, "http://otel.observability:4318",
			env["DINGO_TRACING_ENDPOINT"])
		assert.Equal(t, "mainnet-relay", env["DINGO_TRACING_SERVICE_NAME"])
		assert.Equal(t, "0.25", env["DINGO_TRACING_SAMPLE_RATIO"])
	})

	t.Run("spec.environment still overrides", func(t *testing.T) {
		dn := relayNode()
		dn.Spec.Tracing.Enabled = true
		dn.Spec.Environment = map[string]string{
			"DINGO_TRACING_SERVICE_NAME": "custom",
		}
		env := envMap(dn, RenderOptions{})
		assert.Equal(t, "custom", env["DINGO_TRACING_SERVICE_NAME"])
	})
}

func TestBuildEnvLogging(t *testing.T) {
	env := envMap(relayNode(), RenderOptions{})
	assert.NotContains(t, env, "DINGO_LOGGING_LEVEL")
	assert.NotContains(t, env, "DINGO_LOGGING_FORMAT")

	dn := relayNode()
	dn.Spec.Logging = dingov1alpha1.LoggingSpec{
		Level:  dingov1alpha1.LogLevel("debug"),
		Format: dingov1alpha1.LogFormat("json"),
	}
	env = envMap(dn, RenderOptions{})
	assert.Equal(t, "debug", env["DINGO_LOGGING_LEVEL"])
	assert.Equal(t, "json", env["DINGO_LOGGING_FORMAT"])
}

func TestSupportsTracing(t *testing.T) {
	for _, tc := range []struct {
		name              string
		repo              string
		tag               string
		digest            string
		capabilityVersion string
		wants             bool
	}{
		{name: "default tag has the options", wants: true},
		{name: "first release with the options", tag: "0.82.0", wants: true},
		{name: "v prefix", tag: "v0.82.0", wants: true},
		{name: "one minor below", tag: "0.81.9"},
		{name: "later", tag: "0.85.0", wants: true},
		{name: "major above zero", tag: "1.0.0", wants: true},
		{name: "unparseable tag is trusted", tag: "main", wants: true},
		{name: "custom repository is trusted", repo: "example/dingo", wants: true},
		{
			name:   "legacy digest keeps tag inference",
			tag:    "0.82.0",
			digest: "sha256:" + strings.Repeat("a", 64),
			wants:  true,
		},
		{
			name:              "digest capability version overrides tag",
			tag:               "0.82.0",
			digest:            "sha256:" + strings.Repeat("a", 64),
			capabilityVersion: "0.81.9",
		},
		{
			name:              "digest capability version enables tracing",
			tag:               "0.81.9",
			digest:            "sha256:" + strings.Repeat("a", 64),
			capabilityVersion: "0.82.0",
			wants:             true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dn := relayNode()
			dn.Spec.Image.Repository = tc.repo
			dn.Spec.Image.Tag = tc.tag
			dn.Spec.Image.Digest = tc.digest
			dn.Spec.Image.CapabilityVersion = tc.capabilityVersion
			assert.Equal(t, tc.wants, SupportsTracing(dn))
		})
	}
}

func TestDataVolumeNaming(t *testing.T) {
	t.Parallel()
	dataMount := corev1.VolumeMount{Name: "dingo-data", MountPath: "/data"}
	sts := BuildStatefulSet(relayNode(), RenderOptions{Replicas: 1})
	require.Len(t, sts.Spec.VolumeClaimTemplates, 1)
	assert.Equal(t, "dingo-data", sts.Spec.VolumeClaimTemplates[0].Name)
	pod := sts.Spec.Template.Spec
	require.NotEmpty(t, pod.InitContainers)
	assert.Contains(t, pod.Containers[0].VolumeMounts, dataMount)
	for _, c := range pod.InitContainers {
		if c.Name == mithrilInitName {
			assert.Contains(t, c.VolumeMounts, dataMount)
		}
	}

	legacy := BuildStatefulSet(
		relayNode(),
		RenderOptions{Replicas: 1, DataVolumeName: "data"},
	)
	assert.Equal(t, "data", legacy.Spec.VolumeClaimTemplates[0].Name)
	legacyMount := corev1.VolumeMount{Name: "data", MountPath: "/data"}
	assert.Contains(
		t,
		legacy.Spec.Template.Spec.Containers[0].VolumeMounts,
		legacyMount,
	)
}

// The staging script accepts the dingo Helm chart's node.cert and always
// presents the certificate to Dingo as /keys/opcert.cert.
func TestKeyPreparationStagesNodeCertAsOpcert(t *testing.T) {
	t.Parallel()
	sts := BuildStatefulSet(
		bpNode(),
		RenderOptions{Replicas: 1, MountKeys: true},
	)
	var script []string
	for _, c := range sts.Spec.Template.Spec.InitContainers {
		if c.Name == "prepare-block-producer-keys" {
			script = c.Command
		}
	}
	require.Len(t, script, 3)
	assert.Equal(
		t,
		"/keys/opcert.cert",
		envMap(bpNode(), RenderOptions{MountKeys: true})["CARDANO_SHELLEY_OPERATIONAL_CERTIFICATE"],
	)

	for _, tc := range []struct {
		name    string
		files   map[string]string
		want    string
		wantErr bool
	}{
		{"node.cert only", map[string]string{"node.cert": "chart-cert"}, "chart-cert", false},
		{"opcert.cert only", map[string]string{"opcert.cert": "op-cert"}, "op-cert", false},
		{"both", map[string]string{"opcert.cert": "same", "node.cert": "same"}, "same", false},
		{"empty opcert.cert", map[string]string{"opcert.cert": "", "node.cert": "chart-cert"}, "chart-cert", false},
		{"neither", map[string]string{}, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			src, dst := t.TempDir(), t.TempDir()
			files := map[string]string{"vrf.skey": "vrf", "kes.skey": "kes"}
			for k, v := range tc.files {
				files[k] = v
			}
			for name, body := range files {
				require.NoError(
					t,
					os.WriteFile(filepath.Join(src, name), []byte(body), 0o600),
				)
			}
			cmd := exec.Command(script[0], script[1:]...)
			cmd.Env = append(
				os.Environ(),
				"DINGO_KEYS_SOURCE="+src,
				"DINGO_KEYS_DESTINATION="+dst,
			)
			out, err := cmd.CombinedOutput()
			if tc.wantErr {
				require.Error(t, err, string(out))
				return
			}
			require.NoError(t, err, string(out))
			got, err := os.ReadFile(filepath.Join(dst, "opcert.cert"))
			require.NoError(t, err)
			assert.Equal(t, tc.want, string(got))
			assert.NoFileExists(t, filepath.Join(dst, "node.cert"))
			info, err := os.Stat(filepath.Join(dst, "opcert.cert"))
			require.NoError(t, err)
			assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
		})
	}
}

// The staging script accepts the dingo Helm chart's bls.skey and always
// presents the vote key to Dingo as /keys/vote.skey.
func TestKeyPreparationStagesBLSKeyAsVoteKey(t *testing.T) {
	t.Parallel()
	sts := BuildStatefulSet(
		bpNode(),
		RenderOptions{Replicas: 1, MountKeys: true},
	)
	var script []string
	for _, c := range sts.Spec.Template.Spec.InitContainers {
		if c.Name == "prepare-block-producer-keys" {
			script = c.Command
		}
	}
	require.Len(t, script, 3)

	for _, tc := range []struct {
		name  string
		files map[string]string
		want  string
	}{
		{"bls.skey only", map[string]string{"bls.skey": "chart-key"}, "chart-key"},
		{"vote.skey only", map[string]string{"vote.skey": "vote-key"}, "vote-key"},
		{"both", map[string]string{"vote.skey": "same", "bls.skey": "same"}, "same"},
		{"neither", map[string]string{}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			src, dst := t.TempDir(), t.TempDir()
			files := map[string]string{
				"vrf.skey": "vrf", "kes.skey": "kes", "opcert.cert": "cert",
			}
			for k, v := range tc.files {
				files[k] = v
			}
			for name, body := range files {
				require.NoError(
					t,
					os.WriteFile(filepath.Join(src, name), []byte(body), 0o600),
				)
			}
			cmd := exec.Command(script[0], script[1:]...)
			cmd.Env = append(
				os.Environ(),
				"DINGO_KEYS_SOURCE="+src,
				"DINGO_KEYS_DESTINATION="+dst,
			)
			out, err := cmd.CombinedOutput()
			require.NoError(t, err, string(out))
			assert.NoFileExists(t, filepath.Join(dst, "bls.skey"))
			if tc.want == "" {
				assert.NoFileExists(t, filepath.Join(dst, "vote.skey"))
				return
			}
			got, err := os.ReadFile(filepath.Join(dst, "vote.skey"))
			require.NoError(t, err)
			assert.Equal(t, tc.want, string(got))
			info, err := os.Stat(filepath.Join(dst, "vote.skey"))
			require.NoError(t, err)
			assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
		})
	}
}

func TestBuildStatefulSetSetsExplicitZeroPartition(t *testing.T) {
	dn := &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: "relay", Namespace: "ns"},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleRelay,
			Network: "preview",
		},
	}

	sts := BuildStatefulSet(dn, RenderOptions{Replicas: 2})

	require.NotNil(t, sts.Spec.UpdateStrategy.RollingUpdate,
		"a nil RollingUpdate is not defaulted and recreates pods from the old revision")
	require.NotNil(t, sts.Spec.UpdateStrategy.RollingUpdate.Partition)
	assert.Equal(t, int32(0), *sts.Spec.UpdateStrategy.RollingUpdate.Partition)
}

func TestNodeToClientOptIn(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		node   func() *dingov1alpha1.DingoNode
		listen bool
	}{
		{"relay default", relayNode, false},
		{"relay opt-in", func() *dingov1alpha1.DingoNode {
			dn := relayNode()
			dn.Spec.NodeToClient.Enabled = true
			return dn
		}, true},
		{"block producer default", bpNode, false},
		{"block producer legacy field", func() *dingov1alpha1.DingoNode {
			dn := bpNode()
			dn.Spec.BlockProducer.NodeToClient.Enabled = true
			return dn
		}, true},
		{"block producer top-level field", func() *dingov1alpha1.DingoNode {
			dn := bpNode()
			dn.Spec.NodeToClient.Enabled = true
			return dn
		}, true},
		{"block producer both fields", func() *dingov1alpha1.DingoNode {
			dn := bpNode()
			dn.Spec.NodeToClient.Enabled = true
			dn.Spec.BlockProducer.NodeToClient.Enabled = true
			return dn
		}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dn := tt.node()
			env := envMap(dn, RenderOptions{})
			rules := rulesForPort(BuildNetworkPolicy(dn), PortNodeToClient)
			assert.Equal(t, tt.listen, NodeToClientEnabled(dn))
			if !tt.listen {
				assert.NotContains(t, env, "CARDANO_PRIVATE_BIND_ADDR")
				assert.Empty(t, rules)
				return
			}
			assert.Equal(t, "0.0.0.0", env["CARDANO_PRIVATE_BIND_ADDR"])
			require.Len(t, rules, 1)
			want := map[string]string{
				NodeToClientAccessLabel: NodeToClientAccessAllowed,
			}
			require.Len(t, rules[0].From, 2)
			assert.Equal(t, want, rules[0].From[0].PodSelector.MatchLabels)
			assert.Nil(t, rules[0].From[0].NamespaceSelector)
			assert.Equal(t, want, rules[0].From[1].PodSelector.MatchLabels)
			assert.Equal(t, want, rules[0].From[1].NamespaceSelector.MatchLabels)
		})
	}
}

func TestRelayNodeToClientService(t *testing.T) {
	t.Parallel()

	dn := relayNode()
	dn.Spec.NodeToClient.Enabled = true
	var found bool
	for _, p := range BuildPrivateService(dn).Spec.Ports {
		if p.Port == PortNodeToClient {
			found = true
		}
	}
	assert.True(t, found, "private Service must expose node-to-client")
}
