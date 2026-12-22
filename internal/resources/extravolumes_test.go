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

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

func secretVolume(name, secret string) corev1.Volume {
	return corev1.Volume{
		Name: name,
		VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{SecretName: secret},
		},
	}
}

func emptyDirVolume(name string) corev1.Volume {
	return corev1.Volume{
		Name: name,
		VolumeSource: corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{},
		},
	}
}

func hostPathVolume(name string) corev1.Volume {
	return corev1.Volume{
		Name: name,
		VolumeSource: corev1.VolumeSource{
			HostPath: &corev1.HostPathVolumeSource{Path: "/"},
		},
	}
}

func projectedVolume(name string, p corev1.VolumeProjection) corev1.Volume {
	return corev1.Volume{
		Name: name,
		VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{p},
			},
		},
	}
}

func mountOf(name, path string) corev1.VolumeMount {
	return corev1.VolumeMount{Name: name, MountPath: path, ReadOnly: true}
}

// fullBPNode is a block producer that sets every Secret the operator keeps
// from the node container.
func fullBPNode() *dingov1alpha1.DingoNode {
	dn := bpNode()
	bp := dn.Spec.BlockProducer
	bp.Rotation.ColdSigner = dingov1alpha1.ColdSignerSpec{
		SecretRef:     "cold-key",
		MTLSSecretRef: "bursa-client",
	}
	bp.SigningAgent = &dingov1alpha1.SigningAgentSpec{
		Address:                    "kes-agent.signing:7000",
		ClientCertSecretRef:        "agent-client",
		ControlClientCertSecretRef: "agent-control",
	}
	bp.Pools = []dingov1alpha1.BlockProducerPool{{
		PoolID: poolA,
		Keys:   dingov1alpha1.KeysSpec{SecretRef: "keys-a"},
	}}
	return dn
}

func TestSpecVolumesRenderOnTheNodeContainer(t *testing.T) {
	t.Parallel()
	dn := bpNode()
	dn.Spec.BlockProducer.Rotation.ReloadInPlace = true
	dn.Spec.Volumes = []corev1.Volume{
		secretVolume("blockfrost-tls", "blockfrost-tls"),
		projectedVolume("gcp-token", corev1.VolumeProjection{
			ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
				Audience: "sts.googleapis.com",
				Path:     "token",
			},
		}),
	}
	dn.Spec.VolumeMounts = []corev1.VolumeMount{
		mountOf("blockfrost-tls", "/var/run/blockfrost-tls"),
		mountOf("gcp-token", "/var/run/secrets/tokens"),
	}
	spec := renderPod(dn, RenderOptions{MountKeys: true})

	// Volumes follow the operator's, in spec order.
	n := len(spec.Volumes)
	require.GreaterOrEqual(t, n, 2)
	assert.Equal(t, dn.Spec.Volumes, spec.Volumes[n-2:])

	for _, c := range spec.Containers {
		var got []corev1.VolumeMount
		for _, m := range c.VolumeMounts {
			if m.Name == "blockfrost-tls" || m.Name == "gcp-token" {
				got = append(got, m)
			}
		}
		if c.Name == containerName {
			assert.Equal(t, dn.Spec.VolumeMounts, got)
			continue
		}
		// The staging container beside the node mounts none of them.
		assert.Empty(t, got, c.Name)
	}
	require.NotEmpty(t, spec.InitContainers)
	for _, c := range spec.InitContainers {
		for _, m := range c.VolumeMounts {
			assert.NotContains(t, []string{"blockfrost-tls", "gcp-token"},
				m.Name, c.Name)
		}
	}
	require.NoError(t, ValidateSpecVolumes(dn))
}

// TestSpecVolumesRenderCopies pins that the pod template never shares memory
// with the DingoNode: the StatefulSet is written while the DingoNode stays in
// the informer cache, so an alias would let either side change the other.
func TestSpecVolumesRenderCopies(t *testing.T) {
	t.Parallel()
	dn := relayNode()
	none := corev1.MountPropagationNone
	dn.Spec.Volumes = []corev1.Volume{secretVolume("tls", "tls")}
	dn.Spec.VolumeMounts = []corev1.VolumeMount{{
		Name:             "tls",
		MountPath:        "/var/run/tls",
		MountPropagation: &none,
	}}
	spec := renderPod(dn, RenderOptions{})
	vol := spec.Volumes[len(spec.Volumes)-1]
	c, ok := DingoContainer(spec)
	require.True(t, ok)
	mount := c.VolumeMounts[len(c.VolumeMounts)-1]
	require.Equal(t, "tls", vol.Name)
	require.Equal(t, "tls", mount.Name)

	assert.NotSame(t, dn.Spec.Volumes[0].Secret, vol.Secret)
	assert.NotSame(t, dn.Spec.VolumeMounts[0].MountPropagation,
		mount.MountPropagation)
	dn.Spec.Volumes[0].Secret.SecretName = "changed"
	*dn.Spec.VolumeMounts[0].MountPropagation = corev1.MountPropagationBidirectional
	assert.Equal(t, "tls", vol.Secret.SecretName)
	assert.Equal(t, corev1.MountPropagationNone, *mount.MountPropagation)
}

func TestValidateSpecVolumes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		vols   []corev1.Volume
		mounts []corev1.VolumeMount
		want   string
	}{
		{
			name:   "secret",
			vols:   []corev1.Volume{secretVolume("tls", "kupo-tls")},
			mounts: []corev1.VolumeMount{mountOf("tls", "/var/run/kupo-tls")},
		},
		{
			name: "every accepted source",
			vols: []corev1.Volume{
				secretVolume("a", "s"),
				{Name: "b", VolumeSource: corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{
							Name: "plugin",
						},
					},
				}},
				emptyDirVolume("c"),
				projectedVolume("d", corev1.VolumeProjection{
					ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
						Path: "token",
					},
				}),
				{Name: "e", VolumeSource: corev1.VolumeSource{
					DownwardAPI: &corev1.DownwardAPIVolumeSource{},
				}},
				{Name: "f", VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: "snapshots",
					},
				}},
				{Name: "g", VolumeSource: corev1.VolumeSource{
					CSI: &corev1.CSIVolumeSource{
						Driver: "secrets-store.csi.k8s.io",
					},
				}},
				{Name: "h", VolumeSource: corev1.VolumeSource{
					Ephemeral: &corev1.EphemeralVolumeSource{
						VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{},
					},
				}},
			},
			mounts: []corev1.VolumeMount{
				// Beside, not over, Dingo's configuration file.
				mountOf("b", "/etc/dingo/plugin.yaml"),
				// Segment boundaries: neither sits in a reserved path.
				mountOf("c", "/database"),
				mountOf("a", "/datafoo/x"),
				mountOf("d", "/var/run/secrets/tokens"),
				mountOf("e", "/dev/shm"),
				mountOf("f", "/etc/ssl/certs"),
				mountOf("g", "/opt/plugins"),
				mountOf("h", "/scratch"),
			},
		},
		{
			name:   "volume without a mount",
			vols:   []corev1.Volume{emptyDirVolume("spare")},
			mounts: nil,
		},
		{
			name: "same volume at two paths",
			vols: []corev1.Volume{emptyDirVolume("x")},
			mounts: []corev1.VolumeMount{
				mountOf("x", "/a"), mountOf("x", "/a/b"),
			},
		},
		{
			name: "subPath and None propagation",
			vols: []corev1.Volume{secretVolume("x", "s")},
			mounts: []corev1.VolumeMount{{
				Name:             "x",
				MountPath:        "/etc/dingo/plugin.yaml",
				SubPath:          "nested/plugin.yaml",
				MountPropagation: new(corev1.MountPropagationNone),
			}},
		},
		{
			name: "recursiveReadOnly with readOnly",
			vols: []corev1.Volume{secretVolume("x", "s")},
			mounts: []corev1.VolumeMount{{
				Name:              "x",
				MountPath:         "/x",
				ReadOnly:          true,
				RecursiveReadOnly: new(corev1.RecursiveReadOnlyEnabled),
			}},
		},
		{
			name: "empty volume name",
			vols: []corev1.Volume{emptyDirVolume("")},
			want: "spec.volumes[0] needs a name",
		},
		{
			name: "invalid volume name",
			vols: []corev1.Volume{emptyDirVolume("Bad_Name")},
			want: "spec.volumes[0] (Bad_Name) name is invalid",
		},
		{
			name: "duplicate volume",
			vols: []corev1.Volume{emptyDirVolume("x"), emptyDirVolume("x")},
			want: "spec.volumes[1] (x) is listed twice",
		},
		{
			name: "hostPath",
			vols: []corev1.Volume{hostPathVolume("host")},
			want: "spec.volumes[0] (host) hostPath is not supported",
		},
		{
			name: "hostPath beside an accepted source",
			vols: []corev1.Volume{{Name: "x", VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{},
				HostPath: &corev1.HostPathVolumeSource{Path: "/"},
			}}},
			want: "spec.volumes[0] (x) hostPath is not supported",
		},
		{
			name: "no source",
			vols: []corev1.Volume{{Name: "x"}},
			want: "spec.volumes[0] (x) must set exactly one of secret",
		},
		{
			name: "two sources",
			vols: []corev1.Volume{{Name: "x", VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{},
				Secret:   &corev1.SecretVolumeSource{SecretName: "s"},
			}}},
			want: "spec.volumes[0] (x) must set exactly one of secret",
		},
		{
			name: "other volume type",
			vols: []corev1.Volume{{Name: "x", VolumeSource: corev1.VolumeSource{
				NFS: &corev1.NFSVolumeSource{Server: "nfs", Path: "/"},
			}}},
			want: "spec.volumes[0] (x) must set exactly one of secret",
		},
		{
			name: "image volume",
			vols: []corev1.Volume{{Name: "x", VolumeSource: corev1.VolumeSource{
				Image: &corev1.ImageVolumeSource{Reference: "busybox"},
			}}},
			want: "spec.volumes[0] (x) must set exactly one of secret",
		},
		{
			name: "secret without a name",
			vols: []corev1.Volume{secretVolume("x", "")},
			want: "spec.volumes[0] (x) secret needs a secretName",
		},
		{
			name: "configMap without a name",
			vols: []corev1.Volume{{Name: "x", VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{},
			}}},
			want: "spec.volumes[0] (x) configMap needs a name",
		},
		{
			name: "projected without sources",
			vols: []corev1.Volume{{Name: "x", VolumeSource: corev1.VolumeSource{
				Projected: &corev1.ProjectedVolumeSource{},
			}}},
			want: "spec.volumes[0] (x) projected needs sources",
		},
		{
			name: "projected source with two sources",
			vols: []corev1.Volume{projectedVolume("x", corev1.VolumeProjection{
				DownwardAPI: &corev1.DownwardAPIProjection{},
				ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
					Path: "token",
				},
			})},
			want: "spec.volumes[0] (x) projected.sources[0] must set exactly one",
		},
		{
			name: "empty projected source",
			vols: []corev1.Volume{
				projectedVolume("x", corev1.VolumeProjection{}),
			},
			want: "spec.volumes[0] (x) projected.sources[0] must set exactly one",
		},
		{
			name: "clusterTrustBundle",
			vols: []corev1.Volume{projectedVolume("x", corev1.VolumeProjection{
				ClusterTrustBundle: &corev1.ClusterTrustBundleProjection{
					SignerName: new("example.com/ca"),
					Path:       "ca.crt",
				},
			})},
			want: "clusterTrustBundle and podCertificate are not supported",
		},
		{
			name: "podCertificate",
			vols: []corev1.Volume{projectedVolume("x", corev1.VolumeProjection{
				PodCertificate: &corev1.PodCertificateProjection{
					SignerName: "example.com/signer",
				},
			})},
			want: "clusterTrustBundle and podCertificate are not supported",
		},
		{
			name: "token without a path",
			vols: []corev1.Volume{projectedVolume("x", corev1.VolumeProjection{
				ServiceAccountToken: &corev1.ServiceAccountTokenProjection{},
			})},
			want: "projected.sources[0] serviceAccountToken needs a path",
		},
		{
			name: "claim without a name",
			vols: []corev1.Volume{{Name: "x", VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{},
			}}},
			want: "spec.volumes[0] (x) persistentVolumeClaim needs a claimName",
		},
		{
			name: "csi without a driver",
			vols: []corev1.Volume{{Name: "x", VolumeSource: corev1.VolumeSource{
				CSI: &corev1.CSIVolumeSource{},
			}}},
			want: "spec.volumes[0] (x) csi needs a driver",
		},
		{
			name: "ephemeral without a template",
			vols: []corev1.Volume{{Name: "x", VolumeSource: corev1.VolumeSource{
				Ephemeral: &corev1.EphemeralVolumeSource{},
			}}},
			want: "spec.volumes[0] (x) ephemeral needs a volumeClaimTemplate",
		},
		{
			name: "mount without a name",
			vols: []corev1.Volume{emptyDirVolume("x")},
			mounts: []corev1.VolumeMount{
				{MountPath: "/x"},
			},
			want: "spec.volumeMounts[0] needs a name",
		},
		{
			name:   "mount of an undeclared volume",
			vols:   []corev1.Volume{emptyDirVolume("x")},
			mounts: []corev1.VolumeMount{mountOf("y", "/y")},
			want:   "spec.volumeMounts[0] (y) names no volume in spec.volumes",
		},
		{
			// A mount cannot reach an operator volume: its name is never in
			// spec.volumes.
			name:   "mount of an operator volume",
			mounts: []corev1.VolumeMount{mountOf(keysSourceName, "/stolen")},
			want: "spec.volumeMounts[0] (block-producer-keys-source) names no " +
				"volume in spec.volumes",
		},
		{
			name: "duplicate mountPath",
			vols: []corev1.Volume{emptyDirVolume("x"), emptyDirVolume("y")},
			mounts: []corev1.VolumeMount{
				mountOf("x", "/shared"), mountOf("y", "/shared"),
			},
			want: "spec.volumeMounts[1] (y) mountPath /shared is listed twice",
		},
		{
			name:   "relative mountPath",
			vols:   []corev1.Volume{emptyDirVolume("x")},
			mounts: []corev1.VolumeMount{mountOf("x", "x")},
			want:   `mountPath "x" must be a clean absolute path other than /`,
		},
		{
			name:   "root mountPath",
			vols:   []corev1.Volume{emptyDirVolume("x")},
			mounts: []corev1.VolumeMount{mountOf("x", "/")},
			want:   `mountPath "/" must be a clean absolute path other than /`,
		},
		{
			name:   "trailing slash",
			vols:   []corev1.Volume{emptyDirVolume("x")},
			mounts: []corev1.VolumeMount{mountOf("x", "/x/")},
			want:   `mountPath "/x/" must be a clean absolute path`,
		},
		{
			name:   "traversal",
			vols:   []corev1.Volume{emptyDirVolume("x")},
			mounts: []corev1.VolumeMount{mountOf("x", "/x/../data")},
			want:   `mountPath "/x/../data" must be a clean absolute path`,
		},
		{
			name: "subPathExpr",
			vols: []corev1.Volume{emptyDirVolume("x")},
			mounts: []corev1.VolumeMount{{
				Name: "x", MountPath: "/x", SubPathExpr: "$(POD_NAME)",
			}},
			want: "spec.volumeMounts[0] (x) subPathExpr is not supported",
		},
		{
			name: "absolute subPath",
			vols: []corev1.Volume{emptyDirVolume("x")},
			mounts: []corev1.VolumeMount{{
				Name: "x", MountPath: "/x", SubPath: "/etc",
			}},
			want: `subPath "/etc" must be a relative path inside the volume`,
		},
		{
			name: "subPath leaving the volume",
			vols: []corev1.Volume{emptyDirVolume("x")},
			mounts: []corev1.VolumeMount{{
				Name: "x", MountPath: "/x", SubPath: "a/../../b",
			}},
			want: `subPath "a/../../b" must be a relative path inside the volume`,
		},
		{
			name: "HostToContainer propagation",
			vols: []corev1.Volume{emptyDirVolume("x")},
			mounts: []corev1.VolumeMount{{
				Name:             "x",
				MountPath:        "/x",
				MountPropagation: new(corev1.MountPropagationHostToContainer),
			}},
			want: "mountPropagation HostToContainer is not supported; use None",
		},
		{
			name: "Bidirectional propagation",
			vols: []corev1.Volume{emptyDirVolume("x")},
			mounts: []corev1.VolumeMount{{
				Name:             "x",
				MountPath:        "/x",
				MountPropagation: new(corev1.MountPropagationBidirectional),
			}},
			want: "mountPropagation Bidirectional is not supported; use None",
		},
		{
			name: "recursiveReadOnly without readOnly",
			vols: []corev1.Volume{emptyDirVolume("x")},
			mounts: []corev1.VolumeMount{{
				Name:              "x",
				MountPath:         "/x",
				RecursiveReadOnly: new(corev1.RecursiveReadOnlyIfPossible),
			}},
			want: "spec.volumeMounts[0] (x) recursiveReadOnly needs readOnly",
		},
		{
			name: "bindMountOptions",
			vols: []corev1.Volume{emptyDirVolume("x")},
			mounts: []corev1.VolumeMount{{
				Name:             "x",
				MountPath:        "/x",
				BindMountOptions: []string{"noexec"},
			}},
			want: "bindMountOptions is an alpha field and is not supported",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dn := relayNode()
			dn.Spec.Volumes = tc.vols
			dn.Spec.VolumeMounts = tc.mounts
			err := ValidateSpecVolumes(dn)
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.want)
		})
	}
}

// TestSpecVolumesRefuseOperatorVolumeNames covers every operator volume name
// and the block-producer-keys family KeysSecretNames reads keys Secrets from.
func TestSpecVolumesRefuseOperatorVolumeNames(t *testing.T) {
	t.Parallel()
	names := append(slices.Clone(reservedVolumeNames),
		keysVolumeName,
		keysSourceName,
		keysSourceName+"-0",
		keysSourceName+"-x",
		keysApprovalVolumeName,
	)
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dn := relayNode()
			dn.Spec.Volumes = []corev1.Volume{emptyDirVolume(name)}
			require.ErrorContains(
				t, ValidateSpecVolumes(dn),
				"spec.volumes[0] ("+name+") is a volume name the operator uses",
			)
		})
	}
	// A name that only begins like one is the user's.
	dn := relayNode()
	dn.Spec.Volumes = []corev1.Volume{emptyDirVolume("block-producer-keysx")}
	require.NoError(t, ValidateSpecVolumes(dn))
}

// TestSpecVolumesRefuseOperatorMountPaths covers each reserved path itself, a
// path under it and a path above it, segment by segment.
func TestSpecVolumesRefuseOperatorMountPaths(t *testing.T) {
	t.Parallel()
	cases := map[string]string{}
	for _, p := range reservedMountPaths {
		cases[p] = "which the operator mounts"
		cases[p+"/x"] = "which the operator mounts"
	}
	for _, p := range imageMountPaths {
		cases[p] = "of the Dingo image"
		cases[p+"/x"] = "of the Dingo image"
	}
	for _, p := range []string{
		"/etc/dingo", "/etc", "/var/run", "/var", "/data/db", "/ipc/dingo",
		"/keys/vote.skey", "/var/run/dingo-keys-source/" + poolA,
		"/usr/local/lib", "/opt/cardano/config/mainnet", "/opt",
	} {
		if _, ok := cases[p]; !ok {
			cases[p] = "overlaps"
		}
	}
	for p, want := range cases {
		t.Run(p, func(t *testing.T) {
			t.Parallel()
			dn := relayNode()
			dn.Spec.Volumes = []corev1.Volume{emptyDirVolume("x")}
			dn.Spec.VolumeMounts = []corev1.VolumeMount{mountOf("x", p)}
			err := ValidateSpecVolumes(dn)
			require.ErrorContains(t, err, "mountPath "+p+" overlaps")
			require.ErrorContains(t, err, want)
		})
	}
}

// TestSpecVolumesRefuseKeptSecretsAndConfigMaps covers each Secret the
// operator keeps from the node and each ConfigMap it writes, both as a volume
// and as a projected source, so projected reaches nothing a plain volume
// cannot.
func TestSpecVolumesRefuseKeptSecretsAndConfigMaps(t *testing.T) {
	t.Parallel()
	for secret, field := range map[string]string{
		"pool-keys":     "spec.blockProducer.keys.secretRef",
		"keys-a":        "spec.blockProducer.pools[0].keys.secretRef",
		"cold-key":      "spec.blockProducer.rotation.coldSigner.secretRef",
		"bursa-client":  "spec.blockProducer.rotation.coldSigner.mtlsSecretRef",
		"agent-control": "spec.blockProducer.signingAgent.controlClientCertSecretRef",
	} {
		t.Run("secret "+secret, func(t *testing.T) {
			t.Parallel()
			dn := fullBPNode()
			dn.Spec.Volumes = []corev1.Volume{secretVolume("x", secret)}
			require.ErrorContains(t, ValidateSpecVolumes(dn),
				"spec.volumes[0] (x) secret "+secret+" is "+field)
			dn.Spec.Volumes = []corev1.Volume{
				projectedVolume("x", corev1.VolumeProjection{
					Secret: &corev1.SecretProjection{
						LocalObjectReference: corev1.LocalObjectReference{
							Name: secret,
						},
					},
				}),
			}
			require.ErrorContains(t, ValidateSpecVolumes(dn),
				"projected.sources[0] secret "+secret+" is "+field)
			dn.Spec.Volumes = []corev1.Volume{{
				Name: "x",
				VolumeSource: corev1.VolumeSource{
					CSI: &corev1.CSIVolumeSource{
						Driver: "secrets-store.csi.k8s.io",
						NodePublishSecretRef: &corev1.LocalObjectReference{
							Name: secret,
						},
					},
				},
			}}
			require.ErrorContains(t, ValidateSpecVolumes(dn),
				"csi nodePublishSecretRef "+secret+" is "+field)
		})
	}
	emptyCSI := fullBPNode()
	emptyCSI.Spec.Volumes = []corev1.Volume{{
		Name: "x",
		VolumeSource: corev1.VolumeSource{
			CSI: &corev1.CSIVolumeSource{
				Driver:               "secrets-store.csi.k8s.io",
				NodePublishSecretRef: &corev1.LocalObjectReference{},
			},
		},
	}}
	require.ErrorContains(t, ValidateSpecVolumes(emptyCSI),
		"csi nodePublishSecretRef needs a name")
	for _, cm := range []string{"bp-topology", "bp-pools", "bp-keys-approval"} {
		t.Run("configMap "+cm, func(t *testing.T) {
			t.Parallel()
			dn := fullBPNode()
			dn.Spec.Volumes = []corev1.Volume{{
				Name: "x",
				VolumeSource: corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{
							Name: cm,
						},
					},
				},
			}}
			require.ErrorContains(t, ValidateSpecVolumes(dn),
				"configMap "+cm+" is managed by the operator")
			dn.Spec.Volumes = []corev1.Volume{
				projectedVolume("x", corev1.VolumeProjection{
					ConfigMap: &corev1.ConfigMapProjection{
						LocalObjectReference: corev1.LocalObjectReference{
							Name: cm,
						},
					},
				}),
			}
			require.ErrorContains(t, ValidateSpecVolumes(dn),
				"projected.sources[0] configMap "+cm+" is managed")
		})
	}
	// The node already reads the agent client pair and the UTxORPC TLS pair;
	// mounting them again hands it nothing new.
	dn := fullBPNode()
	dn.Spec.Volumes = []corev1.Volume{secretVolume("x", "agent-client")}
	require.NoError(t, ValidateSpecVolumes(dn))
	// The check sees one DingoNode, so a relay may mount a Secret another
	// node forges from: write access to DingoNodes reads any Secret in the
	// namespace. Dingo refuses a key file with group or other access, which
	// is the only way the node's non-root user reads a root-owned Secret
	// volume, so the relay cannot forge from it.
	dn = relayNode()
	dn.Spec.Volumes = []corev1.Volume{secretVolume("x", "pool-keys")}
	require.NoError(t, ValidateSpecVolumes(dn))
}

// TestSpecVolumesKeepDingoConfigFileClear pins that no mount reaches
// ~/.dingo/dingo.yaml, which Dingo reads ahead of /etc/dingo/dingo.yaml:
// a file there would replace the pool list the operator mounts. HOME is the
// image user's /nonexistent, / for a uid without a passwd entry, or what
// spec.environment sets.
func TestSpecVolumesKeepDingoConfigFileClear(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		home *string
		path string
		want string
	}{
		{
			name: "image home", path: "/nonexistent/.dingo/dingo.yaml",
			want: "overlaps /nonexistent/.dingo/dingo.yaml",
		},
		{
			name: "image home dir", path: "/nonexistent/.dingo",
			want: "overlaps /nonexistent/.dingo/dingo.yaml",
		},
		{
			name: "image home parent", path: "/nonexistent",
			want: "overlaps /nonexistent/.dingo/dingo.yaml",
		},
		{name: "image home sibling", path: "/nonexistent/plugin"},
		{
			name: "root home", path: "/.dingo",
			want: "overlaps /.dingo/dingo.yaml",
		},
		{
			name: "environment home", home: new("/home/node"),
			path: "/home/node/.dingo/dingo.yaml",
			want: "overlaps /home/node/.dingo/dingo.yaml",
		},
		{
			name: "environment home parent", home: new("/home/node"),
			path: "/home", want: "overlaps /home/node/.dingo/dingo.yaml",
		},
		{
			name: "relative environment home", home: new("node"),
			path: "/node/.dingo", want: "overlaps /node/.dingo/dingo.yaml",
		},
		{
			name: "environment home sibling", home: new("/home/node"),
			path: "/home/node/plugin",
		},
		{name: "other home without environment", path: "/home/node/.dingo"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dn := relayNode()
			if tc.home != nil {
				dn.Spec.Environment = map[string]string{"HOME": *tc.home}
			}
			dn.Spec.Volumes = []corev1.Volume{emptyDirVolume("x")}
			dn.Spec.VolumeMounts = []corev1.VolumeMount{mountOf("x", tc.path)}
			err := ValidateSpecVolumes(dn)
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.want)
			require.ErrorContains(t, err, "configuration file")
		})
	}

	// A HOME read from a Secret is out of the operator's sight, so it
	// cannot keep the file clear.
	dn := relayNode()
	dn.Spec.Env = []corev1.EnvVar{secretEnv("HOME")}
	require.NoError(t, ValidateSpecVolumes(dn))
	dn.Spec.Volumes = []corev1.Volume{emptyDirVolume("x")}
	dn.Spec.VolumeMounts = []corev1.VolumeMount{mountOf("x", "/plugin")}
	require.ErrorContains(t, ValidateSpecVolumes(dn),
		"spec.env HOME hides where Dingo reads its configuration file")

	// A HOME using $(VAR) Kubernetes variable expansion in spec.environment is
	// refused while mounts are present, and dropped by the render backstop.
	expanded := relayNode()
	expanded.Spec.Environment = map[string]string{
		"A":    "/plugin",
		"HOME": "$(A)",
	}
	expanded.Spec.Volumes = []corev1.Volume{emptyDirVolume("x")}
	expanded.Spec.VolumeMounts = []corev1.VolumeMount{
		mountOf("x", "/plugin/.dingo"),
	}
	require.ErrorContains(t, ValidateSpecVolumes(expanded),
		"spec.environment HOME must not use $(...) variable expansion")
	expandedNode, ok := DingoContainer(renderPod(expanded, RenderOptions{}))
	require.True(t, ok)
	assert.NotContains(t, expandedNode.VolumeMounts,
		mountOf("x", "/plugin/.dingo"))
}

// TestSpecVolumesReservedCoverEveryRender renders every role and option that
// adds a volume or a mount and checks each is reserved, so a volume or path
// added to the render without a reservation fails here.
func TestSpecVolumesReservedCoverEveryRender(t *testing.T) {
	t.Parallel()
	single := bpNode()
	single.Spec.ConfigRef = "custom-config"
	single.Spec.BlockProducer.Rotation.ReloadInPlace = true
	single.Spec.Mithril.Enabled = new(true)
	single.Spec.APIs = &dingov1alpha1.APISpec{
		UTxORPC: 9090, UTxORPCTLSSecretRef: "utxorpc-tls",
	}
	agent := agentNode(dingov1alpha1.SigningAgentSpec{
		Address:             "kes-agent.signing:7000",
		ServerSPKISHA256:    testAgentPin,
		ClientCertSecretRef: "agent-client",
	})
	pools := poolListNode(dingov1alpha1.SigningAgentSpec{
		Address:             "kes-agent.signing:7000",
		ServerSPKISHA256:    testAgentPin,
		ClientCertSecretRef: "agent-client",
	})
	full := RenderOptions{
		HasTopology: true, MountKeys: true, MountVoteKey: true,
	}
	pq := full
	pq.PostQuantumKeys = true
	legacy := full
	legacy.DataVolumeName = legacyDataVolumeName
	for _, tc := range []struct {
		name string
		dn   *dingov1alpha1.DingoNode
		opts RenderOptions
	}{
		{"relay", relayNode(), RenderOptions{HasTopology: true}},
		{"single pool", single, full},
		{"post-quantum", single, pq},
		{"legacy data", single, legacy},
		{"signing agent", agent, full},
		{"pool list", pools, poolListOpts()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			spec := renderPod(tc.dn, tc.opts)
			for _, v := range spec.Volumes {
				assert.True(t, reservedVolumeName(v.Name), v.Name)
			}
			assert.True(t, reservedVolumeName(tc.opts.dataVolume()))
			containers := slices.Concat(spec.InitContainers, spec.Containers)
			for _, c := range containers {
				for _, m := range c.VolumeMounts {
					assert.True(t, slices.ContainsFunc(
						reservedMountPaths,
						func(p string) bool {
							return pathsOverlap(m.MountPath, p)
						},
					), "%s mounts %s", c.Name, m.MountPath)
				}
			}
		})
	}
}

// TestSpecVolumesNeverReachAnOperatorVolume pins the render-time backstop:
// whatever got past validation, a spec.volumes entry never replaces or joins
// the operator's volumes and a spec.volumeMounts entry never shadows an
// operator mount or attaches to an operator volume.
func TestSpecVolumesNeverReachAnOperatorVolume(t *testing.T) {
	t.Parallel()
	dn := poolListNode(dingov1alpha1.SigningAgentSpec{
		Address:             "kes-agent.signing:7000",
		ServerSPKISHA256:    testAgentPin,
		ClientCertSecretRef: "agent-client",
	})
	opts := poolListOpts()
	opts.DataVolumeName = "chart-data"
	before := renderPod(dn, opts)

	dn.Spec.Volumes = []corev1.Volume{
		emptyDirVolume(tmpVolumeName),
		// KeysSecretNames would read this as a pool's keys Secret.
		secretVolume(keysSourceName+"-x", "someone-elses-keys"),
		emptyDirVolume("chart-data"),
		hostPathVolume("host"),
		// An invalid first entry followed by a valid duplicate under the same
		// name must never cause the backstop to emit the invalid first entry.
		hostPathVolume("dup-bad-first"),
		emptyDirVolume("dup-bad-first"),
		secretVolume("kept-secret", "keys-a"),
		emptyDirVolume("ok"),
		secretVolume("ok", "duplicate"),
	}
	dn.Spec.VolumeMounts = []corev1.VolumeMount{
		mountOf(tmpVolumeName, "/scratch"),
		mountOf(keysSourceName+"-x", "/stolen"),
		mountOf("host", "/host"),
		mountOf("kept-secret", "/kept"),
		mountOf("ok", "/data"),
		mountOf("ok", "/etc/dingo"),
		mountOf("ok", "/usr/local/lib"),
		mountOf("ok", "/nonexistent/.dingo"),
		{Name: "ok", MountPath: "/prop", MountPropagation: new(
			corev1.MountPropagationBidirectional,
		)},
		mountOf("ok", "/plugin"),
		mountOf("ok", "/plugin"),
	}
	require.Error(t, ValidateSpecVolumes(dn))
	spec := renderPod(dn, opts)

	assert.Equal(t, KeysSecretNames(before), KeysSecretNames(spec))
	assert.Equal(t,
		append(slices.Clone(before.Volumes), emptyDirVolume("ok")),
		spec.Volumes,
	)
	beforeNode, ok := DingoContainer(before)
	require.True(t, ok)
	node, ok := DingoContainer(spec)
	require.True(t, ok)
	assert.Equal(t,
		append(slices.Clone(beforeNode.VolumeMounts), mountOf("ok", "/plugin")),
		node.VolumeMounts,
	)
	assert.True(t, mountsPoolList(spec, node))
}

func TestBuildServiceAccountAnnotations(t *testing.T) {
	t.Parallel()
	dn := relayNode()
	sa := BuildServiceAccount(dn)
	assert.Nil(t, sa.Annotations)
	require.NotNil(t, sa.AutomountServiceAccountToken)
	assert.False(t, *sa.AutomountServiceAccountToken)

	dn.Spec.ServiceAccountAnnotations = map[string]string{
		"iam.gke.io/gcp-service-account": "dingo@project.iam.gserviceaccount.com",
	}
	sa = BuildServiceAccount(dn)
	assert.Equal(t, dn.Spec.ServiceAccountAnnotations, sa.Annotations)
	require.NotNil(t, sa.AutomountServiceAccountToken)
	assert.False(t, *sa.AutomountServiceAccountToken)
	// A copy: neither side changes the other.
	sa.Annotations["added"] = "x"
	assert.NotContains(t, dn.Spec.ServiceAccountAnnotations, "added")
}

func TestValidateServiceAccountAnnotations(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		annotations map[string]string
		want        string
	}{
		{name: "none"},
		{
			name: "workload identity",
			annotations: map[string]string{
				"iam.gke.io/gcp-service-account": "dingo@p.iam.gserviceaccount.com",
				"eks.amazonaws.com/role-arn":     "arn:aws:iam::1:role/dingo",
			},
		},
		{
			name:        "invalid key",
			annotations: map[string]string{"bad key": "x"},
			want:        "spec.serviceAccountAnnotations: Invalid value: \"bad key\"",
		},
		{
			name: "too large",
			annotations: map[string]string{
				"big": strings.Repeat("x", 256*1024),
			},
			want: "spec.serviceAccountAnnotations: Too long",
		},
		{
			name:        "operator key",
			annotations: map[string]string{"dingo.blinklabs.io/x": "y"},
			want: "serviceAccountAnnotations key \"dingo.blinklabs.io/x\" is " +
				"reserved for the operator",
		},
		{
			name:        "operator key uppercase prefix",
			annotations: map[string]string{"DINGO.BLINKLABS.IO/x": "y"},
			want: "serviceAccountAnnotations key \"DINGO.BLINKLABS.IO/x\" is " +
				"reserved for the operator",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dn := relayNode()
			dn.Spec.ServiceAccountAnnotations = tc.annotations
			err := ValidateServiceAccountAnnotations(dn)
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.want)
		})
	}
}
