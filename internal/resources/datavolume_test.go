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
	"testing"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

func initContainerNames(pod corev1.PodSpec) []string {
	names := make([]string, 0, len(pod.InitContainers))
	for _, c := range pod.InitContainers {
		names = append(names, c.Name)
	}
	return names
}

func TestDataVolumeStickyInitContainer(t *testing.T) {
	t.Parallel()
	noMithril := relayNode()
	noMithril.Spec.Mithril.Enabled = new(false)
	musashi := relayNode()
	musashi.Spec.Network = "musashi"
	dijkstra := relayNode()
	dijkstra.Spec.Network = "dijkstra"
	explicitAggregator := relayNode()
	explicitAggregator.Spec.Network = "musashi"
	explicitAggregator.Spec.Mithril.AggregatorURL = "https://aggregator.example"
	for _, tc := range []struct {
		name  string
		dn    *dingov1alpha1.DingoNode
		opts  RenderOptions
		names []string
	}{
		{
			name:  "relay",
			dn:    relayNode(),
			opts:  RenderOptions{Replicas: 1},
			names: []string{dataStickyInitName, ipcInitName, mithrilInitName},
		},
		{
			name: "block producer",
			dn:   bpNode(),
			opts: RenderOptions{Replicas: 1, MountKeys: true},
			names: []string{
				dataStickyInitName, ipcInitName, keysInitName, mithrilInitName,
			},
		},
		{
			name:  "mithril disabled",
			dn:    noMithril,
			opts:  RenderOptions{Replicas: 1},
			names: []string{dataStickyInitName, ipcInitName},
		},
		{
			name:  "musashi without an aggregator skips mithril",
			dn:    musashi,
			opts:  RenderOptions{Replicas: 1},
			names: []string{dataStickyInitName, ipcInitName},
		},
		{
			name:  "dijkstra without an aggregator skips mithril",
			dn:    dijkstra,
			opts:  RenderOptions{Replicas: 1},
			names: []string{dataStickyInitName, ipcInitName},
		},
		{
			name: "explicit aggregator enables mithril",
			dn:   explicitAggregator,
			opts: RenderOptions{Replicas: 1},
			names: []string{
				dataStickyInitName, ipcInitName, mithrilInitName,
			},
		},
		{
			name: "legacy data volume",
			dn:   relayNode(),
			opts: RenderOptions{Replicas: 1, DataVolumeName: "data"},
			names: []string{
				dataStickyInitName, ipcInitName, mithrilInitName,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pod := BuildStatefulSet(tc.dn, tc.opts).Spec.Template.Spec
			require.Equal(t, tc.names, initContainerNames(pod))
			c := pod.InitContainers[0]
			assert.Equal(t, ImageRef(tc.dn), c.Image)
			require.Len(t, c.Command, 3)
			assert.Equal(t, []string{"/bin/sh", "-c"}, c.Command[:2])
			assert.Contains(t, c.Command[2],
				"[ -k /data ] || chmod +t /data")
			assert.Equal(t, []corev1.VolumeMount{{
				Name:      tc.opts.dataVolume(),
				MountPath: dataMountPath,
			}}, c.VolumeMounts)

			security := c.SecurityContext
			require.NotNil(t, security)
			require.NotNil(t, security.RunAsUser)
			assert.Equal(t, int64(0), *security.RunAsUser)
			require.NotNil(t, security.RunAsNonRoot)
			assert.False(t, *security.RunAsNonRoot)
			require.NotNil(t, security.ReadOnlyRootFilesystem)
			assert.True(t, *security.ReadOnlyRootFilesystem)
			require.NotNil(t, security.AllowPrivilegeEscalation)
			assert.False(t, *security.AllowPrivilegeEscalation)
			assert.Nil(t, security.Privileged)
			require.NotNil(t, security.Capabilities)
			assert.Equal(t, []corev1.Capability{"ALL"},
				security.Capabilities.Drop)
			assert.Equal(t, []corev1.Capability{
				"FOWNER", "CHOWN", "DAC_OVERRIDE",
			}, security.Capabilities.Add)
		})
	}
}

func mithrilInitContainer(t *testing.T, pod corev1.PodSpec) corev1.Container {
	t.Helper()
	for _, c := range pod.InitContainers {
		if c.Name == mithrilInitName {
			return c
		}
	}
	t.Fatal("no mithril init container")
	return corev1.Container{}
}

func TestDataVolumeAdoptedOwnership(t *testing.T) {
	t.Parallel()
	custom := relayNode()
	custom.Spec.PodSecurityContext = &corev1.PodSecurityContext{
		RunAsUser:  new(int64(2000)),
		RunAsGroup: new(int64(3000)),
	}
	groupFromFSGroup := relayNode()
	groupFromFSGroup.Spec.PodSecurityContext = &corev1.PodSecurityContext{
		RunAsUser: new(int64(2000)),
		FSGroup:   new(int64(4000)),
	}
	for _, tc := range []struct {
		name string
		dn   *dingov1alpha1.DingoNode
		uid  string
		gid  string
	}{
		{name: "default", dn: relayNode(), uid: "1000", gid: "1000"},
		// Dingo creates files under the setgid fsGroup root with the
		// fsGroup, so adopted entries get that group, not runAsGroup.
		{name: "custom ids", dn: custom, uid: "2000", gid: "1000"},
		{
			name: "group from fsGroup", dn: groupFromFSGroup,
			uid: "2000", gid: "4000",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pod := BuildStatefulSet(
				tc.dn, RenderOptions{Replicas: 1},
			).Spec.Template.Spec
			c := pod.InitContainers[0]
			require.Equal(t, dataStickyInitName, c.Name)
			require.Len(t, c.Command, 3)
			script := c.Command[2]
			assert.Contains(t, script, "[ -k /data ] || chmod +t /data")
			// Only entries not already owned by the runtime user are
			// touched, so a restart does not walk-and-chown the chain.
			assert.Contains(t, script,
				"find /data -xdev ! -user "+tc.uid+
					" -exec chown -h "+tc.uid+":"+tc.gid+" {} +")
			require.NotNil(t, c.SecurityContext.Capabilities)
			assert.Contains(t, c.SecurityContext.Capabilities.Add,
				corev1.Capability("CHOWN"))
		})
	}

	t.Run("unknown runtime user skips chown", func(t *testing.T) {
		t.Parallel()
		dn := relayNode()
		dn.Spec.PodSecurityContext = &corev1.PodSecurityContext{
			FSGroup: new(int64(4000)),
		}
		c := BuildStatefulSet(dn, RenderOptions{Replicas: 1}).
			Spec.Template.Spec.InitContainers[0]
		assert.NotContains(t, c.Command[2], "chown")
		assert.NotContains(t, c.SecurityContext.Capabilities.Add,
			corev1.Capability("CHOWN"))
	})
}

// A failed sticky-bit chmod must fail the init container even when the chown
// that follows it succeeds, or Dingo starts on a volume root it refuses.
func TestDataVolumeScriptFailsWhenChmodFails(t *testing.T) {
	t.Parallel()
	if _, err := os.Stat(dataMountPath); err == nil {
		t.Skip(dataMountPath + " exists on this host")
	}
	stubs := t.TempDir()
	for name, status := range map[string]string{
		"chmod": "1", "find": "0",
	} {
		require.NoError(t, os.WriteFile(filepath.Join(stubs, name),
			[]byte("#!/bin/sh\nexit "+status+"\n"), 0o755))
	}
	cmd := exec.Command("/bin/sh", "-c", dataVolumeScript(1000, 1000, true))
	cmd.Env = []string{"PATH=" + stubs}
	require.Error(t, cmd.Run(), "the script exits non-zero")
}
