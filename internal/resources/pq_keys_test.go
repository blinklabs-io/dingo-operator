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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

func findInitContainer(
	spec corev1.PodSpec,
	name string,
) *corev1.Container {
	for i := range spec.InitContainers {
		if spec.InitContainers[i].Name == name {
			return &spec.InitContainers[i]
		}
	}
	return nil
}

func findVolumeMount(
	mounts []corev1.VolumeMount,
	name string,
) *corev1.VolumeMount {
	for i := range mounts {
		if mounts[i].Name == name {
			return &mounts[i]
		}
	}
	return nil
}

// A post-quantum block producer points CARDANO_SHELLEY_KES_KEY at the
// persistent data volume while keeping VRF and opcert on the read-only memory
// volume, and omits in-place reload containers and env even when reloadInPlace
// is enabled.
func TestPostQuantumKeysTemplate(t *testing.T) {
	t.Parallel()
	dn := bpNode()
	dn.Spec.BlockProducer.Rotation.ReloadInPlace = true

	pqOpts := RenderOptions{
		MountKeys:          true,
		PostQuantumKeys:    true,
		KeysChecksum:       "full",
		KeysStaticChecksum: "static",
		KeysCounter:        "0",
	}
	sts := BuildStatefulSet(dn, pqOpts)
	pod := sts.Spec.Template.Spec

	env := envMap(dn, pqOpts)
	assert.Equal(t, pqKESKeyPath, env[KESKeyEnv])
	assert.Equal(t, keysMountPath+"/vrf.skey", env["CARDANO_SHELLEY_VRF_KEY"])
	assert.Equal(
		t,
		keysMountPath+"/opcert.cert",
		env["CARDANO_SHELLEY_OPERATIONAL_CERTIFICATE"],
	)
	assert.NotContains(t, env, KeyWatchIntervalEnv)

	assert.Len(t, pod.Containers, 1, "no sync-block-producer-keys sidecar")
	assert.Nil(t, findVolumeByName(pod, keysApprovalVolumeName))
	assert.NotContains(
		t,
		sts.Spec.Template.Annotations,
		KeysStaticChecksumAnnotation,
	)
	assert.NotContains(
		t,
		sts.Spec.Template.Annotations,
		KeysCounterAnnotation,
	)

	dingoKeysMount := findVolumeMount(
		pod.Containers[0].VolumeMounts,
		keysVolumeName,
	)
	require.NotNil(t, dingoKeysMount)
	assert.True(t, dingoKeysMount.ReadOnly)

	init := findInitContainer(pod, keysInitName)
	require.NotNil(t, init)
	require.Len(t, init.Command, 3)
	assert.Equal(t, preparePostQuantumKeysScript, init.Command[2])
	dataMount := findVolumeMount(init.VolumeMounts, DefaultDataVolumeName)
	require.NotNil(t, dataMount)
	assert.Equal(t, dataMountPath, dataMount.MountPath)
	assert.False(t, dataMount.ReadOnly)

	// Classical block producers keep the original script and no data mount on
	// prepare-block-producer-keys, so an operator upgrade rolls none of them.
	classicalPod := renderPod(bpNode(), RenderOptions{MountKeys: true})
	classicalInit := findInitContainer(classicalPod, keysInitName)
	require.NotNil(t, classicalInit)
	assert.Equal(t, prepareBlockProducerKeysScript, classicalInit.Command[2])
	assert.Nil(
		t,
		findVolumeMount(classicalInit.VolumeMounts, DefaultDataVolumeName),
	)
}

// preparePostQuantumKeysScript seeds kes.skey onto the persistent directory on
// first start, preserves Dingo's evolved kes.skey across pod restarts while
// the Secret is unchanged, and replaces it when a rotation updates the Secret.
func TestPreparePostQuantumKeysScript(t *testing.T) {
	t.Parallel()
	pod := renderPod(bpNode(), RenderOptions{
		MountKeys:       true,
		PostQuantumKeys: true,
	})
	script := keysInitScript(t, pod)
	require.Len(t, script, 3)

	src := t.TempDir()
	dst := t.TempDir()
	pqDir := filepath.Join(t.TempDir(), ".pq-kes")

	run := func() {
		t.Helper()
		cmd := exec.Command(script[0], script[1:]...)
		cmd.Env = append(
			os.Environ(),
			"DINGO_KEYS_SOURCE="+src,
			"DINGO_KEYS_DESTINATION="+dst,
			"DINGO_PQ_KES_DIR="+pqDir,
		)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
	}

	writeSrc := func(files map[string]string) {
		t.Helper()
		for name, body := range files {
			require.NoError(
				t,
				os.WriteFile(filepath.Join(src, name), []byte(body), 0o600),
			)
		}
	}

	// First start: seeds kes.skey into pqDir and leaves it out of /keys.
	writeSrc(map[string]string{
		"vrf.skey":  "vrf-1",
		"kes.skey":  "kes-period-1",
		"node.cert": "cert-1",
		"bls.skey":  "vote-1",
	})
	run()

	assert.NoFileExists(t, filepath.Join(dst, "kes.skey"))
	for name, want := range map[string]string{
		"vrf.skey":    "vrf-1",
		"opcert.cert": "cert-1",
		"vote.skey":   "vote-1",
	} {
		got, err := os.ReadFile(filepath.Join(dst, name))
		require.NoError(t, err, name)
		assert.Equal(t, want, string(got), name)
		info, err := os.Stat(filepath.Join(dst, name))
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o600), info.Mode().Perm(), name)
	}

	dirInfo, err := os.Stat(pqDir)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o700), dirInfo.Mode().Perm())

	kesPath := filepath.Join(pqDir, "kes.skey")
	got, err := os.ReadFile(kesPath)
	require.NoError(t, err)
	assert.Equal(t, "kes-period-1", string(got))
	kesInfo, err := os.Stat(kesPath)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), kesInfo.Mode().Perm())

	// Simulate Dingo evolving kes.skey in place, then restarting the pod with
	// the same Secret: the evolved key must survive intact.
	require.NoError(
		t,
		os.WriteFile(kesPath, []byte("kes-period-2-evolved"), 0o600),
	)
	run()
	got, err = os.ReadFile(kesPath)
	require.NoError(t, err)
	assert.Equal(t, "kes-period-2-evolved", string(got))

	// Leave stale evolution artifacts, then rotate the Secret's kes.skey: the
	// new seed must replace the old evolved file and clear stale artifacts.
	require.NoError(
		t,
		os.WriteFile(
			filepath.Join(pqDir, "kes.skey.evolved"),
			[]byte("old"),
			0o600,
		),
	)
	require.NoError(
		t,
		os.WriteFile(
			filepath.Join(pqDir, ".kes-evolved-123"),
			[]byte("tmp"),
			0o600,
		),
	)
	writeSrc(map[string]string{
		"kes.skey":    "kes-rotated-period-0",
		"opcert.cert": "cert-2",
	})
	run()

	got, err = os.ReadFile(kesPath)
	require.NoError(t, err)
	assert.Equal(t, "kes-rotated-period-0", string(got))
	assert.NoFileExists(t, filepath.Join(pqDir, "kes.skey.evolved"))
	assert.NoFileExists(t, filepath.Join(pqDir, ".kes-evolved-123"))

	gotCert, err := os.ReadFile(filepath.Join(dst, "opcert.cert"))
	require.NoError(t, err)
	assert.Equal(t, "cert-2", string(gotCert))

	// If kes.skey is removed while .source-sha256 remains, the script re-seeds.
	require.NoError(t, os.Remove(kesPath))
	run()
	got, err = os.ReadFile(kesPath)
	require.NoError(t, err)
	assert.Equal(t, "kes-rotated-period-0", string(got))
}

// A failing sha256sum must abort preparePostQuantumKeysScript instead of
// storing an empty digest in .source-sha256.
func TestPreparePostQuantumKeysScriptFailsOnHashError(t *testing.T) {
	t.Parallel()
	src := t.TempDir()
	dst := t.TempDir()
	pqDir := filepath.Join(t.TempDir(), ".pq-kes")
	fakeBin := t.TempDir()

	for name, body := range map[string]string{
		"vrf.skey":    "vrf",
		"kes.skey":    "kes",
		"opcert.cert": "cert",
	} {
		require.NoError(
			t,
			os.WriteFile(filepath.Join(src, name), []byte(body), 0o600),
		)
	}
	require.NoError(
		t,
		os.WriteFile(
			filepath.Join(fakeBin, "sha256sum"),
			[]byte("#!/bin/sh\nexit 1\n"),
			0o700,
		),
	)

	cmd := exec.Command("/bin/sh", "-c", preparePostQuantumKeysScript)
	cmd.Env = append(
		os.Environ(),
		"PATH="+fakeBin+":"+os.Getenv("PATH"),
		"DINGO_KEYS_SOURCE="+src,
		"DINGO_KEYS_DESTINATION="+dst,
		"DINGO_PQ_KES_DIR="+pqDir,
	)
	err := cmd.Run()
	require.Error(t, err)
	assert.NoFileExists(t, filepath.Join(pqDir, ".source-sha256"))
}
