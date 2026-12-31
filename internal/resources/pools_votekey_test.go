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
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPoolListCombinedVoteKeys(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		tag     string
		hasVote bool
		want    bool
	}{
		{name: "supported image", tag: "0.100.0", hasVote: true, want: true},
		{name: "no vote key", tag: "0.100.0"},
		{name: "older image", tag: "0.99.9", hasVote: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dn := poolListNode(dingov1alpha1.SigningAgentSpec{
				Address: "kes-agent:7000",
			})
			dn.Spec.Image.Tag = tc.tag
			opts := poolListOpts()
			opts.Pools[2].HasVote = tc.hasVote

			pod := BuildStatefulSet(dn, opts).Spec.Template.Spec
			var script string
			for _, c := range pod.InitContainers {
				if c.Name == "prepare-block-producer-keys" {
					script = c.Command[2]
				}
			}
			value, set := envMap(dn, opts)[VoteKeyEnv]
			assert.Equal(t, tc.want, set)
			if tc.want {
				assert.Equal(t, VoteKeyPath, value)
				assert.Equal(t,
					preparePoolListKeysScript+combineVoteKeysScript, script)
			} else {
				// Unchanged, so these pods do not roll on upgrade.
				assert.Equal(t, preparePoolListKeysScript, script)
			}
		})
	}
}

func TestCombineVoteKeysScript(t *testing.T) {
	t.Parallel()
	envelope := func(id string) string {
		return `{"type":"BlsSigningKey","description":"","cborHex":"` +
			id + `"}` + "\n"
	}
	for _, tc := range []struct {
		name string
		// files maps a pool ID to the name of its source vote key.
		files map[string]string
		want  []string
	}{
		{
			name: "both names, in pool ID order",
			files: map[string]string{
				poolC: "bls.skey", poolA: "vote.skey",
			},
			want: []string{poolA, poolC},
		},
		{
			// Written twice so Dingo matches it by registered key.
			name:  "lone key on the last pool",
			files: map[string]string{poolC: "vote.skey"},
			want:  []string{poolC, poolC},
		},
		{name: "no keys", want: []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			src, dst := t.TempDir(), t.TempDir()
			for _, pool := range []string{poolA, poolB, poolC} {
				writeFile(t, filepath.Join(src, pool, "vrf.skey"), "vrf")
				writeFile(t, filepath.Join(src, pool, "opcert.cert"), "cert")
				if file, ok := tc.files[pool]; ok {
					writeFile(t, filepath.Join(src, pool, file), envelope(pool))
				}
			}
			// Twice: an init container may run again over its own output.
			for range 2 {
				cmd := exec.Command(
					"/bin/sh", "-c",
					preparePoolListKeysScript+combineVoteKeysScript,
				)
				cmd.Env = append(os.Environ(),
					"DINGO_KEYS_SOURCE="+src, "DINGO_KEYS_DESTINATION="+dst)
				out, err := cmd.CombinedOutput()
				require.NoError(t, err, string(out))
			}

			combined := filepath.Join(dst, VoteKeyFile)
			var keys []map[string]string
			body := []byte(readFile(combined))
			require.NoError(t, json.Unmarshal(body, &keys))
			got := make([]string, 0, len(keys))
			for _, k := range keys {
				got = append(got, k["cborHex"])
			}
			assert.Equal(t, tc.want, got)
			info, err := os.Stat(combined)
			require.NoError(t, err)
			assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
		})
	}
}
