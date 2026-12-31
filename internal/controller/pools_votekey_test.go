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
	"bytes"
	"context"
	"encoding/hex"
	"testing"

	"github.com/blinklabs-io/dingo-operator/internal/resources"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckPoolListVoteKey(t *testing.T) {
	t.Parallel()
	envelope := voteEnvelope(t, 42)
	rawHex := []byte(hex.EncodeToString(scalar32(42)))
	for _, tc := range []struct {
		name string
		tag  string
		env  map[string]string
		file string
		key  []byte
		// wantErr is a fragment of the refusal; empty means accepted.
		wantErr string
	}{
		{name: "vote.skey", tag: "0.100.0", file: keyFileVote, key: envelope},
		{name: "bls.skey", tag: "0.100.0", file: keyFileBLS, key: envelope},
		{
			name: "dijkstra", tag: "0.100.0", file: keyFileVote, key: envelope,
			env: map[string]string{"CARDANO_NETWORK": "dijkstra"},
		},
		{name: "no vote key", tag: "0.99.0"},
		{
			name: "older image", tag: "0.99.9", file: keyFileVote,
			key: envelope, wantErr: "v0.100.0 or later",
		},
		{
			name: "musashi", tag: "0.100.0", file: keyFileVote, key: envelope,
			env:     map[string]string{"CARDANO_NETWORK": "musashi"},
			wantErr: "Leios",
		},
		{
			name: "leios run mode", tag: "0.100.0", file: keyFileBLS,
			key: envelope, env: map[string]string{"DINGO_RUN_MODE": "leios"},
			wantErr: "Leios",
		},
		{
			name: "raw hex", tag: "0.100.0", file: keyFileBLS, key: rawHex,
			wantErr: "bls.skey must be a text envelope",
		},
		{
			// bytes.TrimSpace strips U+00A0, but JSON does not allow it.
			name: "trailing non-JSON whitespace", tag: "0.100.0",
			file:    keyFileVote,
			key:     append(bytes.Clone(envelope), "\u00a0"...),
			wantErr: "vote.skey must be a text envelope",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dn := poolListNode("bp", "ns", 0, newTestPools(t, "a", "b")...)
			dn.Spec.Image.Tag = tc.tag
			dn.Spec.Environment = tc.env
			data := map[string][]byte{}
			if tc.file != "" {
				data[tc.file] = tc.key
			}
			err := checkPoolListVoteKey(dn, data)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

func TestReconcilePoolKeysAppliesTheVoteKeyRule(t *testing.T) {
	t.Parallel()
	envelope := voteEnvelope(t, 42)
	rawHex := []byte(hex.EncodeToString(scalar32(42)))
	for _, tc := range []struct {
		name string
		tag  string
		key  []byte
		kept bool
	}{
		{name: "envelope", tag: "0.100.0", key: envelope, kept: true},
		{name: "older image", tag: "0.99.9", key: envelope},
		{name: "raw hex", tag: "0.100.0", key: rawHex},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pools := newTestPools(t, "a", "b")
			dn := poolListNode("bp", "ns", 0, pools...)
			dn.Spec.Image.Tag = tc.tag
			voting := poolSecret(t, "ns", pools[0], 0)
			voting.Data[keyFileVote] = tc.key
			c := conflictClient(t, dn, voting,
				poolSecret(t, "ns", pools[1], 0))

			opts := resources.RenderOptions{MountKeys: true, Replicas: 1}
			_, _, err := poolReconciler(c).reconcilePoolKeys(
				context.Background(), dn, &opts, false)
			require.NoError(t, err)

			voters := map[string]bool{}
			for _, p := range opts.Pools {
				voters[p.PoolID] = p.HasVote
			}
			want := map[string]bool{pools[1].id: false}
			if tc.kept {
				want[pools[0].id] = true
			}
			assert.Equal(t, want, voters)
		})
	}
}
