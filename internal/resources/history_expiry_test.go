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
	"strings"
	"testing"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func historyExpiryRelay() *dingov1alpha1.DingoNode {
	dn := relayNode()
	dn.Spec.Image.Tag = "0.95.0"
	return dn
}

func containerEnv(c corev1.Container) map[string]string {
	m := make(map[string]string, len(c.Env))
	for _, e := range c.Env {
		m[e.Name] = e.Value
	}
	return m
}

func mithrilInitEnv(
	t *testing.T,
	dn *dingov1alpha1.DingoNode,
) map[string]string {
	t.Helper()
	sts := BuildStatefulSet(dn, RenderOptions{Replicas: 1})
	return containerEnv(mithrilInitContainer(t, sts.Spec.Template.Spec))
}

func TestHistoryExpiryDisabledRendersNothing(t *testing.T) {
	dn := historyExpiryRelay()

	env := envMap(dn, RenderOptions{})
	assert.NotContains(t, env, HistoryExpiryEnabledEnv)
	assert.NotContains(t, env, HistoryExpiryFrequencyEnv)

	initEnv := mithrilInitEnv(t, dn)
	assert.NotContains(t, initEnv, HistoryExpiryEnabledEnv)
	assert.NotContains(t, initEnv, HistoryExpiryFrequencyEnv)
}

func TestHistoryExpiryRendersInMainContainer(t *testing.T) {
	dn := historyExpiryRelay()
	dn.Spec.HistoryExpiry.Enabled = true

	env := envMap(dn, RenderOptions{})
	assert.Equal(t, "true", env[HistoryExpiryEnabledEnv])
	assert.NotContains(t, env, HistoryExpiryFrequencyEnv)
}

// dingo mithril sync decides from these whether to keep the immutable chunk
// files, and dingo serve refuses history expiry over a database that kept
// them, so the bootstrap must see the same setting as the node.
func TestHistoryExpiryRendersInMithrilInit(t *testing.T) {
	dn := historyExpiryRelay()
	enabled := true
	dn.Spec.Mithril.Enabled = &enabled
	dn.Spec.HistoryExpiry.Enabled = true

	assert.Equal(t, "true", mithrilInitEnv(t, dn)[HistoryExpiryEnabledEnv])
}

func TestHistoryExpiryFrequencyRendered(t *testing.T) {
	dn := historyExpiryRelay()
	dn.Spec.HistoryExpiry.Enabled = true
	dn.Spec.HistoryExpiry.Frequency = &metav1.Duration{
		Duration: 30 * time.Minute,
	}

	assert.Equal(t, "30m0s",
		envMap(dn, RenderOptions{})[HistoryExpiryFrequencyEnv])
	assert.Equal(t, "30m0s", mithrilInitEnv(t, dn)[HistoryExpiryFrequencyEnv])
}

func TestHistoryExpiryWithoutMithrilStillRendersMain(t *testing.T) {
	dn := historyExpiryRelay()
	disabled := false
	dn.Spec.Mithril.Enabled = &disabled
	dn.Spec.HistoryExpiry.Enabled = true

	sts := BuildStatefulSet(dn, RenderOptions{Replicas: 1})
	for _, c := range sts.Spec.Template.Spec.InitContainers {
		require.NotEqual(t, mithrilInitName, c.Name)
	}
	node := sts.Spec.Template.Spec.Containers[0]
	assert.Equal(t, "true", containerEnv(node)[HistoryExpiryEnabledEnv])
}

func TestSupportsHistoryExpiry(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)
	tests := []struct {
		name  string
		image dingov1alpha1.ImageSpec
		want  bool
	}{
		{"before floor", dingov1alpha1.ImageSpec{Tag: "0.94.2"}, false},
		{"floor", dingov1alpha1.ImageSpec{Tag: "0.95.0"}, true},
		{"next major", dingov1alpha1.ImageSpec{Tag: "1.0.0"}, true},
		{"default tag", dingov1alpha1.ImageSpec{}, false},
		{
			"custom repository without capability version",
			dingov1alpha1.ImageSpec{
				Repository: "registry.example/dingo",
				Tag:        "dev",
			},
			true,
		},
		{
			"digest with old capability version",
			dingov1alpha1.ImageSpec{
				Tag:               "0.95.0",
				Digest:            digest,
				CapabilityVersion: "0.94.0",
			},
			false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dn := relayNode()
			dn.Spec.Image = tt.image
			assert.Equal(t, tt.want, SupportsHistoryExpiry(dn))
		})
	}
}
