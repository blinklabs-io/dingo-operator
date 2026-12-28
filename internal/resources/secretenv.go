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
	"errors"
	"fmt"
	"strings"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
)

// ValidateSpecEnv checks spec.env. Its values come from Secrets and
// ConfigMaps the operator does not read, so a name the operator sets, or
// whose value it inspects in spec.environment to decide what it renders,
// stays with spec.environment: a Secret behind it would change Dingo's
// behaviour without the operator seeing the value.
func ValidateSpecEnv(dn *dingov1alpha1.DingoNode) error {
	if len(dn.Spec.Env) == 0 {
		return nil
	}
	reserved := operatorEnvNames(dn)
	seen := make(map[string]bool, len(dn.Spec.Env))
	for i, e := range dn.Spec.Env {
		if e.Name == "" {
			return fmt.Errorf("spec.env[%d] needs a name", i)
		}
		if e.ValueFrom == nil || e.Value != "" {
			return fmt.Errorf(
				"spec.env[%d] (%s) must use valueFrom; put plain values in "+
					"spec.environment",
				i, e.Name,
			)
		}
		if err := checkValueFrom(e.ValueFrom); err != nil {
			return fmt.Errorf("spec.env[%d] (%s) valueFrom %w", i, e.Name, err)
		}
		if seen[e.Name] {
			return fmt.Errorf("spec.env[%d] (%s) is listed twice", i, e.Name)
		}
		seen[e.Name] = true
		if _, ok := dn.Spec.Environment[e.Name]; ok {
			return fmt.Errorf(
				"spec.env[%d] (%s) is also set in spec.environment",
				i, e.Name,
			)
		}
		if !userAgentEnv(dn, e.Name) && (reserved[e.Name] ||
			strings.HasPrefix(e.Name, cardanoEnvPrefix) ||
			strings.HasPrefix(e.Name, blockfrostTLSEnvPrefix)) {
			return fmt.Errorf(
				"spec.env[%d] (%s) is managed by the operator; set it with "+
					"spec.environment or the matching spec field",
				i, e.Name,
			)
		}
	}
	return nil
}

// cardanoEnvPrefix is reserved but for userAgentEnv: Dingo reads every setting
// under it as well (envconfig.Process("cardano", ...)), so CARDANO_X aliases
// X. Any other setting a reference would carry has a name outside it.
const cardanoEnvPrefix = "CARDANO_"

// userAgentEnv reports whether name, with or without the CARDANO_ prefix, is a
// signing agent setting the operator neither renders nor reads on dn: one of a
// single-pool node that signs through an agent. A pool list sets them per
// pool. The other poolsManagedEnv names stay reserved on every node: they
// decide which key or agent signs, which the forger fence must see, so a
// Secret must not carry them.
func userAgentEnv(dn *dingov1alpha1.DingoNode, name string) bool {
	if !UsesSigningAgent(dn) || UsesPoolList(dn) {
		return false
	}
	switch strings.TrimPrefix(name, cardanoEnvPrefix) {
	case "SHELLEY_KES_AGENT_CA_FILE",
		"SHELLEY_KES_AGENT_PROFILE",
		"SHELLEY_KES_AGENT_SHARED":
		return true
	}
	return false
}

// blockfrostTLSEnvPrefix names the Blockfrost TLS settings, whose values
// blockfrostHostRefused parses.
const blockfrostTLSEnvPrefix = "DINGO_PLUGINS_API_BLOCKFROST_CONFIG_TLS"

// checkValueFrom requires exactly one source, complete enough for
// Kubernetes to accept the container.
func checkValueFrom(src *corev1.EnvVarSource) error {
	n := 0
	if r := src.SecretKeyRef; r != nil {
		n++
		if r.Name == "" || r.Key == "" {
			return errors.New("secretKeyRef needs a name and a key")
		}
	}
	if r := src.ConfigMapKeyRef; r != nil {
		n++
		if r.Name == "" || r.Key == "" {
			return errors.New("configMapKeyRef needs a name and a key")
		}
	}
	if r := src.FieldRef; r != nil {
		n++
		if r.FieldPath == "" {
			return errors.New("fieldRef needs a fieldPath")
		}
	}
	if r := src.ResourceFieldRef; r != nil {
		n++
		if r.Resource == "" {
			return errors.New("resourceFieldRef needs a resource")
		}
	}
	if src.FileKeyRef != nil {
		return errors.New("fileKeyRef is not supported")
	}
	if n != 1 {
		return errors.New("must set exactly one of secretKeyRef, " +
			"configMapKeyRef, fieldRef or resourceFieldRef")
	}
	return nil
}

// specEnvSet reports whether spec.env names the variable. The operator only
// ever learns that a referenced value exists, never what it is.
func specEnvSet(dn *dingov1alpha1.DingoNode, name string) bool {
	for _, e := range dn.Spec.Env {
		if e.Name == name {
			return true
		}
	}
	return false
}

// operatorEnvNames returns every variable the operator renders for dn or
// reads from spec.environment, whatever the node's current settings.
func operatorEnvNames(dn *dingov1alpha1.DingoNode) map[string]bool {
	names := map[string]bool{
		"CARDANO_PORT":            true,
		"CARDANO_PRIVATE_PORT":    true,
		"CARDANO_METRICS_PORT":    true,
		"DINGO_HEALTH_PORT":       true,
		"DINGO_STORAGE_MODE":      true,
		shutdownTimeoutEnv:        true,
		VoteKeyEnv:                true,
		"CARDANO_" + VoteKeyEnv:   true,
		HistoryExpiryEnabledEnv:   true,
		HistoryExpiryFrequencyEnv: true,
		"CARDANO_HISTORYEXPIRY_" + HistoryExpiryEnabledEnv:   true,
		"CARDANO_HISTORYEXPIRY_" + HistoryExpiryFrequencyEnv: true,
	}
	for _, list := range [][]string{poolsManagedEnv, signingAgentManagedEnv} {
		for _, name := range list {
			names[name] = true
		}
	}
	for _, l := range apiListeners(dn) {
		for _, name := range l.portEnvs {
			names[name] = true
		}
		names[l.hostEnv] = true
		names[l.providerHostEnv] = true
		names["DINGO_PLUGINS_API_"+strings.ToUpper(l.name)+"_CONFIG_HOST"] = true
	}
	// Read by value: the Leios check, the Blockfrost host guard and the
	// UTxO RPC TLS paths.
	names["DINGO_RUN_MODE"] = true
	names["DINGO_API_TLS_MODE"] = true
	names["TLS_CERT_FILE_PATH"] = true
	names["TLS_KEY_FILE_PATH"] = true
	names["DINGO_MIDNIGHT_ENABLED"] = true
	names["DINGO_MIDNIGHT_SERVER_ENABLED"] = true
	if UsesBarkTLS(dn) {
		for _, name := range barkTLSManagedEnv {
			names[name] = true
		}
	}
	delete(names, "")
	plain := *dn
	plain.Spec.Env = nil
	// Names gated on reconcile-time options render only once their inputs
	// exist (the topology ConfigMap, the keys, a staged vote key), so take
	// the names of both renders.
	full := RenderOptions{
		HasTopology:  true,
		MountKeys:    true,
		MountVoteKey: true,
		Replicas:     1,
	}
	if bp := dn.Spec.BlockProducer; bp != nil {
		for _, pool := range bp.Pools {
			full.Pools = append(full.Pools, RenderPool{
				PoolID: pool.PoolID, HasVote: true,
			})
		}
	}
	for _, opts := range []RenderOptions{{}, full} {
		for _, e := range BuildEnv(&plain, opts) {
			names[e.Name] = true
		}
	}
	return names
}
