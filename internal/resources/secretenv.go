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
	"fmt"
	"strings"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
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
		if reserved[e.Name] {
			return fmt.Errorf(
				"spec.env[%d] (%s) is managed by the operator; set it with "+
					"spec.environment or the matching spec field",
				i, e.Name,
			)
		}
	}
	return nil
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
	names["DINGO_MIDNIGHT_ENABLED"] = true
	names["DINGO_MIDNIGHT_SERVER_ENABLED"] = true
	delete(names, "")
	plain := *dn
	plain.Spec.Env = nil
	for _, e := range BuildEnv(&plain, RenderOptions{}) {
		names[e.Name] = true
	}
	return names
}
