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
	"cmp"
	"slices"
	"strings"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
)

// bootstrapEnvKeys are the settings "dingo mithril sync" shares with "dingo
// serve" that the Mithril bootstrap takes from spec.environment. Each is also
// accepted under Dingo's CARDANO_ spelling, which takes precedence there.
var bootstrapEnvKeys = []string{
	"DINGO_STORAGE_MODE",
	HistoryExpiryEnabledEnv,
	HistoryExpiryFrequencyEnv,
	// Mithril client settings only: the DINGO_MITHRIL_ prefix also covers
	// the aggregator server and signer, whose settings name secret keys.
	"DINGO_MITHRIL_AGGREGATOR_URL",
	"DINGO_MITHRIL_ALLOW_INSECURE_HTTP",
	"DINGO_MITHRIL_BACKEND",
	"DINGO_MITHRIL_PINNED_DIGEST",
	"DINGO_MITHRIL_DOWNLOAD_DIR",
	"DINGO_MITHRIL_DOWNLOAD_IDLE_TIMEOUT",
	"DINGO_MITHRIL_DOWNLOAD_MAX_IDLE_RETRIES",
	"DINGO_MITHRIL_DOWNLOAD_MAX_BYTES",
	"DINGO_MITHRIL_CLEANUP",
	"DINGO_MITHRIL_VERIFY_CERTS",
	// The bootstrap refuses to run with delegator inactivity enabled.
	"DINGO_DELEGATOR_INACTIVITY_ENABLED",
	"DINGO_DELEGATOR_INACTIVITY",
	// Database and UTxO set tuning.
	"DINGO_DATABASE_WORKERS",
	"DINGO_DATABASE_QUEUE_SIZE",
	"DINGO_LEDGER_UTXO_CHECKPOINT_KEEP",
	"DINGO_LEDGER_UTXO_BLOCK_CACHE_SIZE",
	"DINGO_LEDGER_UTXO_MEM_TABLE_SIZE",
	// Ledger rules applied if the bootstrap replays blocks.
	"DINGO_START_ERA",
	"DINGO_CIP0203_ENABLED",
	"DINGO_MIN_POOL_MARGIN",
	"DINGO_PLEDGE_LEVERAGE_ENABLED",
	"DINGO_PLEDGE_LEVERAGE",
	"DINGO_FULL_POT_REWARDS_ENABLED",
	"DINGO_UNSAFE_FULL_POT_REWARDS_ON_STANDARD_NETWORKS",
	// Logging, tracing and the metrics listener.
	"DINGO_LOGGING_FORMAT",
	"DINGO_LOGGING_LEVEL",
	"DINGO_METRICS_BIND_ADDR",
	"DINGO_TRACING_ENABLED",
	"DINGO_TRACING_COMPLETE",
	"DINGO_TRACING_TRANSPORT_CAPACITY",
	"DINGO_TRACING_ENDPOINT",
	"DINGO_TRACING_SERVICE_NAME",
	"DINGO_TRACING_SAMPLE_RATIO",
	"DINGO_TRACING_ALWAYS_SAMPLE_POOLS",
	"DINGO_TRACING_STDOUT",
}

// bootstrapEnvPrefixes are the families with open-ended names: the storage
// plugins' provider and config variables (which include Badger tuning) and
// the OpenTelemetry SDK's.
var bootstrapEnvPrefixes = []string{
	"DINGO_PLUGINS_STORAGE_BLOB_",
	"DINGO_PLUGINS_STORAGE_IMMUTABLE_",
	"DINGO_PLUGINS_STORAGE_METADATA_",
	"OTEL_",
}

// validateHistoricalEnv has no DINGO_ name.
const validateHistoricalEnv = "CARDANO_VALIDATE_HISTORICAL"

func isBootstrapEnv(name string) bool {
	if name == validateHistoricalEnv ||
		slices.ContainsFunc(bootstrapEnvPrefixes, func(prefix string) bool {
			return strings.HasPrefix(name, prefix)
		}) {
		return true
	}
	return slices.ContainsFunc(bootstrapEnvKeys, func(key string) bool {
		return name == key || (strings.HasPrefix(name, "CARDANO_") &&
			strings.HasSuffix(name, "_"+key))
	})
}

// bootstrapEnvironment returns the spec.environment entries the Mithril
// bootstrap shares with the node. spec.env is not included.
func bootstrapEnvironment(dn *dingov1alpha1.DingoNode) map[string]string {
	env := make(map[string]string)
	for name, value := range dn.Spec.Environment {
		if isBootstrapEnv(name) {
			env[name] = value
		}
	}
	return env
}

// sortEnvAs orders env as reference does, keeping its values. $(VAR) expands
// only from earlier entries, so the order decides what an override resolves to.
// Names that reference lacks go last, in their existing order.
func sortEnvAs(env, reference []corev1.EnvVar) {
	position := make(map[string]int, len(reference))
	for i, e := range reference {
		position[e.Name] = i
	}
	rank := func(e corev1.EnvVar) int {
		if i, ok := position[e.Name]; ok {
			return i
		}
		return len(reference)
	}
	slices.SortStableFunc(env, func(a, b corev1.EnvVar) int {
		return cmp.Compare(rank(a), rank(b))
	})
}

// sharedSettingsEnv renders the typed settings that both the node and the
// Mithril bootstrap take.
func sharedSettingsEnv(dn *dingov1alpha1.DingoNode) []corev1.EnvVar {
	env := tracingEnv(dn)
	env = append(env, otlpEnv(dn)...)
	env = append(env, loggingEnv(dn)...)
	return append(env, historyExpiryEnv(dn)...)
}
