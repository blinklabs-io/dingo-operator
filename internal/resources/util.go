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
	"sort"
	"strconv"
	"strings"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// defaultStorageSize is used when persistence.size is unset.
func defaultStorageSize() resource.Quantity {
	return resource.MustParse("60Gi")
}

// sortedKeys returns the keys of m in deterministic order.
func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// HasDefaultMithrilAggregator reports whether Dingo knows an aggregator for
// the named network without an explicit URL.
func HasDefaultMithrilAggregator(network string) bool {
	switch network {
	case "mainnet", "preprod", "preview":
		return true
	default:
		return false
	}
}

// MithrilEnabled reports whether Mithril bootstrap should be rendered.
// An explicit enabled value wins. Otherwise an explicit aggregator enables
// bootstrap on any network, and only networks with a built-in aggregator use
// the implicit default.
func MithrilEnabled(dn *dingov1alpha1.DingoNode) bool {
	if dn.Spec.Mithril.Enabled != nil {
		return *dn.Spec.Mithril.Enabled
	}
	return dn.Spec.Mithril.AggregatorURL != "" ||
		HasDefaultMithrilAggregator(dn.Spec.Network)
}

const prepareBlockProducerKeysScript = `set -eu
source_dir="${DINGO_KEYS_SOURCE:-/var/run/dingo-keys-source}"
destination_dir="${DINGO_KEYS_DESTINATION:-/keys}"
umask 077
for name in vrf.skey kes.skey; do
  cp "${source_dir}/${name}" "${destination_dir}/${name}"
done
# The operational certificate is opcert.cert or, as in the dingo Helm chart,
# node.cert. Dingo is always pointed at /keys/opcert.cert.
cert=node.cert
if [ -s "${source_dir}/opcert.cert" ]; then
  cert=opcert.cert
fi
cp "${source_dir}/${cert}" "${destination_dir}/opcert.cert"
chmod 0600 \
  "${destination_dir}/vrf.skey" \
  "${destination_dir}/kes.skey" \
  "${destination_dir}/opcert.cert"
# vote.skey (or the dingo Helm chart's bls.skey) is the optional Leios vote
# signing key; Dingo requires it to be owner-only.
vote=
if [ -s "${source_dir}/vote.skey" ]; then
  vote=vote.skey
elif [ -s "${source_dir}/bls.skey" ]; then
  vote=bls.skey
fi
if [ -n "${vote}" ]; then
  cp "${source_dir}/${vote}" "${destination_dir}/vote.skey"
  chmod 0600 "${destination_dir}/vote.skey"
fi
`

// prepareSigningAgentKeysScript stages the keys of a block producer that signs
// through a remote agent. It is prepareBlockProducerKeysScript without
// kes.skey: the agent holds the KES key, and one left in the Secret is never
// copied into the node. It is a separate script so the init container of a
// node with a local KES key stays byte-identical.
const prepareSigningAgentKeysScript = `set -eu
source_dir="${DINGO_KEYS_SOURCE:-/var/run/dingo-keys-source}"
destination_dir="${DINGO_KEYS_DESTINATION:-/keys}"
umask 077
cp "${source_dir}/vrf.skey" "${destination_dir}/vrf.skey"
# The operational certificate is opcert.cert or, as in the dingo Helm chart,
# node.cert. Dingo is always pointed at /keys/opcert.cert.
cert=node.cert
if [ -s "${source_dir}/opcert.cert" ]; then
  cert=opcert.cert
fi
cp "${source_dir}/${cert}" "${destination_dir}/opcert.cert"
chmod 0600 \
  "${destination_dir}/vrf.skey" \
  "${destination_dir}/opcert.cert"
# vote.skey (or the dingo Helm chart's bls.skey) is the optional Leios vote
# signing key; Dingo requires it to be owner-only.
vote=
if [ -s "${source_dir}/vote.skey" ]; then
  vote=vote.skey
elif [ -s "${source_dir}/bls.skey" ]; then
  vote=bls.skey
fi
if [ -n "${vote}" ]; then
  cp "${source_dir}/${vote}" "${destination_dir}/vote.skey"
  chmod 0600 "${destination_dir}/vote.skey"
fi
`

// preparePostQuantumKeysScript stages a post-quantum block producer's keys.
// vrf.skey, opcert.cert and optional vote.skey go to the read-only memory
// volume as usual, while kes.skey is seeded onto the persistent data volume so
// Dingo can write evolved periods in place and keep them across pod restarts.
// Re-runs preserve the evolved key while the source Secret's kes.skey digest is
// unchanged, and replace it when a rotation delivers a new Secret.
const preparePostQuantumKeysScript = `set -eu
source_dir="${DINGO_KEYS_SOURCE:-/var/run/dingo-keys-source}"
destination_dir="${DINGO_KEYS_DESTINATION:-/keys}"
pq_kes_dir="${DINGO_PQ_KES_DIR:-` + pqKESDir + `}"
umask 077
cp "${source_dir}/vrf.skey" "${destination_dir}/vrf.skey"
# The operational certificate is opcert.cert or, as in the dingo Helm chart,
# node.cert. Dingo is always pointed at /keys/opcert.cert.
cert=node.cert
if [ -s "${source_dir}/opcert.cert" ]; then
  cert=opcert.cert
fi
cp "${source_dir}/${cert}" "${destination_dir}/opcert.cert"
chmod 0600 \
  "${destination_dir}/vrf.skey" \
  "${destination_dir}/opcert.cert"
mkdir -p "${pq_kes_dir}"
chmod 0700 "${pq_kes_dir}"
hash_out="$(sha256sum "${source_dir}/kes.skey")"
want="${hash_out%% *}"
[ -n "${want}" ]
if [ ! -s "${pq_kes_dir}/kes.skey" ] ||
  [ ! -s "${pq_kes_dir}/.source-sha256" ] ||
  [ "$(cat "${pq_kes_dir}/.source-sha256")" != "${want}" ]; then
  rm -f "${pq_kes_dir}/.kes.skey.new" "${pq_kes_dir}/.source-sha256.new"
  cp "${source_dir}/kes.skey" "${pq_kes_dir}/.kes.skey.new"
  chmod 0600 "${pq_kes_dir}/.kes.skey.new"
  copied_out="$(sha256sum "${pq_kes_dir}/.kes.skey.new")"
  copied="${copied_out%% *}"
  [ -n "${copied}" ]
  printf '%s\n' "${copied}" > "${pq_kes_dir}/.source-sha256.new"
  chmod 0600 "${pq_kes_dir}/.source-sha256.new"
  mv -f "${pq_kes_dir}/.kes.skey.new" "${pq_kes_dir}/kes.skey"
  rm -f "${pq_kes_dir}/kes.skey.evolved" "${pq_kes_dir}"/.kes-evolved-*
  mv -f "${pq_kes_dir}/.source-sha256.new" "${pq_kes_dir}/.source-sha256"
else
  chmod 0600 "${pq_kes_dir}/kes.skey"
fi
# vote.skey (or the dingo Helm chart's bls.skey) is the optional Leios vote
# signing key; Dingo requires it to be owner-only.
vote=
if [ -s "${source_dir}/vote.skey" ]; then
  vote=vote.skey
elif [ -s "${source_dir}/bls.skey" ]; then
  vote=bls.skey
fi
if [ -n "${vote}" ]; then
  cp "${source_dir}/${vote}" "${destination_dir}/vote.skey"
  chmod 0600 "${destination_dir}/vote.skey"
fi
`

// keysScript returns the staging script for dn's keys: an agent-signed node
// never stages kes.skey, and a post-quantum node seeds kes.skey onto its
// persistent data volume while keeping the classical script byte-identical.
func keysScript(dn *dingov1alpha1.DingoNode, opts RenderOptions) string {
	if UsesSigningAgent(dn) {
		return prepareSigningAgentKeysScript
	}
	if opts.PostQuantumKeys {
		return preparePostQuantumKeysScript
	}
	return prepareBlockProducerKeysScript
}

// dataVolumeOwner returns the uid and group adopted data volume entries are
// given, and whether the uid is known. A custom pod security context without
// runAsUser leaves the uid to the image, so ownership cannot be fixed. The
// group is the fsGroup: Dingo's own files under the setgid volume root inherit
// it, and the kubelet's OnRootMismatch check compares the root against it.
func dataVolumeOwner(dn *dingov1alpha1.DingoNode) (int64, int64, bool) {
	context := podSecurityContext(dn)
	if context.RunAsUser == nil || context.FSGroup == nil {
		return 0, 0, false
	}
	return *context.RunAsUser, *context.FSGroup, true
}

// dataVolumeScript sets the sticky bit on the volume root and, when the runtime
// user is known, hands entries owned by anyone else to it. The sticky bit makes
// the runtime user unable to rename a temporary file over an entry another UID
// owns, even where the group may write it. Matching on ownership leaves an
// already adopted volume untouched, so a restart does not rewrite the chain.
// set -e keeps a failed chmod from being masked by the find that follows it.
func dataVolumeScript(uid, gid int64, owned bool) string {
	script := "[ -k " + dataMountPath + " ] || chmod +t " + dataMountPath
	if !owned {
		return script
	}
	u := strconv.FormatInt(uid, 10)
	return "set -e\n" + script + "\nfind " + dataMountPath + " -xdev ! -user " +
		u + " -exec chown -h " + u + ":" + strconv.FormatInt(gid, 10) + " {} +"
}

// initContainers sets the sticky bit on the data volume root, creates the
// socket directory under /ipc, prepares private key files when mounted and
// builds the Mithril bootstrap init container when enabled. The Secret source
// can be widened by a pod fsGroup, so Dingo reads an owner-only copy from a
// memory-backed volume.
func initContainers(
	dn *dingov1alpha1.DingoNode,
	opts RenderOptions,
) []corev1.Container {
	// The fsGroup volume root is group-writable and setgid. Dingo refuses a
	// group-writable ancestor without the sticky bit, since any other member
	// of the group could rename entries under it. The kubelet's fsGroup
	// permission change keeps a sticky bit that is already set.
	uid, gid, owned := dataVolumeOwner(dn)
	containers := []corev1.Container{{
		Name:            dataStickyInitName,
		Image:           ImageRef(dn),
		ImagePullPolicy: pullPolicy(dn),
		Command: []string{
			"/bin/sh",
			"-c",
			dataVolumeScript(uid, gid, owned),
		},
		VolumeMounts: []corev1.VolumeMount{
			{Name: opts.dataVolume(), MountPath: dataMountPath},
		},
		SecurityContext: dataStickySecurityContext(owned),
		Resources:       dn.Spec.Resources,
	}, {
		// Runs as the pod's user, the same one Dingo runs as, so Dingo owns
		// the socket directory: v0.94.0 accepts only a parent it or root
		// owns. chmod sets the mode whatever the runtime's umask is.
		Name:            ipcInitName,
		Image:           ImageRef(dn),
		ImagePullPolicy: pullPolicy(dn),
		Command: []string{
			"/bin/sh",
			"-c",
			"mkdir -p " + ipcSocketDir + " && chmod 0755 " + ipcSocketDir,
		},
		VolumeMounts: []corev1.VolumeMount{
			{Name: tmpVolumeName, MountPath: "/tmp"},
			{Name: ipcVolumeName, MountPath: ipcMountPath},
		},
		SecurityContext: containerSecurityContext(),
		Resources:       dn.Spec.Resources,
	}}
	if mountsBlockProducerKeys(dn, opts) {
		script := keysScript(dn, opts)
		mounts := []corev1.VolumeMount{
			{
				Name:      keysSourceName,
				MountPath: keysSourcePath,
				ReadOnly:  true,
			},
			{
				Name:      keysVolumeName,
				MountPath: keysMountPath,
			},
		}
		if rendersPools(dn, opts) {
			script = preparePoolListKeysScript
			if stagesCombinedVoteKeys(dn, opts) {
				script += combineVoteKeysScript
			}
			mounts = append(
				poolSourceMounts(opts),
				corev1.VolumeMount{
					Name:      keysVolumeName,
					MountPath: keysMountPath,
				},
			)
		} else if !UsesSigningAgent(dn) && opts.PostQuantumKeys {
			mounts = append(mounts, corev1.VolumeMount{
				Name:      opts.dataVolume(),
				MountPath: dataMountPath,
			})
		}
		containers = append(containers, corev1.Container{
			Name:            keysInitName,
			Image:           ImageRef(dn),
			ImagePullPolicy: pullPolicy(dn),
			Command: []string{
				"/bin/sh",
				"-c",
				script,
			},
			VolumeMounts:    mounts,
			SecurityContext: containerSecurityContext(),
			Resources:       dn.Spec.Resources,
		})
	}
	if !MithrilEnabled(dn) {
		return containers
	}
	// Completion is tracked by an explicit marker pair, not by the presence of
	// the database file. A restore interrupted after metadata.sqlite appears
	// but before the chain is complete is indistinguishable from success by
	// file existence alone, and the old check took that branch and handed the
	// node a partial database.
	//
	// The started marker separates the two cases the completion marker cannot:
	// a volume written by an operator version that predates these markers
	// (adopted as complete, preserving its behaviour) versus a bootstrap this
	// container began and did not finish (resumed). Resuming is safe and cheap
	// -- dingo mithril sync pins its artifact and records per-immutable-file
	// progress, so it continues rather than restarting, and no-ops once the
	// marker is at the latest artifact. Re-running unconditionally is not an
	// option: catch-up against a complete database is core-storage-mode only.
	//
	// ForceResync is one-shot per false-to-true transition. The wipe leaves
	// the resync marker behind (the glob skips dotfiles), so a later init run
	// with the field still true -- a restart, key rotation or config roll --
	// does not wipe again. An init run with the field false removes the marker,
	// which re-arms the next time it is set true. A failed wipe aborts under
	// set -e before the marker is written, so the next run wipes again rather
	// than adopting leftovers.
	//
	// The wipe skips mountpoints. The Dingo image declares VOLUME /data/db, so
	// the container runtime mounts a volume inside the data PVC in every
	// container of the pod, init containers included. rm cannot remove a
	// mountpoint ("Operation not permitted"), and under set -e that would abort
	// before the resync marker is written and crash-loop the init container.
	// The database lives directly under the data dir, not in that volume, so
	// leaving the mountpoint in place loses nothing.
	//
	// dingo serve independently refuses to start on an incomplete sync, so a
	// marker bug fails loudly at startup rather than forging on partial state.
	const script = `set -eu
DB="${CARDANO_DATABASE_PATH}/metadata.sqlite"
DONE="${CARDANO_DATABASE_PATH}/.mithril-bootstrap-complete"
STARTED="${CARDANO_DATABASE_PATH}/.mithril-bootstrap-started"
RESYNCED="${CARDANO_DATABASE_PATH}/.mithril-force-resync-done"
if [ "${FORCE_RESYNC:-false}" = "true" ]; then
  if [ -f "$RESYNCED" ]; then
    echo "force resync already performed; set mithril.forceResync to false to re-arm"
  else
    echo "force resync requested; removing existing database"
    rm -f "$DONE" "$STARTED"
    set --
    for entry in "${CARDANO_DATABASE_PATH:?}"/*; do
      [ -e "$entry" ] || [ -L "$entry" ] || continue
      if mountpoint -q "$entry"; then
        echo "keeping mountpoint $entry"
        continue
      fi
      set -- "$@" "$entry"
    done
    rm -rf -- "$@"
    touch "$RESYNCED"
  fi
else
  rm -f "$RESYNCED"
fi
if [ -f "$DONE" ]; then
  echo "mithril bootstrap already complete; skipping"
  exit 0
fi
if [ -f "$DB" ] && [ ! -f "$STARTED" ]; then
  echo "pre-existing database with no bootstrap marker; adopting as complete"
  touch "$DONE"
  exit 0
fi
if [ -f "$STARTED" ]; then
  echo "previous mithril bootstrap did not complete; resuming"
else
  echo "bootstrapping via dingo mithril sync"
fi
touch "$STARTED"
dingo mithril sync
touch "$DONE"
echo "mithril bootstrap complete"
`
	verify := dn.Spec.Mithril.VerifyCertificates == nil ||
		*dn.Spec.Mithril.VerifyCertificates
	env := []corev1.EnvVar{
		{Name: "CARDANO_NETWORK", Value: dn.Spec.Network},
		{Name: "CARDANO_DATABASE_PATH", Value: dataMountPath},
		{Name: "DINGO_STORAGE_MODE", Value: storageMode(dn)},
		{
			Name:  "FORCE_RESYNC",
			Value: strconv.FormatBool(dn.Spec.Mithril.ForceResync),
		},
		{Name: "DINGO_MITHRIL_VERIFY_CERTS", Value: strconv.FormatBool(verify)},
	}
	// The bootstrap must agree with the node: for one, dingo mithril sync
	// keeps immutable chunk files unless history expiry is on, and dingo serve
	// refuses expiry over them.
	env = append(env, sharedSettingsEnv(dn)...)
	if dn.Spec.NetworkMagic != nil {
		env = append(
			env,
			corev1.EnvVar{
				Name:  "CARDANO_NETWORK_MAGIC",
				Value: strconv.FormatInt(*dn.Spec.NetworkMagic, 10),
			},
		)
	}
	if dn.Spec.Mithril.AggregatorURL != "" {
		env = append(
			env,
			corev1.EnvVar{
				Name:  "DINGO_MITHRIL_AGGREGATOR_URL",
				Value: dn.Spec.Mithril.AggregatorURL,
			},
		)
	}
	// A custom network's genesis is not built into Dingo, so "dingo mithril
	// sync" must be pointed at the mounted config bundle just like the main
	// container; otherwise it fails to load config.json before bootstrap.
	mounts := []corev1.VolumeMount{
		{Name: opts.dataVolume(), MountPath: dataMountPath},
		{Name: tmpVolumeName, MountPath: "/tmp"},
	}
	if dn.Spec.ConfigRef != "" {
		env = append(env, corev1.EnvVar{
			Name:  "CARDANO_CONFIG",
			Value: configBundleMountPath + "/" + configBundleFileName,
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name:      configBundleVolumeName,
			MountPath: configBundleMountPath,
			ReadOnly:  true,
		})
	}
	// Last, so spec.environment overrides here as it does in the node.
	if forwarded := bootstrapEnvironment(dn); len(forwarded) > 0 {
		env = mergeEnv(env, forwarded)
		sortEnvAs(env, BuildEnv(dn, opts))
	}
	return append(
		containers,
		corev1.Container{
			Name:            mithrilInitName,
			Image:           ImageRef(dn),
			ImagePullPolicy: pullPolicy(dn),
			Command:         []string{"/bin/sh", "-c", script},
			Env:             env,
			VolumeMounts:    mounts,
			SecurityContext: containerSecurityContext(),
			Resources:       dn.Spec.Resources,
		},
	)
}

// tracingEnv returns Dingo's tracing settings. Nothing is emitted while
// tracing is disabled: Dingo enables tracing whenever an endpoint is set, so a
// stray DINGO_TRACING_ENDPOINT alone would switch the exporter on.
func tracingEnv(dn *dingov1alpha1.DingoNode) []corev1.EnvVar {
	t := dn.Spec.Tracing
	if !t.Enabled {
		return nil
	}
	serviceName := t.ServiceName
	if serviceName == "" {
		serviceName = dn.Name
	}
	env := []corev1.EnvVar{
		{Name: "DINGO_TRACING_ENABLED", Value: "true"},
		{Name: "DINGO_TRACING_SERVICE_NAME", Value: serviceName},
	}
	if t.Endpoint != "" {
		env = append(env, corev1.EnvVar{
			Name:  "DINGO_TRACING_ENDPOINT",
			Value: t.Endpoint,
		})
	}
	if t.SampleRatio != "" {
		env = append(env, corev1.EnvVar{
			Name:  "DINGO_TRACING_SAMPLE_RATIO",
			Value: t.SampleRatio,
		})
	}
	if len(t.AlwaysSamplePools) > 0 {
		env = append(env, corev1.EnvVar{
			Name:  "DINGO_TRACING_ALWAYS_SAMPLE_POOLS",
			Value: strings.Join(t.AlwaysSamplePools, ","),
		})
	}
	return env
}

// loggingEnv returns Dingo's log settings, leaving its defaults for any field
// the spec does not set.
func loggingEnv(dn *dingov1alpha1.DingoNode) []corev1.EnvVar {
	env := make([]corev1.EnvVar, 0, 2)
	if l := dn.Spec.Logging.Level; l != "" {
		env = append(env, corev1.EnvVar{
			Name:  "DINGO_LOGGING_LEVEL",
			Value: string(l),
		})
	}
	if f := dn.Spec.Logging.Format; f != "" {
		env = append(env, corev1.EnvVar{
			Name:  "DINGO_LOGGING_FORMAT",
			Value: string(f),
		})
	}
	return env
}
