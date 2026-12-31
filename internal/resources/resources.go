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

// Package resources builds the Kubernetes objects that make up a managed Dingo
// node (StatefulSet, Services, ConfigMap, PodDisruptionBudget, NetworkPolicy,
// PodMonitor). All builders are pure functions of the DingoNode spec so they
// can be unit tested without a cluster.
package resources

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	// AppName is the app.kubernetes.io/name of managed workloads.
	AppName = "dingo"
	// ManagedByName is the app.kubernetes.io/managed-by value.
	ManagedByName = "dingo-operator"
	// ComponentRelay / ComponentBlockProducer are the component labels.
	ComponentRelay         = "relay"
	ComponentBlockProducer = "block-producer"

	// NodeLabel is a stable, operator-owned selector label.
	NodeLabel = "dingo.blinklabs.io/node"
	// TopologyChecksumAnnotation forces a rollout when topology changes.
	TopologyChecksumAnnotation = "dingo.blinklabs.io/topology-checksum"
	// KeysChecksumAnnotation forces a rollout when key material changes.
	KeysChecksumAnnotation = "dingo.blinklabs.io/keys-checksum"
	// StorageModeLabel records the Dingo storage mode (the database format) of
	// a data claim, so a clone source can be matched against its target.
	StorageModeLabel = "dingo.blinklabs.io/storage-mode"
	// ClonedFromAnnotation names the claim a data claim was cloned from.
	ClonedFromAnnotation = "dingo.blinklabs.io/cloned-from"
	// KeysPoolAnnotation records the pool of the keys a pod stages. A pod keeps
	// it as created, so it names the pool the pod forges for after the spec
	// and the keys Secret have moved on.
	KeysPoolAnnotation = "dingo.blinklabs.io/keys-pool"
	// SigningAgentCertChecksumAnnotation forces a rollout when the signing
	// agent client certificate pair changes, on images that load it at startup
	// only; see ReloadsSigningAgentCert.
	SigningAgentCertChecksumAnnotation = "dingo.blinklabs.io/signing-agent-cert-checksum"
	// CapabilityVersionAnnotation records, on the StatefulSet itself, the
	// spec.image.capabilityVersion its pod template was last rendered for.
	// It is object metadata, so writing it rolls no pod.
	CapabilityVersionAnnotation = "dingo.blinklabs.io/capability-version"
	// ConfigChecksumAnnotation forces a rollout when the config bundle
	// (config.json + genesis files) referenced by spec.configRef changes.
	ConfigChecksumAnnotation = "dingo.blinklabs.io/config-checksum"

	containerName      = "dingo"
	keysInitName       = "prepare-block-producer-keys"
	mithrilInitName    = "mithril-sync"
	dataStickyInitName = "data-volume-sticky-bit"
	ipcInitName        = "ipc-socket-dir"

	// DefaultDataVolumeName names the data volume claim template of new
	// StatefulSets. It matches the dingo Helm chart, so claims are
	// dingo-data-<name>-<ordinal>.
	DefaultDataVolumeName = "dingo-data"
	dataMountPath         = "/data"
	tmpVolumeName         = "tmp"
	ipcVolumeName         = "ipc"
	ipcMountPath          = "/ipc"
	// ipcSocketDir holds Dingo's UNIX socket. Dingo v0.94.0 and later refuse a
	// socket parent that group or other can write, and the /ipc emptyDir root
	// is world-writable, so the socket goes one level down into a directory
	// the node's own user creates with mode 0755.
	ipcSocketDir  = ipcMountPath + "/dingo"
	ipcSocketPath = ipcSocketDir + "/dingo.socket"

	keysSourceName = "block-producer-keys-source"
	keysSourcePath = "/var/run/dingo-keys-source"
	keysVolumeName = "block-producer-keys"
	keysMountPath  = "/keys"
	// pqKESDir holds a post-quantum KES signing key on the persistent data
	// volume so Dingo can write evolved periods atomically and keep them
	// across pod restarts.
	pqKESDir     = dataMountPath + "/.pq-kes"
	pqKESKeyPath = pqKESDir + "/kes.skey"

	topologyVolumeName = "topology"
	topologyMountPath  = "/config"
	topologyFileName   = "topology.json"

	configBundleVolumeName = "cardano-config"
	configBundleMountPath  = "/cardano-config"
	configBundleFileName   = "config.json"

	// portRelay is the default node-to-node listener port; see RelayPort.
	portRelay = 3001
	// PortNodeToClient is the port on which Dingo serves node-to-client (the
	// "private" container port). Dingo listens for NtC over TCP here as well as
	// on its UNIX socket, so in-cluster clients — including the operator, which
	// reads the authoritative on-chain opcert counter over local-state-query —
	// can reach it without access to /ipc. Exported because both the policy
	// builder and the reconciler need it; see NodeToClientAccessLabel for who is
	// allowed to connect.
	PortNodeToClient = 3002
	portMetrics      = 12798
	portHealth       = 12799
	metricsPath      = "/metrics"

	// legacyDingoUID / legacyDingoGID are the numeric uid/gid used by Dingo
	// images before v0.70.0. Those images own /ipc as 100:101.
	legacyDingoUID = 100
	legacyDingoGID = 101

	// dingoUID / dingoGID are the numeric uid/gid used by Dingo v0.70.0 and
	// later. Those images own /ipc as 1000:1000.
	dingoUID = 1000
	dingoGID = 1000
)

// RelayPort returns the node-to-node listener port: spec.relayService.port, or
// 3001 when unset.
func RelayPort(dn *dingov1alpha1.DingoNode) int32 {
	if p := dn.Spec.RelayService.Port; p != 0 {
		return p
	}
	return portRelay
}

// TemplateRelayPort returns the node-to-node port a pod template makes the node
// listen on: the node container's port named "relay", else its CARDANO_PORT,
// else the default. The second result is false when the template has no node
// container.
func TemplateRelayPort(tmpl corev1.PodTemplateSpec) (int32, bool) {
	for _, c := range tmpl.Spec.Containers {
		if c.Name != containerName {
			continue
		}
		for _, p := range c.Ports {
			if p.Name == "relay" && p.ContainerPort > 0 {
				return p.ContainerPort, true
			}
		}
		for _, e := range c.Env {
			if e.Name != "CARDANO_PORT" {
				continue
			}
			if n, err := strconv.ParseInt(e.Value, 10, 32); err == nil &&
				n > 0 {
				return int32(n), true
			}
		}
		return portRelay, true
	}
	return 0, false
}

// podLabels returns the pod template labels: spec.podLabels under the
// operator's own labels, which always win.
func podLabels(dn *dingov1alpha1.DingoNode) map[string]string {
	labels := make(map[string]string, len(dn.Spec.PodLabels)+6)
	maps.Copy(labels, dn.Spec.PodLabels)
	maps.Copy(labels, Labels(dn))
	return labels
}

// ValidatePodLabels rejects spec.podLabels keys that are not valid label keys,
// values that are not valid label values, and keys the operator owns:
// app.kubernetes.io/*, dingo.blinklabs.io/*, cardano_network and
// cardano_service. Those select, route or authorise, so a user-set value could
// detach the pod from its Services or grant access.
func ValidatePodLabels(dn *dingov1alpha1.DingoNode) error {
	for _, key := range sortedKeys(dn.Spec.PodLabels) {
		if errs := validation.IsQualifiedName(key); len(errs) > 0 {
			return fmt.Errorf(
				"podLabels key %q is invalid: %s",
				key, strings.Join(errs, "; "),
			)
		}
		value := dn.Spec.PodLabels[key]
		if errs := validation.IsValidLabelValue(value); len(errs) > 0 {
			return fmt.Errorf(
				"podLabels[%q] value is invalid: %s",
				key, strings.Join(errs, "; "),
			)
		}
		if strings.HasPrefix(key, "app.kubernetes.io/") ||
			strings.HasPrefix(key, "dingo.blinklabs.io/") ||
			key == "cardano_network" || key == "cardano_service" {
			return fmt.Errorf(
				"podLabels key %q is reserved for the operator", key,
			)
		}
	}
	return nil
}

// IsBlockProducer reports whether the node forges blocks.
func IsBlockProducer(dn *dingov1alpha1.DingoNode) bool {
	return dn.Spec.Role == dingov1alpha1.RoleBlockProducer
}

// NodeToClientEnabled reports whether the node serves node-to-client beyond
// loopback: spec.nodeToClient on any role, or a block producer's own
// spec.blockProducer.nodeToClient. Either enables it; neither turns the other
// off. The listener binding and the NetworkPolicy rule both derive from this,
// so they cannot disagree.
func NodeToClientEnabled(dn *dingov1alpha1.DingoNode) bool {
	if dn.Spec.NodeToClient.Enabled {
		return true
	}
	bp := dn.Spec.BlockProducer
	return IsBlockProducer(dn) && bp != nil && bp.NodeToClient.Enabled
}

// Component returns the component label for the node's role.
func Component(dn *dingov1alpha1.DingoNode) string {
	if IsBlockProducer(dn) {
		return ComponentBlockProducer
	}
	return ComponentRelay
}

// Labels returns the full label set applied to managed objects, following the
// Blink node-chart convention (standard app.kubernetes.io labels plus the
// Cardano-specific cardano_network / cardano_service labels).
func Labels(dn *dingov1alpha1.DingoNode) map[string]string {
	l := SelectorLabels(dn)
	l["app.kubernetes.io/managed-by"] = ManagedByName
	l["app.kubernetes.io/component"] = Component(dn)
	l["cardano_network"] = dn.Spec.Network
	l["cardano_service"] = AppName
	return l
}

// SelectorLabels returns the stable subset used for pod selectors. These must
// never change for a given DingoNode or the StatefulSet becomes unmanageable.
func SelectorLabels(dn *dingov1alpha1.DingoNode) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":     AppName,
		"app.kubernetes.io/instance": dn.Name,
		NodeLabel:                    dn.Name,
	}
}

// HeadlessServiceName returns the name of the headless Service backing the
// StatefulSet.
func HeadlessServiceName(dn *dingov1alpha1.DingoNode) string {
	return dn.Name + "-headless"
}

// TopologyConfigMapName returns the name of the topology ConfigMap.
func TopologyConfigMapName(dn *dingov1alpha1.DingoNode) string {
	return dn.Name + "-topology"
}

// ImageRef returns the fully-qualified image reference.
func ImageRef(dn *dingov1alpha1.DingoNode) string {
	repo := dn.Spec.Image.Repository
	if repo == "" {
		repo = "ghcr.io/blinklabs-io/dingo"
	}
	if dn.Spec.Image.Digest != "" {
		return repo + "@" + dn.Spec.Image.Digest
	}
	return fmt.Sprintf("%s:%s", repo, imageTag(dn))
}

// RunsImage reports whether the Dingo container of sts uses the image dn
// renders. A held pod template keeps the previous image while the spec names
// another.
func RunsImage(sts *appsv1.StatefulSet, dn *dingov1alpha1.DingoNode) bool {
	for _, c := range sts.Spec.Template.Spec.Containers {
		if c.Name == containerName {
			return c.Image == ImageRef(dn)
		}
	}
	return false
}

func imageTag(dn *dingov1alpha1.DingoNode) string {
	if dn.Spec.Image.Tag != "" {
		return dn.Spec.Image.Tag
	}
	return DefaultDingoTag
}

// imageCapabilityVersion returns the version whose runtime contract the image
// implements. Legacy digest references keep their tag-based selection until
// they are changed and acquire an explicit capabilityVersion.
func imageCapabilityVersion(
	dn *dingov1alpha1.DingoNode,
) (version string, declared bool) {
	if dn.Spec.Image.Digest != "" &&
		dn.Spec.Image.CapabilityVersion != "" {
		return dn.Spec.Image.CapabilityVersion, true
	}
	return imageTag(dn), false
}

// usesLegacyDingoUser reports whether the selected image should use the
// pre-v0.70.0 Dingo uid/gid. Without a declared capability version, unknown
// repositories and tags use the legacy default: it is still non-root and
// preserves /ipc compatibility for custom images that follow the historical
// layout. Users of another
// layout can set spec.podSecurityContext explicitly.
func usesLegacyDingoUser(dn *dingov1alpha1.DingoNode) bool {
	version, declared := imageCapabilityVersion(dn)
	repo := dn.Spec.Image.Repository
	if !declared && repo != "" && repo != "ghcr.io/blinklabs-io/dingo" {
		return true
	}

	parts := strings.SplitN(strings.TrimPrefix(version, "v"), ".", 3)
	if len(parts) < 2 {
		return true
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return true
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil || major < 0 || minor < 0 {
		return true
	}
	return major == 0 && minor < 70
}

// canonicalImageVersion returns the parsed declared version for a digest image
// or the parsed tag for a canonical Dingo image. ok is false for undeclared
// custom images and values that are not major.minor.patch.
func canonicalImageVersion(
	dn *dingov1alpha1.DingoNode,
) (major, minor, patch int, ok bool) {
	version, declared := imageCapabilityVersion(dn)
	repo := dn.Spec.Image.Repository
	if !declared && repo != "" && repo != "ghcr.io/blinklabs-io/dingo" {
		return 0, 0, 0, false
	}
	parts := strings.SplitN(strings.TrimPrefix(version, "v"), ".", 3)
	if len(parts) != 3 {
		return 0, 0, 0, false
	}
	major, majorErr := strconv.Atoi(parts[0])
	minor, minorErr := strconv.Atoi(parts[1])
	patch, patchErr := strconv.Atoi(strings.SplitN(parts[2], "-", 2)[0])
	if majorErr != nil || minorErr != nil || patchErr != nil ||
		major < 0 || minor < 0 || patch < 0 {
		return 0, 0, 0, false
	}
	return major, minor, patch, true
}

// supportsHealthProbes reports whether the canonical image serves Dingo's
// dedicated health listener. Older and custom images keep the TCP probes.
func supportsHealthProbes(dn *dingov1alpha1.DingoNode) bool {
	major, minor, patch, ok := canonicalImageVersion(dn)
	return ok && (major > 0 || minor > 70 || minor == 70 && patch >= 13)
}

// minTracingMinor is the first 0.x release whose tracing configuration accepts
// an endpoint, service name and sample ratio.
const minTracingMinor = 82

// SupportsTracing reports whether the selected image can honour spec.tracing.
// Unlike the health probes there is no fallback to degrade to, so an image
// whose version cannot be determined is trusted: the user opted in explicitly.
func SupportsTracing(dn *dingov1alpha1.DingoNode) bool {
	major, minor, _, ok := canonicalImageVersion(dn)
	return !ok || major > 0 || minor >= minTracingMinor
}

// MinSigningAgentMinor is the first 0.x release that reads the remote KES
// agent settings (CARDANO_SHELLEY_KES_AGENT_ADDRESS and the TLS options).
// Earlier releases know only the local-socket agent and ignore the address,
// so a producer that drops its local kes.skey for one cannot start.
const MinSigningAgentMinor = 93

// SupportsSigningAgent reports whether the selected image can sign through a
// remote agent, as spec.blockProducer.signingAgent configures. As for
// SupportsTracing, an image whose version cannot be determined is trusted.
func SupportsSigningAgent(dn *dingov1alpha1.DingoNode) bool {
	major, minor, _, ok := canonicalImageVersion(dn)
	return !ok || major > 0 || minor >= MinSigningAgentMinor
}

// MinMCPVersion is the first release whose MCP server accepts a non-loopback
// bind without an auth token and server TLS. Earlier releases refuse it, and
// the operator binds MCP on all interfaces so its Service can reach it.
const MinMCPVersion = "0.92.4"

// SupportsMCP reports whether the selected image can serve MCP on all
// interfaces. As for SupportsTracing, an image whose version cannot be
// determined is trusted.
func SupportsMCP(dn *dingov1alpha1.DingoNode) bool {
	major, minor, patch, ok := canonicalImageVersion(dn)
	return !ok || major > 0 || minor > 92 || minor == 92 && patch >= 4
}

// MinHistoryExpiryMinor is the first 0.x release whose history expiry keeps
// every unspent output readable (blinklabs-io/dingo#6817). It is also the
// release that moves block bodies into immutable chunk files unless the
// Mithril bootstrap is told expiry is on.
const MinHistoryExpiryMinor = 95

// SupportsHistoryExpiry reports whether the selected image can honour
// spec.historyExpiry. As for SupportsTracing, an image whose version cannot
// be determined is trusted.
func SupportsHistoryExpiry(dn *dingov1alpha1.DingoNode) bool {
	major, minor, _, ok := canonicalImageVersion(dn)
	return !ok || major > 0 || minor >= MinHistoryExpiryMinor
}

// historyExpiryEnv returns Dingo's history expiry settings, for the node and
// for the Mithril bootstrap alike.
func historyExpiryEnv(dn *dingov1alpha1.DingoNode) []corev1.EnvVar {
	h := dn.Spec.HistoryExpiry
	if !h.Enabled {
		return nil
	}
	env := []corev1.EnvVar{
		{Name: HistoryExpiryEnabledEnv, Value: "true"},
	}
	if h.Frequency != nil {
		env = append(env, corev1.EnvVar{
			Name:  HistoryExpiryFrequencyEnv,
			Value: h.Frequency.Duration.String(),
		})
	}
	return env
}

// Dingo's history expiry settings, which spec.historyExpiry owns.
const (
	HistoryExpiryEnabledEnv   = "DINGO_HISTORY_EXPIRY_ENABLED"
	HistoryExpiryFrequencyEnv = "DINGO_HISTORY_EXPIRY_FREQUENCY"
)

// DefaultDingoTag is the Dingo image tag used when the spec omits one. It should
// track a version the operator has been tested against.
//
// Do not let this drift below 0.68.0: earlier releases brick their data volume
// if the pod is rolled mid-genesis-write (dingo #2959), and a DingoNode that
// omits spec.image.tag gets whatever this says.
const DefaultDingoTag = "0.85.0"

// DefaultTerminationGracePeriodSeconds is the grace period used when the spec
// omits one. It is deliberately above Kubernetes' own 30s default: Dingo's
// graceful shutdown is itself budgeted 30s, so on the defaults kubelet would
// SIGKILL at the exact moment Dingo's flush deadline expires.
const DefaultTerminationGracePeriodSeconds int64 = 60

// shutdownHeadroomSeconds is how much of the grace period is reserved for
// kubelet's own work — signalling, the container runtime, and the margin that
// keeps Dingo's deadline strictly inside Kubernetes'. Dingo must finish first,
// or the grace period buys nothing.
const shutdownHeadroomSeconds int64 = 10

// DefaultDrainDelaySeconds is the preStop sleep a relay gets when the spec
// omits one: long enough for kube-proxy and most load balancers to drop a
// terminating pod, short enough that the default 60s grace period still leaves
// Dingo its own 30s shutdown budget after the headroom.
const DefaultDrainDelaySeconds int64 = 15

// terminationGracePeriod returns the effective pod grace period.
func terminationGracePeriod(dn *dingov1alpha1.DingoNode) int64 {
	if v := dn.Spec.TerminationGracePeriodSeconds; v != nil && *v > 0 {
		return *v
	}
	return DefaultTerminationGracePeriodSeconds
}

// shutdownTimeoutEnv is the variable Dingo reads its shutdown deadline from.
const shutdownTimeoutEnv = "CARDANO_SHUTDOWN_TIMEOUT"

// dingoDefaultShutdownBudgetSeconds is Dingo's own shutdown timeout default,
// which an implicit drain delay must not eat into.
const dingoDefaultShutdownBudgetSeconds int64 = 30

// drainDelay returns the seconds the Dingo container sleeps in preStop before
// SIGTERM; zero means no hook.
//
// An omitted value gives relays DefaultDrainDelaySeconds, but only when Dingo
// keeps its default shutdown budget afterwards: a short grace period must not
// turn the default into a mid-flush SIGKILL. A CARDANO_SHUTDOWN_TIMEOUT set in
// spec.environment was sized against the whole grace period, so it suppresses
// the default too. Block producers default to zero, since the delay would
// postpone the forging pod's shutdown and a rotation or config roll. An
// explicit value is clamped to leave the headroom plus one second for Dingo,
// as the CRD rule does at admission.
func drainDelay(dn *dingov1alpha1.DingoNode, opts RenderOptions) int64 {
	if !opts.PreStopSleep {
		return 0
	}
	grace := terminationGracePeriod(dn)
	if v := dn.Spec.DrainDelaySeconds; v != nil {
		return max(min(*v, grace-shutdownHeadroomSeconds-1), 0)
	}
	if IsBlockProducer(dn) {
		return 0
	}
	if _, set := dn.Spec.Environment[shutdownTimeoutEnv]; set {
		return 0
	}
	if grace-shutdownHeadroomSeconds-DefaultDrainDelaySeconds <
		dingoDefaultShutdownBudgetSeconds {
		return 0
	}
	return DefaultDrainDelaySeconds
}

// drainLifecycle returns the preStop hook for the Dingo container, or nil.
// It is the native sleep action: it needs no binary in the image, but
// Kubernetes 1.30 or newer. A zero-second sleep is invalid before 1.32, so a
// zero delay renders no hook at all.
func drainLifecycle(
	dn *dingov1alpha1.DingoNode,
	opts RenderOptions,
) *corev1.Lifecycle {
	secs := drainDelay(dn, opts)
	if secs <= 0 {
		return nil
	}
	return &corev1.Lifecycle{
		PreStop: &corev1.LifecycleHandler{
			Sleep: &corev1.SleepAction{Seconds: secs},
		},
	}
}

// dingoShutdownTimeout returns the value for CARDANO_SHUTDOWN_TIMEOUT: the pod's
// grace period less the preStop drain delay, which runs inside that period
// before SIGTERM, and the headroom kubelet needs, so Dingo always stops on its
// own terms rather than being killed part-way through closing its database.
//
// The floor exists because the CRD permits a grace period smaller than the
// headroom; a non-positive timeout would be worse than a short one.
func dingoShutdownTimeout(
	dn *dingov1alpha1.DingoNode,
	opts RenderOptions,
) time.Duration {
	secs := max(
		terminationGracePeriod(dn)-shutdownHeadroomSeconds-drainDelay(dn, opts),
		1,
	)
	return time.Duration(secs) * time.Second
}

// storageMode returns the effective storage mode string.
func storageMode(dn *dingov1alpha1.DingoNode) string {
	if dn.Spec.StorageMode == "" {
		return string(dingov1alpha1.StorageModeCore)
	}
	return string(dn.Spec.StorageMode)
}

// RenderOptions carry reconcile-time inputs into the workload builders.
type RenderOptions struct {
	// HasTopology indicates a topology ConfigMap should be mounted and
	// CARDANO_TOPOLOGY set.
	HasTopology bool
	// TopologyChecksum triggers a rollout when the topology changes.
	TopologyChecksum string
	// KeysChecksum triggers a rollout when key material changes.
	KeysChecksum string
	// KeysPool is the pool of the keys behind KeysChecksum.
	KeysPool string
	// KeysStaticChecksum is the checksum of the key material an in-place
	// reload cannot change, recorded on templates that reload keys in place.
	KeysStaticChecksum string
	// KeysCounter is the opcert counter of the bundle behind KeysChecksum,
	// recorded on templates that reload keys in place.
	KeysCounter string
	// ConfigChecksum triggers a rollout when the config bundle changes.
	ConfigChecksum string
	// Pools are the pools of spec.blockProducer.pools whose bundles validated,
	// rendered into the node. A pool-list node with none renders as a node
	// that does not forge.
	Pools []RenderPool
	// PoolsConfigChecksum triggers a rollout when the rendered pool list
	// changes. It is rendered only where the pool list is mounted.
	PoolsConfigChecksum string
	// SigningAgentCertChecksum triggers a rollout when the signing agent
	// client certificate pair changes. It is rendered only where that Secret
	// is mounted, and is the live template's own value on an image that
	// reloads the pair in place.
	SigningAgentCertChecksum string
	// Replicas is the desired StatefulSet replica count.
	Replicas int32
	// MountKeys mounts the block-producer key Secret. Keyless standby pods set
	// this false.
	MountKeys bool
	// MountVoteKey sets DINGO_LEIOS_VOTE_SIGNING_KEY_FILE for the optional
	// vote.skey in the keys Secret. Like the other key env it applies only
	// where the keys are mounted.
	MountVoteKey bool
	// PostQuantumKeys stages kes.skey onto the persistent data volume instead
	// of the read-only memory volume so Dingo can persist evolved post-quantum
	// KES keys across restarts.
	PostQuantumKeys bool
	// DataVolumeName is the data volume claim template name of the live
	// StatefulSet. Claim templates are immutable, so an existing StatefulSet
	// keeps its original name. Empty selects DefaultDataVolumeName.
	DataVolumeName string
	// PreStopSleep reports that the API server keeps the native preStop sleep
	// action (Kubernetes 1.30+). An older server drops it and leaves an empty
	// handler that every pod created from the template fails validation on, so
	// without it no drain hook renders.
	PreStopSleep bool
	// BarkTLS is the resolved spec.apis.barkTLS; nil renders none of it.
	BarkTLS *BarkTLSRenderOptions
}

// dataVolume returns the data volume and claim template name to render.
func (o RenderOptions) dataVolume() string {
	if o.DataVolumeName != "" {
		return o.DataVolumeName
	}
	return DefaultDataVolumeName
}

// BuildEnv assembles the container environment. Spec.Environment values take
// precedence over operator-derived defaults.
func BuildEnv(dn *dingov1alpha1.DingoNode, opts RenderOptions) []corev1.EnvVar {
	env := []corev1.EnvVar{
		{Name: "CARDANO_NETWORK", Value: dn.Spec.Network},
		{Name: "CARDANO_DATABASE_PATH", Value: dataMountPath},
		{Name: "DINGO_STORAGE_MODE", Value: storageMode(dn)},
		// The image entrypoint keeps a DINGO_SOCKET_PATH it is given (it
		// overwrites CARDANO_SOCKET_PATH), so this moves the socket.
		{Name: "DINGO_SOCKET_PATH", Value: ipcSocketPath},
		// Keep Dingo's own shutdown deadline strictly inside the pod's grace
		// period. The name is CARDANO_-prefixed, not DINGO_: Dingo runs a single
		// envconfig.Process("cardano", ...), and this field has no explicit
		// envconfig tag to alias it, unlike the DINGO_* names above.
		{
			Name:  shutdownTimeoutEnv,
			Value: dingoShutdownTimeout(dn, opts).String(),
		},
		// Dingo binds the Prometheus listener to loopback by default as of
		// v0.81.0 (dingo #4922), so metrics are unreachable across the pod
		// boundary unless this is set. The PodMonitor and the operator's own
		// KES scrape both read this port over the network, and a node that
		// serves no metrics reports RotationDue=Unknown indefinitely instead
		// of failing loudly. Exposure stays bounded by the NetworkPolicy,
		// which admits only clients labelled for metrics access.
		{Name: "DINGO_METRICS_BIND_ADDR", Value: "0.0.0.0"},
		// Dingo v0.92.3 opens the node-to-client TCP listener only when a
		// port is set. The container port, private Service, NetworkPolicy
		// and on-chain counter query all expect it here.
		{
			Name:  "CARDANO_PRIVATE_PORT",
			Value: strconv.Itoa(PortNodeToClient),
		},
	}
	// Dingo listens on 3001 unless told otherwise; the default is left unset so
	// existing pod templates do not change.
	if port := RelayPort(dn); port != portRelay {
		env = append(env, corev1.EnvVar{
			Name:  "CARDANO_PORT",
			Value: strconv.FormatInt(int64(port), 10),
		})
	}
	if dn.Spec.NetworkMagic != nil {
		env = append(env, corev1.EnvVar{
			Name:  "CARDANO_NETWORK_MAGIC",
			Value: strconv.FormatInt(*dn.Spec.NetworkMagic, 10),
		})
	}
	if opts.HasTopology {
		env = append(env, corev1.EnvVar{
			Name:  "CARDANO_TOPOLOGY",
			Value: topologyMountPath + "/" + topologyFileName,
		})
	}
	if dn.Spec.ConfigRef != "" {
		env = append(env, corev1.EnvVar{
			Name:  "CARDANO_CONFIG",
			Value: configBundleMountPath + "/" + configBundleFileName,
		})
	}
	env = append(env, tracingEnv(dn)...)
	env = append(env, otlpEnv(dn)...)
	env = append(env, loggingEnv(dn)...)
	env = append(env, historyExpiryEnv(dn)...)
	bp := dn.Spec.BlockProducer
	// Dingo binds node-to-client to 127.0.0.1:3002 unless told otherwise, so it
	// is unreachable from outside the pod no matter what the NetworkPolicy
	// allows. Bind it to the pod network only when the spec asks for it; this is
	// what the operator's on-chain opcert counter query needs. Set on the node
	// regardless of whether this pod is the keyed one, so a keyless standby is
	// queryable too.
	if NodeToClientEnabled(dn) {
		env = append(env, corev1.EnvVar{
			Name:  "CARDANO_PRIVATE_BIND_ADDR",
			Value: "0.0.0.0",
		})
	}
	if mountsBlockProducerKeys(dn, opts) && bp != nil {
		poolList := UsesPoolList(dn)
		env = append(
			env,
			corev1.EnvVar{Name: "CARDANO_BLOCK_PRODUCER", Value: "true"},
		)
		// A pool list sets each pool's keys and agent in the rendered Dingo
		// configuration, which Dingo refuses beside any of these.
		if !poolList {
			env = append(env, corev1.EnvVar{
				Name:  "CARDANO_SHELLEY_VRF_KEY",
				Value: keysMountPath + "/vrf.skey",
			})
			// With a remote signing agent no kes.skey is staged, and Dingo
			// refuses CARDANO_SHELLEY_KES_KEY alongside an agent address.
			if bp.SigningAgent == nil {
				kesPath := keysMountPath + "/kes.skey"
				if opts.PostQuantumKeys {
					kesPath = pqKESKeyPath
				}
				env = append(env, corev1.EnvVar{
					Name:  KESKeyEnv,
					Value: kesPath,
				})
			}
			env = append(env, corev1.EnvVar{
				Name:  "CARDANO_SHELLEY_OPERATIONAL_CERTIFICATE",
				Value: keysMountPath + "/opcert.cert",
			})
		}
		env = append(
			env,
			corev1.EnvVar{
				Name:  "DINGO_SLOTS_PER_KES_PERIOD",
				Value: strconv.FormatInt(bp.SlotsPerKESPeriod, 10),
			},
			corev1.EnvVar{
				Name:  "DINGO_MAX_KES_EVOLUTIONS",
				Value: strconv.FormatInt(bp.MaxKESEvolutions, 10),
			},
			corev1.EnvVar{
				Name:  "DINGO_FORGE_SYNC_TOLERANCE_SLOTS",
				Value: strconv.FormatInt(bp.ForgeSyncToleranceSlots, 10),
			},
			corev1.EnvVar{
				Name:  "DINGO_FORGE_STALE_GAP_THRESHOLD_SLOTS",
				Value: strconv.FormatInt(bp.ForgeStaleGapThresholdSlots, 10),
			},
		)
		if bp.SigningAgent != nil && !poolList {
			env = append(env, signingAgentEnv(bp.SigningAgent)...)
		}
	}
	// The optional Leios vote key shares the key-mount gate, so a keyless
	// standby never gets a vote signing key.
	voteKey := mountsBlockProducerKeys(dn, opts) && opts.MountVoteKey
	voteKeyPath := VoteKeyPath
	if rendersPools(dn, opts) {
		// A list of one pool is pointed at that pool's key. Several pools
		// share the combined file, on an image that takes it.
		voteKey = stagesCombinedVoteKeys(dn, opts)
		if len(dn.Spec.BlockProducer.Pools) == 1 && len(opts.Pools) == 1 &&
			opts.Pools[0].HasVote {
			voteKey = true
			voteKeyPath = PoolKeysDir(opts.Pools[0].PoolID) + "/" + VoteKeyFile
		}
	}
	if voteKey {
		env = append(env, corev1.EnvVar{Name: VoteKeyEnv, Value: voteKeyPath})
	}
	if reloadsKeysInPlace(dn, opts) {
		env = append(env, corev1.EnvVar{
			Name:  KeyWatchIntervalEnv,
			Value: keyWatchInterval,
		})
	}
	env = append(env, barkTLSEnv(dn, opts)...)
	env = append(env, apiEnv(dn)...)
	env = mergeEnv(env, dn.Spec.Environment)
	// ValidateSpecEnv keeps these names apart from every name above; an
	// entry that names one anyway is dropped, so it never shadows the
	// operator's value.
	rendered := make(map[string]bool, len(env))
	for _, e := range env {
		rendered[e.Name] = true
	}
	for _, e := range dn.Spec.Env {
		if !rendered[e.Name] {
			env = append(env, *e.DeepCopy())
		}
	}
	// The gate applies to the merged result too: a spec.environment override
	// restating VoteKeyPath where no vote.skey is staged would point Dingo at
	// a missing file and fail its startup.
	if !voteKey {
		env = slices.DeleteFunc(env, func(e corev1.EnvVar) bool {
			return e.Name == VoteKeyEnv
		})
	}
	return env
}

// mergeEnv overlays user-provided environment onto defaults, overriding by name
// and appending any new keys in a deterministic order.
func mergeEnv(base []corev1.EnvVar, extra map[string]string) []corev1.EnvVar {
	if len(extra) == 0 {
		return base
	}
	index := make(map[string]int, len(base))
	for i, e := range base {
		index[e.Name] = i
	}
	for _, k := range sortedKeys(extra) {
		if i, ok := index[k]; ok {
			// A variable the operator sources from a Secret or the downward
			// API carries ValueFrom; keeping it beside Value is invalid.
			base[i].Value = extra[k]
			base[i].ValueFrom = nil
			continue
		}
		base = append(base, corev1.EnvVar{Name: k, Value: extra[k]})
	}
	return base
}

// podSecurityContext returns the effective pod security context (secure default
// unless overridden by the spec).
func podSecurityContext(
	dn *dingov1alpha1.DingoNode,
) *corev1.PodSecurityContext {
	if dn.Spec.PodSecurityContext != nil {
		context := dn.Spec.PodSecurityContext.DeepCopy()
		if context.FSGroup == nil {
			gid := dingoGID
			if usesLegacyDingoUser(dn) {
				gid = legacyDingoGID
			}
			context.FSGroup = new(int64(gid))
		}
		return context
	}
	uid, gid := dingoUID, dingoGID
	if usesLegacyDingoUser(dn) {
		uid, gid = legacyDingoUID, legacyDingoGID
	}
	return &corev1.PodSecurityContext{
		RunAsNonRoot:        new(true),
		RunAsUser:           new(int64(uid)),
		RunAsGroup:          new(int64(gid)),
		FSGroup:             new(int64(gid)),
		FSGroupChangePolicy: new(corev1.FSGroupChangeOnRootMismatch),
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
	}
}

// containerSecurityContext returns the hardened container security context.
func containerSecurityContext() *corev1.SecurityContext {
	return &corev1.SecurityContext{
		AllowPrivilegeEscalation: new(false),
		ReadOnlyRootFilesystem:   new(true),
		RunAsNonRoot:             new(true),
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
		},
	}
}

// dataStickySecurityContext runs as root with CAP_FOWNER, which lets chmod set
// the sticky bit on a volume root another UID owns. When chown is set it adds
// CAP_CHOWN to give adopted entries to the runtime user and CAP_DAC_OVERRIDE
// to traverse directories that user cannot yet enter. CAP_DAC_OVERRIDE is used
// because the baseline Pod Security Standard allows it and not
// CAP_DAC_READ_SEARCH.
func dataStickySecurityContext(chown bool) *corev1.SecurityContext {
	add := []corev1.Capability{"FOWNER"}
	if chown {
		add = append(add, "CHOWN", "DAC_OVERRIDE")
	}
	return &corev1.SecurityContext{
		AllowPrivilegeEscalation: new(false),
		ReadOnlyRootFilesystem:   new(true),
		RunAsNonRoot:             new(false),
		RunAsUser:                new(int64(0)),
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
			Add:  add,
		},
	}
}

// BuildStatefulSet constructs the StatefulSet for a DingoNode.
func BuildStatefulSet(
	dn *dingov1alpha1.DingoNode,
	opts RenderOptions,
) *appsv1.StatefulSet {
	labels := Labels(dn)
	podAnnotations := map[string]string{
		"cluster-autoscaler.kubernetes.io/safe-to-evict": "false",
		"kubectl.kubernetes.io/default-container":        containerName,
	}
	if opts.TopologyChecksum != "" {
		podAnnotations[TopologyChecksumAnnotation] = opts.TopologyChecksum
	}
	if opts.KeysChecksum != "" {
		podAnnotations[KeysChecksumAnnotation] = opts.KeysChecksum
	}
	if opts.KeysPool != "" {
		podAnnotations[KeysPoolAnnotation] = opts.KeysPool
	}
	if opts.KeysStaticChecksum != "" && reloadsKeysInPlace(dn, opts) {
		podAnnotations[KeysStaticChecksumAnnotation] = opts.KeysStaticChecksum
	}
	if opts.KeysCounter != "" && reloadsKeysInPlace(dn, opts) {
		podAnnotations[KeysCounterAnnotation] = opts.KeysCounter
	}
	if opts.ConfigChecksum != "" {
		podAnnotations[ConfigChecksumAnnotation] = opts.ConfigChecksum
	}
	if opts.PoolsConfigChecksum != "" && rendersPools(dn, opts) {
		podAnnotations[PoolsConfigChecksumAnnotation] = opts.PoolsConfigChecksum
	}
	if opts.SigningAgentCertChecksum != "" &&
		signingAgentCertSecret(dn, opts) != "" {
		podAnnotations[SigningAgentCertChecksumAnnotation] = opts.SigningAgentCertChecksum
	}

	container := corev1.Container{
		Name:            containerName,
		Image:           ImageRef(dn),
		ImagePullPolicy: pullPolicy(dn),
		Env:             BuildEnv(dn, opts),
		Ports:           containerPorts(dn),
		VolumeMounts:    volumeMounts(dn, opts),
		Resources:       dn.Spec.Resources,
		SecurityContext: containerSecurityContext(),
		StartupProbe:    startupProbe(dn),
		LivenessProbe:   livenessProbe(dn),
		ReadinessProbe:  readinessProbe(dn),
		Lifecycle:       drainLifecycle(dn, opts),
	}

	grace := terminationGracePeriod(dn)
	podSpec := corev1.PodSpec{
		AutomountServiceAccountToken:  new(false),
		ServiceAccountName:            dn.Name,
		SecurityContext:               podSecurityContext(dn),
		InitContainers:                initContainers(dn, opts),
		Containers:                    podContainers(dn, opts, container),
		Volumes:                       volumes(dn, opts),
		NodeSelector:                  dn.Spec.NodeSelector,
		Tolerations:                   dn.Spec.Tolerations,
		Affinity:                      affinity(dn),
		TerminationGracePeriodSeconds: &grace,
	}
	if dn.Spec.HostNetwork {
		podSpec.HostNetwork = true
		podSpec.DNSPolicy = corev1.DNSClusterFirstWithHostNet
	}

	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      dn.Name,
			Namespace: dn.Namespace,
			Labels:    labels,
		},
		Spec: appsv1.StatefulSetSpec{
			ServiceName:         HeadlessServiceName(dn),
			Replicas:            new(opts.Replicas),
			PodManagementPolicy: appsv1.OrderedReadyPodManagement,
			UpdateStrategy: appsv1.StatefulSetUpdateStrategy{
				Type: appsv1.RollingUpdateStatefulSetStrategyType,
				// A nil RollingUpdate is not defaulted when Type is set, and
				// the StatefulSet controller then recreates ordinals below
				// CurrentReplicas from the current revision.
				RollingUpdate: &appsv1.RollingUpdateStatefulSetStrategy{
					Partition: new(int32(0)),
				},
			},
			Selector: &metav1.LabelSelector{MatchLabels: SelectorLabels(dn)},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      podLabels(dn),
					Annotations: podAnnotations,
				},
				Spec: podSpec,
			},
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{
				dataPVC(dn, opts),
			},
			PersistentVolumeClaimRetentionPolicy: &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{
				WhenDeleted: appsv1.RetainPersistentVolumeClaimRetentionPolicyType,
				WhenScaled:  appsv1.RetainPersistentVolumeClaimRetentionPolicyType,
			},
		},
	}
}

func pullPolicy(dn *dingov1alpha1.DingoNode) corev1.PullPolicy {
	if dn.Spec.Image.PullPolicy != "" {
		return dn.Spec.Image.PullPolicy
	}
	return corev1.PullIfNotPresent
}

func containerPorts(dn *dingov1alpha1.DingoNode) []corev1.ContainerPort {
	ports := []corev1.ContainerPort{
		{
			Name:          "relay",
			ContainerPort: RelayPort(dn),
			HostPort:      dn.Spec.RelayService.HostPort,
			Protocol:      corev1.ProtocolTCP,
		},
		{
			Name:          "private",
			ContainerPort: PortNodeToClient,
			Protocol:      corev1.ProtocolTCP,
		},
		{
			Name:          "metrics",
			ContainerPort: portMetrics,
			Protocol:      corev1.ProtocolTCP,
		},
	}
	for _, listener := range apiListeners(dn) {
		if listener.port > 0 {
			ports = append(
				ports,
				corev1.ContainerPort{
					Name:          listener.name,
					ContainerPort: listener.port,
					Protocol:      corev1.ProtocolTCP,
				},
			)
		}
	}
	if supportsHealthProbes(dn) {
		ports = append(ports, corev1.ContainerPort{
			Name:          "health",
			ContainerPort: portHealth,
			Protocol:      corev1.ProtocolTCP,
		})
	}
	return ports
}

func startupProbe(dn *dingov1alpha1.DingoNode) *corev1.Probe {
	if supportsHealthProbes(dn) {
		return httpProbe(portHealth, "/healthz", 30, 10)
	}
	return tcpProbe(portMetrics, 30, 10)
}

func livenessProbe(dn *dingov1alpha1.DingoNode) *corev1.Probe {
	if supportsHealthProbes(dn) {
		return httpProbe(portHealth, "/healthz", 3, 30)
	}
	return tcpProbe(portMetrics, 3, 30)
}

func readinessProbe(dn *dingov1alpha1.DingoNode) *corev1.Probe {
	if supportsHealthProbes(dn) {
		return httpProbe(portHealth, "/readyz", 3, 15)
	}
	return tcpProbe(RelayPort(dn), 3, 15)
}

func tcpProbe(port, failureThreshold, periodSeconds int32) *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(port)},
		},
		PeriodSeconds:    periodSeconds,
		FailureThreshold: failureThreshold,
		TimeoutSeconds:   5,
	}
}

func httpProbe(
	port int32,
	path string,
	failureThreshold, periodSeconds int32,
) *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			HTTPGet: &corev1.HTTPGetAction{
				Path: path,
				Port: intstr.FromInt32(port),
			},
		},
		PeriodSeconds:    periodSeconds,
		FailureThreshold: failureThreshold,
		TimeoutSeconds:   5,
	}
}

func volumeMounts(
	dn *dingov1alpha1.DingoNode,
	opts RenderOptions,
) []corev1.VolumeMount {
	mounts := []corev1.VolumeMount{
		{Name: opts.dataVolume(), MountPath: dataMountPath},
		{Name: tmpVolumeName, MountPath: "/tmp"},
		{Name: ipcVolumeName, MountPath: ipcMountPath},
	}
	if opts.HasTopology {
		mounts = append(mounts, corev1.VolumeMount{
			Name:      topologyVolumeName,
			MountPath: topologyMountPath,
			ReadOnly:  true,
		})
	}
	if dn.Spec.ConfigRef != "" {
		mounts = append(mounts, corev1.VolumeMount{
			Name:      configBundleVolumeName,
			MountPath: configBundleMountPath,
			ReadOnly:  true,
		})
	}
	if mountsBlockProducerKeys(dn, opts) {
		mounts = append(mounts, corev1.VolumeMount{
			Name:      keysVolumeName,
			MountPath: keysMountPath,
			ReadOnly:  true,
		})
	}
	if rendersPools(dn, opts) {
		mounts = append(mounts, poolsConfigMount())
	}
	if signingAgentCertSecret(dn, opts) != "" {
		mounts = append(mounts, corev1.VolumeMount{
			Name:      signingAgentTLSVolume,
			MountPath: signingAgentTLSPath,
			ReadOnly:  true,
		})
	}
	if a := dn.Spec.APIs; a != nil && a.UTxORPCTLSSecretRef != "" {
		mounts = append(
			mounts,
			corev1.VolumeMount{
				Name:      apiTLSVolume,
				MountPath: apiTLSPath,
				ReadOnly:  true,
			},
		)
	}
	mounts = append(mounts, barkTLSMounts(dn, opts)...)
	return appendSpecVolumeMounts(dn, opts, mounts)
}

// volumes returns the pod volumes: the operator's, then spec.volumes.
func volumes(dn *dingov1alpha1.DingoNode, opts RenderOptions) []corev1.Volume {
	return appendSpecVolumes(dn, opts, operatorVolumes(dn, opts))
}

// operatorVolumes returns the volumes the operator renders for the pod.
func operatorVolumes(
	dn *dingov1alpha1.DingoNode,
	opts RenderOptions,
) []corev1.Volume {
	vols := []corev1.Volume{
		{
			Name: tmpVolumeName,
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{},
			},
		},
		{
			Name: ipcVolumeName,
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{},
			},
		},
	}
	if opts.HasTopology {
		vols = append(vols, corev1.Volume{
			Name: topologyVolumeName,
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{
						Name: TopologyConfigMapName(dn),
					},
				},
			},
		})
	}
	if dn.Spec.ConfigRef != "" {
		vols = append(vols, corev1.Volume{
			Name: configBundleVolumeName,
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{
						Name: dn.Spec.ConfigRef,
					},
				},
			},
		})
	}
	bp := dn.Spec.BlockProducer
	if rendersPools(dn, opts) {
		vols = append(vols, poolSourceVolumes(opts)...)
		vols = append(
			vols,
			corev1.Volume{
				Name: keysVolumeName,
				VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{
						Medium: corev1.StorageMediumMemory,
					},
				},
			},
			poolsConfigVolume(dn),
		)
	} else if mountsBlockProducerKeys(dn, opts) && bp != nil {
		vols = append(
			vols,
			corev1.Volume{
				Name: keysSourceName,
				VolumeSource: corev1.VolumeSource{
					Secret: &corev1.SecretVolumeSource{
						SecretName:  bp.Keys.SecretRef,
						DefaultMode: new(int32(0o400)),
					},
				},
			},
			corev1.Volume{
				Name: keysVolumeName,
				VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{
						Medium: corev1.StorageMediumMemory,
					},
				},
			},
		)
	}
	// The client key is read by Dingo straight from the Secret volume, like
	// the UTxORPC TLS key below. Its files are root-owned and Dingo runs as a
	// non-root user that reads them through the pod fsGroup, so the group
	// bit is needed; Dingo loads the pair with no file mode check.
	if certSecret := signingAgentCertSecret(dn, opts); certSecret != "" {
		vols = append(vols, corev1.Volume{
			Name: signingAgentTLSVolume,
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName: certSecret,
					Items: []corev1.KeyToPath{
						{Key: "tls.crt", Path: "tls.crt"},
						{Key: "tls.key", Path: "tls.key"},
					},
					DefaultMode: new(int32(0o440)),
				},
			},
		})
	}
	if stagesKeys(dn, opts) {
		vols = append(vols, keysApprovalVolume(dn))
	}
	if a := dn.Spec.APIs; a != nil && a.UTxORPCTLSSecretRef != "" {
		vols = append(vols, corev1.Volume{
			Name: apiTLSVolume,
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName: a.UTxORPCTLSSecretRef,
					Items: []corev1.KeyToPath{
						{Key: "tls.crt", Path: "tls.crt"},
						{Key: "tls.key", Path: "tls.key"},
					},
					DefaultMode: new(int32(0o440)),
				},
			},
		})
	}
	return append(vols, barkTLSVolumes(dn, opts)...)
}

func mountsBlockProducerKeys(
	dn *dingov1alpha1.DingoNode,
	opts RenderOptions,
) bool {
	// A pool list with no usable pool has no keys to mount.
	if UsesPoolList(dn) && len(opts.Pools) == 0 {
		return false
	}
	return IsBlockProducer(dn) && opts.MountKeys && dn.Spec.BlockProducer != nil
}

// DataClaimName returns the name of the StatefulSet data claim for an ordinal.
func DataClaimName(
	dn *dingov1alpha1.DingoNode,
	opts RenderOptions,
	ordinal int32,
) string {
	return opts.dataVolume() + "-" + dn.Name + "-" + strconv.Itoa(int(ordinal))
}

// CloneDataClaim returns the data claim for an ordinal, populated from the
// source claim by CSI volume cloning. It stays in the source's storage class,
// which cloning requires, and carries no owner reference: claims outlive the
// StatefulSet under its Retain policy.
func CloneDataClaim(
	dn *dingov1alpha1.DingoNode,
	opts RenderOptions,
	ordinal int32,
	source *corev1.PersistentVolumeClaim,
) *corev1.PersistentVolumeClaim {
	pvc := dataPVC(dn, opts)
	pvc.Name = DataClaimName(dn, opts, ordinal)
	pvc.Namespace = dn.Namespace
	labels := SelectorLabels(dn)
	maps.Copy(labels, pvc.Labels)
	pvc.Labels = labels
	pvc.Annotations = map[string]string{ClonedFromAnnotation: source.Name}
	pvc.Spec.StorageClassName = source.Spec.StorageClassName
	pvc.Spec.DataSource = &corev1.TypedLocalObjectReference{
		Kind: "PersistentVolumeClaim",
		Name: source.Name,
	}
	return &pvc
}

func dataPVC(
	dn *dingov1alpha1.DingoNode,
	opts RenderOptions,
) corev1.PersistentVolumeClaim {
	accessMode := dn.Spec.Persistence.AccessMode
	if accessMode == "" {
		accessMode = corev1.ReadWriteOnce
	}
	size := dn.Spec.Persistence.Size
	if size.IsZero() {
		size = defaultStorageSize()
	}
	pvc := corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: opts.dataVolume(),
			Labels: map[string]string{
				"cardano_network": dn.Spec.Network,
				StorageModeLabel:  storageMode(dn),
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{accessMode},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: size},
			},
		},
	}
	if dn.Spec.Persistence.StorageClass != nil {
		pvc.Spec.StorageClassName = dn.Spec.Persistence.StorageClass
	}
	return pvc
}

func affinity(dn *dingov1alpha1.DingoNode) *corev1.Affinity {
	if dn.Spec.Affinity != nil {
		return dn.Spec.Affinity
	}
	// Default: spread replicas of this node across hosts.
	return &corev1.Affinity{
		PodAntiAffinity: &corev1.PodAntiAffinity{
			PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{
				{
					Weight: 100,
					PodAffinityTerm: corev1.PodAffinityTerm{
						TopologyKey: "kubernetes.io/hostname",
						LabelSelector: &metav1.LabelSelector{
							MatchLabels: SelectorLabels(dn),
						},
					},
				},
			},
		},
	}
}

// KeysSecretName returns the Secret a pod spec mounts its block-producer keys
// from, if it mounts one.
func KeysSecretName(spec corev1.PodSpec) (string, bool) {
	for _, v := range spec.Volumes {
		if v.Name == keysSourceName && v.Secret != nil {
			return v.Secret.SecretName, true
		}
	}
	return "", false
}

// DingoContainer returns the Dingo container of a pod spec.
func DingoContainer(spec corev1.PodSpec) (*corev1.Container, bool) {
	for i := range spec.Containers {
		if spec.Containers[i].Name == containerName {
			return &spec.Containers[i], true
		}
	}
	return nil, false
}
