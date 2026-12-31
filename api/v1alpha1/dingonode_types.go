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

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Role determines whether a DingoNode runs as a relay or a block producer.
// +kubebuilder:validation:Enum=relay;blockProducer
type Role string

const (
	// RoleRelay is a relay node: it does not forge blocks and needs no keys.
	RoleRelay Role = "relay"
	// RoleBlockProducer is a block-producing (forging) node.
	RoleBlockProducer Role = "blockProducer"
)

// StorageMode selects how much data Dingo persists. "core" is sufficient for
// relays, block producers, UTxO RPC, MCP and Bark; "api" is needed to serve
// Blockfrost, Kupo, Mesh or Midnight.
// +kubebuilder:validation:Enum=core;api
type StorageMode string

const (
	StorageModeCore StorageMode = "core"
	StorageModeAPI  StorageMode = "api"
)

// RotationMode controls how aggressively the operator rotates KES keys and
// operational certificates.
// +kubebuilder:validation:Enum=Auto;Assisted;MonitorOnly
type RotationMode string

const (
	// RotationModeAuto performs the full generate -> cold-sign -> roll pipeline.
	RotationModeAuto RotationMode = "Auto"
	// RotationModeAssisted validates and rolls an externally-delivered opcert.
	RotationModeAssisted RotationMode = "Assisted"
	// RotationModeMonitorOnly validates and reports replacement keys without
	// delivering them to the node.
	RotationModeMonitorOnly RotationMode = "MonitorOnly"
)

// ColdSignerType selects the cold-signing backend used for opcert issuance.
// +kubebuilder:validation:Enum=bursa;secret;none
type ColdSignerType string

const (
	// ColdSignerBursa delegates cold signing to a Bursa signer service (mTLS).
	ColdSignerBursa ColdSignerType = "bursa"
	// ColdSignerSecret reads a cold key from a Secret. DEV/TESTNET ONLY.
	ColdSignerSecret ColdSignerType = "secret"
	// ColdSignerNone disables issuance (used with Assisted/MonitorOnly).
	ColdSignerNone ColdSignerType = "none"
)

// HAStrategy selects the high-availability model for a block producer.
// +kubebuilder:validation:Enum=SingleActive;ActiveStandby
type HAStrategy string

const (
	// HASingleActive runs exactly one replica and relies on reschedule.
	HASingleActive HAStrategy = "SingleActive"
	// HAActiveStandby runs a keyless hot standby promoted via a Lease.
	HAActiveStandby HAStrategy = "ActiveStandby"
)

// FailoverMode controls whether standby promotion is automatic or manual.
// +kubebuilder:validation:Enum=Automatic;Manual
type FailoverMode string

const (
	FailoverAutomatic FailoverMode = "Automatic"
	FailoverManual    FailoverMode = "Manual"
)

// KeySourceType selects where signing key material is sourced from. Only Secret
// is implemented in v1; the others are reserved so the schema does not break
// when external backends are added.
// +kubebuilder:validation:Enum=Secret;ExternalSecret;CSI
type KeySourceType string

const (
	KeySourceSecret         KeySourceType = "Secret"
	KeySourceExternalSecret KeySourceType = "ExternalSecret"
	KeySourceCSI            KeySourceType = "CSI"
)

// ImageSpec configures the Dingo container image.
// +kubebuilder:validation:XValidation:rule="!has(self.capabilityVersion) || has(self.digest)",message="capabilityVersion requires digest"
// +kubebuilder:validation:XValidation:rule="!has(self.allowDowngradeFrom) || has(self.capabilityVersion)",message="allowDowngradeFrom requires capabilityVersion"
// +kubebuilder:validation:XValidation:rule="!has(self.digest) || has(self.capabilityVersion) || (oldSelf.hasValue() && !has(oldSelf.value().capabilityVersion) && has(oldSelf.value().digest) && oldSelf.value().digest == self.digest && has(oldSelf.value().tag) && has(self.tag) && oldSelf.value().tag == self.tag)",message="capabilityVersion is required for a new digest, a digest or tag change, or once declared",optionalOldSelf=true
type ImageSpec struct {
	// +kubebuilder:default="ghcr.io/blinklabs-io/dingo"
	// +optional
	Repository string `json:"repository,omitempty"`
	// Tag defaults to the operator-tested version when empty.
	// +optional
	Tag string `json:"tag,omitempty"`
	// Digest pins immutable image content and takes precedence over Tag.
	// +kubebuilder:validation:Pattern=`^sha256:[a-f0-9]{64}$`
	// +optional
	Digest string `json:"digest,omitempty"`
	// CapabilityVersion declares the Dingo release contract implemented by a
	// digest-pinned image. It selects UID, probe and optional feature support.
	// New digest references require this field. Existing digest and tag pairs
	// remain compatible, but changing either value requires CapabilityVersion.
	// Once declared, it must remain set while the image is digest-pinned.
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^v?[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$`
	// +optional
	CapabilityVersion string `json:"capabilityVersion,omitempty"`
	// AllowDowngradeFrom lets capabilityVersion be lower than
	// status.image.highestCapabilityVersion, or not parse as a semantic
	// version, but only while that status value equals this one. Dingo
	// migrates its database forward when it opens a volume an earlier release
	// wrote, and the migration has no reverse, so the operator refuses to roll
	// an image that declares an earlier version than one already rolled out
	// against the volume. Set this to the highest version named in the
	// refusal after restoring an older volume, or when the schema is known to
	// be compatible. Until the node is Ready on a lower image, further lower
	// images are accepted; once it is, the status value drops to that image's
	// version and this field stops matching. Remove it then: left in place, it
	// matches again if a later upgrade returns the status value to it. Images
	// without a capabilityVersion are never refused.
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^v?[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$`
	// +optional
	AllowDowngradeFrom string `json:"allowDowngradeFrom,omitempty"`
	// +kubebuilder:validation:Enum=Always;IfNotPresent;Never
	// +kubebuilder:default=IfNotPresent
	// +optional
	PullPolicy corev1.PullPolicy `json:"pullPolicy,omitempty"`
}

// PersistenceSpec configures the blockchain database volume.
type PersistenceSpec struct {
	// Size of the node's data volume.
	//
	// Size for the Mithril bootstrap *peak*, not the steady-state footprint.
	// "dingo mithril sync" holds the compressed immutable archives and the
	// extracted chain on the volume at the same time, and only reclaims the
	// archives once the load finishes — so the high-water mark is roughly
	// twice what the node settles at. Measured on preview (Dingo 0.69.0,
	// August 2026): 34Gi peak against a 19Gi steady state, a ratio of 1.8.
	// At 60Gi that peak is the binding constraint, so the usable steady-state
	// chain is about 34Gi rather than 60Gi.
	//
	// The default suits preview, which is the only network these figures were
	// taken from. preprod and mainnet carry far more chain and need their own
	// sizing — measure the target network rather than assuming this default
	// scales, and remember a re-bootstrap on an existing volume pays the peak
	// again.
	//
	// A storage class that enforces its request fails the bootstrap with
	// ENOSPC part-way through extraction, which leaves a half-written volume.
	// Hostpath-backed classes such as k3s local-path do not enforce it and
	// will instead consume the node's disk, so an undersized request there
	// shows up as a full node rather than a failed pod.
	// +kubebuilder:default="60Gi"
	// +optional
	Size resource.Quantity `json:"size,omitempty"`
	// StorageClass uses the cluster default when nil.
	// +optional
	StorageClass *string `json:"storageClass,omitempty"`
	// +kubebuilder:default="ReadWriteOnce"
	// +optional
	AccessMode corev1.PersistentVolumeAccessMode `json:"accessMode,omitempty"`
	// CloneFrom bootstraps the data volume by CSI volume cloning from an
	// existing, synced data claim instead of a full sync. Unset, the node
	// bootstraps as before.
	//
	// The operator creates a data claim whose dataSource is the source claim
	// only for an ordinal that has no claim yet. It never changes an existing
	// claim, never touches the source, and never starts a full resync in place
	// of a refused clone: while the source is refused, the node is not scaled
	// onto the ordinals that lack a claim and the DataCloneReady condition
	// names the reason. Only the data claim is cloned; signing keys live in
	// Secrets and memory-backed volumes and are not part of it.
	// +optional
	CloneFrom *VolumeCloneSource `json:"cloneFrom,omitempty"`
}

// VolumeCloneSource names the claim a new data volume is cloned from.
type VolumeCloneSource struct {
	// ClaimName of the source data claim in the DingoNode's namespace. It must
	// be Bound, carry the same cardano_network and dingo.blinklabs.io/
	// storage-mode labels as this node's data claims, use the storage class of
	// the new claim, have a capacity no larger than persistence.size, be a volume
	// of the CSI driver that class names, be reachable under spec.nodeSelector,
	// not be one of this node's own data claims, and not be mounted by a
	// running pod: stop the node that uses it first.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	ClaimName string `json:"claimName"`
}

// MithrilSpec configures fast bootstrap via "dingo mithril sync".
type MithrilSpec struct {
	// Enabled selects Mithril bootstrap. When unset, bootstrap is enabled only
	// for networks with a built-in aggregator (mainnet, preprod and preview), or
	// when aggregatorUrl is set explicitly.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// AggregatorURL is auto-detected from mainnet, preprod and preview when
	// empty. Setting it explicitly also enables Mithril when enabled is unset.
	// +optional
	AggregatorURL string `json:"aggregatorUrl,omitempty"`
	// +kubebuilder:default=true
	// +optional
	VerifyCertificates *bool `json:"verifyCertificates,omitempty"`
	// ForceResync deletes existing DB data before bootstrapping. Dangerous.
	// The wipe runs once: while the field stays true, later pod restarts keep
	// the re-synced data. To wipe again, set it to false, wait until a pod has
	// restarted with it false, then set it to true; a quick false-then-true
	// edit can be merged into one rollout and never re-arm.
	// It only takes effect while mithril.enabled is true: the wipe runs in the
	// Mithril init container, which is not rendered otherwise.
	// +optional
	ForceResync bool `json:"forceResync,omitempty"`
}

// HistoryExpirySpec configures Dingo's local history expiry. See
// DingoNodeSpec.HistoryExpiry.
// +kubebuilder:validation:XValidation:rule="!has(self.frequency) || (has(self.enabled) && self.enabled)",message="frequency requires enabled=true"
// +kubebuilder:validation:XValidation:rule="!has(self.frequency) || duration(self.frequency) > duration('0s')",message="frequency must be positive"
type HistoryExpirySpec struct {
	// Enabled turns history expiry on.
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// Frequency is how often Dingo scans for blocks to expire. Dingo's default
	// (one hour) applies when unset.
	// +optional
	Frequency *metav1.Duration `json:"frequency,omitempty"`
}

// ExternalRelay is a static, non-cluster peer to add to the node topology.
type ExternalRelay struct {
	// +kubebuilder:validation:MinLength=1
	Address string `json:"address"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	// +optional
	Valency int32 `json:"valency,omitempty"`
	// +optional
	Trustable bool `json:"trustable,omitempty"`
	// +optional
	Advertise bool `json:"advertise,omitempty"`
}

// AccessPoint is a bootstrap/public root peer passthrough entry.
type AccessPoint struct {
	// +kubebuilder:validation:MinLength=1
	Address string `json:"address"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
}

// TopologySpec configures P2P peering.
type TopologySpec struct {
	// AutoPeerRelays auto-wires in-cluster block producer <-> relay peering
	// using RelayRefs (for a relay, using the referenced block producer).
	// +kubebuilder:default=true
	// +optional
	AutoPeerRelays *bool `json:"autoPeerRelays,omitempty"`
	// RelayRefs are names of sibling DingoNode relays (same namespace) to peer.
	// +optional
	RelayRefs []string `json:"relayRefs,omitempty"`
	// ExternalRelays are static/external peers merged into local roots.
	// +optional
	ExternalRelays []ExternalRelay `json:"externalRelays,omitempty"`
	// +optional
	BootstrapPeers []AccessPoint `json:"bootstrapPeers,omitempty"`
	// +optional
	PublicRoots []AccessPoint `json:"publicRoots,omitempty"`
	// +optional
	UseLedgerAfterSlot *int64 `json:"useLedgerAfterSlot,omitempty"`
	// PeerSnapshotRef names a ConfigMap in this DingoNode's namespace whose
	// peer-snapshot.json key holds a cardano-node peer snapshot. The operator
	// copies the snapshot beside topology.json and points Dingo at it, allowing
	// ledger peers to seed a node before its local ledger is available.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	// +optional
	PeerSnapshotRef string `json:"peerSnapshotRef,omitempty"`
}

// KeysSpec references the block-producer signing key material.
type KeysSpec struct {
	// +kubebuilder:default=Secret
	// +optional
	SourceType KeySourceType `json:"sourceType,omitempty"`
	// SecretRef names a Secret holding vrf.skey, kes.skey and the operational
	// certificate in cardano-cli text-envelope JSON form. The certificate is
	// opcert.cert or node.cert (the name the dingo Helm chart uses); a Secret
	// may hold both only if they are identical. An optional vote.skey (or the
	// chart's bls.skey) holds the Leios BLS12-381 vote signing key (text
	// envelope or raw hex scalar); when present it is staged with the other keys and wired to
	// DINGO_LEIOS_VOTE_SIGNING_KEY_FILE.
	// +kubebuilder:validation:MinLength=1
	SecretRef string `json:"secretRef"`
}

// ColdSignerSpec configures the pluggable cold-signer used for opcert issuance.
type ColdSignerSpec struct {
	// +kubebuilder:default=bursa
	// +optional
	Type ColdSignerType `json:"type,omitempty"`
	// Endpoint is the Bursa signer URL (required when Type=bursa).
	// +optional
	Endpoint string `json:"endpoint,omitempty"`
	// MTLSSecretRef names a Secret with the signer client certificate and key
	// (tls.crt, tls.key) and optionally the signer CA (ca.crt). Required when
	// Type=bursa and Mode=Auto.
	// +optional
	MTLSSecretRef string `json:"mtlsSecretRef,omitempty"`
	// ColdKeyHash is the blake2b224 hash of the cold verification key; the
	// signer selects the matching key. With Mode=Auto it must equal the pool
	// ID.
	// +optional
	ColdKeyHash string `json:"coldKeyHash,omitempty"`
	// Profile is the Bursa signer profile (backend profile name, for example
	// otg@preview) that holds the cold key. Required when the signer holds the
	// same cold key in several profiles; only for Type=bursa.
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9@._-]+$`
	// +optional
	Profile string `json:"profile,omitempty"`
	// SecretRef names a Secret holding the cold key as a cardano-cli text
	// envelope in cold.skey (only when Type=secret). DEV/TESTNET ONLY.
	// +optional
	SecretRef string `json:"secretRef,omitempty"`
	// AllowMainnet lets Mode=Auto use the secret signer on a network named
	// mainnet or with the mainnet network magic, which is otherwise refused.
	// It exists for networks that reuse the mainnet magic without being
	// Cardano mainnet. The cold key stays in the cluster, so only set it
	// when that key does not guard mainnet funds or pool. Only for
	// Type=secret. DEV/TESTNET ONLY.
	// +kubebuilder:default=false
	// +optional
	AllowMainnet bool `json:"allowMainnet,omitempty"`
}

// RotationSpec configures KES/OpCert rotation behaviour.
type RotationSpec struct {
	// Mode selects how the operator rotates keys. Note that key-material
	// validation is not mode-dependent: the operator validates the keys Secret
	// (opcert signature, pool binding, counter, KES period) for every block
	// producer, including MonitorOnly. Assisted delivers an accepted replacement
	// to the node; MonitorOnly reports it, keeps the live pod template, and
	// withholds approval to stage the replacement.
	// +kubebuilder:default=MonitorOnly
	// +optional
	Mode RotationMode `json:"mode,omitempty"`
	// RenewBeforePeriods triggers rotation when remaining KES periods <= N.
	// +kubebuilder:default=8
	// +kubebuilder:validation:Minimum=1
	// +optional
	RenewBeforePeriods int32 `json:"renewBeforePeriods,omitempty"`
	// +optional
	ColdSigner ColdSignerSpec `json:"coldSigner,omitempty"`
	// ReloadInPlace loads a new KES key and opcert into the running node
	// instead of rolling the pod, when only those two files change. The
	// operator validates the keys Secret as for a roll, then approves its KES
	// key and opcert; a container beside Dingo stages the approved files into
	// the node's key directory, and Dingo reloads them on its credential file
	// watch. The rotation completes when Dingo reports the new opcert counter;
	// otherwise the pod is rolled as without this setting. A change to the VRF
	// key, the vote key, any other Secret entry or the pool always rolls the
	// pod, as does an opcert that reuses the counter the node reports loaded,
	// or one approved before the node has reported it, or one that replaces an
	// unconfirmed approval without a higher counter, or one without a counter
	// above the one the pod started with (status.opcert.rolledCounter, also
	// recorded on the pod template). Needs a Dingo version
	// that reloads its credential files in place; an older one is rolled after
	// the confirmation timeout. Enabling or disabling it rolls the pod once.
	// +optional
	ReloadInPlace bool `json:"reloadInPlace,omitempty"`
}

// HASpec configures block-producer high availability.
type HASpec struct {
	// +kubebuilder:default=SingleActive
	// +optional
	Strategy HAStrategy `json:"strategy,omitempty"`
	// Failover selects standby promotion behavior. It has no effect while
	// ActiveStandby is unsupported.
	// +kubebuilder:default=Automatic
	// +optional
	Failover FailoverMode `json:"failover,omitempty"`
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	// +optional
	StandbyReplicas int32 `json:"standbyReplicas,omitempty"`
}

// NodeToClientSpec controls the node's node-to-client (NtC) TCP listener.
//
// Dingo binds NtC to 127.0.0.1:3002 by default, so nothing outside the pod can
// reach it however permissive the NetworkPolicy is. Enabling this binds it to
// all pod interfaces, which is what lets the operator read the authoritative
// on-chain operational-certificate counter over local-state-query — and what
// makes the interface reachable by anything the NetworkPolicy admits.
//
// It is off by default on purpose. NtC carries arbitrary ledger-state queries
// and transaction submission, and the managed NetworkPolicy is only as good as
// the cluster's CNI: on a CNI that does not enforce NetworkPolicy, binding this
// to the pod network exposes it to the whole cluster. Turning it on is
// therefore an explicit, auditable decision recorded in the spec rather than
// an operator default.
type NodeToClientSpec struct {
	// Enabled binds Dingo's node-to-client listener to all pod interfaces
	// (CARDANO_PRIVATE_BIND_ADDR=0.0.0.0) rather than loopback. Access is still
	// governed by the node's NetworkPolicy, which admits the port only
	// from clients labelled dingo.blinklabs.io/node-to-client=allowed — declared
	// relay peers get the node-to-node port and nothing more. The policy rule is
	// emitted only while node-to-client is enabled, so the listener and the
	// policy cannot disagree. spec.nodeToClient enables it on any role and
	// spec.blockProducer.nodeToClient on a block producer; either one is
	// enough, and neither turns the other off.
	//
	// While neither is true the operator cannot query a block producer's
	// on-chain opcert counter, so counter validation falls back to the
	// operator's own last accepted counter (status.opcert.onDiskCounter).
	// +optional
	Enabled bool `json:"enabled,omitempty"`
}

// BlockProducerSpec holds block-producer-only configuration. Required when
// spec.role is blockProducer.
type BlockProducerSpec struct {
	// PoolID (bech32 or hex) must be set for a block producer without pools;
	// without it the controller marks the node Degraded and does not
	// reconcile it. It is cross-checked against the keys and selects the pool
	// for the on-chain opcert counter lookup. Mutually exclusive with pools.
	// +optional
	PoolID string `json:"poolId,omitempty"`
	// +kubebuilder:default=129600
	// +kubebuilder:validation:Minimum=1
	// +optional
	SlotsPerKESPeriod int64 `json:"slotsPerKESPeriod,omitempty"`
	// +kubebuilder:default=62
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxKESEvolutions int64 `json:"maxKESEvolutions,omitempty"`
	// +kubebuilder:default=100
	// +optional
	ForgeSyncToleranceSlots int64 `json:"forgeSyncToleranceSlots,omitempty"`
	// +kubebuilder:default=1000
	// +optional
	ForgeStaleGapThresholdSlots int64 `json:"forgeStaleGapThresholdSlots,omitempty"`
	// Keys is omitted when pools is set; each pool names its own keys.
	// +optional
	Keys KeysSpec `json:"keys,omitzero"`
	// Pools lists every pool this node forges for, in place of poolId and
	// keys. Each entry has its own keys Secret and agent profile; all share
	// signingAgent, which is required. The operator renders them as Dingo's
	// blockProducerPools (YAML only, Dingo v0.94.0 or later), validates each
	// pool's bundle on its own and leaves a pool whose bundle fails
	// validation out of the node's configuration, so the other pools keep
	// forging; with every bundle invalid the node is refused as a whole. A
	// new opcert in one pool's Secret is loaded into the running node
	// without a roll; adding, removing or dropping a pool rolls the pod.
	// Rotation mode Auto rotates each pool that is due on its own KES state,
	// through the signing agent with the pool's agentProfile; it takes the
	// signing agent's control settings except controlProfile, an empty
	// coldSigner.coldKeyHash (the signer is asked for each pool's own cold
	// key), and the secret cold signer only for a single pool. More than one
	// pool is refused with runMode leios or the Musashi network. A pool's Leios
	// vote key beside other pools needs Dingo v0.100.0 or later and must be a
	// text envelope; the keys are combined into /keys/vote.skey.
	// +optional
	Pools []BlockProducerPool `json:"pools,omitempty"`
	// +optional
	Rotation RotationSpec `json:"rotation,omitempty"`
	// +optional
	HA HASpec `json:"ha,omitempty"`
	// NodeToClient exposes the node-to-client interface to the cluster so the
	// operator can read the authoritative on-chain opcert counter.
	// +optional
	NodeToClient NodeToClientSpec `json:"nodeToClient,omitempty"`
	// +optional
	PodDisruptionBudget PodDisruptionBudgetSpec `json:"podDisruptionBudget,omitempty"`
	// SigningAgent signs through a remote Bursa KES agent instead of keys held
	// by the node. Today that covers block headers (KES signatures): the keys
	// Secret then needs only vrf.skey and the opcert, kes.skey is neither
	// required nor staged, and Dingo checks the opcert against the agent when
	// it connects. Leios vote signing can move to the agent later, once Dingo
	// and Bursa support it; until then an optional vote key stays in the keys
	// Secret. With rotation.mode Auto the operator does not generate the KES
	// key: it drives the agent's control role to generate it inside the agent
	// and to install the opcert issued for it, which needs TLS, serverSpkiSha256,
	// controlClientCertSecretRef and rotation.reloadInPlace. Requires a Dingo
	// image that reads the remote agent settings; older canonical image tags are
	// refused.
	// +optional
	SigningAgent *SigningAgentSpec `json:"signingAgent,omitempty"`
}

// BlockProducerPool is one pool of a block producer that forges for several.
type BlockProducerPool struct {
	// PoolID (bech32 or hex) identifies the pool. The pool's opcert must be
	// signed by the cold key that hashes to it.
	// +kubebuilder:validation:MinLength=1
	PoolID string `json:"poolId"`
	// Keys references the pool's vrf.skey and opcert (kes.skey is not used:
	// the signing agent holds the KES key).
	Keys KeysSpec `json:"keys"`
	// AgentProfile names the signing agent profile that holds this pool's KES
	// key. Pools that share the agent address need distinct profiles.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	AgentProfile string `json:"agentProfile"`
}

// SigningAgentSpec configures the link from a block producer to a remote
// Bursa KES agent. The link is TLS 1.3 unless plaintext is set. The agent is
// authenticated by serverSpkiSha256 when set, otherwise by x509 verification
// of its certificate against the address's host name.
type SigningAgentSpec struct {
	// Address is the host:port of the agent's remote sign listener.
	// +kubebuilder:validation:MinLength=1
	Address string `json:"address"`
	// ServerSPKISHA256 pins the agent's TLS server key: the hex SHA-256 of its
	// certificate's SubjectPublicKeyInfo (64 hex characters), which the agent
	// logs at startup as server_spki_sha256. Requires TLS.
	// +optional
	ServerSPKISHA256 string `json:"serverSpkiSha256,omitempty"`
	// Plaintext runs the link over plain TCP, for setups where something else
	// secures it, such as a service mesh. It takes neither serverSpkiSha256
	// nor clientCertSecretRef.
	// +optional
	Plaintext bool `json:"plaintext,omitempty"`
	// ClientCertSecretRef names a Secret in the DingoNode's namespace holding
	// tls.crt and tls.key, the node's TLS client certificate and key for the
	// agent. Both files are mounted read-only into the node. Requires TLS.
	// Dingo v0.104.0 and later reads a renewed pair in place. On an older
	// image, or one whose version is unknown, the operator rolls the pod when
	// either changes.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	// +optional
	ClientCertSecretRef string `json:"clientCertSecretRef,omitempty"`
	// ControlClientCertSecretRef names a Secret in the DingoNode's namespace
	// holding tls.crt and tls.key, the TLS client certificate the operator
	// presents to the agent's control role on the same address. The agent
	// admits only a client whose certificate key is pinned in
	// control_client_spki_sha256 on the pool's profile. Only the operator
	// reads it; it is never mounted into the node, so it may differ from
	// clientCertSecretRef. Required by rotation.mode Auto, which needs TLS,
	// serverSpkiSha256 and rotation.reloadInPlace as well, and refused
	// otherwise.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	// +optional
	ControlClientCertSecretRef string `json:"controlClientCertSecretRef,omitempty"`
	// ControlProfile names the agent profile that holds this pool's KES key,
	// for the operator's control commands. It may be omitted when the agent
	// has one profile. Refused unless rotation.mode is Auto.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ControlProfile string `json:"controlProfile,omitempty"`
}

// PodDisruptionBudgetSpec controls the block producer's PodDisruptionBudget.
//
// The budget keeps one pod available. A block producer runs one replica, so
// while it exists no voluntary eviction succeeds and `kubectl drain` of the
// pod's node does not complete. That is the point: a drain must not stop the
// only forger unnoticed. Disabling it lets a drain evict the pod; the operator
// then deletes the budget it created.
type PodDisruptionBudgetSpec struct {
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
}

// PodMonitorSpec configures Prometheus Operator scraping.
type PodMonitorSpec struct {
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// +kubebuilder:default="30s"
	// +optional
	Interval string `json:"interval,omitempty"`
}

// MetricsSpec configures metrics exposure for the managed node.
type MetricsSpec struct {
	// +optional
	PodMonitor PodMonitorSpec `json:"podMonitor,omitempty"`
}

// RelayServiceSpec configures public P2P exposure without publishing APIs or metrics.
type RelayServiceSpec struct {
	// Port is the node-to-node (relay) listener port. It is the container
	// port, the port of every Service that publishes P2P, the NetworkPolicy
	// port and CARDANO_PORT, and the port in-cluster peers dial when they list
	// this node in topology.relayRefs. Images without the health listener are
	// probed for readiness on it; others use the health port. It exists so a
	// node deployed with the dingo Helm chart on a non-default port keeps that
	// port after moving to a DingoNode. Defaults to 3001.
	// +kubebuilder:default=3001
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	// +optional
	Port int32 `json:"port,omitempty"`
	// +kubebuilder:validation:Enum=ClusterIP;NodePort;LoadBalancer
	// +optional
	Type corev1.ServiceType `json:"type,omitempty"`
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`
	// +kubebuilder:validation:Enum=Cluster;Local
	// +optional
	ExternalTrafficPolicy corev1.ServiceExternalTrafficPolicy `json:"externalTrafficPolicy,omitempty"`
	// +optional
	LoadBalancerSourceRanges []string `json:"loadBalancerSourceRanges,omitempty"`
	// NodePort is used only for NodePort or LoadBalancer Services; zero is allocated by Kubernetes.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=65535
	// +optional
	NodePort int32 `json:"nodePort,omitempty"`
	// HostPort preserves peer source addresses when supported by the CNI. Zero disables it.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=65535
	// +optional
	HostPort int32 `json:"hostPort,omitempty"`
	// IngressFrom grants access to the node-to-node listener using standard
	// NetworkPolicy peers. For block producers these peers augment the
	// same-namespace relays named by topology.relayRefs. When empty, relays
	// accept node-to-node traffic from any source and block producers admit
	// only their relayRefs, preserving the default policy.
	// +optional
	IngressFrom []networkingv1.NetworkPolicyPeer `json:"ingressFrom,omitempty"`
}

// APISpec configures API listeners and their cluster access. Blockfrost, Kupo,
// Mesh and Midnight require storageMode=api; UTxO RPC, MCP and Bark also run
// in core mode. Ports also configure the container and Services.
type APISpec struct {
	// UTxORPC is the listener port; zero disables it.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=65535
	// +optional
	UTxORPC int32 `json:"utxorpc,omitempty"`
	// Blockfrost is the listener port; zero disables it.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=65535
	// +optional
	Blockfrost int32 `json:"blockfrost,omitempty"`
	// Mesh is the listener port; zero disables it.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=65535
	// +optional
	Mesh int32 `json:"mesh,omitempty"`
	// Kupo is the listener port; zero disables it.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=65535
	// +optional
	Kupo int32 `json:"kupo,omitempty"`
	// Bark is the listener port; zero disables it.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=65535
	// +optional
	Bark int32 `json:"bark,omitempty"`
	// Midnight is the listener port; zero disables it.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=65535
	// +optional
	Midnight int32 `json:"midnight,omitempty"`
	// MCP is the Model Context Protocol listener port; zero disables it.
	// Requires a Dingo image of v0.92.4 or later. The operator binds it on
	// all interfaces, where Dingo's own default is loopback. It runs in
	// either storage mode and admits the same peers as the other API ports,
	// set by ingressFrom.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=65535
	// +optional
	MCP int32 `json:"mcp,omitempty"`
	// IngressFrom grants access to enabled API ports using standard NetworkPolicy
	// peers. When empty, only clients labelled dingo.blinklabs.io/api=allowed
	// are admitted; cross-namespace clients must label their namespace too.
	// This does not grant Bark, node-to-client, metrics, or relay access.
	// +optional
	IngressFrom []networkingv1.NetworkPolicyPeer `json:"ingressFrom,omitempty"`
	// BarkIngressFrom grants access to the Bark port using standard
	// NetworkPolicy peers. Bark serves node management services alongside
	// ArchiveService and is meant to stay private, so it never shares the
	// other APIs' peers. When empty, only clients labelled
	// dingo.blinklabs.io/bark=allowed are admitted; cross-namespace clients
	// must label their namespace too.
	// +optional
	BarkIngressFrom []networkingv1.NetworkPolicyPeer `json:"barkIngressFrom,omitempty"`
	// UTxORPCTLSSecretRef mounts tls.crt and tls.key from a TLS Secret for UTxORPC.
	// The Secret is mounted read-only and its contents never enter environment variables.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	// +optional
	UTxORPCTLSSecretRef string `json:"utxorpcTLSSecretRef,omitempty"`
	// BarkTLS serves Bark over TLS and, with a client CA, authorizes its
	// management services by verified client certificate. Requires the Bark
	// port and a Dingo image of v0.104.0 or later; a digest-pinned image must
	// declare image.capabilityVersion.
	// +optional
	BarkTLS *BarkTLSSpec `json:"barkTLS,omitempty"`
}

// BarkProtectedService names a Bark service that admits only authorized
// client certificates.
// +kubebuilder:validation:Enum=database;lifecycle;eventPublish
type BarkProtectedService string

const (
	BarkServiceDatabase     BarkProtectedService = "database"
	BarkServiceLifecycle    BarkProtectedService = "lifecycle"
	BarkServiceEventPublish BarkProtectedService = "eventPublish"
)

// CertManagerIssuerRef names a cert-manager Issuer or ClusterIssuer.
type CertManagerIssuerRef struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +kubebuilder:validation:Enum=Issuer;ClusterIssuer
	// +kubebuilder:default=ClusterIssuer
	// +optional
	Kind string `json:"kind,omitempty"`
	// +kubebuilder:default=cert-manager.io
	// +optional
	Group string `json:"group,omitempty"`
}

// CABundleRef names a PEM CA bundle in a ConfigMap or a Secret of the
// DingoNode's namespace.
// +kubebuilder:validation:XValidation:rule="has(self.configMapName) != has(self.secretName)",message="set exactly one of configMapName or secretName"
type CABundleRef struct {
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ConfigMapName string `json:"configMapName,omitempty"`
	// +kubebuilder:validation:MaxLength=253
	// +optional
	SecretName string `json:"secretName,omitempty"`
	// Key holds the bundle. Defaults to ca.crt.
	// +optional
	Key string `json:"key,omitempty"`
}

// BarkCASpec is one certificate authority Bark trusts for client
// certificates.
type BarkCASpec struct {
	// IssuerRef issues certificates from this CA. On clusterCA it has the
	// operator request Bark's server certificate and its own client
	// certificate from cert-manager.
	// +optional
	IssuerRef *CertManagerIssuerRef `json:"issuerRef,omitempty"`
	// CABundle is the CA's public certificate bundle.
	// +optional
	CABundle *CABundleRef `json:"caBundle,omitempty"`
}

// BarkOperatorClientSpec is the identity the operator presents to Bark.
type BarkOperatorClientSpec struct {
	// CommonName is authorized on every protected service and is the common
	// name of the operator's client certificate. Defaults to
	// system:dingo-operator. No DingoClient of the namespace may use it.
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^[^,$\s]([^,$\r\n]*[^,$\s])?$`
	// +optional
	CommonName string `json:"commonName,omitempty"`
	// ClientCertSecretRef names a TLS Secret (tls.crt, tls.key and an
	// optional ca.crt) the operator presents when it calls Bark. Without it
	// and with clusterCA.issuerRef, the operator requests
	// <node>-bark-operator-client-tls from cert-manager.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ClientCertSecretRef string `json:"clientCertSecretRef,omitempty"`
}

// BarkTLSSpec configures Bark's TLS listener and client authorization.
//
// Dingo admits a protected service's callers by client certificate common
// name or fingerprint and cannot tell which CA verified the certificate, so
// clusterCA and clientsCA keep issuance apart, not authority: either CA can
// sign for any name. The operator's common name is always authorized on a
// protected service, so the service never falls open to anonymous callers
// when no DingoClient matches.
// +kubebuilder:validation:XValidation:rule="!has(self.eventPublishEnabled) || !self.eventPublishEnabled || (has(self.eventEnabled) && self.eventEnabled)",message="eventPublishEnabled requires eventEnabled"
type BarkTLSSpec struct {
	// ServerSecretRef names the TLS Secret (tls.crt, tls.key) Bark serves.
	// Required unless clusterCA.issuerRef is set, which defaults it to
	// <node>-bark-tls.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ServerSecretRef string `json:"serverSecretRef,omitempty"`
	// ExtraDNSNames adds DNS names to the server certificate requested with
	// clusterCA.issuerRef, for clients that dial Bark by a name other than
	// its in-cluster ones. Wildcards are refused.
	// +listType=set
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=253
	// +optional
	ExtraDNSNames []string `json:"extraDNSNames,omitempty"`
	// ExtraIPAddresses adds IP addresses to the same certificate, such as
	// 127.0.0.1 for a port-forward.
	// +listType=set
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=45
	// +optional
	ExtraIPAddresses []string `json:"extraIPAddresses,omitempty"`
	// ClusterCA issues the server certificate and the operator's client
	// certificate.
	// +optional
	ClusterCA *BarkCASpec `json:"clusterCA,omitempty"`
	// ClientsCA issues DingoClient and dingoctl client certificates.
	// +optional
	ClientsCA *BarkCASpec `json:"clientsCA,omitempty"`
	// LifecycleEnabled serves the lifecycle service (stop, restart). Requires
	// a client CA bundle.
	// +optional
	LifecycleEnabled bool `json:"lifecycleEnabled,omitempty"`
	// +optional
	EventEnabled bool `json:"eventEnabled,omitempty"`
	// EventPublishEnabled lets callers publish events. Requires eventEnabled
	// and a client CA bundle.
	// +optional
	EventPublishEnabled bool `json:"eventPublishEnabled,omitempty"`
	// ProtectServices lists the services that require an authorized client
	// certificate, and requires a client CA bundle. Unset, a client CA bundle
	// protects database, plus lifecycle and eventPublish when enabled.
	// +listType=set
	// +optional
	ProtectServices []BarkProtectedService `json:"protectServices,omitempty"`
	// +optional
	OperatorClient *BarkOperatorClientSpec `json:"operatorClient,omitempty"`
}

// TracingSpec configures OpenTelemetry trace export from the managed node.
//
// Spans are sent over OTLP/HTTP. The endpoint, service name and sample ratio
// need a Dingo image that supports them (v0.82.0 or later); the operator
// rejects a spec that enables tracing on an older canonical image rather than
// leaving the node to ignore the settings.
// +kubebuilder:validation:XValidation:rule="(!has(self.endpoint) && !has(self.serviceName) && !has(self.sampleRatio) && !has(self.alwaysSamplePools)) || (has(self.enabled) && self.enabled)",message="endpoint, serviceName, sampleRatio and alwaysSamplePools require enabled=true"
type TracingSpec struct {
	// Enabled turns on trace export. It is off by default because an exporter
	// with no collector listening logs connection errors continuously.
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// Endpoint is the OTLP/HTTP collector base URL, for example
	// http://otel-collector.observability:4318. The standard /v1/traces path is
	// appended when the URL has none. When empty, Dingo falls back to the
	// standard OTEL_EXPORTER_OTLP_* variables, which spec.environment can set.
	// +kubebuilder:validation:MaxLength=2048
	// +kubebuilder:validation:Pattern=`^https?://[^\s]+$`
	// +optional
	Endpoint string `json:"endpoint,omitempty"`
	// ServiceName is the service.name attribute on exported spans. It defaults
	// to the DingoNode name so nodes are distinguishable in the backend.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ServiceName string `json:"serviceName,omitempty"`
	// SampleRatio is the fraction of new traces sampled, from "0" to "1". It is
	// a string because CRD schemas do not carry floating-point fields portably.
	// Dingo's own default applies when empty.
	// +kubebuilder:validation:Pattern=`^(0(\.[0-9]+)?|1(\.0+)?)$`
	// +optional
	SampleRatio string `json:"sampleRatio,omitempty"`
	// AlwaysSamplePools lists stake pool IDs, bech32 (pool1...) or the hex
	// key hash, whose blocks are traced whatever sampleRatio says. Requires a
	// Dingo image of v0.91.0 or later.
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:Pattern=`^(pool1[0-9a-z]{50,60}|[0-9a-fA-F]{56})$`
	// +optional
	AlwaysSamplePools []string `json:"alwaysSamplePools,omitempty"`
}

// OTLPProtocol is the OTLP transport for exported logs and metrics.
// +kubebuilder:validation:Enum=grpc;http/protobuf
type OTLPProtocol string

// OTLPSpec configures OpenTelemetry export of the node's logs and metrics,
// through the standard OTEL_* variables. Requires a Dingo image of v0.91.0 or
// later. Stdout logging and the /metrics endpoint are unaffected.
//
// The endpoint, protocol and headers are the generic OTEL_EXPORTER_OTLP_*
// settings, so traces use them too when tracing is enabled without its own
// endpoint.
type OTLPSpec struct {
	// Endpoint is the OTLP collector base URL, for example
	// http://otel-collector.observability:4317. When empty, the OpenTelemetry
	// default for the protocol applies.
	// +kubebuilder:validation:MaxLength=2048
	// +kubebuilder:validation:Pattern=`^https?://[^\s]+$`
	// +optional
	Endpoint string `json:"endpoint,omitempty"`
	// Protocol is the OTLP transport. When empty, the OpenTelemetry default
	// (http/protobuf) applies.
	// +optional
	Protocol OTLPProtocol `json:"protocol,omitempty"`
	// Logs exports every log record over OTLP as well as to stdout.
	// +optional
	Logs bool `json:"logs,omitempty"`
	// Metrics pushes the node's Prometheus metrics over OTLP, with the same
	// names as /metrics.
	// +optional
	Metrics bool `json:"metrics,omitempty"`
	// HeadersSecretRef names a Secret key holding OTEL_EXPORTER_OTLP_HEADERS
	// (comma-separated key=value pairs, for example an authorization header).
	// The pod does not start until the Secret and key exist.
	// +optional
	HeadersSecretRef *corev1.SecretKeySelector `json:"headersSecretRef,omitempty"`
	// ResourceAttributes are added to OTEL_RESOURCE_ATTRIBUTES on every
	// exported signal. The operator always sets k8s.pod.name,
	// k8s.namespace.name, k8s.node.name and cardano.network.name, so those
	// keys are refused. Values are percent-encoded.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	ResourceAttributes map[string]string `json:"resourceAttributes,omitempty"`
}

// LogFormat selects Dingo's log output handler.
// +kubebuilder:validation:Enum=text;json
type LogFormat string

// LogLevel is Dingo's minimum log level.
// +kubebuilder:validation:Enum=debug;info;warn;error
type LogLevel string

// LoggingSpec configures the managed node's log output. Unset fields leave
// Dingo's defaults (info, text) in place.
type LoggingSpec struct {
	// +optional
	Level LogLevel `json:"level,omitempty"`
	// Format json is intended for machine ingestion such as Loki or ELK.
	// +optional
	Format LogFormat `json:"format,omitempty"`
}

// DingoNodeSpec defines the desired state of a DingoNode.
// +kubebuilder:validation:XValidation:rule="!has(self.drainDelaySeconds) || self.drainDelaySeconds + 10 < (has(self.terminationGracePeriodSeconds) ? self.terminationGracePeriodSeconds : 60)",message="drainDelaySeconds must be at least 10 seconds below terminationGracePeriodSeconds"
type DingoNodeSpec struct {
	// Role selects relay or blockProducer behaviour.
	//
	// Immutable: a node's identity does not change in place, and the reconciler
	// only ever creates role-specific resources — it has no delete path. Flipping
	// blockProducer -> relay therefore leaves the PodDisruptionBudget and the
	// default-deny NetworkPolicy behind, still restricting a node that is no
	// longer a forger, and freezes status.kes / status.opcert at their last
	// block-producer values because refreshing them is gated on the role. The
	// transition rule applies only on update; creation is unaffected.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="role is immutable"
	Role Role `json:"role"`
	// Network is a named Cardano network (mainnet, preprod, preview, devnet,
	// musashi or dijkstra) or "custom" (with networkMagic).
	// +kubebuilder:validation:MinLength=1
	Network string `json:"network"`
	// NetworkMagic is required when network is "custom". It is a 32-bit unsigned
	// value; it is modeled as int64 with an explicit 0..4294967295 range so the
	// CRD accepts the full uint32 space (a uint32 renders as int32 and would
	// reject magics above 2147483647).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=4294967295
	// +optional
	NetworkMagic *int64 `json:"networkMagic,omitempty"`
	// ConfigRef names a ConfigMap holding a Cardano node config.json plus its
	// referenced genesis files (byron/shelley/alonzo/conway-genesis.json), all as
	// sibling keys. When set, the operator mounts it read-only and points Dingo at
	// it via CARDANO_CONFIG. Required for custom networks whose genesis is not
	// built into Dingo; leave empty for named networks (mainnet, preprod, preview,
	// musashi and dijkstra).
	// Must be a valid ConfigMap name (RFC 1123 DNS subdomain) so an invalid
	// reference is rejected at admission rather than failing pod creation later.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	// +optional
	ConfigRef string `json:"configRef,omitempty"`
	// +optional
	Image ImageSpec `json:"image,omitempty"`
	// Replicas is the number of pods. Zero stops every role for maintenance;
	// wait for its pods to terminate before accessing its data offline.
	// A block producer may run several pods only when it signs through
	// spec.blockProducer.signingAgent, where every pod forges and the agent's
	// one-header-per-slot guard admits the first. That guard needs a Bursa KES
	// agent of v0.23.0 or later, and every pod must reach one guard. A producer
	// holding its KES key in a Secret permits at most one pod; larger values
	// are refused. A producer scales above its running pod count only once
	// none of its pods signs with a local KES key.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`
	// +kubebuilder:default=core
	// +optional
	StorageMode StorageMode `json:"storageMode,omitempty"`
	// APIs enables optional API listeners. Zero ports remain disabled.
	// +optional
	APIs *APISpec `json:"apis,omitempty"`
	// RelayService publishes only P2P on the <name>-relay Service.
	// +optional
	RelayService RelayServiceSpec `json:"relayService,omitempty"`
	// NodeToClient exposes the node-to-client interface of a node of any role
	// to clients labelled dingo.blinklabs.io/node-to-client=allowed, for
	// example a relay serving transaction submission or local-state-query to
	// other workloads. It is on when this or, for a block producer,
	// spec.blockProducer.nodeToClient is enabled.
	// +optional
	NodeToClient NodeToClientSpec `json:"nodeToClient,omitempty"`
	// PodLabels are extra labels for the pod template only; they are not added
	// to selectors, Services or other objects. Use them to carry labels that
	// PodMonitors or other tooling read from the pod (for example the alias,
	// azs and group labels of a node moved from the dingo Helm chart). Keys in
	// the operator's own namespaces (app.kubernetes.io/*, dingo.blinklabs.io/*)
	// and cardano_network and cardano_service are rejected.
	// +optional
	PodLabels map[string]string `json:"podLabels,omitempty"`
	// ServiceAccountAnnotations are annotations for the node's ServiceAccount,
	// for example iam.gke.io/gcp-service-account or eks.amazonaws.com/role-arn
	// to bind it to a cloud identity. The operator sets exactly these, so an
	// annotation removed here, or added to the ServiceAccount by hand, is
	// removed from the ServiceAccount. Keys must
	// be valid annotation keys, and keys under dingo.blinklabs.io/ are
	// reserved for the operator. The ServiceAccount keeps
	// automountServiceAccountToken false; mount a token with a projected
	// serviceAccountToken source in spec.volumes when a workload identity
	// needs one.
	// +optional
	ServiceAccountAnnotations map[string]string `json:"serviceAccountAnnotations,omitempty"`
	// +optional
	Persistence PersistenceSpec `json:"persistence,omitempty"`
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`
	// TerminationGracePeriodSeconds is how long kubelet waits after SIGTERM
	// before it SIGKILLs the node.
	//
	// This must exceed the time Dingo needs to flush and close its database, or
	// the node is killed mid-write and its next start pays for it with a replay
	// — and on a block producer, restarts are routine rather than exceptional,
	// since every key rotation and config-bundle change rolls the pod. The
	// operator derives Dingo's own shutdown budget from this value (see
	// CARDANO_SHUTDOWN_TIMEOUT in BuildEnv) so the two cannot drift into the
	// default state where Kubernetes and Dingo are given the same 30s and
	// kubelet fires exactly as Dingo's deadline expires.
	//
	// Raise it for a node with a large ledger, whose flush takes longer. The
	// preStop drain delay (drainDelaySeconds) counts against this period.
	// +kubebuilder:default=60
	// +kubebuilder:validation:Minimum=15
	// +optional
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`
	// DrainDelaySeconds is how long the Dingo container sleeps in a preStop hook
	// before it receives SIGTERM. Kubernetes starts removing a terminating pod
	// from Service endpoints at the same moment it begins termination, and
	// kube-proxy and load balancers take a while to stop selecting it. Dingo
	// closes its listeners on SIGTERM, so without a delay new connections that
	// are still routed to the pod are refused.
	//
	// The delay is part of terminationGracePeriodSeconds, not added to it:
	// CARDANO_SHUTDOWN_TIMEOUT is reduced by the same amount, and the value must
	// leave at least 10 seconds of headroom under the grace period.
	//
	// When omitted, a relay waits 15 seconds, provided that still leaves Dingo
	// a 30 second shutdown budget and spec.environment does not set
	// CARDANO_SHUTDOWN_TIMEOUT, and a block producer does not wait, because the
	// delay would postpone the forging pod's shutdown. Set 0 to disable the
	// hook.
	//
	// The hook uses the native preStop sleep action. On an API server older
	// than Kubernetes 1.30 the operator renders no hook and the value has no
	// effect.
	// +kubebuilder:validation:Minimum=0
	// +optional
	DrainDelaySeconds *int64 `json:"drainDelaySeconds,omitempty"`
	// HostNetwork runs the pod in the host network namespace, so the node
	// listens on relayService.port directly on the host and dials out from
	// that port with no NAT. Use it for a relay whose published address and
	// port must match the ones its connections come from, which a hostPort
	// does not guarantee: hostPort DNATs inbound traffic, and depending on the
	// CNI the outbound traffic can be masqueraded from another port.
	// relayService.hostPort must be unset or equal relayService.port. Every
	// managed listener (node-to-client 3002, metrics 12798, health 12799 when
	// the image supports health probes, and any enabled API port) binds on
	// the host, and the node-to-client loopback listener is the host's
	// loopback. Kubernetes defaults each container port of a host-network
	// pod to a hostPort, so the scheduler places at most one such pod per
	// host and a second one stays Pending; a host process using one of these
	// ports is not checked. A host-network pod needs a namespace that admits
	// the privileged Pod Security level. Kubernetes leaves NetworkPolicy
	// for host-network pods undefined and most plugins treat their traffic
	// as node traffic, so the operator's policy cannot be relied on to
	// restrict them and a block producer is rejected. A block producer
	// admits the relays in its topology.relayRefs by pod selector, which
	// may not match a host-network pod, so add the address of every host
	// the relay can run on to the producer's relayService.ingressFrom.
	// Defaults to false.
	// +optional
	HostNetwork bool `json:"hostNetwork,omitempty"`
	// PodSecurityContext overrides the operator's secure defaults.
	// +optional
	PodSecurityContext *corev1.PodSecurityContext `json:"podSecurityContext,omitempty"`
	// Environment passes extra CARDANO_*/DINGO_* variables to the container.
	// The operator owns the relay (relayService.port, default 3001),
	// node-to-client (3002), metrics (12798) and health (12799) listener ports:
	// CARDANO_PORT, CARDANO_PRIVATE_PORT, CARDANO_METRICS_PORT and
	// DINGO_HEALTH_PORT are rejected unless they equal those values. Change the
	// relay port with relayService.port; publish it elsewhere with
	// relayService.hostPort (the container's host port) or relayService.nodePort
	// on a NodePort or LoadBalancer Service.
	// +optional
	Environment map[string]string `json:"environment,omitempty"`
	// Env adds container environment variables read from Secrets,
	// ConfigMaps or the downward API, for values that should not sit in the
	// DingoNode in plain text: object store keys, database logins, API
	// tokens. Every entry must set exactly one valueFrom source; plain values
	// belong in environment. A name the operator sets or reads is refused,
	// because it cannot see a referenced value: anything under CARDANO_
	// (Dingo reads every setting there too), the managed ports, storage mode,
	// run mode, API ports, hosts and TLS settings, pool and signing agent
	// keys, and history expiry, among others. The error names the variable. A
	// single-pool node with a signingAgent may set SHELLEY_KES_AGENT_CA_FILE,
	// _PROFILE and _SHARED, with or without CARDANO_.
	// A name also in environment is refused. A Blockfrost auth token given
	// here counts as set. Kubernetes reads the values when the pod starts, so
	// a changed Secret takes effect on the next restart. The Mithril
	// bootstrap does not receive these.
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`
	// Volumes adds pod volumes for volumeMounts to mount into the node
	// container: TLS pairs and tokens for the API plugins, plugin
	// configuration files, workload identity tokens. Each entry sets exactly
	// one source of secret, configMap, emptyDir, projected, downwardAPI,
	// persistentVolumeClaim, csi or ephemeral, the volume types the restricted
	// Pod Security Standard admits; hostPath and the rest are refused. A name
	// the operator uses for its own volumes is refused (dingo-data, data,
	// tmp, ipc, topology, cardano-config, dingo-pools-config, signing-agent-tls,
	// api-tls and everything under block-producer-keys), as is a name listed
	// twice. A Secret the node only receives through the operator is refused,
	// as a volume, a projected source, or a CSI nodePublishSecretRef: the
	// node's or a pool's keys Secret,
	// the cold signer's secretRef and mtlsSecretRef, and the signing agent's
	// controlClientCertSecretRef; so are the ConfigMaps the operator writes
	// for the node, and the feature-gated clusterTrustBundle and
	// podCertificate projected sources. Any other Secret in the namespace may
	// be mounted. A volume no volumeMounts entry names is still added to
	// the pod. The staging containers and the Mithril bootstrap mount none
	// of these.
	// +optional
	Volumes []corev1.Volume `json:"volumes,omitempty"`
	// VolumeMounts mounts spec.volumes into the node container. Each entry
	// names a volume in spec.volumes, never one of the operator's, at a clean
	// absolute path that neither equals, contains nor sits under a path the
	// operator mounts (/data, /tmp, /ipc, /config, /cardano-config, /keys,
	// /etc/dingo/dingo.yaml, /var/run/dingo-keys-source,
	// /var/run/dingo-keys-approval, /var/run/dingo-signing-agent-tls,
	// /var/run/dingo-api-tls) or a path of the Dingo image (/bin, /sbin, /lib,
	// /lib64, /usr, /opt/cardano, /proc, /sys), or ~/.dingo/dingo.yaml, which
	// Dingo reads ahead of the operator's /etc/dingo/dingo.yaml, for HOME
	// /nonexistent, / and any HOME in environment; a HOME in env or a $(...)
	// reference in environment is refused while volumeMounts is set. Paths
	// compare by segment, so
	// /etc/dingo/plugin.yaml is accepted and /etc/dingo is not. A path listed
	// twice, subPathExpr, a subPath that is absolute or leaves the volume,
	// mountPropagation other than None, recursiveReadOnly without readOnly
	// and bindMountOptions are refused. The container's root filesystem is
	// read-only, so a volume is the only writable place besides the
	// operator's.
	// +optional
	VolumeMounts []corev1.VolumeMount `json:"volumeMounts,omitempty"`
	// +optional
	Mithril MithrilSpec `json:"mithril,omitempty"`
	// HistoryExpiry runs Dingo's local history expiry, which replaces the
	// bodies of blocks older than the ledger's stability window with an expiry
	// marker. The node keeps its ledger state, block indexes, metadata, the
	// outputs that are still unspent and the blocks inside the window, so it
	// validates, follows the chain and forges as before. It can no longer serve
	// the expired blocks: a peer that fetches them is answered with NoBlocks,
	// so a public relay with history expiry does not help peers that sync from
	// far behind the tip.
	//
	// Requires a Dingo image of v0.95.0 or later. The operator sets it on the
	// Mithril bootstrap as well as the node. spec.environment may restate
	// DINGO_HISTORY_EXPIRY_* only with values that match this field.
	//
	// Dingo refuses history expiry on a volume whose block bodies already moved
	// into immutable chunk files, which a node without expiry does as it runs,
	// so enabling it on a node with existing data needs mithril.forceResync in
	// the same change, with Mithril enabled. Dingo also records the setting on the volume: setting
	// enabled back to false leaves expiry running, because Dingo keeps the
	// recorded value, and only a resync turns it off. persistence.size must
	// still cover the Mithril bootstrap peak.
	// +optional
	HistoryExpiry HistoryExpirySpec `json:"historyExpiry,omitempty"`
	// +optional
	Topology TopologySpec `json:"topology,omitempty"`
	// BlockProducer is required when role is blockProducer.
	// +optional
	BlockProducer *BlockProducerSpec `json:"blockProducer,omitempty"`
	// +optional
	Metrics MetricsSpec `json:"metrics,omitempty"`
	// Tracing configures OpenTelemetry trace export.
	// +optional
	Tracing TracingSpec `json:"tracing,omitempty"`
	// OTLP exports the node's logs and metrics over OpenTelemetry and sets
	// OTEL_RESOURCE_ATTRIBUTES. An empty otlp: {} adds only the resource
	// attributes, for example to traces.
	// +optional
	OTLP *OTLPSpec `json:"otlp,omitempty"`
	// Logging configures the node's log level and format.
	// +optional
	Logging LoggingSpec `json:"logging,omitempty"`
}

// KESStatus reports the KES key lifecycle state observed from the node.
type KESStatus struct {
	CurrentPeriod    int64 `json:"currentPeriod,omitempty"`
	OpCertKESPeriod  int64 `json:"opcertKesPeriod,omitempty"`
	ExpiryPeriod     int64 `json:"expiryPeriod,omitempty"`
	RemainingPeriods int64 `json:"remainingPeriods,omitempty"`
}

// OpCertStatus reports operational certificate counter state.
type OpCertStatus struct {
	OnDiskCounter int64 `json:"onDiskCounter,omitempty"`
	// OnChainCounter is the highest opcert issue number the chain has accepted
	// for this pool, read from the node over node-to-client local-state-query.
	// Zero means "not observed": either the node could not be reached or the
	// pool has no counter on chain yet (it has never minted a block under an
	// operational certificate). Use OnChainCounterAt to tell how fresh
	// the value is — it is never cleared on a failed read, because a stale
	// counter is still a valid lower bound and clearing it would throw away the
	// only floor the operator has.
	OnChainCounter int64 `json:"onChainCounter,omitempty"`
	// OnChainCounterAt is when onChainCounter was last read successfully.
	// +optional
	OnChainCounterAt *metav1.Time `json:"onChainCounterAt,omitempty"`
	// OnChainCounterPoolID is the pool (hex cold-key hash) onChainCounter was
	// read for. It records the observation's provenance: a counter is only used
	// as a validation floor for the pool it was actually read for, so editing
	// spec.blockProducer.poolId discards it immediately instead of leaving it
	// enforced until it ages out.
	// +optional
	OnChainCounterPoolID string `json:"onChainCounterPoolId,omitempty"`
	// LastRotated is declared but never written by the operator.
	// +optional
	LastRotated *metav1.Time `json:"lastRotated,omitempty"`
	// LoadedCounter is the issue number of the opcert the node reports it is
	// forging with (Dingo's dingo_forge_opcert_counter). Unset means not
	// observed; zero is a real counter.
	// +optional
	LoadedCounter *int64 `json:"loadedCounter,omitempty"`
	// RolledCounter is the issue number of the opcert in the bundle the pod
	// last started with. It is cleared when the node reports that counter, or
	// when an in-place reload with a higher counter is confirmed. The pod
	// template records the same counter (dingo.blinklabs.io/keys-counter),
	// which a bundle must exceed to load in place; this value stands in, while
	// set, for a template rendered before that annotation existed.
	// +optional
	RolledCounter *int64 `json:"rolledCounter,omitempty"`
	// InPlaceReload tracks the key bundle approved for an in-place reload
	// (spec.blockProducer.rotation.reloadInPlace).
	// +optional
	InPlaceReload *InPlaceReloadStatus `json:"inPlaceReload,omitempty"`
}

// PoolStatus reports one pool of a block producer that forges for several
// (spec.blockProducer.pools).
type PoolStatus struct {
	// PoolID is the pool's hex cold-key hash.
	PoolID string `json:"poolId"`
	// KeysValid reports whether the pool's key bundle passed validation and is
	// part of the node's configuration.
	KeysValid bool `json:"keysValid"`
	// KeysReason and KeysMessage say why the bundle was accepted or why the
	// pool was left out of the node's configuration.
	// +optional
	KeysReason string `json:"keysReason,omitempty"`
	// +optional
	KeysMessage string `json:"keysMessage,omitempty"`
	// OnDiskCounter is the issue number of the pool's accepted opcert.
	// +optional
	OnDiskCounter int64 `json:"onDiskCounter,omitempty"`
	// OnChainCounter is the highest opcert issue number the chain has
	// accepted for the pool; see status.opcert.onChainCounter.
	// +optional
	OnChainCounter int64 `json:"onChainCounter,omitempty"`
	// OnChainCounterAt is when onChainCounter was last read successfully.
	// +optional
	OnChainCounterAt *metav1.Time `json:"onChainCounterAt,omitempty"`
	// LoadedCounter is the issue number of the opcert the node reports it is
	// forging with for this pool. Unset means not observed.
	// +optional
	LoadedCounter *int64 `json:"loadedCounter,omitempty"`
	// PendingInstallCounter is the issue number of an opcert Auto rotation
	// is installing in the signing agent, recorded before the install and
	// before the pool's keys Secret is written. While the Secret's opcert is
	// below it, a refused bundle holds
	// the pod template instead of dropping the pool. It is cleared once the
	// pool's accepted bundle reaches it; zero means none.
	// +optional
	PendingInstallCounter int64 `json:"pendingInstallCounter,omitempty"`
	// KES is the pool's KES state as the node reports it.
	// +optional
	KES KESStatus `json:"kes,omitempty"`
}

// InPlaceReloadStatus records a key bundle approved for loading into the
// running node without a roll.
type InPlaceReloadStatus struct {
	// Checksum is the keys checksum of the approved bundle.
	Checksum string `json:"checksum"`
	// Counter is the approved opcert's issue number.
	Counter int64 `json:"counter"`
	// RequestedAt is when the bundle was approved.
	RequestedAt metav1.Time `json:"requestedAt"`
	// Applied is set once the node reports Counter as its loaded opcert.
	// +optional
	Applied bool `json:"applied,omitempty"`
}

// TipStatus records the node's last observed tip slot and when it last
// changed. It is persisted so an operator restart does not forget how long the
// tip has been frozen. It is cleared whenever a reconcile cannot observe the
// tip, and changes only when the slot does, so a steady node causes no status
// writes.
type TipStatus struct {
	// Slot is the tip slot reported by the node on the last observation. With
	// several replicas it is the lowest slot across them.
	Slot int64 `json:"slot,omitempty"`
	// LastProgressAt is when Slot last changed.
	// +optional
	LastProgressAt *metav1.Time `json:"lastProgressAt,omitempty"`
}

// ReplicaStatus reports one pod of a block producer as the last scrape saw it.
type ReplicaStatus struct {
	// Name is the pod name.
	Name string `json:"name"`
	// Scraped reports whether the pod's metrics were fetched. The fields below
	// are unset when it is false.
	Scraped bool `json:"scraped"`
	// TipSlot is the pod's tip slot.
	// +optional
	TipSlot *int64 `json:"tipSlot,omitempty"`
	// PipelineStuck is set when the pod's ledger pipeline reports it is stuck.
	// +optional
	PipelineStuck bool `json:"pipelineStuck,omitempty"`
	// PipelineHalted is set when the pod's ledger pipeline reports it halted.
	// +optional
	PipelineHalted bool `json:"pipelineHalted,omitempty"`
	// RemainingKESPeriods is the KES periods the pod's key has left. Unset for
	// a pod that reports no KES state, or reports it per pool; see
	// status.pools.
	// +optional
	RemainingKESPeriods *int64 `json:"remainingKesPeriods,omitempty"`
	// OpCertKESPeriod is the KES period the pod's loaded opcert starts at.
	// Unset under the same conditions as remainingKesPeriods.
	// +optional
	OpCertKESPeriod *int64 `json:"opcertKesPeriod,omitempty"`
}

// HAStatus reports the high-availability state of a block producer. Nothing
// writes it yet: it is reserved for ActiveStandby, which validation rejects.
type HAStatus struct {
	// ActivePod is reserved for ActiveStandby and is never set.
	ActivePod string `json:"activePod,omitempty"`
	// StandbyPods is reserved for ActiveStandby and is never set.
	StandbyPods []string `json:"standbyPods,omitempty"`
	// LastPromotion is reserved for ActiveStandby and is never set.
	// +optional
	LastPromotion *metav1.Time `json:"lastPromotion,omitempty"`
}

// DingoNodeStatus defines the observed state of a DingoNode.
type DingoNodeStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Phase is a coarse lifecycle summary.
	// +optional
	Phase string `json:"phase,omitempty"`
	// Conditions follows the standard Kubernetes condition conventions.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// +optional
	KES KESStatus `json:"kes,omitempty"`
	// +optional
	OpCert OpCertStatus `json:"opcert,omitempty"`
	// +optional
	HA HAStatus `json:"ha,omitempty"`
	// Pools reports each pool of spec.blockProducer.pools. status.kes holds
	// the pool with the fewest KES periods remaining.
	// +listType=map
	// +listMapKey=poolId
	// +optional
	Pools []PoolStatus `json:"pools,omitempty"`
	// Replicas reports what the last scrape saw of each pod of a block
	// producer. status.kes and status.opcert.loadedCounter summarize the pod
	// that is furthest behind.
	// +listType=map
	// +listMapKey=name
	// +optional
	Replicas []ReplicaStatus `json:"replicas,omitempty"`
	// Tip tracks tip slot progress; see the LedgerPipelineHealthy condition.
	// +optional
	Tip TipStatus `json:"tip,omitempty"`
	// Image records which Dingo releases have run against the data volume.
	// +optional
	Image ImageStatus `json:"image,omitempty"`
}

// ImageStatus records the newest Dingo release to have run against the node's
// data volume. It lives in status so it survives an operator restart.
type ImageStatus struct {
	// HighestCapabilityVersion is the highest spec.image.capabilityVersion
	// whose pod template has been applied to the data volume, Ready or not,
	// since an image may migrate the volume and then fail; or the lower one a
	// downgrade spec.image.allowDowngradeFrom accepted once that is Ready.
	// Dingo's schema migration cannot be reversed, so spec.image is refused
	// while its capabilityVersion is lower than this value, unless
	// spec.image.allowDowngradeFrom names it. Unset until a digest-pinned image
	// with a capabilityVersion has been applied.
	// +optional
	HighestCapabilityVersion string `json:"highestCapabilityVersion,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=dn,categories=cardano
// +kubebuilder:printcolumn:name="Role",type=string,JSONPath=`.spec.role`
// +kubebuilder:printcolumn:name="Network",type=string,JSONPath=`.spec.network`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Remaining-KES",type=integer,JSONPath=`.status.kes.remainingPeriods`
// OpCert reports onDiskCounter: the counter of the certificate the operator
// has accepted. status.opcert.onChainCounter is populated separately, from the
// node's own node-to-client local-state-query, and is deliberately not a
// column: it is empty until the node is reachable and the pool has minted, so a
// column would read as broken on every healthy new pool.
// Keys surfaces a refused key bundle, which is otherwise invisible in the
// default table: the node keeps running on what its process already loaded, so
// readiness stays True while rotation has stopped. While the node is ready,
// Phase reports Degraded.
// +kubebuilder:printcolumn:name="OpCert",type=integer,JSONPath=`.status.opcert.onDiskCounter`
// +kubebuilder:printcolumn:name="Keys",type=string,JSONPath=`.status.conditions[?(@.type=="KeysValid")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// DingoNode is the Schema for the dingonodes API.
type DingoNode struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   DingoNodeSpec   `json:"spec,omitempty"`
	Status DingoNodeStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// DingoNodeList contains a list of DingoNode.
type DingoNodeList struct {
	metav1.TypeMeta `            json:",inline"`
	metav1.ListMeta `            json:"metadata,omitempty"`
	Items           []DingoNode `json:"items"`
}
