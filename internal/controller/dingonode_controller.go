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

// Package controller contains the DingoNode reconciler.
package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/forgestatus"
	"github.com/blinklabs-io/dingo-operator/internal/onchain"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	"github.com/blinklabs-io/dingo-operator/internal/topology"
	ouroboros "github.com/blinklabs-io/gouroboros"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

const (
	// requeueInterval refreshes status (KES/forge state) periodically.
	requeueInterval = 2 * time.Minute

	condReady          = "Ready"
	condDegraded       = "Degraded"
	condRotationDue    = "RotationDue"
	condKeysValid      = "KeysValid"
	condOnChainCounter = "OnChainCounterAvailable"
	// condOpCertConsistent is False while a loaded opcert's counter is more than
	// one above the chain's.
	condOpCertConsistent = "OpCertCounterConsistent"
	// condPipelineHealthy reports whether the node is still following the
	// chain. A wedged ledger pipeline keeps the process live and the probes
	// green, so neither pod state nor Ready can express it.
	condPipelineHealthy = "LedgerPipelineHealthy"
	// reasonTipNotAdvancing marks a node whose tip slot has been unchanged for
	// longer than the stall threshold while its own pipeline gauges are clear.
	reasonTipNotAdvancing = "TipNotAdvancing"
	// reasonChainDiverged marks a node whose Dingo refused to forge because it
	// judged its chain diverged from the network's.
	reasonChainDiverged = "ChainDiverged"
	// reasonPeerHeightGap marks a node whose Dingo refused to forge because an
	// upstream is at least K blocks ahead of its applied tip. That is lag on
	// the same chain or a fork, so it is reported apart from ChainDiverged.
	reasonPeerHeightGap = "PeerHeightGap"
	// defaultChainDivergedHold is how long ChainDiverged and PeerHeightGap stay
	// reported after their counters last increased.
	defaultChainDivergedHold = 6 * time.Hour

	metricsPort = 12798

	// templateHeldMessage is appended to the KeysValid and Degraded messages
	// while a pod template change is withheld because the keys are refused or
	// missing.
	templateHeldMessage = "pod template update held until the keys Secret validates"
	// monitorOnlyHeldMessage is appended when a valid replacement bundle is
	// observed but the configured rotation mode does not deliver it.
	monitorOnlyHeldMessage = "pod template update held while rotation.mode is MonitorOnly"
	// signingAgentCertHeldMessage replaces templateHeldMessage when the
	// template is held for the signing agent client certificate Secret.
	signingAgentCertHeldMessage = "pod template update held until the " +
		"signing agent client certificate Secret validates"
	// installPendingHeldMessage replaces templateHeldMessage when a pool's
	// Secret holds an older opcert than the one its agent serves.
	installPendingHeldMessage = "pod template update held until a pool's " +
		"keys Secret holds the opcert its node forges with"
)

// DingoNodeReconciler reconciles a DingoNode object.
type DingoNodeReconciler struct {
	client.Client
	// APIReader is an uncached reader used to fetch the one named keys Secret on
	// demand. It bypasses the manager's cache so the operator never holds a
	// cluster-wide Secret informer/watch/cache.
	APIReader client.Reader
	Scheme    *runtime.Scheme
	// Recorder surfaces refused key material as an Event on the DingoNode, so a
	// human can see why a delivered opcert was not rolled out. Optional: a nil
	// Recorder only loses the Event, never the status condition.
	Recorder    events.EventRecorder
	ForgeStatus forgestatus.Fetcher
	// OnChain reads the authoritative on-chain opcert counter from the node over
	// node-to-client. Optional: a nil Fetcher (or a node that does not expose
	// node-to-client) leaves status.opcert.onChainCounter unpopulated, and
	// counter validation falls back to the operator's own last accepted counter.
	OnChain       onchain.Fetcher
	PodMonitorCRD bool // whether the PodMonitor CRD is installed
	// CertManagerCRD reports that cert-manager's Certificate CRD is
	// installed, which apis.barkTLS.clusterCA.issuerRef needs.
	CertManagerCRD bool
	// PreStopSleep reports that the API server keeps the native preStop sleep
	// action, which the connection drain delay is rendered as.
	PreStopSleep bool
	// ColdSigner overrides the cold signer Auto rotation issues opcerts with.
	// Nil builds it from spec.blockProducer.rotation.coldSigner.
	ColdSigner ColdSignerFactory
	// TipStallThreshold is how long the node's tip slot may stay unchanged
	// before LedgerPipelineHealthy turns False. Zero disables the check.
	TipStallThreshold time.Duration
	// Now overrides the clock; nil uses time.Now.
	Now func() time.Time
	// WatchKeyBundles watches the metadata of the Secrets block producers
	// read, so a delivered bundle applies at once rather than on the requeue.
	// The manager's Secret cache must be scoped to the namespaces the operator
	// may list (KeyBundleCacheOptions); leave it false otherwise.
	WatchKeyBundles bool
	// FenceNamespaces lists the namespaces the cluster admin trusts to fence
	// each other: a running duplicate pair whose namespaces are both listed
	// is resolved by stopping the newer producer, as within one namespace.
	FenceNamespaces []string

	// divergenceMu guards divergences.
	divergenceMu sync.Mutex
	// divergences holds, per node, what the operator has seen of Dingo's
	// divergence refusal counters. In-memory and never persisted: a restarted
	// operator only learns a new baseline, so refusals counted before it
	// started are not reported.
	divergences map[types.NamespacedName]*chainDivergenceState

	// reloadMu guards reloadContradictions.
	reloadMu sync.Mutex
	// reloadContradictions holds, per node, the reload window of an in-place
	// reload that a scrape of every replica found unconfirmed.
	reloadContradictions map[types.NamespacedName]reloadContradiction

	// issueMu guards issueFailures.
	issueMu sync.Mutex
	// issueFailures remembers, per node, the last Auto rotation that failed
	// once it had set out to reach the cold signer. RotationDue stays True
	// until a rotation lands, so without this a signer that is down, or a
	// Secret the operator may not update, would be retried on every reconcile:
	// a signing round trip (and a timeout, for an unreachable signer) each
	// time. In-memory for the same reasons as onChainAttempts.
	issueFailures map[types.NamespacedName]issueFailure
	// keylessProbes holds, per node, when the signing agent was last asked
	// whether its profile holds a key. Guarded by issueMu.
	keylessProbes map[types.NamespacedName]time.Time

	// stagedMu guards stagedAttestations.
	stagedMu sync.Mutex
	// stagedAttestations holds, per node and agent profile, the staged KES key
	// the operator last had the agent generate and the attestation that came
	// with it (nil when the agent gave none). Info reports the staged key but
	// not its attestation, so a retry that reuses the key needs this to offer
	// the attestation again. In-memory like issueFailures: a key without an
	// entry is staged anew.
	stagedAttestations map[stagedKeyID]stagedAttestation

	// paceMu guards paceWaits.
	paceMu sync.Mutex
	// paceWaits holds, per held node, since when each rolling peer has held
	// it, so a peer that never finishes stops blocking (paceMaxWait). In
	// memory: a restarted operator starts the wait again.
	paceWaits map[types.NamespacedName]map[types.NamespacedName]paceWait

	// kesMu guards kesObserved.
	kesMu sync.Mutex
	// kesObserved holds, per pool-list node, the pools whose KES state the
	// last refreshForgeStatus read from the node. status.pools keeps an
	// earlier scrape's state for any other pool, which Auto rotation must not
	// issue from.
	kesObserved map[types.NamespacedName]map[string]bool

	// onChainMu guards onChainAttempts.
	onChainMu sync.Mutex
	// onChainAttempts remembers, per node, when the operator last *attempted* an
	// on-chain counter read and what came of it.
	//
	// Rate-limiting has to key off attempts, not results. Gating on
	// status.opcert.onChainCounterAt — which only the success path writes — leaves
	// the failing case ungated: an operator whose pod is not labelled for the
	// node-to-client NetworkPolicy never succeeds, so the timestamp stays nil and
	// every reconcile burns the full dial timeout again. That is the state this
	// feature ships in until the Helm chart sets the label, and with
	// MaxConcurrentReconciles at its default of 1 it is enough to starve every
	// other node's rollout.
	//
	// Caching the last outcome also means a reconcile that skips the dial can
	// still restore the observation into status and re-assert the condition, so a
	// successful read is not lost when reconcileResources fails after it (the
	// reconcile returns before reconcileStatus persists anything) and a
	// controller-runtime backoff retry does not re-dial.
	//
	// In-memory on purpose: it resets on operator restart, which only means one
	// fresh read per node, and the persisted status still carries the floor across
	// the restart. Entries are dropped when a node is deleted (see Reconcile), so
	// the map cannot grow without bound.
	//
	// The cost, stated plainly: after a transient node outage the floor is
	// unavailable for up to one refresh interval rather than until the next
	// reconcile, because the recovered node is not re-dialled immediately. That is
	// well inside onChainCounterMaxAge and fails open in the same direction the
	// check already does, which is why five minutes is the chosen trade.
	onChainAttempts map[types.NamespacedName]onChainAttempt
}

// onChainAttempt is what the reconciler remembers between reconciles about one
// node's on-chain counter read.
type onChainAttempt struct {
	// at is when the read was attempted, successful or not.
	at time.Time
	// reason and message are the OnChainCounterAvailable condition the attempt
	// produced, re-asserted on reconciles that skip the dial.
	reason  string
	message string
	// counter, observedAt and poolID are set only when the attempt yielded a
	// usable counter. poolID is the normalised pool the counter belongs to.
	counter    int64
	observedAt time.Time
	poolID     string
	// ok reports whether counter/observedAt/poolID are set.
	ok bool
	// counters holds, by pool ID, the counters a pool list's attempt read.
	// poolID is then the sorted list of the pools asked about.
	counters map[string]int64
	// list marks an attempt of a pool list. A one-pool list's poolID equals
	// poolId's, so the mode is what tells the two apart.
	list bool
}

// +kubebuilder:rbac:groups=dingo.blinklabs.io,resources=dingonodes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=dingo.blinklabs.io,resources=dingonodes/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=dingo.blinklabs.io,resources=dingonodes/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services;configmaps;serviceaccounts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;create;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=list;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=get;list;create;patch
// +kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=get
// +kubebuilder:rbac:groups=storage.k8s.io,resources=storageclasses,verbs=get
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=dingo.blinklabs.io,resources=dingoclients,verbs=get;list;watch
// +kubebuilder:rbac:groups=cert-manager.io,resources=certificates,verbs=get;list;watch;create;update;patch;delete
//
// The operator also reads block-producer key Secrets (get-only, uncached) to
// detect key/opcert rotation. That grant is deliberately NOT declared here:
// adding secrets to this always-cluster-wide manager ClusterRole would give
// read access to every Secret in the cluster. The deployment provides it
// instead — the Helm chart renders a cluster-wide keys-reader ClusterRole by
// default, or namespaced Roles when rbac.keySecretsNamespaces is set.
// +kubebuilder:rbac:groups=monitoring.coreos.com,resources=podmonitors,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=authentication.k8s.io,resources=tokenreviews,verbs=create
// +kubebuilder:rbac:groups=authorization.k8s.io,resources=subjectaccessreviews,verbs=create

// Reconcile drives a DingoNode toward its desired state.
func (r *DingoNodeReconciler) Reconcile(
	ctx context.Context,
	req ctrl.Request,
) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	dn := &dingov1alpha1.DingoNode{}
	if err := r.Get(ctx, req.NamespacedName, dn); err != nil {
		if apierrors.IsNotFound(err) {
			r.forgetOnChainAttempt(req.NamespacedName)
			r.forgetNodeIssueFailures(req.NamespacedName)
			r.forgetChainDivergence(req.NamespacedName)
			r.forgetReloadContradiction(req.NamespacedName)
			r.forgetPace(req.NamespacedName)
			r.setKESObserved(req.NamespacedName, nil)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !dn.DeletionTimestamp.IsZero() {
		// Owner references handle garbage collection; nothing else to do.
		r.forgetOnChainAttempt(req.NamespacedName)
		r.forgetNodeIssueFailures(req.NamespacedName)
		r.forgetChainDivergence(req.NamespacedName)
		r.forgetReloadContradiction(req.NamespacedName)
		r.forgetPace(req.NamespacedName)
		r.setKESObserved(req.NamespacedName, nil)
		return ctrl.Result{}, nil
	}

	if err := validateSpec(dn); err != nil {
		logger.Info("invalid DingoNode spec", "error", err.Error())
		return r.refuseSpec(ctx, dn, "InvalidSpec", err)
	}

	// validateSpec sees one object; two block producers staging the same pool
	// keys would both forge, so this needs the other DingoNodes.
	if resources.IsBlockProducer(dn) {
		var all dingov1alpha1.DingoNodeList
		if err := r.List(ctx, &all); err != nil {
			return ctrl.Result{}, fmt.Errorf("list DingoNodes: %w", err)
		}
		if err := r.forgerHeld(ctx, dn, all.Items); err != nil {
			held, ok := errors.AsType[*forgerHeldError](err)
			if !ok {
				return ctrl.Result{}, fmt.Errorf(
					"check block producer keys holder: %w", err,
				)
			}
			logger.Info("duplicate block producer", "error", err.Error())
			// A node already running would keep forging beside the holder.
			// Evidence that does not verify only keeps the node from
			// starting or rolling: anyone who may create a pod can forge it.
			// forgerHeld still halts a node whose held template would stage
			// another pool's keys.
			if held.halt {
				if herr := r.haltForger(ctx, dn); herr != nil {
					return ctrl.Result{}, herr
				}
			}
			// Nothing watches the holder, so poll for it going away.
			return ctrl.Result{RequeueAfter: requeueInterval}, r.markNotReady(
				ctx, dn, reasonDuplicateForger, err,
			)
		}
	}

	// After forgerHeld: other nodes' fencing judges dn by validateSpec, so it
	// counts on dn halting itself here even when its image is refused. The
	// mark is read from the StatefulSet first, so a rollout that became Ready
	// since the last status write counts against this spec.
	running, err := r.recordLiveImage(ctx, dn)
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := checkImageDowngrade(dn); err != nil && !running {
		logger.Info("image downgrade refused", "error", err.Error())
		return r.refuseSpec(ctx, dn, reasonImageDowngradeRefused, err)
	}

	// Before reconcileResources, because reconcileResources is what validates a
	// delivered key bundle and acts on the verdict. Read the counter after it and
	// the floor is missing on the one pass that acts.
	//
	// What that buys depends on whether the node already exists, and it is worth
	// being exact because restore-from-backup is this check's primary case:
	//   - StatefulSet already present: the refusal is a genuine roll-prevention.
	//     The live keys-checksum is carried forward, the pod template stays
	//     byte-identical, and the running process keeps forging on its loaded
	//     keys.
	//   - Fresh cluster, no StatefulSet yet: nothing is prevented.
	//     reconcileResources applies the StatefulSet unconditionally, the keys
	//     Secret is mounted, and Dingo CrashLoops on the below-chain opcert
	//     exactly as it would have. What the ordering buys here is *correct
	//     signalling* — KeysValid=False, Degraded, a Warning Event, and no
	//     published onDiskCounter — instead of the operator reporting a healthy
	//     rotation it had not yet checked. Same distinction as "refusing declines
	//     to initiate a roll, it does not fence one" in docs/design.md.
	//
	// The attempt gate inside keeps this to at most one dial per node per refresh
	// interval, so moving it ahead of resource application does not put a dead
	// dial in front of every node's rollout.
	if resources.IsBlockProducer(dn) {
		r.refreshOnChainCounter(ctx, dn)
	}

	var rollout dingov1alpha1.OpCertStatus
	dn.Status.OpCert.DeepCopyInto(&rollout)
	if err := r.reconcileResources(ctx, dn); err != nil {
		// The error is still returned so the retry backoff applies: the
		// selector is immutable and only a change to the node or the
		// StatefulSet resolves it.
		if _, ok := errors.AsType[*selectorMismatchError](err); ok {
			// The refused template never reached the pod, so the rollout
			// bookkeeping reconcileResources recorded for it is dropped.
			dn.Status.OpCert.InPlaceReload = rollout.InPlaceReload
			dn.Status.OpCert.RolledCounter = rollout.RolledCounter
			if serr := r.markNotReady(
				ctx, dn, reasonSelectorMismatch, err,
			); serr != nil {
				return ctrl.Result{}, errors.Join(err, serr)
			}
		}
		if _, ok := errors.AsType[*peerSnapshotError](err); ok {
			// Nothing was applied, so the node keeps running as it was. Keep
			// observing it: its KES window closes whatever the snapshot's state.
			if serr := r.reconcileStatus(ctx, dn); serr != nil {
				return ctrl.Result{}, errors.Join(err, serr)
			}
			meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
				Type:               condDegraded,
				Status:             metav1.ConditionTrue,
				Reason:             reasonPeerSnapshotUnavailable,
				Message:            err.Error(),
				ObservedGeneration: dn.Generation,
			})
			dn.Status.Phase = "Degraded"
			meta.RemoveStatusCondition(
				&dn.Status.Conditions, condTemplateUpdatePending,
			)
			r.forgetPace(client.ObjectKeyFromObject(dn))
			if serr := r.updateStatus(ctx, dn); serr != nil {
				return ctrl.Result{}, errors.Join(err, serr)
			}
		}
		return ctrl.Result{}, err
	}

	storageErr := r.reconcileStorage(ctx, dn)

	if err := r.reconcileStatus(ctx, dn); err != nil {
		return ctrl.Result{}, err
	}

	if storageErr != nil {
		return ctrl.Result{}, storageErr
	}
	if meta.IsStatusConditionTrue(
		dn.Status.Conditions,
		condTemplateUpdatePending,
	) {
		return ctrl.Result{RequeueAfter: paceRequeue}, nil
	}
	return ctrl.Result{RequeueAfter: requeueInterval}, nil
}

// refuseSpec leaves dn's resources as they are and records why. The running
// node is still watched: its KES window keeps closing whatever the spec says.
// It is observed before the refusal's conditions are set, so they win over
// any Degraded the observation raises. No autoRotate: it would run without
// the validation that refused this spec (for one, the mainnet refusal of the
// in-cluster cold key).
func (r *DingoNodeReconciler) refuseSpec(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	reason string,
	cause error,
) (ctrl.Result, error) {
	r.refreshForgeStatus(ctx, dn)
	if resources.IsBlockProducer(dn) && dn.Spec.BlockProducer == nil {
		// refreshForgeStatus reads KES only through spec.blockProducer, so
		// without it the earlier KES status would read as current.
		dn.Status.KES = dingov1alpha1.KESStatus{}
		setRotationDueUnknown(
			dn,
			"InvalidSpec",
			"spec.blockProducer is missing; KES status is not observed",
		)
	}
	// The template is held as well, and a pod recreated under it stages what
	// the keys Secret holds then.
	restages, err := r.restagesOtherPool(ctx, dn)
	if err != nil {
		return ctrl.Result{}, err
	}
	if restages {
		if err := r.haltForger(ctx, dn); err != nil {
			return ctrl.Result{}, err
		}
	}
	// Requeue: nothing else reconciles the node until it or an owned resource
	// changes, which would stop the observation above.
	return ctrl.Result{RequeueAfter: requeueInterval}, r.markNotReady(
		ctx, dn, reason, cause,
	)
}

// markNotReady records a spec the operator refuses to run: Degraded, and not
// Ready, so a stale Ready=True is cleared rather than shown beside Degraded.
func (r *DingoNodeReconciler) markNotReady(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	reason string,
	cause error,
) error {
	meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
		Type:               condDegraded,
		Status:             metav1.ConditionTrue,
		Reason:             reason,
		Message:            cause.Error(),
		ObservedGeneration: dn.Generation,
	})
	meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
		Type:               condReady,
		Status:             metav1.ConditionFalse,
		Reason:             reason,
		Message:            cause.Error(),
		ObservedGeneration: dn.Generation,
	})
	dn.Status.Phase = "Degraded"
	// Nothing is evaluated for a node that is not run, so no template update
	// is pending behind another node and no wait carries over.
	meta.RemoveStatusCondition(&dn.Status.Conditions, condTemplateUpdatePending)
	r.forgetPace(client.ObjectKeyFromObject(dn))
	return r.updateStatus(ctx, dn)
}

// haltForger scales the StatefulSet dn controls to zero so a refused block
// producer stops forging. An absent StatefulSet is already halted. The next
// reconcile that is not refused restores the replica count.
func (r *DingoNodeReconciler) haltForger(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) error {
	key := types.NamespacedName{Name: dn.Name, Namespace: dn.Namespace}
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		sts := &appsv1.StatefulSet{}
		if err := r.Get(ctx, key, sts); err != nil {
			return client.IgnoreNotFound(err)
		}
		// Only a StatefulSet this DingoNode controls is its workload. Another
		// one that merely has the name is left alone, so a DingoNode cannot be
		// used to stop a workload its author could not update.
		if !metav1.IsControlledBy(sts, dn) {
			return nil
		}
		if sts.Spec.Replicas != nil && *sts.Spec.Replicas == 0 {
			return nil
		}
		sts.Spec.Replicas = new(int32)
		return r.Update(ctx, sts)
	})
	if err != nil {
		return fmt.Errorf("scale statefulset %q to zero: %w", dn.Name, err)
	}
	return nil
}

// relayRefPeers resolves the relay port and pod count of every in-cluster node
// listed in topology.relayRefs, so every pod of a peer is dialed, on the port
// the referenced DingoNode serves rather than an assumed one. A ref with no
// DingoNode is left out and keeps the default port and its headless name: it
// may be created later, or be a node this operator does not manage. The pod
// count is desiredReplicas, which the peer's own reconcile applies to its
// StatefulSet. The peer's creation, deletion or spec change, replicas
// included, enqueues this node (dingoNodesForRelayRef), as does a change to
// the peer's pod template, which is when a new port is served
// (dingoNodesForPeerStatefulSet).
func (r *DingoNodeReconciler) relayRefPeers(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) (map[string]topology.Peer, error) {
	peers := make(map[string]topology.Peer, len(dn.Spec.Topology.RelayRefs))
	for _, ref := range dn.Spec.Topology.RelayRefs {
		peer := &dingov1alpha1.DingoNode{}
		key := types.NamespacedName{Name: ref, Namespace: dn.Namespace}
		if err := r.Get(ctx, key, peer); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return nil, fmt.Errorf("get relayRef %q: %w", ref, err)
		}
		port, err := r.servedRelayPort(ctx, peer)
		if err != nil {
			return nil, fmt.Errorf("relayRef %q: %w", ref, err)
		}
		peers[ref] = topology.Peer{Port: port, Replicas: desiredReplicas(peer)}
	}
	return peers, nil
}

// servedRelayPort returns the relay port the node's pods listen on: the port
// of its live pod template. That differs from the spec port until the node's
// own reconcile updates its StatefulSet, and for as long as a block
// producer's template is held. A failed read is returned rather than answered
// with the spec port, which the live template may not serve; only an absent
// StatefulSet means the spec port.
func (r *DingoNodeReconciler) servedRelayPort(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) (int32, error) {
	port := resources.RelayPort(dn)
	sts := &appsv1.StatefulSet{}
	key := types.NamespacedName{Name: dn.Name, Namespace: dn.Namespace}
	if err := r.Get(ctx, key, sts); err != nil {
		if apierrors.IsNotFound(err) {
			return port, nil
		}
		return 0, fmt.Errorf("read statefulset %q: %w", dn.Name, err)
	}
	if live, ok := resources.TemplateRelayPort(sts.Spec.Template); ok {
		return live, nil
	}
	return port, nil
}

// liveTemplate returns the node's live pod template, or nil when its
// StatefulSet does not exist yet. Any other read failure is returned.
func (r *DingoNodeReconciler) liveTemplate(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) (*corev1.PodTemplateSpec, error) {
	sts := &appsv1.StatefulSet{}
	key := types.NamespacedName{Name: dn.Name, Namespace: dn.Namespace}
	if err := r.Get(ctx, key, sts); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read statefulset %q: %w", dn.Name, err)
	}
	return &sts.Spec.Template, nil
}

// liveConfigChecksum returns the config-bundle checksum the live pod template
// carries. Only a missing StatefulSet yields an empty result; every other read
// failure is returned, since an empty checksum removes the annotation and
// rolls the pod.
func (r *DingoNodeReconciler) liveConfigChecksum(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) (string, error) {
	sts := &appsv1.StatefulSet{}
	key := types.NamespacedName{Name: dn.Name, Namespace: dn.Namespace}
	if err := r.Get(ctx, key, sts); err != nil {
		if apierrors.IsNotFound(err) {
			return "", nil
		}
		return "", fmt.Errorf("read statefulset for config checksum: %w", err)
	}
	return sts.Spec.Template.Annotations[resources.ConfigChecksumAnnotation], nil
}

// reasonSelectorMismatch is the condition reason for a node whose same-named
// StatefulSet has an immutable selector the operator's pod template cannot
// satisfy.
const reasonSelectorMismatch = "StatefulSetSelectorMismatch"

// reasonPeerSnapshotUnavailable is the condition reason for a node whose
// peerSnapshotRef names a missing ConfigMap or key.
const reasonPeerSnapshotUnavailable = "PeerSnapshotUnavailable"

// peerSnapshotError marks a peer snapshot that cannot be read. No child
// resource has been changed when it is returned, so the rollout is blocked
// while the running node is still observed.
type peerSnapshotError struct{ err error }

func (e *peerSnapshotError) Error() string { return e.err.Error() }
func (e *peerSnapshotError) Unwrap() error { return e.err }

// selectorMismatchError marks the refusal from checkStatefulSetSelector so
// Reconcile can report it without reclassifying other apply failures.
type selectorMismatchError struct{ err error }

func (e *selectorMismatchError) Error() string { return e.err.Error() }
func (e *selectorMismatchError) Unwrap() error { return e.err }

// checkStatefulSetSelector refuses an existing StatefulSet whose immutable
// selector the operator's pod template cannot satisfy. The error matches the
// API server's rejection of that template.
func (r *DingoNodeReconciler) checkStatefulSetSelector(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	opts resources.RenderOptions,
) error {
	sts := &appsv1.StatefulSet{}
	key := client.ObjectKey{Name: dn.Name, Namespace: dn.Namespace}
	if err := r.Get(ctx, key, sts); err != nil {
		return client.IgnoreNotFound(err)
	}
	sel, err := metav1.LabelSelectorAsSelector(sts.Spec.Selector)
	if err != nil {
		return err
	}
	tmplLabels := resources.BuildStatefulSet(dn, opts).Spec.Template.Labels
	if sel.Matches(labels.Set(tmplLabels)) {
		return nil
	}
	return &selectorMismatchError{err: apierrors.NewInvalid(
		schema.GroupKind{Group: "apps", Kind: "StatefulSet"},
		sts.Name,
		field.ErrorList{field.Invalid(
			field.NewPath("spec", "template", "metadata", "labels"),
			tmplLabels,
			"`selector` does not match template `labels`",
		)},
	)}
}

// reconcileResources applies all child objects for the node.
func (r *DingoNodeReconciler) reconcileResources(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) error {
	peers, err := r.relayRefPeers(ctx, dn)
	if err != nil {
		return err
	}
	peerSnapshot, err := r.peerSnapshot(ctx, dn)
	if err != nil {
		return &peerSnapshotError{err: err}
	}
	topoJSON, hasTopo, err := topology.Render(dn, dn.Namespace, peers)
	if err != nil {
		return err
	}

	opts := resources.RenderOptions{
		HasTopology:  hasTopo,
		Replicas:     desiredReplicas(dn),
		MountKeys:    resources.IsBlockProducer(dn),
		PreStopSleep: r.PreStopSleep,
	}
	if hasTopo {
		data := map[string][]byte{"topology.json": []byte(topoJSON)}
		if peerSnapshot != nil {
			data[topology.PeerSnapshotFileName] = peerSnapshot
		}
		opts.TopologyChecksum = checksumData(data)
	}
	// Claim templates are immutable: a new StatefulSet takes the name of
	// retained claims; upsertStatefulSet keeps an existing one's name.
	dataName, err := r.dataVolumeName(ctx, dn)
	if err != nil {
		return err
	}
	opts.DataVolumeName = dataName
	replicas, err := r.reconcileDataClone(ctx, dn, opts)
	if err != nil {
		return err
	}
	opts.Replicas = replicas
	// Set when the keys Secret is rejected or missing: the live pod template is
	// kept.
	keepTemplate := false
	holdMessage := templateHeldMessage
	// The key bundle's rollout decision and the live keys checksum it was
	// made against. Its reload status is recorded once the template is known
	// not to be held from rolling.
	var decided *keysRollout
	decidedLive := ""
	// Bark reloads its key pair and client CA in place, so neither is
	// checksummed into the template; the authorized principals are
	// environment, which Dingo reads at startup, so a change to them rolls.
	// Resolved before the key paths, which must know whether the template
	// is held.
	barkOpts, barkCA, barkProblem, err := r.resolveBarkTLS(ctx, dn)
	if err != nil {
		return err
	}
	opts.BarkTLS = barkOpts
	r.recordBarkTLS(ctx, dn, barkProblem)
	barkHeld := barkProblem != nil
	// Roll the block-producer pod when its mounted key Secret changes so an
	// externally-delivered key/opcert swap takes effect. The Secret is read via
	// the uncached APIReader (get-only, no informer/watch) to avoid holding the
	// cluster-wide Secret cache this operator must not have.
	if !resources.UsesPoolList(dn) {
		// status.pools describes a pool list; a node without one has none.
		dn.Status.Pools = nil
	}
	if resources.UsesPoolList(dn) && r.APIReader != nil {
		keep, msg, err := r.reconcilePoolKeys(ctx, dn, &opts, barkHeld)
		if err != nil {
			return err
		}
		keepTemplate, holdMessage = keep, msg
	}
	if bp := dn.Spec.BlockProducer; resources.IsBlockProducer(dn) &&
		!resources.UsesPoolList(dn) && r.APIReader != nil && bp != nil {
		// A node that signs through an agent runs no staging container, so
		// an approval ConfigMap an earlier render left is removed whatever
		// becomes of its keys.
		if resources.UsesSigningAgent(dn) {
			if err := r.deleteKeysApprovalConfigMap(ctx, dn); err != nil {
				return err
			}
		}
		secret := &corev1.Secret{}
		key := types.NamespacedName{
			Name:      bp.Keys.SecretRef,
			Namespace: dn.Namespace,
		}
		if err := r.APIReader.Get(ctx, key, secret); err == nil {
			state, verr := validateKeysSecret(secret, dn)
			var rejected, unverified error
			if verr == nil {
				// A bundle the agent does not serve is refused like an
				// invalid one: rolling onto it would stop the node signing.
				var aerr error
				rejected, unverified, aerr = r.agentBundleProblem(
					ctx, dn, secret,
				)
				if aerr != nil {
					return aerr
				}
			}
			if verr != nil || rejected != nil || unverified != nil {
				// Refuse the delivered bundle: keep the live pod template so
				// nothing rolls. Any template change would replace the pod,
				// and the replacement would stage the rejected Secret; that
				// includes a template an earlier operator rendered. The
				// checksum already on the live template is carried forward as
				// well, so the rendered template never records the rejected
				// material.
				live, err := r.liveKeysTemplate(ctx, dn)
				if err != nil {
					return err
				}
				opts.KeysChecksum = live.checksum
				opts.KeysStaticChecksum = live.static
				keepTemplate = true
				switch {
				case verr != nil:
					r.rejectKeys(ctx, dn, verr)
				case rejected != nil:
					r.rejectKeys(ctx, dn, rejected)
				case unverified != nil:
					r.holdUnverifiedKeys(ctx, dn, unverified)
				}
			} else {
				// validateKeysSecret bound the opcert to poolId, so either
				// names the pool these keys forge for. A post-quantum bundle
				// has no parseable opcert and names its key material instead.
				pool := opCertPoolID(secret.Data)
				if pool == "" {
					pool = normalizedPoolID(bp.PoolID)
				}
				live, err := r.liveKeysTemplate(ctx, dn)
				if err != nil {
					return err
				}
				opts.PostQuantumKeys = state.PostQuantum
				full := keysChecksum(secret)
				monitorOnly := bp.Rotation.Mode ==
					dingov1alpha1.RotationModeMonitorOnly
				liveHasKeys := live.exists && live.checksum != ""
				if monitorOnly && liveHasKeys {
					// MonitorOnly observes and validates replacement bundles but
					// does not deliver them. Keep every key-derived template value
					// from the live pod.
					opts.KeysChecksum = live.checksum
					opts.KeysStaticChecksum = live.static
					opts.KeysPool = live.pool
					if live.checksum != full {
						if err := r.clearKeysApprovalConfigMap(ctx, dn); err != nil {
							return err
						}
						keepTemplate = true
						holdMessage = monitorOnlyHeldMessage
					}
				} else {
					live.agent = resources.UsesSigningAgent(dn)
					rollout := decideKeysRollout(
						resources.ReloadsKeysInPlace(dn) && !state.PostQuantum,
						live,
						full, staticKeysChecksum(secret.Data),
						pool, state.Counter, dn.Status.OpCert.LoadedCounter,
						dn.Status.OpCert.RolledCounter,
						dn.Status.OpCert.InPlaceReload, r.now(),
					)
					opts.KeysChecksum = rollout.checksum
					opts.KeysStaticChecksum = rollout.static
					opts.KeysPool = pool
					opts.KeysCounter = strconv.FormatInt(state.Counter, 10)
					decided, decidedLive = &rollout, live.checksum
					if rollout.approve {
						if err := r.upsertKeysApprovalConfigMap(
							ctx, dn,
							approvedKeysDigest(secret.Data),
						); err != nil {
							return fmt.Errorf("apply keys approval configmap: %w", err)
						}
					}
					if rollout.timedOut && r.Recorder != nil {
						r.Recorder.Eventf(
							dn, nil, corev1.EventTypeNormal, "KeysReloadTimedOut",
							"ReloadKeys",
							"node did not report opcert counter %d within %s; "+
								"rolling the pod onto it",
							state.Counter, keysReloadTimeout,
						)
					}
				}
				// Post-quantum bundles always roll the pod and run no staging
				// sidecar, so remove any approval ConfigMap an earlier render
				// left when the template is not held.
				if state.PostQuantum && !keepTemplate && !barkHeld {
					if err := r.deleteKeysApprovalConfigMap(ctx, dn); err != nil {
						return err
					}
				}
				voteData, _, _ := voteKeyFile(secret.Data)
				opts.MountVoteKey = voteData != nil
				msg := fmt.Sprintf(
					"opcert counter %d, kes start period %d",
					state.Counter, state.KESPeriod,
				)
				reason := "OpCertAccepted"
				if state.PostQuantum {
					// There is no counter to record: leave the last classical
					// reading rather than overwrite it with zero.
					msg = postQuantumKeysMessage
					reason = reasonPostQuantumStructural
				} else {
					dn.Status.OpCert.OnDiskCounter = state.Counter
				}
				if state.UnusedKESKey {
					msg += "; " + unusedKESKeyMessage
				}
				if monitorOnly && liveHasKeys && live.checksum != full {
					if !state.PostQuantum {
						reason = "OpCertObserved"
					}
					msg += "; replacement observed without delivery in MonitorOnly mode"
				}
				meta.SetStatusCondition(
					&dn.Status.Conditions,
					metav1.Condition{
						Type:               condKeysValid,
						Status:             metav1.ConditionTrue,
						Reason:             reason,
						Message:            msg,
						ObservedGeneration: dn.Generation,
					},
				)
			}
		} else if apierrors.IsNotFound(err) {
			// The keys Secret is absent. Rendering without the checksum would
			// drop the annotation and replace the template of a healthy
			// forging pod with one that cannot start (the Secret volume is
			// not optional), so keep the live template and carry its checksum
			// forward, as for a rejected bundle. With no StatefulSet yet,
			// prev is empty and the first render proceeds unchanged.
			live, lerr := r.liveKeysTemplate(ctx, dn)
			if lerr != nil {
				return lerr
			}
			opts.KeysChecksum = live.checksum
			opts.KeysStaticChecksum = live.static
			keepTemplate = true
			r.missingKeys(ctx, dn, bp.Keys.SecretRef)
		} else {
			return fmt.Errorf("read keys secret: %w", err)
		}
		// The agent client certificate is mounted from its own Secret. One
		// that is missing, or holds only half the pair, fails the volume
		// mount, so hold the template rather than roll the forging pod onto
		// one that cannot start.
		if !keepTemplate {
			problem, certSum, err := r.checkSigningAgentCert(ctx, dn)
			if err != nil {
				return err
			}
			opts.SigningAgentCertChecksum = certSum
			if problem != "" {
				live, err := r.liveKeysTemplate(ctx, dn)
				if err != nil {
					return err
				}
				opts.KeysChecksum = live.checksum
				opts.KeysStaticChecksum = live.static
				opts.KeysPool = live.pool
				keepTemplate = true
				holdMessage = signingAgentCertHeldMessage
				r.rejectSigningAgentCert(ctx, dn, problem)
			}
		}
		// A roll held above never reaches the pod, so the status keeps
		// describing the running one: its rolled counter and any reload
		// still pending in it. An in-place load carries the live checksum
		// and is approved already, so it is recorded either way.
		if decided != nil && (!keepTemplate && !barkHeld ||
			decided.checksum == decidedLive) {
			dn.Status.OpCert.InPlaceReload = decided.pending
			dn.Status.OpCert.RolledCounter = decided.rolled
		}
	}
	// Roll the pod when the referenced config bundle (config.json + genesis)
	// changes. The ConfigMap is non-secret and already cached by the manager, so
	// the ordinary cached client is used here (unlike the keys Secret above).
	if dn.Spec.ConfigRef != "" {
		cm := &corev1.ConfigMap{}
		key := types.NamespacedName{
			Name:      dn.Spec.ConfigRef,
			Namespace: dn.Namespace,
		}
		if err := r.Get(ctx, key, cm); err == nil {
			opts.ConfigChecksum = configChecksum(cm)
		} else if apierrors.IsNotFound(err) {
			// A briefly absent bundle (deleted and recreated) must not
			// change the template: an empty checksum drops the annotation
			// and rolls the pod onto a config volume that cannot mount, and
			// the bundle's return rolls it again. Carry the live checksum
			// forward; with no StatefulSet yet the first render has none.
			live, err := r.liveConfigChecksum(ctx, dn)
			if err != nil {
				return err
			}
			opts.ConfigChecksum = live
		} else {
			return fmt.Errorf("read config bundle: %w", err)
		}
	}

	// A Bark TLS problem holds the template too, after the key paths so
	// their hold message wins.
	if barkHeld {
		if !keepTemplate {
			holdMessage = barkTLSHeldMessage
		}
		keepTemplate = true
	}

	// Pod template changes are paced per network (see paceBlocker). Held like
	// a refused key bundle, so Services and the rest keep following the live
	// pod.
	paced := ""
	if keepTemplate {
		// Pacing is not evaluated, so no wait carries over it.
		r.forgetPace(client.ObjectKeyFromObject(dn))
	} else {
		blocker, err := r.paceBlocker(ctx, dn, opts)
		if err != nil {
			return err
		}
		if blocker != "" {
			keepTemplate, paced = true, blocker
		}
	}

	// Services and the policy follow the port the live pod listens on: while
	// the template is held, a spec port change would otherwise cut off traffic
	// the pod cannot yet serve.
	served := dn
	if keepTemplate {
		port, err := r.servedRelayPort(ctx, dn)
		if err != nil {
			return err
		}
		if port != resources.RelayPort(dn) {
			// A shallow copy suffices: the builders only read the spec.
			shallow := *dn
			shallow.Spec.RelayService.Port = port
			served = &shallow
		}
		tmpl, err := r.liveTemplate(ctx, dn)
		if err != nil {
			return err
		}
		if tmpl != nil {
			served = resources.WithServedAPIPorts(served, *tmpl)
		}
	}

	// Before any Service write: Services repointed at a template the
	// StatefulSet then refuses would cut the running pod off, and nothing
	// restores them.
	if err := r.checkStatefulSetSelector(ctx, dn, opts); err != nil {
		return fmt.Errorf("apply statefulset: %w", err)
	}
	if err := r.upsertServiceAccount(ctx, dn); err != nil {
		return fmt.Errorf("apply serviceaccount: %w", err)
	}
	if err := r.upsertService(ctx, dn, resources.BuildHeadlessService(served)); err != nil {
		return fmt.Errorf("apply headless service: %w", err)
	}
	for _, svc := range []*corev1.Service{
		resources.BuildRelayService(served),
		resources.BuildPrivateService(served),
		resources.BuildMetricsService(served),
	} {
		if err := r.upsertService(ctx, dn, svc); err != nil {
			return fmt.Errorf("apply Service %s: %w", svc.Name, err)
		}
	}
	if err := r.upsertService(ctx, dn, resources.BuildClientService(served)); err != nil {
		return fmt.Errorf("apply service: %w", err)
	}
	if hasTopo {
		if err := r.upsertConfigMap(ctx, dn, topoJSON, peerSnapshot); err != nil {
			return fmt.Errorf("apply topology configmap: %w", err)
		}
	}
	if err := r.applyBarkTLS(ctx, dn, barkCA, barkProblem); err != nil {
		return fmt.Errorf("apply bark tls: %w", err)
	}
	held, err := r.upsertStatefulSet(ctx, dn, opts, keepTemplate)
	if err != nil {
		return fmt.Errorf("apply statefulset: %w", err)
	}
	// A withheld template that equals the live one still reports not held, but
	// the replacement pod would mount the Secret that was refused, so no pod
	// is replaced while the template is kept.
	if !keepTemplate {
		if err := r.replaceStaleUnreadyPod(ctx, dn); err != nil {
			return fmt.Errorf("continue statefulset rollout: %w", err)
		}
	}
	if !keepTemplate {
		if err := r.cleanupBarkTLS(ctx, dn); err != nil {
			return fmt.Errorf("clean up bark tls: %w", err)
		}
	}
	if held && paced != "" {
		setPaceCondition(dn, paced)
	} else {
		meta.RemoveStatusCondition(
			&dn.Status.Conditions, condTemplateUpdatePending,
		)
	}
	if held && paced == "" {
		for _, t := range []string{condKeysValid, condDegraded} {
			if c := meta.FindStatusCondition(dn.Status.Conditions, t); c != nil {
				c.Message += "; " + holdMessage
			}
		}
	}
	if resources.IsBlockProducer(dn) {
		if resources.PDBEnabled(dn) {
			if err := r.upsertPDB(ctx, dn); err != nil {
				return fmt.Errorf("apply poddisruptionbudget: %w", err)
			}
		} else if err := r.deletePDB(ctx, dn); err != nil {
			return fmt.Errorf("delete poddisruptionbudget: %w", err)
		}
	}
	if err := r.upsertNetworkPolicy(
		ctx, dn, resources.BuildNetworkPolicy(served),
	); err != nil {
		return fmt.Errorf("apply networkpolicy: %w", err)
	}

	// PodMonitor is best-effort and skipped when the CRD is absent.
	if dn.Spec.Metrics.PodMonitor.Enabled && r.PodMonitorCRD {
		if err := r.upsertPodMonitor(ctx, dn); err != nil {
			log.FromContext(ctx).V(1).Info(
				"unable to apply PodMonitor",
				"error",
				err,
			)
		}
	}
	return nil
}

// peerSnapshot reads the configured snapshot before any child resources are
// changed. A missing ConfigMap or key is an error so Dingo is never rolled onto
// a topology that names a file the pod cannot mount.
func (r *DingoNodeReconciler) peerSnapshot(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) ([]byte, error) {
	name := dn.Spec.Topology.PeerSnapshotRef
	if name == "" {
		return nil, nil
	}
	cm := &corev1.ConfigMap{}
	key := types.NamespacedName{Name: name, Namespace: dn.Namespace}
	if err := r.Get(ctx, key, cm); err != nil {
		return nil, fmt.Errorf("read peer snapshot ConfigMap %q: %w", name, err)
	}
	if data, ok := cm.BinaryData[topology.PeerSnapshotFileName]; ok {
		return data, nil
	}
	if data, ok := cm.Data[topology.PeerSnapshotFileName]; ok {
		return []byte(data), nil
	}
	return nil, fmt.Errorf(
		"peer snapshot ConfigMap %q has no %q key",
		name,
		topology.PeerSnapshotFileName,
	)
}

// rejectKeys records that the delivered key bundle was refused: a log line, a
// Warning Event so the reason is visible with `kubectl describe`, and a
// KeysValid=False condition. It deliberately does not fail the reconcile:
// the node keeps running on its last known-good keys, the safe state.
func (r *DingoNodeReconciler) rejectKeys(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	verr error,
) {
	var secretRef string
	if bp := dn.Spec.BlockProducer; bp != nil {
		secretRef = bp.Keys.SecretRef
	}
	log.FromContext(ctx).Info(
		"refusing delivered block-producer keys",
		"secret", secretRef,
		"error", verr.Error(),
	)
	if r.Recorder != nil {
		// "%s" rather than the error text as the format string: a validation
		// message can contain a literal % (hex/bech32 values cannot, but the
		// wrapped errors are not ours to constrain).
		r.Recorder.Eventf(
			dn,
			nil,
			corev1.EventTypeWarning,
			"OpCertRejected",
			"ValidateKeys",
			"%s",
			verr.Error(),
		)
	}
	meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
		Type:               condKeysValid,
		Status:             metav1.ConditionFalse,
		Reason:             "OpCertRejected",
		Message:            verr.Error(),
		ObservedGeneration: dn.Generation,
	})
	// Degraded as well as KeysValid=False. The node keeps forging on the keys
	// its process already loaded, so every readiness signal stays green and
	// `kubectl get dingonode` would otherwise show a healthy row while
	// rotations have silently stopped and KES marches toward expiry.
	meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
		Type:               condDegraded,
		Status:             metav1.ConditionTrue,
		Reason:             "OpCertRejected",
		Message:            verr.Error(),
		ObservedGeneration: dn.Generation,
	})
}

// missingKeys records an absent keys Secret as KeysValid=False and
// Degraded=True, plus a Warning Event. The pod keeps running on its staged keys
// and the live template is held, so without this the node would report the
// last accepted bundle as valid while every template change is withheld.
func (r *DingoNodeReconciler) missingKeys(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	secretRef string,
) {
	msg := fmt.Sprintf("keys secret %q not found", secretRef)
	log.FromContext(ctx).Info(
		"block-producer keys secret missing",
		"secret", secretRef,
	)
	if r.Recorder != nil {
		r.Recorder.Eventf(
			dn,
			nil,
			corev1.EventTypeWarning,
			"KeysSecretMissing",
			"ReadKeys",
			"%s",
			msg,
		)
	}
	meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
		Type:               condKeysValid,
		Status:             metav1.ConditionFalse,
		Reason:             "KeysSecretMissing",
		Message:            msg,
		ObservedGeneration: dn.Generation,
	})
	meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
		Type:               condDegraded,
		Status:             metav1.ConditionTrue,
		Reason:             "KeysSecretMissing",
		Message:            msg,
		ObservedGeneration: dn.Generation,
	})
}

// statefulSetReady reports whether the StatefulSet has the desired number of
// ready pods and has finished rolling out its current spec. ReadyReplicas alone
// stays at the desired count while the controller replaces pods one by one, and
// before it has observed a new generation, so it would report Ready through a
// rollout.
func statefulSetReady(sts *appsv1.StatefulSet, desired int32) bool {
	st := sts.Status
	if st.ObservedGeneration < sts.Generation {
		return false
	}
	if st.ReadyReplicas == 0 || st.ReadyReplicas != desired {
		return false
	}
	return st.UpdateRevision != "" && st.CurrentRevision == st.UpdateRevision
}

// statefulSetRollingOut reports whether the StatefulSet is moving to a new
// spec, judged from generation and revision alone. It must not depend on the
// ready count: replacing the only pod drops ReadyReplicas to zero, which is
// exactly when the rollout should be reported. A StatefulSet that has not
// reported a revision yet (a first create) is not rolling out.
func statefulSetRollingOut(sts *appsv1.StatefulSet) bool {
	st := sts.Status
	if st.ObservedGeneration > 0 && st.ObservedGeneration < sts.Generation {
		return true
	}
	return st.CurrentRevision != "" && st.UpdateRevision != "" &&
		st.CurrentRevision != st.UpdateRevision
}

// reconcileStatus refreshes the DingoNode status from live children.
func (r *DingoNodeReconciler) reconcileStatus(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) error {
	sts := &appsv1.StatefulSet{}
	ready := false
	rollingOut := false
	if err := r.Get(ctx, types.NamespacedName{Name: dn.Name, Namespace: dn.Namespace}, sts); err == nil {
		ready = statefulSetReady(sts, desiredReplicas(dn))
		rollingOut = !ready && statefulSetRollingOut(sts)
		recordImageHighWater(dn, sts, ready)
	} else if !apierrors.IsNotFound(err) {
		return err
	}

	// Scraped for every node, not just block producers: a relay that stops
	// following the chain serves stale answers to everything downstream.
	if r.refreshForgeStatus(ctx, dn) {
		r.autoRotate(ctx, dn)
	}

	// A wedged node keeps its pod Ready, so Ready alone would report it
	// healthy. Phase is downgraded to Degraded while the pipeline is unhealthy,
	// but Ready still reports StatefulSet truth -- conflating the two would
	// hide which of the two failed.
	wedged := meta.IsStatusConditionFalse(
		dn.Status.Conditions,
		condPipelineHealthy,
	)
	// A refused key bundle leaves the pod Ready on its last accepted keys, but
	// rotation has stopped, so the node is not healthy and must not be
	// reported as Forging. Bark TLS that cannot be applied counts the same:
	// the pod keeps its last applied authorization.
	keysRefused := meta.IsStatusConditionFalse(
		dn.Status.Conditions,
		condKeysValid,
	) || meta.IsStatusConditionFalse(dn.Status.Conditions, condBarkTLSValid)
	switch {
	case ready && (wedged || keysRefused):
		dn.Status.Phase = "Degraded"
		meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionTrue, Reason: "StatefulSetReady",
			Message: "node is ready", ObservedGeneration: dn.Generation,
		})
	case ready:
		dn.Status.Phase = "Ready"
		if resources.IsBlockProducer(dn) && dn.Status.KES.RemainingPeriods > 0 {
			dn.Status.Phase = "Forging"
		}
		meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionTrue, Reason: "StatefulSetReady",
			Message: "node is ready", ObservedGeneration: dn.Generation,
		})
	case rollingOut:
		dn.Status.Phase = "Pending"
		meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionFalse, Reason: "RolloutInProgress",
			Message: "waiting for the StatefulSet rollout to complete", ObservedGeneration: dn.Generation,
		})
	default:
		dn.Status.Phase = "Pending"
		meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionFalse, Reason: "StatefulSetNotReady",
			Message: "waiting for node to become ready", ObservedGeneration: dn.Generation,
		})
	}
	// Degraded is cleared here because everything that sets it earlier in the
	// reconcile returns before reaching this point — except rejectKeys,
	// missingKeys and rejectBarkTLS, which deliberately fall through so the
	// rest of the resources still reconcile. A refused or missing key bundle
	// must survive to the status write, so keep Degraded while KeysValid (or
	// BarkTLSValid) is False. A wedged
	// pipeline is kept for the same reason: it is set during this reconcile,
	// after everything that returns early.
	//
	// A wedge kept through an unreadable scrape does not set Degraded again,
	// and a refusal resolved by this pass may have replaced its reason.
	switch {
	case keysRefused:
	case wedged:
		pipeline := meta.FindStatusCondition(
			dn.Status.Conditions, condPipelineHealthy,
		)
		meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
			Type: condDegraded, Status: metav1.ConditionTrue,
			Reason: pipeline.Reason, Message: pipeline.Message,
			ObservedGeneration: dn.Generation,
		})
	default:
		meta.RemoveStatusCondition(&dn.Status.Conditions, condDegraded)
	}
	return r.updateStatus(ctx, dn)
}

// refreshForgeStatus scrapes the node's metrics to populate KES and ledger
// pipeline status. Errors are non-fatal, but mark the derived conditions
// Unknown so stale data is never mistaken for a fresh observation. It reports
// whether a rotation may act on this call's observation: every replica was
// scraped, or at least one was and rotatesOnPartialScrape holds.
func (r *DingoNodeReconciler) refreshForgeStatus(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) bool {
	// Cleared first, so every return below leaves no pool observed.
	r.setKESObserved(client.ObjectKeyFromObject(dn), nil)
	bp := dn.Spec.BlockProducer
	isBP := bp != nil
	if desiredReplicas(dn) == 0 && r.Client != nil {
		sts := &appsv1.StatefulSet{}
		err := r.Get(ctx, client.ObjectKeyFromObject(dn), sts)
		if err != nil && !apierrors.IsNotFound(err) {
			return false
		}
		if err == nil && metav1.IsControlledBy(sts, dn) {
			replicas := sts.Status.Replicas
			if sts.Spec.Replicas != nil {
				replicas = max(replicas, *sts.Spec.Replicas)
			}
			if replicas == 0 {
				pods := &corev1.PodList{}
				if err := r.uncachedReader().List(ctx, pods,
					client.InNamespace(dn.Namespace),
					client.MatchingLabels(resources.Labels(dn)),
				); err != nil {
					return false
				}
				for _, pod := range pods.Items {
					if metav1.IsControlledBy(&pod, sts) &&
						pod.Status.Phase != corev1.PodSucceeded &&
						pod.Status.Phase != corev1.PodFailed {
						replicas++
					}
				}
			}
			if replicas > 0 {
				// A desired stop is not evidence of shutdown. Observe the
				// retained workload without permitting another rotation.
				observed := new(dingov1alpha1.DingoNode)
				dn.DeepCopyInto(observed)
				observed.Spec.Replicas = new(replicas)
				r.refreshForgeStatus(ctx, observed)
				dn.Status = observed.Status
				return false
			}
		}
	}
	if desiredReplicas(dn) == 0 {
		// No replica remains, so the removed replicas' divergence state no
		// longer applies.
		r.forgetChainDivergence(
			types.NamespacedName{Namespace: dn.Namespace, Name: dn.Name},
		)
		r.forgetReloadContradiction(
			types.NamespacedName{Namespace: dn.Namespace, Name: dn.Name},
		)
		// There is no running node whose pipeline can be observed. Drop an old
		// result from before scale-down, then report the current state as unknown.
		meta.RemoveStatusCondition(&dn.Status.Conditions, condPipelineHealthy)
		dn.Status.Tip = dingov1alpha1.TipStatus{}
		dn.Status.Replicas = nil
		setPipelineUnknown(dn, "NoReplicas", "node has no desired replicas")
		if isBP {
			// No pod holds a key to judge, so a due rotation and the KES
			// state of the pods that are gone say nothing about it.
			setRotationDueUnknown(
				dn, "NoReplicas", "node has no desired replicas",
			)
			dn.Status.KES = dingov1alpha1.KESStatus{}
			for i := range dn.Status.Pools {
				dn.Status.Pools[i].KES = dingov1alpha1.KESStatus{}
			}
			// Nor is any opcert loaded to compare with the chain.
			meta.RemoveStatusCondition(
				&dn.Status.Conditions, condOpCertConsistent,
			)
		}
		return false
	}
	if r.ForgeStatus == nil {
		dn.Status.Tip = dingov1alpha1.TipStatus{}
		dn.Status.Replicas = nil
		setPipelineUnknown(
			dn,
			"MetricsUnavailable",
			"forge status fetcher is not configured",
		)
		if isBP {
			setRotationDueUnknown(
				dn,
				"MetricsUnavailable",
				"forge status fetcher is not configured",
			)
		}
		clearOpCertConsistency(dn)
		return false
	}
	logger := log.FromContext(ctx)
	// Scrape through the headless Service, not the client Service. The client
	// Service gates its endpoints on readiness, so KES status would disappear
	// exactly when /readyz fails -- a node behind, stalled or catching up is
	// when its remaining KES periods matter most. The headless Service sets
	// PublishNotReadyAddresses, so an unready node stays scrapable.
	// A pool list's unlabelled series are attributed by the pod that answered,
	// read before and after the scrape.
	replicas := desiredReplicas(dn)
	usesPoolList := isBP && resources.UsesPoolList(dn)
	podNames := make([]string, 0, replicas)
	before := make(map[string]scrapedPodRead, replicas)
	for replica := range replicas {
		podNames = append(podNames, fmt.Sprintf("%s-%d", dn.Name, replica))
	}
	if usesPoolList {
		for _, podName := range podNames {
			before[podName] = r.readScrapedPod(ctx, dn, podName)
		}
	}
	var statuses []*forgestatus.Status
	// scraped names the pod behind each entry of statuses.
	scraped := make([]string, 0, len(podNames))
	var scrapeFailed bool
	var perPod []dingov1alpha1.ReplicaStatus
	for _, podName := range podNames {
		url := fmt.Sprintf(
			"http://%s.%s.%s.svc.cluster.local:%d/metrics",
			podName,
			resources.HeadlessServiceName(dn),
			dn.Namespace,
			metricsPort,
		)
		st, err := r.ForgeStatus.Fetch(ctx, url)
		if err != nil {
			logger.V(1).
				Info("forge status unavailable", "pod", podName, "error", err.Error())
			scrapeFailed = true
			perPod = append(perPod, dingov1alpha1.ReplicaStatus{Name: podName})
			continue
		}
		if st == nil {
			logger.V(1).
				Info("forge status unavailable", "pod", podName, "error", "empty metrics")
			scrapeFailed = true
			perPod = append(perPod, dingov1alpha1.ReplicaStatus{Name: podName})
			continue
		}
		statuses = append(statuses, st)
		scraped = append(scraped, podName)
		perPod = append(perPod, replicaStatusOf(podName, st))
	}
	if isBP {
		dn.Status.Replicas = perPod
	} else {
		dn.Status.Replicas = nil
	}
	if scrapeFailed || len(statuses) != int(replicas) {
		// The node was not watched, so the persisted last-progress time says
		// nothing about what it does once reachable again.
		dn.Status.Tip = dingov1alpha1.TipStatus{}
		setPipelineUnknown(
			dn,
			"MetricsUnavailable",
			"metrics could not be fetched from every node replica",
		)
		// No loaded counter was read from every replica to compare.
		clearOpCertConsistency(dn)
		if len(statuses) == 0 || !rotatesOnPartialScrape(dn) {
			// Not set before a partial observation, which sets it itself:
			// passing through Unknown would move its transition time.
			if isBP {
				setRotationDueUnknown(
					dn,
					"MetricsUnavailable",
					"forge status metrics could not be fetched",
				)
			}
			return false
		}
		// The pipeline stays unknown, but the keys are observed from the
		// pods that answered, so one lost pod cannot let the KES key expire.
		r.observeForgingKeys(ctx, dn, scraped, statuses, before)
		return true
	}
	aggregate := &forgestatus.Status{
		HasPipelineStuckMetric:  true,
		HasPipelineHaltedMetric: true,
	}
	aggregate.HasTipSlot = true
	for i, st := range statuses {
		aggregate.HasTipSlot = aggregate.HasTipSlot && st.HasTipSlot
		if i == 0 || st.TipSlot < aggregate.TipSlot {
			aggregate.TipSlot = st.TipSlot
		}
		aggregate.PipelineStuck = aggregate.PipelineStuck || st.PipelineStuck
		aggregate.PipelineHalted = aggregate.PipelineHalted || st.PipelineHalted
		aggregate.HasPipelineStuckMetric =
			aggregate.HasPipelineStuckMetric && st.HasPipelineStuckMetric
		aggregate.HasPipelineHaltedMetric =
			aggregate.HasPipelineHaltedMetric && st.HasPipelineHaltedMetric
	}
	previous := meta.FindStatusCondition(
		dn.Status.Conditions,
		condPipelineHealthy,
	)
	// Copied: setPipelineCondition updates the condition in place, which is
	// the element previous points at.
	var previousReason string
	if previous != nil {
		previousReason = previous.Reason
	}
	stall := r.observeTip(dn, aggregate)
	diverged := r.observeChainDivergence(dn, podNames, statuses)
	setPipelineCondition(dn, aggregate, stall, diverged)
	if cond := meta.FindStatusCondition(
		dn.Status.Conditions, condPipelineHealthy,
	); r.Recorder != nil && cond != nil &&
		previousReason != cond.Reason &&
		(cond.Reason == reasonTipNotAdvancing ||
			cond.Reason == reasonChainDiverged ||
			cond.Reason == reasonPeerHeightGap) {
		r.Recorder.Eventf(
			dn, nil, corev1.EventTypeWarning, cond.Reason,
			"ObserveTip", "%s", cond.Message,
		)
	}
	if !isBP {
		clearOpCertConsistency(dn)
		return true
	}
	loaded := r.observeForgingKeys(ctx, dn, podNames, statuses, before)
	// Only here did every replica answer. A pool list records no reload.
	if !usesPoolList {
		r.recheckAppliedReload(dn, furthestBehind(statuses))
	}
	r.observeOpCertConsistency(dn, loaded)
	return true
}

// rotatesOnPartialScrape reports whether dn's keys may be judged, and rotated,
// from only some of its replicas. That holds for an Auto producer signing
// through an agent: every replica signs with the agent's one KES key and
// opcert, the new counter comes from the chain, and the rotation reaches the
// node in place, without rolling a pod.
func rotatesOnPartialScrape(dn *dingov1alpha1.DingoNode) bool {
	return resources.UsesSigningAgent(dn) &&
		dn.Spec.BlockProducer.Rotation.Mode == dingov1alpha1.RotationModeAuto
}

// observeForgingKeys records a block producer's loaded opcert counters, KES
// state and RotationDue from statuses, where podNames[i] answered statuses[i],
// and returns the counters for the on-chain comparison.
//
// From a partial scrape the loaded counter is the lowest among the pods that
// answered. It must still advance: a counter left behind would leave an
// in-place reload unconfirmed until keysReloadTimeout rolled the healthy pods.
func (r *DingoNodeReconciler) observeForgingKeys(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	podNames []string,
	statuses []*forgestatus.Status,
	before map[string]scrapedPodRead,
) loadedCounters {
	// KES status is tied to the replicas' keys rather than the aggregate
	// pipeline observation: pods differ while a rotation rolls through them,
	// so it reports the one furthest behind.
	if resources.UsesPoolList(dn) {
		st := new(forgestatus.Status)
		loaded := map[string]int64{}
		running, known := r.mergePoolPods(
			ctx, dn, podNames, statuses, before, st, loaded,
		)
		r.observePools(dn, st, running, known)
		return loadedCounters{pools: loaded}
	}
	st := furthestBehind(statuses)
	r.observeLoadedOpCert(dn, st)
	loaded := loadedCounters{node: highestLoaded(statuses)}
	if !st.HasKESData {
		setRotationDueUnknown(
			dn,
			"KESMetricsUnavailable",
			"KES metrics are not available",
		)
		return loaded
	}
	dn.Status.KES = dingov1alpha1.KESStatus{
		CurrentPeriod:    st.CurrentKESPeriod,
		OpCertKESPeriod:  st.OpCertStartKESPeriod,
		ExpiryPeriod:     st.OpCertExpiryKESPeriod,
		RemainingPeriods: st.RemainingKESPeriods,
	}

	renewBefore := int64(dn.Spec.BlockProducer.Rotation.RenewBeforePeriods)
	if renewBefore > 0 && st.RemainingKESPeriods <= renewBefore {
		meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
			Type: condRotationDue, Status: metav1.ConditionTrue, Reason: "KESExpiringSoon",
			Message: fmt.Sprintf(
				"%d KES periods remaining (threshold %d)",
				st.RemainingKESPeriods,
				renewBefore,
			),
			ObservedGeneration: dn.Generation,
		})
	} else {
		meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
			Type: condRotationDue, Status: metav1.ConditionFalse, Reason: "KESHealthy",
			Message:            fmt.Sprintf("%d KES periods remaining", st.RemainingKESPeriods),
			ObservedGeneration: dn.Generation,
		})
	}
	return loaded
}

// replicaStatusOf is the per-pod report of a scraped pod.
func replicaStatusOf(
	name string,
	st *forgestatus.Status,
) dingov1alpha1.ReplicaStatus {
	rs := dingov1alpha1.ReplicaStatus{
		Name:           name,
		Scraped:        true,
		PipelineStuck:  st.PipelineStuck,
		PipelineHalted: st.PipelineHalted,
	}
	if st.HasTipSlot {
		rs.TipSlot = new(st.TipSlot)
	}
	if st.HasKESData {
		rs.RemainingKESPeriods = new(st.RemainingKESPeriods)
		rs.OpCertKESPeriod = new(st.OpCertStartKESPeriod)
	}
	return rs
}

// furthestBehind folds the scrapes it is given into the one status KES and the
// loaded opcert counter are taken from. KES is the pod with the fewest periods
// left; a pod without KES data wins, so RotationDue stays Unknown rather than
// judging the others. The counter is the lowest any of them reports, and is
// reported only when each of them does. From every replica, that confirms a
// rolled or in-place-reloaded counter only once every pod has loaded it. A
// partial scrape (rotatesOnPartialScrape) confirms it from the pods that
// answered, and recheckAppliedReload judges an in-place reload again on the
// next full one. One pod is returned as is.
func furthestBehind(statuses []*forgestatus.Status) *forgestatus.Status {
	if len(statuses) == 1 {
		return statuses[0]
	}
	worst := statuses[0]
	for _, st := range statuses[1:] {
		switch {
		case !worst.HasKESData:
		case !st.HasKESData ||
			st.RemainingKESPeriods < worst.RemainingKESPeriods:
			worst = st
		}
	}
	merged := *worst
	merged.HasOpCertCounter = true
	for i, st := range statuses {
		merged.HasOpCertCounter = merged.HasOpCertCounter && st.HasOpCertCounter
		if i == 0 || st.OpCertCounter < merged.OpCertCounter {
			merged.OpCertCounter = st.OpCertCounter
		}
	}
	return &merged
}

func setRotationDueUnknown(
	dn *dingov1alpha1.DingoNode,
	reason, message string,
) {
	meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
		Type: condRotationDue, Status: metav1.ConditionUnknown, Reason: reason,
		Message: message, ObservedGeneration: dn.Generation,
	})
}

func setPipelineUnknown(dn *dingov1alpha1.DingoNode, reason, message string) {
	// Keep a confirmed unhealthy observation until a successful scrape includes
	// both gauges. A transient scrape failure or an older node without the
	// gauges must not erase a known wedge and clear Degraded. A tip stall is
	// not kept: it is inferred over an observation window, which every caller
	// here breaks (status.tip is cleared and the clock restarts).
	if prev := meta.FindStatusCondition(
		dn.Status.Conditions, condPipelineHealthy,
	); prev != nil && prev.Status == metav1.ConditionFalse &&
		prev.Reason != reasonTipNotAdvancing {
		return
	}
	meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
		Type: condPipelineHealthy, Status: metav1.ConditionUnknown, Reason: reason,
		Message: message, ObservedGeneration: dn.Generation,
	})
}

// tipStall describes a tip slot frozen beyond the threshold.
type tipStall struct {
	slot      int64
	since     time.Time
	threshold time.Duration
}

func (r *DingoNodeReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// observeTip records the tip slot in status and returns the stall, if any.
//
// Only a change of slot counts as progress, in either direction, so a rollback
// or a restart from an older tip is not mistaken for a freeze. State lives in
// status, so an operator restart keeps the frozen duration. Any pass that does
// not observe the tip clears it, so the clock restarts: a node that was
// unreachable, or whose gauge was missing, must not be judged by progress
// recorded before the gap. Slot 0 is not an observation: Dingo serves metrics
// before it has loaded its tip, and the gauge reads 0 until then.
//
// Status is written on every reconcile and a status change triggers another
// reconcile, so nothing here may change while the slot does not.
func (r *DingoNodeReconciler) observeTip(
	dn *dingov1alpha1.DingoNode,
	st *forgestatus.Status,
) *tipStall {
	tip := &dn.Status.Tip
	if r.TipStallThreshold <= 0 || !st.HasTipSlot || st.TipSlot <= 0 {
		*tip = dingov1alpha1.TipStatus{}
		return nil
	}
	now := r.now()
	if tip.LastProgressAt == nil || tip.Slot != st.TipSlot {
		tip.LastProgressAt = &metav1.Time{Time: now}
	}
	tip.Slot = st.TipSlot
	if now.Sub(tip.LastProgressAt.Time) <= r.TipStallThreshold {
		return nil
	}
	return &tipStall{
		slot:      tip.Slot,
		since:     tip.LastProgressAt.Time,
		threshold: r.TipStallThreshold,
	}
}

// chainDivergenceState is what the operator remembers of one node's divergence
// counters.
type chainDivergenceState struct {
	// baseline holds each pod's last counters by reason. Per pod, so one pod
	// restarting (its counters fall) cannot mask a rise on another.
	baseline     map[string]map[string]float64
	lastIncrease time.Time
	// reasons are the divergence reasons whose counters rose since the report
	// last cleared.
	reasons map[string]struct{}
}

// chainDivergence is a refusal to forge that Dingo counted, by reason.
type chainDivergence struct {
	reasons []string
}

// divergent returns the reasons that are evidence of a diverged chain, leaving
// out peer_height_gap, which lag on the same chain also causes.
func (d *chainDivergence) divergent() []string {
	return slices.DeleteFunc(slices.Clone(d.reasons), func(r string) bool {
		return !slices.Contains(forgestatus.DivergenceReasons, r)
	})
}

// observeChainDivergence reports the reasons whose counters
// dingo_forge_stale_tip_skip_total rose (the divergence reasons and
// peer_height_gap), and keeps reporting them until the counters have stayed
// flat for defaultChainDivergedHold.
//
// Dingo counts a refusal only at the node's own leader slots, so a flat
// counter is not evidence of recovery: a diverged node with no leader slot
// coming is flat too. The hold is the bounded answer to that; it is long
// against the time a resync takes and short against an epoch.
//
// A pod's first observation, and one that finds a counter lower than the
// last (the pod restarted and the counter began again), only set that pod's
// baseline. A pod without the series contributes nothing and does not clear
// another pod's report; when no pod has it (a Dingo that predates it) the node
// is forgotten, so the feature changes nothing for it. statuses are the
// scrapes of podNames, index for index. Baselines of pods no longer present
// are dropped.
//
// Status is written every reconcile and a status change triggers another one,
// so the report is a function of the counters and of the clock against the
// last increase only.
func (r *DingoNodeReconciler) observeChainDivergence(
	dn *dingov1alpha1.DingoNode,
	podNames []string,
	statuses []*forgestatus.Status,
) *chainDivergence {
	key := types.NamespacedName{Namespace: dn.Namespace, Name: dn.Name}
	r.divergenceMu.Lock()
	defer r.divergenceMu.Unlock()
	if !slices.ContainsFunc(statuses, func(st *forgestatus.Status) bool {
		return st.HasChainDivergence
	}) {
		delete(r.divergences, key)
		return nil
	}
	now := r.now()
	state := r.divergences[key]
	if state == nil {
		if r.divergences == nil {
			r.divergences = make(map[types.NamespacedName]*chainDivergenceState)
		}
		state = &chainDivergenceState{
			baseline: map[string]map[string]float64{},
			reasons:  map[string]struct{}{},
		}
		r.divergences[key] = state
	}
	seen := make(map[string]map[string]float64, len(statuses))
	for i, st := range statuses {
		if !st.HasChainDivergence {
			continue
		}
		pod := podNames[i]
		for reason, v := range st.ChainDivergence {
			if prev, ok := state.baseline[pod][reason]; ok && v > prev {
				state.reasons[reason] = struct{}{}
				state.lastIncrease = now
			}
		}
		seen[pod] = maps.Clone(st.ChainDivergence)
	}
	state.baseline = seen
	if len(state.reasons) == 0 {
		return nil
	}
	if now.Sub(state.lastIncrease) > defaultChainDivergedHold {
		clear(state.reasons)
		return nil
	}
	return &chainDivergence{reasons: slices.Sorted(maps.Keys(state.reasons))}
}

// forgetChainDivergence drops a node's counters so the map does not grow with
// deleted nodes.
func (r *DingoNodeReconciler) forgetChainDivergence(key types.NamespacedName) {
	r.divergenceMu.Lock()
	defer r.divergenceMu.Unlock()
	delete(r.divergences, key)
}

// setPipelineCondition reports whether the node is still following the chain.
//
// Both gauges mean the node keeps running while no longer applying blocks. A
// block producer in that state goes on forging at its leader slots and nobody
// adopts the result, so the condition is surfaced rather than folded into
// Ready: the pod is genuinely ready, and the chain is genuinely not advancing.
// Halted is terminal and ranks above stuck; a diverged chain ranks above a
// stalled tip, which it usually explains. A peer height gap ranks below a
// diverged chain and above a stalled tip.
func setPipelineCondition(
	dn *dingov1alpha1.DingoNode,
	st *forgestatus.Status,
	stall *tipStall,
	diverged *chainDivergence,
) {
	cond := metav1.Condition{
		Type: condPipelineHealthy, Status: metav1.ConditionTrue,
		Reason: "Following", Message: "ledger pipeline is following the chain",
		ObservedGeneration: dn.Generation,
	}
	switch {
	case st.PipelineHalted:
		cond.Status = metav1.ConditionFalse
		cond.Reason = "LedgerPipelineHalted"
		cond.Message = "ledger pipeline stopped on an unrepairable validation " +
			"failure; the node is no longer following the chain and requires " +
			"operator intervention"
	case st.PipelineStuck:
		cond.Status = metav1.ConditionFalse
		cond.Reason = "LedgerPipelineStuck"
		cond.Message = "ledger pipeline is restarting without tip progress and " +
			"requires operator intervention"
	case !st.HasPipelineStuckMetric || !st.HasPipelineHaltedMetric:
		setPipelineUnknown(
			dn,
			"PipelineMetricsUnavailable",
			"node metrics do not include ledger pipeline health gauges",
		)
		return
	case diverged != nil && len(diverged.divergent()) > 0:
		cond.Status = metav1.ConditionFalse
		cond.Reason = reasonChainDiverged
		cond.Message = fmt.Sprintf(
			"dingo refused to forge on a chain it judged diverged (%s); the "+
				"node follows a different chain than its peers and requires "+
				"operator intervention",
			strings.Join(diverged.divergent(), ", "),
		)
	case diverged != nil:
		cond.Status = metav1.ConditionFalse
		cond.Reason = reasonPeerHeightGap
		cond.Message = "dingo refused to forge because an upstream is at " +
			"least K blocks ahead of the applied tip (" +
			forgestatus.ReasonPeerHeightGap + "); the node is lagging or on " +
			"a fork, which is not proof of a diverged chain"
	case stall != nil:
		cond.Status = metav1.ConditionFalse
		cond.Reason = reasonTipNotAdvancing
		cond.Message = fmt.Sprintf(
			"tip slot %d has not advanced since %s (threshold %s)",
			stall.slot, stall.since.UTC().Format(time.RFC3339), stall.threshold,
		)
	}
	if cond.Status == metav1.ConditionFalse {
		meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
			Type: condDegraded, Status: metav1.ConditionTrue,
			Reason: cond.Reason, Message: cond.Message,
			ObservedGeneration: dn.Generation,
		})
	}
	meta.SetStatusCondition(&dn.Status.Conditions, cond)
}

// refreshOnChainCounter reads the authoritative on-chain opcert counter from
// the node over node-to-client, publishing it as status.opcert.onChainCounter.
//
// Like refreshForgeStatus, every failure is non-fatal and leaves any previously
// observed value in place. That is deliberate for two different reasons. Not
// clearing keeps a usable floor: the on-chain counter only ever moves forward,
// so a value read an hour ago is still a valid lower bound, whereas clearing to
// zero would silently disable the counter check the moment the node blipped.
// Freshness is handled where the value is *used* (see onChainFloor in keys.go),
// not by throwing it away here.
//
// The OnChainCounterAvailable condition exists so this cannot fail invisibly. A
// node whose node-to-client port is unreachable — most likely because nothing
// carries the NetworkPolicy access label — would otherwise leave the operator
// permanently, silently falling back to the weaker on-disk check.
//
// Dials are rate-limited to onChainCounterRefreshInterval per node, keyed on
// the last *attempt* rather than the last success — see onChainAttempts for why
// the difference matters.
func (r *DingoNodeReconciler) refreshOnChainCounter(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) {
	bp := dn.Spec.BlockProducer
	if r.OnChain == nil || bp == nil {
		return
	}
	if desiredReplicas(dn) == 0 {
		r.forgetOnChainAttempt(client.ObjectKeyFromObject(dn))
		r.setOnChainUnavailable(dn, "NoReplicas",
			"no pods are desired; on-chain queries resume when scaled up")
		return
	}
	// Node-to-client is off by default (Dingo binds it to loopback), so there is
	// nothing to query. Report it as an explicit Disabled rather than removing
	// the condition: an absent condition is indistinguishable from a feature
	// that was never wired up, and "looked applied but wasn't" is a failure mode
	// this repo has already been bitten by more than once.
	if !resources.NodeToClientEnabled(dn) {
		r.setOnChainUnavailable(dn, "Disabled",
			"neither spec.blockProducer.nodeToClient.enabled nor "+
				"spec.nodeToClient.enabled is true, so the node "+
				"binds node-to-client to loopback and the on-chain counter "+
				"cannot be read; opcert counters are validated against "+
				"status.opcert.onDiskCounter only")
		return
	}

	if resources.UsesPoolList(dn) {
		r.refreshPoolOnChainCounters(ctx, dn)
		return
	}

	logger := log.FromContext(ctx)
	key := client.ObjectKeyFromObject(dn)

	// Resolve the pool first: it identifies what any stored observation is *of*,
	// and the counter map is keyed by it.
	parsed, err := parsePoolID(bp.PoolID)
	if err != nil {
		r.setOnChainUnavailable(dn, "InvalidPoolID", err.Error())
		return
	}
	wantPool := parsed.String()
	// Drop an observation that belongs to a different pool the moment poolId
	// changes, rather than letting the freshness window keep enforcing it for up
	// to onChainCounterMaxAge. Provenance is the whole justification for that
	// window, so an observation we know is of another pool must not survive it.
	if got := dn.Status.OpCert.OnChainCounterPoolID; got != "" &&
		got != wantPool {
		logger.V(1).Info(
			"discarding on-chain counter observed for another pool",
			"observedFor", got, "want", wantPool,
		)
		dn.Status.OpCert.OnChainCounter = 0
		dn.Status.OpCert.OnChainCounterAt = nil
		dn.Status.OpCert.OnChainCounterPoolID = ""
		r.forgetOnChainAttempt(key)
	}

	// Within the interval, reuse what the last attempt learned instead of
	// dialling: restore the observation into status (the reconcile that fetched
	// it may have failed before persisting anything) and re-assert its condition.
	//
	// The pool check has to happen here too, not only against status above: a read
	// that succeeded for the previous pool and was then lost to a failed reconcile
	// leaves nothing in status to compare, so only the remembered attempt knows it
	// is of the wrong pool. Dropping it re-reads the new pool now rather than
	// after the interval, and keeps applyOnChainAttempt from publishing an
	// Observed condition about a pool that is no longer configured.
	if last, ok := r.lastOnChainAttempt(key); ok &&
		time.Since(last.at) < onChainCounterRefreshInterval {
		if last.list || (last.ok && last.poolID != wantPool) {
			r.forgetOnChainAttempt(key)
		} else {
			r.applyOnChainAttempt(dn, last, wantPool)
			return
		}
	}

	magic, ok := networkMagic(dn)
	if !ok {
		r.setOnChainUnavailable(dn, "UnknownNetworkMagic",
			fmt.Sprintf(
				"network %q is not a known network; set spec.networkMagic so "+
					"the node-to-client handshake can be attempted",
				dn.Spec.Network,
			))
		return
	}

	// Record the attempt before making it, so a dial that fails — or a reconcile
	// that errors out after it — is rate-limited exactly like a success.
	attempt := onChainAttempt{at: time.Now()}
	var counter onchain.Counter
	var fetchErr error
	answered := false
	for _, addr := range onChainAddresses(dn) {
		c, err := r.OnChain.Fetch(ctx, onchain.Query{
			Address:      addr,
			NetworkMagic: magic,
			PoolID:       parsed,
		})
		if err != nil {
			fetchErr = err
			continue
		}
		answered = true
		if c.Found && (!counter.Found || c.Value > counter.Value) {
			counter = c
		}
	}
	if answered {
		fetchErr = nil
	}
	switch {
	case fetchErr != nil:
		logger.V(1).Info(
			"on-chain opcert counter unavailable", "error", fetchErr.Error(),
		)
		attempt.reason, attempt.message = r.onChainFailureReason(
			ctx,
			dn,
			fetchErr,
		)
	case !counter.Found:
		attempt.reason = "PoolNotOnChain"
		attempt.message = fmt.Sprintf(
			"the chain has no opcert counter for pool %s yet; it has not "+
				"minted a block under an operational certificate",
			bp.PoolID,
		)
	default:
		attempt.ok = true
		attempt.counter = counter.Value
		attempt.observedAt = attempt.at
		attempt.poolID = wantPool
		attempt.reason = "Observed"
		attempt.message = fmt.Sprintf(
			"on-chain opcert counter %d for pool %s", counter.Value, wantPool,
		)
	}
	r.recordOnChainAttempt(key, attempt)
	r.applyOnChainAttempt(dn, attempt, wantPool)
}

// onChainAddresses returns the node-to-client address of each pod, in ordinal
// order, through the headless Service. The client Service publishes only ready
// pods, and a block producer on a keyless signing agent is unready until its
// first key is issued, which needs this very counter. The chain state is the
// same on every pod except that one still catching up reports an older counter,
// so every pod is asked and the highest answer is kept.
func onChainAddresses(dn *dingov1alpha1.DingoNode) []string {
	replicas := desiredReplicas(dn)
	addrs := make([]string, 0, replicas)
	for ordinal := range replicas {
		addrs = append(addrs, net.JoinHostPort(
			topology.InClusterPodAddress(dn.Name, ordinal, dn.Namespace),
			strconv.Itoa(resources.PortNodeToClient),
		))
	}
	return addrs
}

// onChainFailureReason classifies a failed read. A node whose Service does not
// exist yet is simply not up — this reconcile may be the one creating it — and
// saying "check your NetworkPolicy label" there would be actively misleading on
// every healthy new block producer. The dial is still attempted first: skipping
// it until the Service exists would cost the counter on the very first pass,
// which is the pass that validates a delivered bundle.
func (r *DingoNodeReconciler) onChainFailureReason(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	cause error,
) (reason, message string) {
	svc := &corev1.Service{}
	key := client.ObjectKeyFromObject(dn)
	// Only an unambiguous NotFound justifies claiming the node is not up. Any
	// other read failure (RBAC, an API hiccup) establishes nothing about the
	// Service, so it must not be reported as if it did — fall through to the
	// reachability message instead.
	if err := r.Get(ctx, key, svc); apierrors.IsNotFound(err) {
		return "NodeNotReady", fmt.Sprintf(
			"the node's Service does not exist yet, so node-to-client cannot "+
				"be reached (%s); the on-chain counter will be read once the "+
				"node is up",
			cause.Error(),
		)
	} else if err != nil {
		log.FromContext(ctx).V(1).Info(
			"unable to read node service", "error", err.Error(),
		)
	}
	return "QueryFailed", fmt.Sprintf(
		"%s; until the node's node-to-client port is reachable, opcert "+
			"counters are only validated against status.opcert.onDiskCounter "+
			"(a client needs the label %s=%s on its pod, and on its namespace "+
			"when that differs from the node's)",
		cause.Error(),
		resources.NodeToClientAccessLabel,
		resources.NodeToClientAccessAllowed,
	)
}

// applyOnChainAttempt writes an attempt's outcome into status: the observation
// when it produced one, and its condition either way.
func (r *DingoNodeReconciler) applyOnChainAttempt(
	dn *dingov1alpha1.DingoNode,
	attempt onChainAttempt,
	wantPool string,
) {
	// A remembered observation of another pool says nothing about this one, and
	// its "Observed" reason would contradict a False condition. The caller drops
	// such entries and re-reads, so this is a guard rather than a live path.
	if attempt.ok && attempt.poolID != wantPool {
		return
	}
	if attempt.ok {
		oc := &dn.Status.OpCert
		// A lower reading of the same pool is a stale one while the stored value
		// is fresh. The stored value stays, with its own timestamp: refreshing it
		// would claim to have observed that value now. Once it is older than
		// onChainCounterMaxAge the reading replaces it, because a rollback can
		// have lowered the chain's counter and nothing else would correct it.
		keep := oc.OnChainCounterAt != nil &&
			oc.OnChainCounterPoolID == attempt.poolID &&
			attempt.counter < oc.OnChainCounter &&
			storedCounterFresh(oc.OnChainCounterAt, attempt.observedAt)
		if !keep {
			oc.OnChainCounter = attempt.counter
			at := metav1.NewTime(attempt.observedAt)
			oc.OnChainCounterAt = &at
		}
		dn.Status.OpCert.OnChainCounterPoolID = attempt.poolID
		meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
			Type:               condOnChainCounter,
			Status:             metav1.ConditionTrue,
			Reason:             attempt.reason,
			Message:            attempt.message,
			ObservedGeneration: dn.Generation,
		})
		return
	}
	// A failed attempt leaves any previously observed counter alone. The on-chain
	// counter only ever moves forward, so a value read an hour ago is still a
	// valid lower bound, whereas clearing it to zero would silently disable the
	// check the moment the node blipped. Freshness is handled where the value is
	// *used* (onChainFloor in keys.go), not by throwing it away here.
	if attempt.reason != "" {
		r.setOnChainUnavailable(dn, attempt.reason, attempt.message)
	}
}

// lastOnChainAttempt returns what the operator remembers of the last on-chain
// counter read for a node.
func (r *DingoNodeReconciler) lastOnChainAttempt(
	key types.NamespacedName,
) (onChainAttempt, bool) {
	r.onChainMu.Lock()
	defer r.onChainMu.Unlock()
	attempt, ok := r.onChainAttempts[key]
	return attempt, ok
}

// recordOnChainAttempt remembers an attempt, rate-limiting the next one.
func (r *DingoNodeReconciler) recordOnChainAttempt(
	key types.NamespacedName,
	attempt onChainAttempt,
) {
	r.onChainMu.Lock()
	defer r.onChainMu.Unlock()
	if r.onChainAttempts == nil {
		r.onChainAttempts = make(map[types.NamespacedName]onChainAttempt)
	}
	r.onChainAttempts[key] = attempt
}

// forgetOnChainAttempt drops a node's remembered attempt, so the map does not
// retain deleted DingoNodes and a pool change re-reads immediately.
func (r *DingoNodeReconciler) forgetOnChainAttempt(key types.NamespacedName) {
	r.onChainMu.Lock()
	defer r.onChainMu.Unlock()
	delete(r.onChainAttempts, key)
}

// setOnChainUnavailable records that the on-chain counter could not be
// determined. It is not Degraded: an unsynced node, or a pool that has never
// minted, is a normal state, and validation falls back to the on-disk counter.
func (r *DingoNodeReconciler) setOnChainUnavailable(
	dn *dingov1alpha1.DingoNode,
	reason, message string,
) {
	meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
		Type:               condOnChainCounter,
		Status:             metav1.ConditionFalse,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: dn.Generation,
	})
}

// networkMagic resolves the network magic the node-to-client handshake must
// present: the explicit spec value if set, otherwise the magic of the named
// network. A network gouroboros does not know (e.g. "devnet") without an
// explicit magic cannot be handshaked, and reports false rather than guessing —
// a wrong magic is refused by the node, which would look like an unreachable
// node forever.
func networkMagic(dn *dingov1alpha1.DingoNode) (uint32, bool) {
	if m := dn.Spec.NetworkMagic; m != nil {
		if *m < 0 || *m > math.MaxUint32 {
			return 0, false
		}
		return uint32(*m), true
	}
	if network, ok := ouroboros.NetworkByName(dn.Spec.Network); ok {
		return network.NetworkMagic, true
	}
	return 0, false
}

// updateStatus writes the status subresource, tracking observedGeneration.
func (r *DingoNodeReconciler) updateStatus(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) error {
	status := dn.Status
	// Re-fetch and retry on conflict: the cached object we reconciled from can
	// lag a prior status write, causing a benign resourceVersion conflict.
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &dingov1alpha1.DingoNode{}
		if err := r.Get(ctx, client.ObjectKeyFromObject(dn), latest); err != nil {
			return err
		}
		latest.Status = status
		latest.Status.ObservedGeneration = latest.Generation
		return r.Status().Update(ctx, latest)
	})
}

// desiredReplicas returns the StatefulSet replica count. A block producer that
// holds its KES key in a Secret runs at most one pod: two
// would each forge a different block for a slot. One that signs through an
// agent may run several, because the agent signs one header per slot.
func desiredReplicas(dn *dingov1alpha1.DingoNode) int32 {
	if dn.Spec.Replicas != nil && *dn.Spec.Replicas == 0 {
		return 0
	}
	if resources.IsBlockProducer(dn) && !resources.UsesSigningAgent(dn) {
		return 1
	}
	if dn.Spec.Replicas != nil {
		return *dn.Spec.Replicas
	}
	return 1
}

// dingoNodePredicate filters the DingoNode For watch. The reconciler writes
// status on most passes (status.tip advances with the chain), and a status
// write does not bump metadata.generation. Without this filter every status
// write enqueued the node again at once, doubling the reconcile rate on a
// single worker. Spec changes, annotation changes (a manual nudge), label
// changes (which a DingoClient's nodeSelector matches), create and delete
// still enqueue; RequeueAfter keeps observed state fresh.
func dingoNodePredicate() predicate.Predicate {
	return predicate.Or(
		predicate.GenerationChangedPredicate{},
		predicate.AnnotationChangedPredicate{},
		predicate.LabelChangedPredicate{},
	)
}

// servicePredicate filters the owned Service watch. A cloud load-balancer
// controller writes Service status, which the reconciler does not use. It
// compares everything else instead of relying on metadata.generation, so spec
// and metadata drift still enqueue the owner, as do create and delete.
func servicePredicate() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldSvc, oldOK := e.ObjectOld.(*corev1.Service)
			newSvc, newOK := e.ObjectNew.(*corev1.Service)
			if !oldOK || !newOK || oldSvc == nil || newSvc == nil {
				return true
			}
			// Copies: the event objects are shared with the informer cache.
			before, after := oldSvc.DeepCopy(), newSvc.DeepCopy()
			for _, svc := range []*corev1.Service{before, after} {
				svc.Status = corev1.ServiceStatus{}
				// A status write changes these two as well.
				svc.ResourceVersion = ""
				svc.ManagedFields = nil
			}
			return !equality.Semantic.DeepEqual(before, after)
		},
	}
}

// SetupWithManager registers the reconciler and its owned types.
func (r *DingoNodeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	// Initial-list work must progress even while other nodes continuously
	// enqueue updates; the default priority queue can starve that work.
	b := ctrl.NewControllerManagedBy(mgr).
		WithOptions(controller.Options{UsePriorityQueue: new(false)}).
		For(
			&dingov1alpha1.DingoNode{},
			builder.WithPredicates(dingoNodePredicate()),
		).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.Service{}, builder.WithPredicates(servicePredicate())).
		Owns(&corev1.ConfigMap{}).
		Owns(&corev1.ServiceAccount{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		Owns(&networkingv1.NetworkPolicy{}).
		// Objects a DingoNode references: its configRef ConfigMap, and the
		// relayRefs peers with the StatefulSets they control. Peer watches
		// see only spec changes, creation and deletion: status is written
		// every reconcile, and two nodes listing each other in relayRefs
		// would otherwise reconcile each other on every status write.
		Watches(
			&corev1.ConfigMap{},
			handler.EnqueueRequestsFromMapFunc(r.dingoNodesForConfigMap),
		).
		Watches(
			&dingov1alpha1.DingoNode{},
			handler.EnqueueRequestsFromMapFunc(r.dingoNodesForRelayRef),
			builder.WithPredicates(predicate.GenerationChangedPredicate{}),
		).
		Watches(
			&appsv1.StatefulSet{},
			handler.EnqueueRequestsFromMapFunc(r.dingoNodesForPeerStatefulSet),
			builder.WithPredicates(predicate.GenerationChangedPredicate{}),
		).
		// Spec only: the DingoClient controller writes status.matchedNodes,
		// which would otherwise reconcile every node it selects.
		Watches(
			&dingov1alpha1.DingoClient{},
			handler.EnqueueRequestsFromMapFunc(r.dingoNodesForDingoClient),
			builder.WithPredicates(predicate.GenerationChangedPredicate{}),
		)
	if r.CertManagerCRD {
		b = b.Owns(resources.NewCertificate())
	}
	if r.WatchKeyBundles {
		// Metadata only: the key material itself is never cached.
		b = b.WatchesMetadata(
			&corev1.Secret{},
			handler.EnqueueRequestsFromMapFunc(r.dingoNodesForKeyBundle),
		)
	}
	return b.Named("dingonode").Complete(r)
}
