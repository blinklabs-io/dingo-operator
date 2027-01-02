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
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"strconv"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/forgestatus"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
)

// keysReloadTimeout bounds how long the node may take to report an approved
// opcert loaded in place before the pod is rolled onto it instead. It covers
// the kubelet refreshing the Secret volume, the staging container's poll,
// Dingo's credential file watch and the operator's own scrape interval.
const keysReloadTimeout = 10 * time.Minute

// staticKeysChecksum returns the checksum of everything in a keys Secret that
// an in-place reload cannot change: every entry except the active or pending
// KES key and the opcert.
// That covers the VRF key and the optional vote key, and any other entry, so a
// change to anything but the KES key and opcert rolls the pod. The vote key is
// hashed under one name, whichever file it came from.
func staticKeysChecksum(data map[string][]byte) string {
	static := maps.Clone(data)
	delete(static, keyFileKES)
	delete(static, keyFilePendingKES)
	delete(static, keyFileOpCert)
	delete(static, keyFileNodeCert)
	delete(static, keyFileVote)
	delete(static, keyFileBLS)
	if static == nil {
		static = map[string][]byte{}
	}
	static[keyFileVRF] = data[keyFileVRF]
	if vote, _, _ := voteKeyFile(data); vote != nil {
		static[resources.VoteKeyFile] = vote
	}
	return checksumData(static)
}

// approvedKeysDigest returns the hex SHA-256 of a bundle's kes.skey followed by
// its opcert, the digest the staging container compares the Secret volume with
// before it stages them.
func approvedKeysDigest(data map[string][]byte) string {
	cert, _, _ := opCertFile(data)
	h := sha256.New()
	h.Write(data[keyFileKES])
	h.Write(cert)
	return hex.EncodeToString(h.Sum(nil))
}

// liveKeys is what the live pod template records about the keys it staged.
type liveKeys struct {
	exists   bool
	checksum string
	static   string
	pool     string
	// counter is the opcert counter of the bundle behind checksum, nil when
	// the template does not record it.
	counter *int64
	// agentCert is the signing agent client certificate checksum.
	agentCert string
	// agent is set when the node signs through an agent that serves its newest
	// opcert, so it can report a counter the keys Secret has not been judged
	// at yet. It is not read from the template: the caller sets it.
	agent bool
}

// keysRollout is how a validated key bundle reaches the node.
type keysRollout struct {
	// checksum and static are the keys annotations to render. A checksum equal
	// to the live one leaves the pod running.
	checksum string
	static   string
	// approve writes the bundle's digest to the approval ConfigMap, so the
	// staging container may stage it into the running pod.
	approve bool
	// pending is the status to record for the in-place reload; nil clears it.
	pending *dingov1alpha1.InPlaceReloadStatus
	// timedOut reports that an approved reload was not confirmed in time and
	// the pod is rolled instead.
	timedOut bool
	// rolled is the status.opcert.rolledCounter to record: with reload in
	// place enabled, the counter of the bundle a pod starts with when the
	// rendered checksum differs from the live one, or of the bundle the live
	// template staged while the node reports another counter, otherwise the
	// previous value; nil when disabled. The decision itself reads the
	// template's keys-counter annotation when present.
	rolled *int64
}

// decideKeysRollout chooses between rolling the pod onto a validated bundle and
// loading it in place. A bundle loads in place only when the node reloads keys
// in place and the live template staged the same VRF key, vote key and pool, so
// only the KES key and opcert differ. Until the node reports the new opcert
// counter the live checksum is kept; after keysReloadTimeout the pod rolls.
//
// The reload is confirmed by the node reporting the bundle's counter, so it
// starts only when the node is observed (loaded is non-nil) forging with a
// different counter. A bundle that reuses the loaded counter, or one approved
// while the loaded counter is unknown, could never be told apart from the keys
// already running, so it rolls the pod instead. So does a bundle replacing an
// unconfirmed approval without a counter above both the approved and the loaded
// one: the earlier bundle may have loaded unobserved.
//
// After a roll the loaded counter may still be the outgoing pod's: the scrape
// cannot tell the two pods apart. A bundle then loads in place only with a
// counter above both the loaded one and the counter of the bundle the pod
// started with, which neither pod can report before it loads. That counter is
// read from the live template (live.counter), which records it with the
// checksum; rolled, the status value, stands in for a template without it until
// the node reports it.
func decideKeysRollout(
	enabled bool,
	live liveKeys,
	full, static, pool string,
	counter int64,
	loaded, rolled *int64,
	prev *dingov1alpha1.InPlaceReloadStatus,
	now time.Time,
) keysRollout {
	out := decideKeysLoad(
		enabled, live, full, static, pool, counter, loaded, rolled, prev, now,
	)
	switch {
	case !enabled:
		// Nothing loads in place, so every pod runs the template's bundle.
		// After enabling, a pod rolled onto that same bundle reports the
		// counter the outgoing one did, and a new bundle records its own.
		out.rolled = nil
	case !live.exists || out.checksum != live.checksum:
		// The pod starts with this bundle.
		out.rolled = new(counter)
	case live.checksum == full && (loaded == nil || *loaded != counter):
		// The pod staged this bundle at start and the node has not been
		// seen reporting its counter. This also restores the guard when the
		// status write after the roll was lost.
		out.rolled = new(counter)
	default:
		out.rolled = rolled
	}
	return out
}

// decideKeysLoad is decideKeysRollout without the rolled counter bookkeeping.
func decideKeysLoad(
	enabled bool,
	live liveKeys,
	full, static, pool string,
	counter int64,
	loaded, rolled *int64,
	prev *dingov1alpha1.InPlaceReloadStatus,
	now time.Time,
) keysRollout {
	if !enabled {
		return keysRollout{checksum: full}
	}
	roll := keysRollout{checksum: full, static: static}
	if !live.exists || live.checksum == "" || live.checksum == full {
		// Nothing to load: the pod stages this bundle when it starts.
		roll.approve = true
		return roll
	}
	inPlace := live.static != "" && live.static == static &&
		live.pool != "" && live.pool == pool
	if !inPlace {
		return roll
	}
	pending := prev
	if pending == nil || pending.Checksum != full {
		// A different bundle at a counter the status already records for
		// an earlier one (a recovery that reissued after an in-place
		// rotation) is not what the node loaded, and Dingo does not reload
		// a changed opcert at the loaded counter.
		reissued := prev != nil && prev.Counter == counter &&
			prev.Checksum != full
		if loaded != nil && *loaded == counter && live.agent &&
			live.counter != nil && counter > *live.counter && !reissued {
			// The agent already serves this opcert and the node has taken
			// it, so there is nothing to reload: only the opcert in the
			// Secret differs, and the pod keeps the template it has.
			return keysRollout{
				checksum: live.checksum,
				static:   live.static,
				approve:  true,
				pending: &dingov1alpha1.InPlaceReloadStatus{
					Checksum:    full,
					Counter:     counter,
					RequestedAt: metav1.NewTime(now),
					Applied:     true,
				},
			}
		}
		if loaded == nil || *loaded == counter {
			return roll
		}
		// An earlier approval that was never confirmed may already be
		// loaded while the scrapes that would report it failed, so the
		// loaded counter can be stale. Replace it in place only with a
		// counter above both, which no bundle staged so far can report.
		if prev != nil && !prev.Applied &&
			(counter <= prev.Counter || counter <= *loaded) {
			return roll
		}
		// Likewise after a roll: the loaded counter may be the outgoing
		// pod's. The live template records the counter the pod started
		// with alongside the checksum, so a status write lost after the
		// roll cannot drop it; the status value stands in only for a
		// template that predates the annotation.
		floor := rolled
		if live.counter != nil {
			floor = live.counter
		}
		if floor != nil && (counter <= *floor || counter <= *loaded) {
			return roll
		}
		pending = &dingov1alpha1.InPlaceReloadStatus{
			Checksum:    full,
			Counter:     counter,
			RequestedAt: metav1.NewTime(now),
		}
	}
	if !pending.Applied &&
		now.Sub(pending.RequestedAt.Time) > keysReloadTimeout {
		roll.approve = true
		roll.timedOut = true
		return roll
	}
	return keysRollout{
		checksum: live.checksum,
		static:   live.static,
		approve:  true,
		pending:  pending,
	}
}

// liveKeysTemplate reads what the live pod template records about its keys, so
// a render after a rejected or missing key bundle, or during an in-place
// reload, carries the live checksum rather than one of the new material or
// none.
//
// It reads through the cached client, separately from the read
// controllerutil.CreateOrUpdate does in upsertStatefulSet. On an existing
// StatefulSet the rejection path keeps the template that CreateOrUpdate itself
// read (keepTemplate), so the two reads need not agree for the template to stay
// unchanged.
//
// Only a missing StatefulSet yields an empty result (nothing to carry forward,
// and an absent annotation is correct for a first render). Every other read
// failure is returned: an empty checksum is the one value that removes the
// annotation, so an unclassified error must not be indistinguishable from
// absence.
func (r *DingoNodeReconciler) liveKeysTemplate(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) (liveKeys, error) {
	sts := &appsv1.StatefulSet{}
	key := types.NamespacedName{Name: dn.Name, Namespace: dn.Namespace}
	if err := r.Get(ctx, key, sts); err != nil {
		if apierrors.IsNotFound(err) {
			return liveKeys{}, nil
		}
		return liveKeys{}, fmt.Errorf("read statefulset for keys: %w", err)
	}
	a := sts.Spec.Template.Annotations
	live := liveKeys{
		exists:   true,
		checksum: a[resources.KeysChecksumAnnotation],
		static:   a[resources.KeysStaticChecksumAnnotation],
		pool:     normalizedPoolID(a[resources.KeysPoolAnnotation]),

		agentCert: a[resources.SigningAgentCertChecksumAnnotation],
	}
	if v, ok := a[resources.KeysCounterAnnotation]; ok {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			live.counter = &n
		}
	}
	return live, nil
}

// upsertKeysApprovalConfigMap records the digest of the bundle the staging
// container may stage. A node that signs through an agent has no staging
// container, so it gets no approval ConfigMap.
func (r *DingoNodeReconciler) upsertKeysApprovalConfigMap(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	digest string,
) error {
	if resources.UsesSigningAgent(dn) {
		return r.deleteKeysApprovalConfigMap(ctx, dn)
	}
	desired := resources.BuildKeysApprovalConfigMap(dn, digest)
	cm := &corev1.ConfigMap{
		ObjectMeta: objectMeta(desired.Name, desired.Namespace),
	}
	return createOrUpdateWithRetry(ctx, r.Client, cm, func() error {
		cm.Labels = desired.Labels
		cm.Data = desired.Data
		return ctrl.SetControllerReference(dn, cm, r.Scheme)
	})
}

// clearKeysApprovalConfigMap withdraws every in-place key-staging approval
// when the approval ConfigMap already exists. A MonitorOnly node may inherit a
// pending approval after its mode changes from Assisted; leaving that approval
// in place would let the staging container deliver the replacement later.
func (r *DingoNodeReconciler) clearKeysApprovalConfigMap(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) error {
	key := types.NamespacedName{
		Name: resources.KeysApprovalConfigMapName(dn), Namespace: dn.Namespace,
	}
	if err := r.Get(ctx, key, &corev1.ConfigMap{}); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("read keys approval configmap: %w", err)
	}
	cm := &corev1.ConfigMap{ObjectMeta: objectMeta(key.Name, key.Namespace)}
	err := createOrUpdateWithRetry(ctx, r.Client, cm, func() error {
		cm.Labels = resources.Labels(dn)
		cm.Data = map[string]string{}
		return ctrl.SetControllerReference(dn, cm, r.Scheme)
	})
	if err != nil {
		return fmt.Errorf("clear keys approval configmap: %w", err)
	}
	return nil
}

// deleteKeysApprovalConfigMap removes the approval ConfigMap a node left from
// before it signed through an agent, if it exists.
func (r *DingoNodeReconciler) deleteKeysApprovalConfigMap(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) error {
	key := types.NamespacedName{
		Name: resources.KeysApprovalConfigMapName(dn), Namespace: dn.Namespace,
	}
	cm := &corev1.ConfigMap{}
	if err := r.Get(ctx, key, cm); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("read keys approval configmap: %w", err)
	}
	if err := r.Delete(ctx, cm); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete keys approval configmap: %w", err)
	}
	return nil
}

// observeLoadedOpCert records the opcert counter the node reports, clears the
// rolled counter once the node reports it, and confirms a pending in-place
// reload once that counter is the approved one.
func (r *DingoNodeReconciler) observeLoadedOpCert(
	dn *dingov1alpha1.DingoNode,
	st *forgestatus.Status,
) {
	if !st.HasOpCertCounter {
		return
	}
	dn.Status.OpCert.LoadedCounter = new(st.OpCertCounter)
	// Only an equal counter clears it: the outgoing pod may report any other.
	if rc := dn.Status.OpCert.RolledCounter; rc != nil &&
		*rc == st.OpCertCounter {
		dn.Status.OpCert.RolledCounter = nil
	}
	pending := dn.Status.OpCert.InPlaceReload
	if pending == nil || pending.Applied ||
		st.OpCertCounter != pending.Counter {
		return
	}
	pending.Applied = true
	// The approval was made with a counter above the rolled one, so the node
	// is past the bundle it rolled onto.
	dn.Status.OpCert.RolledCounter = nil
	if r.Recorder != nil {
		r.Recorder.Eventf(
			dn, nil, corev1.EventTypeNormal, "KeysReloadedInPlace",
			"ReloadKeys", "node loaded opcert counter %d without a restart",
			pending.Counter,
		)
	}
}

// reloadContradiction is the reload window a scrape of every replica left
// running when it found the approved bundle unconfirmed.
type reloadContradiction struct {
	checksum string
	counter  int64
	since    metav1.Time
}

// recheckAppliedReload withdraws a reload confirmation that a scrape of every
// replica contradicts: a partial scrape confirms it from the pods that
// answered, so another may still run the older opcert, or report no opcert
// counter at all. The first contradiction starts a new reload window. Later
// partial confirmations and contradictions keep it, until a scrape of every
// replica reports the approved counter, so keysReloadTimeout still expires for
// a lagging pod. st must fold the scrapes of every replica.
//
// The window is remembered in memory: after an operator restart, a partial
// confirmation can start it once more.
func (r *DingoNodeReconciler) recheckAppliedReload(
	dn *dingov1alpha1.DingoNode,
	st *forgestatus.Status,
) {
	key := types.NamespacedName{Name: dn.Name, Namespace: dn.Namespace}
	r.reloadMu.Lock()
	defer r.reloadMu.Unlock()
	pending := dn.Status.OpCert.InPlaceReload
	if pending == nil ||
		(st.HasOpCertCounter && st.OpCertCounter >= pending.Counter) {
		delete(r.reloadContradictions, key)
		return
	}
	seen, ok := r.reloadContradictions[key]
	ok = ok && seen.checksum == pending.Checksum &&
		seen.counter == pending.Counter
	switch {
	case !pending.Applied:
		// The window already running is the one to keep.
		seen.since = pending.RequestedAt
	case ok:
		pending.RequestedAt = seen.since
	default:
		seen.since = metav1.NewTime(r.now())
		pending.RequestedAt = seen.since
	}
	pending.Applied = false
	if r.reloadContradictions == nil {
		r.reloadContradictions = map[types.NamespacedName]reloadContradiction{}
	}
	r.reloadContradictions[key] = reloadContradiction{
		checksum: pending.Checksum,
		counter:  pending.Counter,
		since:    seen.since,
	}
}

// forgetReloadContradiction drops a node's reload window.
func (r *DingoNodeReconciler) forgetReloadContradiction(
	key types.NamespacedName,
) {
	r.reloadMu.Lock()
	defer r.reloadMu.Unlock()
	delete(r.reloadContradictions, key)
}
