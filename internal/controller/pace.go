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
	"errors"
	"fmt"
	"sort"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	"github.com/blinklabs-io/dingo-operator/internal/topology"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	// condTemplateUpdatePending is True while a pod template change is held
	// behind another DingoNode's rollout.
	condTemplateUpdatePending = "PodTemplateUpdatePending"
	// reasonWaitingForPeerRollout is its reason.
	reasonWaitingForPeerRollout = "WaitingForPeerRollout"
	// paceMaxWait bounds how long one node's rollout holds another. A rollout
	// that has not finished by then is stuck, and a stuck node must not block
	// the rest of its network.
	paceMaxWait = time.Hour
	// paceRequeue is how soon a held node looks again. Nothing watches the
	// other node's StatefulSet on its behalf.
	paceRequeue = 30 * time.Second
)

// errRelayBarkUnsettled marks a relay whose Bark TLS cannot be read, or whose
// server certificate is still being issued. Neither is a refusal, so the
// relay's template counts as pending.
var errRelayBarkUnsettled = errors.New("relay Bark TLS unsettled")

// paceBlocker returns the name of another DingoNode of dn's network and
// namespace that must finish rolling out first, or "" when dn's pod template
// may be applied. Rolling nodes are paced one at a time so that an operator
// upgrade that renders a new template for every node does not restart them
// together.
//
// Relays go before block producers, which may need an upgraded relay to sync
// and become Ready. A relay therefore waits only on other relays that are
// rolling, never on a block producer. A block producer waits on any rolling
// node, and on a relay whose changed template is not applied yet. Relays do
// not wait on each other's unapplied templates: two of them would deadlock.
//
// A peer is rolling when its StatefulSet reports an update revision that is
// not yet its current one, or a generation its controller has not observed:
// the same test as statefulSetRollingOut. To a block producer, a relay with
// equal revisions and a changed template not applied yet is yet to start, even
// while its generation is unobserved. A peer that is unready with equal
// revisions started no rollout, so it never blocks. dn is not held while it
// is itself rolling, which also keeps two nodes from waiting on each other.
// A template change that carries new key material is not paced: key rotation
// has its own sequencing and deadline. A peer that has blocked dn for longer
// than paceMaxWait is ignored, whether it is rolling or yet to start. The wait
// on a relay yet to start does not run while another relay's rollout is still
// holding dn, since that rollout may be what keeps it from starting.
func (r *DingoNodeReconciler) paceBlocker(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
	opts resources.RenderOptions,
) (string, error) {
	self := client.ObjectKeyFromObject(dn)
	sts := &appsv1.StatefulSet{}
	// Uncached, like the peers: a cached copy that still shows a finished
	// rollout would exempt the node as already rolling.
	if err := r.uncachedReader().Get(ctx, self, sts); err != nil {
		r.forgetPace(self)
		return "", client.IgnoreNotFound(err)
	}
	live := sts.Spec.Template.Annotations
	if !metav1.IsControlledBy(sts, dn) || statefulSetRollingOut(sts) ||
		live[resources.KeysChecksumAnnotation] != opts.KeysChecksum ||
		live[resources.SigningAgentCertChecksumAnnotation] !=
			opts.SigningAgentCertChecksum {
		r.forgetPace(self)
		return "", nil
	}

	var nodes dingov1alpha1.DingoNodeList
	if err := r.List(ctx, &nodes, client.InNamespace(dn.Namespace)); err != nil {
		return "", fmt.Errorf("list DingoNodes: %w", err)
	}
	// Relays first, so a block producer held by both names the relay.
	sort.Slice(nodes.Items, func(i, j int) bool {
		a, b := &nodes.Items[i], &nodes.Items[j]
		if ap, bp := resources.IsBlockProducer(a),
			resources.IsBlockProducer(b); ap != bp {
			return bp
		}
		return a.Name < b.Name
	})
	producer := resources.IsBlockProducer(dn)
	var blocking []paceRollout
	for i := range nodes.Items {
		peer := &nodes.Items[i]
		if peer.Name == dn.Name || peer.Spec.Network != dn.Spec.Network ||
			!peer.DeletionTimestamp.IsZero() || desiredReplicas(peer) == 0 {
			continue
		}
		peerProducer := resources.IsBlockProducer(peer)
		if peerProducer && !producer {
			continue
		}
		psts := &appsv1.StatefulSet{}
		// Uncached: a peer's rollout that began a moment ago must be seen.
		if err := r.uncachedReader().Get(
			ctx, client.ObjectKeyFromObject(peer), psts,
		); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return "", fmt.Errorf("read statefulset %q: %w", peer.Name, err)
		}
		if !metav1.IsControlledBy(psts, peer) {
			continue
		}
		// A peer's next rollout is a different wait: its update revision
		// differs. The generation is left out, because a replica change moves
		// it without starting a rollout.
		id := psts.Status.UpdateRevision
		rolling := statefulSetRollingOut(psts)
		unstarted := false
		// With equal revisions, a relay that looks rolling has only an
		// unobserved generation, which a replica change also causes.
		if producer && !peerProducer && (!rolling ||
			psts.Status.CurrentRevision == psts.Status.UpdateRevision) {
			pending, err := r.relayTemplatePending(ctx, peer, psts)
			if err != nil {
				return "", fmt.Errorf(
					"check pod template of relay %q: %w", peer.Name, err,
				)
			}
			unstarted = pending
		}
		// A lagging relay with nothing pending may have just had its template
		// applied, so it still counts as rolling.
		if !rolling && !unstarted {
			continue
		}
		if unstarted {
			// The revision stands until the relay starts, and the rollout
			// it then starts is a wait of its own.
			id = "pending:" + id
		}
		blocking = append(blocking, paceRollout{
			peer: client.ObjectKeyFromObject(peer), id: id,
			producer: peerProducer, unstarted: unstarted,
		})
	}

	now := r.now()
	r.paceMu.Lock()
	defer r.paceMu.Unlock()
	waits := make(map[types.NamespacedName]paceWait, len(blocking))
	relayHolding := false
	for _, ro := range blocking {
		w, ok := r.paceWaits[self][ro.peer]
		if !ok || w.id != ro.id {
			w = paceWait{id: ro.id, since: now}
		}
		waits[ro.peer] = w
		if !ro.producer && !ro.unstarted && now.Sub(w.since) <= paceMaxWait {
			relayHolding = true
		}
	}
	// A second pass: a relay yet to start can sort before the one holding.
	// A zero since is a clock that has not started.
	for _, ro := range blocking {
		if !ro.unstarted {
			continue
		}
		w := waits[ro.peer]
		switch {
		case relayHolding:
			w.since = time.Time{}
		case w.since.IsZero():
			w.since = now
		}
		waits[ro.peer] = w
	}
	if len(waits) == 0 {
		delete(r.paceWaits, self)
		return "", nil
	}
	if r.paceWaits == nil {
		r.paceWaits = map[types.NamespacedName]map[types.NamespacedName]paceWait{}
	}
	r.paceWaits[self] = waits
	for _, ro := range blocking {
		since := waits[ro.peer].since
		if since.IsZero() || now.Sub(since) <= paceMaxWait {
			return ro.peer.Name, nil
		}
	}
	return "", nil
}

// relayTemplatePending reports whether a relay's own reconcile would change the
// pod template of sts, its StatefulSet. The template is rendered and compared
// rather than judged from status: an operator upgrade or a changed config
// bundle alters it without moving the DingoNode's generation, and a replica
// change moves the generation without altering it.
//
// A relay has none pending when its spec, image downgrade, peer snapshot,
// topology, Bark client CA, cert-manager, selector or API server validation
// refusal stops its own update. One whose Bark TLS cannot be read, or whose
// server certificate is still being issued, counts as pending. Other failures
// of the relay's reconcile are not detected here: such a relay, like an unready
// or Degraded one that would still be updated, counts for at most paceMaxWait.
func (r *DingoNodeReconciler) relayTemplatePending(
	ctx context.Context,
	node *dingov1alpha1.DingoNode,
	sts *appsv1.StatefulSet,
) (bool, error) {
	if validateSpec(node) != nil {
		return false, nil //nolint:nilerr // refused, not failed
	}
	// The same order as Reconcile; recordLiveImage updates the status in
	// memory only.
	relay := new(dingov1alpha1.DingoNode)
	node.DeepCopyInto(relay)
	running, err := r.recordLiveImage(ctx, relay)
	if err != nil {
		return false, err
	}
	if checkImageDowngrade(relay) != nil && !running {
		return false, nil
	}
	opts, ok, err := r.relayRenderOptions(ctx, relay, sts)
	if errors.Is(err, errRelayBarkUnsettled) {
		// Reported as pending, not returned: an error would fail the
		// producer's reconcile past paceMaxWait.
		log.FromContext(ctx).Info(
			"relay pod template held on Bark TLS",
			"relay", relay.Name,
			"reason", err.Error(),
		)
		return true, nil
	}
	if err != nil || !ok {
		return false, err
	}
	if err := r.checkStatefulSetSelector(ctx, relay, opts); err != nil {
		if _, refused := errors.AsType[*selectorMismatchError](err); refused {
			return false, nil
		}
		return false, err
	}
	// The live template carries server-side defaults the render lacks, so
	// compare against the render as the API server would store it.
	probe := sts.DeepCopy()
	probe.Spec.Template = resources.BuildStatefulSet(relay, opts).Spec.Template
	if err := r.Update(ctx, probe, client.DryRunAll); err != nil {
		if apierrors.IsInvalid(err) {
			// The relay's own update is refused the same way.
			return false, nil
		}
		// A failed comparison cannot show that nothing is pending. The wait
		// is bounded, so report it as pending.
		log.FromContext(ctx).Info(
			"unable to compare relay pod template",
			"relay", relay.Name,
			"error", err.Error(),
		)
		return true, nil
	}
	return !equality.Semantic.DeepEqual(
		probe.Spec.Template,
		sts.Spec.Template,
	), nil
}

// relayRenderOptions returns the options reconcileResources renders relay's
// pod template with, without its writes. It must take in every option that
// reconcileResources sets for a relay: one missing here makes the relays that
// use it look as if an update were always pending. It reports false when the
// peer snapshot, topology, Bark client CA or cert-manager is one
// reconcileResources stops or holds the template on, and returns
// errRelayBarkUnsettled when Bark TLS cannot be read or its server certificate
// is not issued yet.
func (r *DingoNodeReconciler) relayRenderOptions(
	ctx context.Context,
	relay *dingov1alpha1.DingoNode,
	sts *appsv1.StatefulSet,
) (resources.RenderOptions, bool, error) {
	opts := resources.RenderOptions{
		Replicas:     desiredReplicas(relay),
		PreStopSleep: r.PreStopSleep,
	}
	peers, err := r.relayRefPeers(ctx, relay)
	if err != nil {
		return opts, false, err
	}
	snapshot, err := r.peerSnapshot(ctx, relay)
	if err != nil {
		return opts, false, nil //nolint:nilerr // refused, not failed
	}
	topoJSON, hasTopo, err := topology.Render(relay, relay.Namespace, peers)
	if err != nil {
		return opts, false, nil //nolint:nilerr // refused, not failed
	}
	opts.HasTopology = hasTopo
	if hasTopo {
		data := map[string][]byte{"topology.json": []byte(topoJSON)}
		if snapshot != nil {
			data[topology.PeerSnapshotFileName] = snapshot
		}
		opts.TopologyChecksum = checksumData(data)
	}
	barkOpts, _, barkProblem, err := r.resolveBarkTLS(ctx, relay)
	if err != nil {
		return opts, false, fmt.Errorf("%w: %w", errRelayBarkUnsettled, err)
	}
	if barkProblem != nil {
		if barkProblem.reason == reasonBarkCertificatePending {
			return opts, false, fmt.Errorf(
				"%w: %s", errRelayBarkUnsettled, barkProblem.message,
			)
		}
		return opts, false, nil // refused, not failed
	}
	opts.BarkTLS = barkOpts
	if len(sts.Spec.VolumeClaimTemplates) > 0 {
		opts.DataVolumeName = sts.Spec.VolumeClaimTemplates[0].Name
	}
	if relay.Spec.ConfigRef != "" {
		cm := &corev1.ConfigMap{}
		err := r.Get(ctx, types.NamespacedName{
			Name: relay.Spec.ConfigRef, Namespace: relay.Namespace,
		}, cm)
		switch {
		case err == nil:
			opts.ConfigChecksum = configChecksum(cm)
		case apierrors.IsNotFound(err):
			// An absent bundle keeps the live checksum.
			opts.ConfigChecksum = sts.Spec.Template.
				Annotations[resources.ConfigChecksumAnnotation]
		default:
			return opts, false, fmt.Errorf("read config bundle: %w", err)
		}
	}
	return opts, true, nil
}

// paceRollout is a peer's rollout, under way or yet to start: the peer and an
// identity of the rollout, so one that ends and is followed by another is not
// the same wait.
type paceRollout struct {
	peer      types.NamespacedName
	id        string
	producer  bool
	unstarted bool
}

// paceWait is when a node began waiting on one rollout.
type paceWait struct {
	id    string
	since time.Time
}

func (r *DingoNodeReconciler) forgetPace(key types.NamespacedName) {
	r.paceMu.Lock()
	defer r.paceMu.Unlock()
	delete(r.paceWaits, key)
}

func paceMessage(blocker string) string {
	return fmt.Sprintf(
		"pod template update pending until DingoNode %s finishes rolling out",
		blocker,
	)
}

func setPaceCondition(dn *dingov1alpha1.DingoNode, blocker string) {
	msg := paceMessage(blocker)
	// A new blocker is a new wait: reset the transition time.
	if c := meta.FindStatusCondition(
		dn.Status.Conditions, condTemplateUpdatePending,
	); c != nil && c.Message != msg {
		meta.RemoveStatusCondition(
			&dn.Status.Conditions,
			condTemplateUpdatePending,
		)
	}
	meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
		Type:               condTemplateUpdatePending,
		Status:             metav1.ConditionTrue,
		Reason:             reasonWaitingForPeerRollout,
		Message:            msg,
		ObservedGeneration: dn.Generation,
	})
}
