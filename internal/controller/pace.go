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
	"fmt"
	"sort"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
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

// paceBlocker returns the name of another DingoNode of dn's network and
// namespace whose StatefulSet is mid-rollout, or "" when dn's pod template may
// be applied. Rolling nodes are paced one at a time so that an operator
// upgrade that renders a new template for every node does not restart them
// together.
//
// A peer is rolling when its StatefulSet reports an update revision that is
// not yet its current one, or a generation its controller has not observed:
// the same test as statefulSetRollingOut. A peer that is unready with equal
// revisions started no rollout, so it never blocks. dn is not held while it
// is itself rolling, which also keeps two nodes from waiting on each other.
// A template change that carries new key material is not paced: key rotation
// has its own sequencing and deadline. A peer that has blocked dn for longer
// than paceMaxWait is ignored.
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
	sort.Slice(nodes.Items, func(i, j int) bool {
		return nodes.Items[i].Name < nodes.Items[j].Name
	})
	var rolling []paceRollout
	for i := range nodes.Items {
		peer := &nodes.Items[i]
		if peer.Name == dn.Name || peer.Spec.Network != dn.Spec.Network ||
			!peer.DeletionTimestamp.IsZero() {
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
		if !metav1.IsControlledBy(psts, peer) || desiredReplicas(peer) == 0 ||
			!statefulSetRollingOut(psts) {
			continue
		}
		rolling = append(rolling, paceRollout{
			peer: client.ObjectKeyFromObject(peer),
			// A peer's next rollout is a different wait: its update
			// revision differs. The generation is left out, because a
			// replica change moves it without starting a rollout.
			id: psts.Status.UpdateRevision,
		})
	}

	now := r.now()
	r.paceMu.Lock()
	defer r.paceMu.Unlock()
	waits := make(map[types.NamespacedName]paceWait, len(rolling))
	for _, ro := range rolling {
		w, ok := r.paceWaits[self][ro.peer]
		if !ok || w.id != ro.id {
			w = paceWait{id: ro.id, since: now}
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
	for _, ro := range rolling {
		if now.Sub(waits[ro.peer].since) <= paceMaxWait {
			return ro.peer.Name, nil
		}
	}
	return "", nil
}

// paceRollout is a peer's rollout under way: the peer and an identity of the
// rollout, so one that ends and is followed by another is not the same wait.
type paceRollout struct {
	peer types.NamespacedName
	id   string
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
