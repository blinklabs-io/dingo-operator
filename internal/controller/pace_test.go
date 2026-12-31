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
	"strings"
	"testing"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	"github.com/blinklabs-io/dingo-operator/internal/topology"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

const (
	paceNS = "pace-ns"
	// staleAnnotation stands in for whatever an older operator rendered into
	// the pod template: a render never carries it, so a template that still
	// has it has not been updated.
	staleAnnotation = "test/stale-template"
)

func paceRelay(name, network string) *dingov1alpha1.DingoNode {
	return &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: paceNS, UID: types.UID(name + "-uid"),
		},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role: dingov1alpha1.RoleRelay, Network: network,
		},
	}
}

// paceProducer returns a block producer peered with relay. paceFixture gives it
// a pool and a valid key bundle.
func paceProducer(name, network, relay string) *dingov1alpha1.DingoNode {
	dn := paceRelay(name, network)
	dn.Spec.Role = dingov1alpha1.RoleBlockProducer
	dn.Spec.Topology.RelayRefs = []string{relay}
	dn.Spec.BlockProducer = &dingov1alpha1.BlockProducerSpec{
		Keys: dingov1alpha1.KeysSpec{SecretRef: name + "-keys"},
	}
	return dn
}

// withPaceBarkTLS serves relay's Bark API over TLS, trusting the client CA in
// the ConfigMap "cluster-ca".
func withPaceBarkTLS(relay *dingov1alpha1.DingoNode) {
	relay.Spec.Image.Tag = resources.MinBarkTLSVersion
	relay.Spec.APIs = &dingov1alpha1.APISpec{
		Bark: 3003,
		BarkTLS: &dingov1alpha1.BarkTLSSpec{
			ServerSecretRef: "bark-server",
			ClusterCA: &dingov1alpha1.BarkCASpec{
				CABundle: &dingov1alpha1.CABundleRef{
					ConfigMapName: "cluster-ca",
				},
			},
		},
	}
}

// paceFixture creates each node's StatefulSet, then ages every template so the
// next reconcile of any node has a template change to apply.
func paceFixture(
	t *testing.T,
	nodes ...*dingov1alpha1.DingoNode,
) (*DingoNodeReconciler, client.WithWatch) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, dingov1alpha1.AddToScheme(scheme))
	b := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&appsv1.StatefulSet{}, &dingov1alpha1.DingoNode{})
	for _, n := range nodes {
		if bp := n.Spec.BlockProducer; bp != nil {
			pool, keys := poolKeys(t)
			bp.PoolID = pool
			b = b.WithObjects(keysSecret(bp.Keys.SecretRef, paceNS, keys))
		}
		b = b.WithObjects(n)
	}
	c := b.Build()
	r := reconcilerFor(c)
	ctx := context.Background()
	for _, n := range nodes {
		require.NoError(t, r.reconcileResources(ctx, n))
		sts := getSTS(t, c, n.Name)
		// The API server stamps this; the update path keys on it.
		sts.CreationTimestamp = metav1.Now()
		if sts.Spec.Template.Annotations == nil {
			sts.Spec.Template.Annotations = map[string]string{}
		}
		sts.Spec.Template.Annotations[staleAnnotation] = "1"
		require.NoError(t, c.Update(ctx, sts))
		settleSTS(t, c, n.Name)
	}
	return r, c
}

func getSTS(t *testing.T, c client.Client, name string) *appsv1.StatefulSet {
	t.Helper()
	sts := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(context.Background(),
		types.NamespacedName{Name: name, Namespace: paceNS}, sts))
	return sts
}

func templateStale(t *testing.T, c client.Client, name string) bool {
	t.Helper()
	_, ok := getSTS(t, c, name).Spec.Template.Annotations[staleAnnotation]
	return ok
}

// settleSTS reports the StatefulSet as the StatefulSet controller does for an
// idle, Ready one.
func settleSTS(t *testing.T, c client.Client, name string) {
	t.Helper()
	sts := getSTS(t, c, name)
	sts.Status = appsv1.StatefulSetStatus{
		ObservedGeneration: sts.Generation,
		CurrentRevision:    "r1", UpdateRevision: "r1",
		Replicas: 1, ReadyReplicas: 1,
	}
	require.NoError(t, c.Status().Update(context.Background(), sts))
}

// rollSTS reports a rollout the StatefulSet controller has begun.
func rollSTS(t *testing.T, c client.Client, name string) {
	t.Helper()
	sts := getSTS(t, c, name)
	sts.Status = appsv1.StatefulSetStatus{
		ObservedGeneration: sts.Generation,
		CurrentRevision:    "r1", UpdateRevision: "r2",
		Replicas: 1, ReadyReplicas: 0, UpdatedReplicas: 0,
	}
	require.NoError(t, c.Status().Update(context.Background(), sts))
}

func TestPaceHoldsTemplateBehindRollingPeerOfSameNetwork(t *testing.T) {
	t.Parallel()
	a, b := paceRelay("a", "preview"), paceRelay("b", "preview")
	r, c := paceFixture(t, a, b)
	ctx := context.Background()

	require.NoError(t, r.reconcileResources(ctx, a))
	require.False(t, templateStale(t, c, "a"), "the first node proceeds")
	rollSTS(t, c, "a")

	require.NoError(t, r.reconcileResources(ctx, b))
	assert.True(t, templateStale(t, c, "b"),
		"b's template must not be applied while a is mid-rollout")

	settleSTS(t, c, "a")
	require.NoError(t, r.reconcileResources(ctx, b))
	assert.False(t, templateStale(t, c, "b"),
		"b's template is applied once a is Ready")
}

func TestPaceDoesNotHoldAcrossNetworks(t *testing.T) {
	t.Parallel()
	a, b := paceRelay("a", "preview"), paceRelay("b", "preprod")
	r, c := paceFixture(t, a, b)
	ctx := context.Background()
	require.NoError(t, r.reconcileResources(ctx, a))
	rollSTS(t, c, "a")

	require.NoError(t, r.reconcileResources(ctx, b))
	assert.False(t, templateStale(t, c, "b"),
		"a rollout on preview must not hold preprod")
}

func TestPaceDoesNotWaitOnNodeThatWasNeverReady(t *testing.T) {
	t.Parallel()
	a, b := paceRelay("a", "preview"), paceRelay("b", "preview")
	r, c := paceFixture(t, a, b)
	ctx := context.Background()
	// a is unready, but no rollout is under way: current and update revisions
	// agree. It must not block b forever.
	sts := getSTS(t, c, "a")
	sts.Status.ReadyReplicas = 0
	require.NoError(t, c.Status().Update(ctx, sts))

	require.NoError(t, r.reconcileResources(ctx, b))
	assert.False(t, templateStale(t, c, "b"))
}

func TestPaceReleasesAfterPeerRollsTooLong(t *testing.T) {
	t.Parallel()
	a, b := paceRelay("a", "preview"), paceRelay("b", "preview")
	r, c := paceFixture(t, a, b)
	ctx := context.Background()
	now := time.Now()
	r.Now = func() time.Time { return now }
	rollSTS(t, c, "a")

	require.NoError(t, r.reconcileResources(ctx, b))
	require.True(t, templateStale(t, c, "b"), "held while a rolls")

	// a never finishes.
	now = now.Add(100 * time.Hour)
	require.NoError(t, r.reconcileResources(ctx, b))
	assert.False(t, templateStale(t, c, "b"),
		"a rollout that never completes must not block b forever")
}

func TestPaceDoesNotHoldANodeAlreadyRolling(t *testing.T) {
	t.Parallel()
	a, b := paceRelay("a", "preview"), paceRelay("b", "preview")
	r, c := paceFixture(t, a, b)
	ctx := context.Background()
	rollSTS(t, c, "a")
	rollSTS(t, c, "b")

	// Both are mid-rollout: neither may wait on the other.
	require.NoError(t, r.reconcileResources(ctx, b))
	assert.False(t, templateStale(t, c, "b"))
}

func TestPaceDoesNotHoldFirstCreate(t *testing.T) {
	t.Parallel()
	a, b := paceRelay("a", "preview"), paceRelay("b", "preview")
	r, c := paceFixture(t, a)
	ctx := context.Background()
	rollSTS(t, c, "a")
	require.NoError(t, c.Create(ctx, b))

	require.NoError(t, r.reconcileResources(ctx, b))
	getSTS(t, c, "b")
}

func TestPaceStillAppliesOtherResourcesWhileHeld(t *testing.T) {
	t.Parallel()
	a, b := paceRelay("a", "preview"), paceRelay("b", "preview")
	r, c := paceFixture(t, a, b)
	ctx := context.Background()
	rollSTS(t, c, "a")
	require.NoError(t, c.Delete(ctx, &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: paceNS},
	}))

	require.NoError(t, r.reconcileResources(ctx, b))
	require.True(t, templateStale(t, c, "b"), "the template is held")
	err := c.Get(ctx, types.NamespacedName{Name: "b", Namespace: paceNS},
		&networkingv1.NetworkPolicy{})
	assert.False(t, apierrors.IsNotFound(err),
		"a held template must not stop the NetworkPolicy applying")
}

func TestPaceReportsHeldTemplateAndRequeuesSoon(t *testing.T) {
	t.Parallel()
	a := paceRelay("relay-alpha", "preview")
	b := paceRelay("relay-bravo", "preview")
	r, c := paceFixture(t, a, b)
	ctx := context.Background()
	rollSTS(t, c, "relay-alpha")
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(b)}

	res, err := r.Reconcile(ctx, req)
	require.NoError(t, err)
	require.True(t, templateStale(t, c, "relay-bravo"))
	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(ctx, req.NamespacedName, got))
	cond := meta.FindStatusCondition(got.Status.Conditions,
		"PodTemplateUpdatePending")
	require.NotNil(t, cond, "a held template must be reported")
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Contains(t, cond.Message, "relay-alpha")
	assert.Less(t, res.RequeueAfter, requeueInterval,
		"a held node must be requeued without waiting for the refresh interval")
	assert.Positive(t, res.RequeueAfter)

	settleSTS(t, c, "relay-alpha")
	_, err = r.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.False(t, templateStale(t, c, "relay-bravo"))
	require.NoError(t, c.Get(ctx, req.NamespacedName, got))
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions,
		"PodTemplateUpdatePending"), "the report clears once applied")
}

func TestPaceWaitRestartsWhenPeerStartsANewRollout(t *testing.T) {
	t.Parallel()
	a, b := paceRelay("a", "preview"), paceRelay("b", "preview")
	r, c := paceFixture(t, a, b)
	ctx := context.Background()
	now := time.Now()
	r.Now = func() time.Time { return now }
	rollSTS(t, c, "a")
	require.NoError(t, r.reconcileResources(ctx, b))
	require.True(t, templateStale(t, c, "b"), "held while a rolls")

	// a finishes and starts another rollout while b is not looking. b has
	// waited on a's first rollout for just under the bound.
	now = now.Add(paceMaxWait - time.Minute)
	sts := getSTS(t, c, "a")
	sts.Status.CurrentRevision, sts.Status.UpdateRevision = "r2", "r3"
	require.NoError(t, c.Status().Update(ctx, sts))
	now = now.Add(2 * time.Minute)
	require.NoError(t, r.reconcileResources(ctx, b))
	assert.True(t, templateStale(t, c, "b"),
		"a new rollout of a is a new wait, not the old one's remainder")

	// That rollout never finishes either.
	now = now.Add(paceMaxWait + time.Minute)
	require.NoError(t, r.reconcileResources(ctx, b))
	assert.False(t, templateStale(t, c, "b"),
		"a rollout that never completes must still release b")
}

// The decision to wait reads the node's own StatefulSet from the API server:
// a cached copy that still shows a finished rollout would exempt the node as
// already rolling.
// A replica change of a stuck peer moves its generation but starts no new
// rollout, so it must not restart the wait.
func TestPaceWaitSurvivesAReplicaChangeOfTheRollingPeer(t *testing.T) {
	t.Parallel()
	a, b := paceRelay("a", "preview"), paceRelay("b", "preview")
	r, c := paceFixture(t, a, b)
	ctx := context.Background()
	now := time.Now()
	r.Now = func() time.Time { return now }
	rollSTS(t, c, "a")
	require.NoError(t, r.reconcileResources(ctx, b))
	require.True(t, templateStale(t, c, "b"), "held while a rolls")

	now = now.Add(paceMaxWait - time.Minute)
	sts := getSTS(t, c, "a")
	before := sts.Status.UpdateRevision
	sts.Generation++
	require.NoError(t, c.Update(ctx, sts))
	sts = getSTS(t, c, "a")
	sts.Status.ObservedGeneration = sts.Generation
	require.NoError(t, c.Status().Update(ctx, sts))
	require.Equal(t, before, getSTS(t, c, "a").Status.UpdateRevision)
	require.NoError(t, r.reconcileResources(ctx, b))
	require.True(t, templateStale(t, c, "b"), "still inside the bound")

	now = now.Add(2 * time.Minute)
	require.NoError(t, r.reconcileResources(ctx, b))
	assert.False(t, templateStale(t, c, "b"),
		"the same rollout has held b past the bound")
}

func TestPaceReadsOwnStatefulSetUncached(t *testing.T) {
	t.Parallel()
	a, b := paceRelay("a", "preview"), paceRelay("b", "preview")
	_, c := paceFixture(t, a, b)
	ctx := context.Background()
	require.NoError(t, reconcilerFor(c).reconcileResources(ctx, a))
	rollSTS(t, c, "a")
	stale := interceptor.NewClient(c, interceptor.Funcs{
		Get: func(
			ctx context.Context,
			cl client.WithWatch,
			key client.ObjectKey,
			obj client.Object,
			opts ...client.GetOption,
		) error {
			if err := cl.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if sts, ok := obj.(*appsv1.StatefulSet); ok && key.Name == "b" {
				sts.Status.CurrentRevision = "r1"
				sts.Status.UpdateRevision = "r2"
			}
			return nil
		},
	})
	r := &DingoNodeReconciler{Client: stale, Scheme: c.Scheme(), APIReader: c}

	require.NoError(t, r.reconcileResources(ctx, b))
	assert.True(t, templateStale(t, c, "b"),
		"b is not rolling; a cached view saying so must not exempt it")
}

func refuseSpecOf(t *testing.T, c client.Client, name string, refuse bool) {
	t.Helper()
	ctx := context.Background()
	dn := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(ctx,
		types.NamespacedName{Name: name, Namespace: paceNS}, dn))
	dn.Spec.Image.CapabilityVersion = ""
	if refuse {
		// A capability version without a digest fails validateSpec.
		dn.Spec.Image.CapabilityVersion = "1"
	}
	require.NoError(t, c.Update(ctx, dn))
}

func TestPaceClearsPendingConditionWhenSpecRefused(t *testing.T) {
	t.Parallel()
	a, b := paceRelay("a", "preview"), paceRelay("b", "preview")
	r, c := paceFixture(t, a, b)
	ctx := context.Background()
	rollSTS(t, c, "a")
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(b)}
	_, err := r.Reconcile(ctx, req)
	require.NoError(t, err)
	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(ctx, req.NamespacedName, got))
	require.NotNil(t, meta.FindStatusCondition(got.Status.Conditions,
		"PodTemplateUpdatePending"))

	refuseSpecOf(t, c, "b", true)
	_, err = r.Reconcile(ctx, req)
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, req.NamespacedName, got))
	require.NotNil(t, meta.FindStatusCondition(got.Status.Conditions,
		condDegraded), "the spec was refused")
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions,
		"PodTemplateUpdatePending"),
		"a refused spec evaluates no pacing, so nothing is pending behind a")
}

func TestPaceWaitRestartsAfterPacingWasSkipped(t *testing.T) {
	t.Parallel()
	a, b := paceRelay("a", "preview"), paceRelay("b", "preview")
	r, c := paceFixture(t, a, b)
	ctx := context.Background()
	now := time.Now()
	r.Now = func() time.Time { return now }
	rollSTS(t, c, "a")
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(b)}
	_, err := r.Reconcile(ctx, req)
	require.NoError(t, err)
	require.True(t, templateStale(t, c, "b"))

	// b's spec is refused, so pacing is not evaluated, for most of the bound.
	now = now.Add(paceMaxWait - time.Minute)
	refuseSpecOf(t, c, "b", true)
	_, err = r.Reconcile(ctx, req)
	require.NoError(t, err)
	refuseSpecOf(t, c, "b", false)
	_, err = r.Reconcile(ctx, req)
	require.NoError(t, err)
	require.True(t, templateStale(t, c, "b"))

	now = now.Add(2 * time.Minute)
	_, err = r.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.True(t, templateStale(t, c, "b"),
		"time spent not being evaluated must not count against a")
}

func TestPaceClearsPendingConditionWhenPeerSnapshotUnreadable(t *testing.T) {
	t.Parallel()
	a, b := paceRelay("a", "preview"), paceRelay("b", "preview")
	r, c := paceFixture(t, a, b)
	ctx := context.Background()
	rollSTS(t, c, "a")
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(b)}
	_, err := r.Reconcile(ctx, req)
	require.NoError(t, err)

	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(ctx, req.NamespacedName, got))
	got.Spec.Topology.PeerSnapshotRef = "missing-snapshot"
	require.NoError(t, c.Update(ctx, got))
	_, err = r.Reconcile(ctx, req)
	require.Error(t, err)
	require.NoError(t, c.Get(ctx, req.NamespacedName, got))
	require.Equal(t, reasonPeerSnapshotUnavailable,
		meta.FindStatusCondition(got.Status.Conditions, condDegraded).Reason)
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions,
		"PodTemplateUpdatePending"))
}

// paceReconcile runs a whole reconcile of the named node and returns the
// message of its pending condition, or "" when no template is held.
func paceReconcile(
	t *testing.T,
	r *DingoNodeReconciler,
	c client.Client,
	name string,
) string {
	t.Helper()
	key := types.NamespacedName{Name: name, Namespace: paceNS}
	res, err := r.Reconcile(context.Background(),
		ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(context.Background(), key, got))
	cond := meta.FindStatusCondition(got.Status.Conditions,
		condTemplateUpdatePending)
	if cond == nil {
		return ""
	}
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, reasonWaitingForPeerRollout, cond.Reason)
	assert.Equal(t, paceRequeue, res.RequeueAfter)
	return cond.Message
}

func updatePaceNode(
	t *testing.T,
	c client.Client,
	name string,
	mutate func(*dingov1alpha1.DingoNode),
) {
	t.Helper()
	dn := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(context.Background(),
		types.NamespacedName{Name: name, Namespace: paceNS}, dn))
	mutate(dn)
	require.NoError(t, c.Update(context.Background(), dn))
}

// The producer sorts before the relay and reconciles first, so nothing but the
// role puts the relay ahead.
func TestPaceRollsRelayBeforeProducerThatReconcilesFirst(t *testing.T) {
	t.Parallel()
	const newTag = "0.99.9"
	stsImage := func(t *testing.T, c client.Client, name string) string {
		t.Helper()
		return getSTS(t, c, name).Spec.Template.Spec.Containers[0].Image
	}
	tests := []struct {
		name string
		// change gives both nodes a template change.
		change  func(*testing.T, *DingoNodeReconciler, client.Client)
		applied func(*testing.T, client.Client, string) bool
	}{
		{
			// The templates paceFixture leaves differ from the render while
			// no DingoNode changed.
			name:   "operator upgrade",
			change: func(*testing.T, *DingoNodeReconciler, client.Client) {},
			applied: func(t *testing.T, c client.Client, name string) bool {
				t.Helper()
				return !templateStale(t, c, name)
			},
		},
		{
			name: "image edit",
			change: func(
				t *testing.T, r *DingoNodeReconciler, c client.Client,
			) {
				t.Helper()
				for _, name := range []string{"relay", "bp"} {
					require.Empty(t, paceReconcile(t, r, c, name))
					settleSTS(t, c, name)
				}
				for _, name := range []string{"relay", "bp"} {
					updatePaceNode(t, c, name,
						func(dn *dingov1alpha1.DingoNode) {
							dn.Spec.Image.Tag = newTag
						})
				}
			},
			applied: func(t *testing.T, c client.Client, name string) bool {
				t.Helper()
				return strings.HasSuffix(stsImage(t, c, name), ":"+newTag)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r, c := paceFixture(t, paceRelay("relay", "preview"),
				paceProducer("bp", "preview", "relay"))
			tt.change(t, r, c)
			require.False(t, tt.applied(t, c, "relay"))
			require.False(t, tt.applied(t, c, "bp"))

			assert.Equal(t, paceMessage("relay"), paceReconcile(t, r, c, "bp"))
			assert.False(t, tt.applied(t, c, "bp"),
				"the producer waits for a relay that has yet to roll")

			assert.Empty(t, paceReconcile(t, r, c, "relay"))
			assert.True(t, tt.applied(t, c, "relay"), "the relay goes first")
			rollSTS(t, c, "relay")
			assert.Equal(t, paceMessage("relay"), paceReconcile(t, r, c, "bp"))
			assert.False(t, tt.applied(t, c, "bp"),
				"the producer waits while the relay rolls")

			settleSTS(t, c, "relay")
			assert.Empty(t, paceReconcile(t, r, c, "bp"))
			assert.True(t, tt.applied(t, c, "bp"),
				"the producer rolls once the relay is done")
		})
	}
}

func TestPaceRelayNeverWaitsOnProducer(t *testing.T) {
	t.Parallel()
	r, c := paceFixture(t, paceRelay("relay-1", "preview"),
		paceRelay("relay-2", "preview"),
		paceProducer("bp", "preview", "relay-1"))
	rollSTS(t, c, "bp")

	assert.Empty(t, paceReconcile(t, r, c, "relay-1"))
	assert.False(t, templateStale(t, c, "relay-1"),
		"a relay must not wait on a rolling producer")

	rollSTS(t, c, "relay-1")
	assert.Equal(t, paceMessage("relay-1"), paceReconcile(t, r, c, "relay-2"))
	assert.True(t, templateStale(t, c, "relay-2"),
		"relays still roll one at a time")

	settleSTS(t, c, "relay-1")
	assert.Empty(t, paceReconcile(t, r, c, "relay-2"))
	assert.False(t, templateStale(t, c, "relay-2"),
		"only the producer is rolling now")
}

func TestPaceRelaysDoNotWaitOnEachOthersPendingTemplate(t *testing.T) {
	t.Parallel()
	r, c := paceFixture(t, paceRelay("relay-1", "preview"),
		paceRelay("relay-2", "preview"))

	assert.Empty(t, paceReconcile(t, r, c, "relay-2"))
	assert.False(t, templateStale(t, c, "relay-2"),
		"two relays with a pending template must not deadlock")
}

func TestPaceProducerWaitsOnRollingProducer(t *testing.T) {
	t.Parallel()
	r, c := paceFixture(t, paceRelay("relay", "preview"),
		paceProducer("bp-1", "preview", "relay"),
		paceProducer("bp-2", "preview", "relay"))
	require.Empty(t, paceReconcile(t, r, c, "relay"))
	settleSTS(t, c, "relay")

	assert.Empty(t, paceReconcile(t, r, c, "bp-1"),
		"bp-2's unapplied template does not hold bp-1")
	require.False(t, templateStale(t, c, "bp-1"))
	rollSTS(t, c, "bp-1")
	assert.Equal(t, paceMessage("bp-1"), paceReconcile(t, r, c, "bp-2"))
	assert.True(t, templateStale(t, c, "bp-2"))

	settleSTS(t, c, "bp-1")
	assert.Empty(t, paceReconcile(t, r, c, "bp-2"))
	assert.False(t, templateStale(t, c, "bp-2"))
}

func TestPaceNamesBlockingRelayBeforeProducer(t *testing.T) {
	t.Parallel()
	r, c := paceFixture(t, paceProducer("a-bp", "preview", "relay-y"),
		paceProducer("b-bp", "preview", "relay-y"),
		paceRelay("relay-z", "preview"), paceRelay("relay-y", "preview"))
	rollSTS(t, c, "a-bp")
	rollSTS(t, c, "relay-z")

	assert.Equal(t, paceMessage("relay-y"), paceReconcile(t, r, c, "b-bp"),
		"relays by name, then producers")
	require.Empty(t, paceReconcile(t, r, c, "relay-z"))
	settleSTS(t, c, "relay-z")
	require.Empty(t, paceReconcile(t, r, c, "relay-y"))
	settleSTS(t, c, "relay-y")
	assert.Equal(t, paceMessage("a-bp"), paceReconcile(t, r, c, "b-bp"))
}

func TestPaceReleasesProducerFromRelayThatNeverFinishes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		rolling bool
	}{
		{name: "relay never starts"},
		{name: "relay never becomes Ready", rolling: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r, c := paceFixture(t, paceRelay("relay", "preview"),
				paceProducer("bp", "preview", "relay"))
			now := time.Now()
			r.Now = func() time.Time { return now }
			if tt.rolling {
				require.Empty(t, paceReconcile(t, r, c, "relay"))
				rollSTS(t, c, "relay")
			}
			require.NotEmpty(t, paceReconcile(t, r, c, "bp"))

			now = now.Add(paceMaxWait)
			assert.NotEmpty(t, paceReconcile(t, r, c, "bp"),
				"still inside the bound")
			now = now.Add(time.Second)
			assert.Empty(t, paceReconcile(t, r, c, "bp"))
			assert.False(t, templateStale(t, c, "bp"))
		})
	}
}

// A replica change moves the relay's generation but not its template, so it
// must not restart a wait the relay has nearly used up.
func TestPacePendingWaitSurvivesAReplicaChange(t *testing.T) {
	t.Parallel()
	r, c := paceFixture(t, paceRelay("relay", "preview"),
		paceProducer("bp", "preview", "relay"))
	now := time.Now()
	r.Now = func() time.Time { return now }
	require.NotEmpty(t, paceReconcile(t, r, c, "bp"))

	now = now.Add(paceMaxWait - time.Minute)
	updatePaceNode(t, c, "relay", func(dn *dingov1alpha1.DingoNode) {
		dn.Generation++
		dn.Spec.Replicas = new(int32(2))
	})
	require.NotEmpty(t, paceReconcile(t, r, c, "bp"))
	now = now.Add(2 * time.Minute)
	assert.Empty(t, paceReconcile(t, r, c, "bp"))
}

// lagSTS moves the StatefulSet's generation past the one its controller has
// observed, leaving the revisions alone.
func lagSTS(t *testing.T, c client.Client, name string) {
	t.Helper()
	sts := getSTS(t, c, name)
	sts.Generation++
	require.NoError(t, c.Update(context.Background(), sts))
	sts = getSTS(t, c, name)
	require.True(t, statefulSetRollingOut(sts))
	require.Equal(t, sts.Status.CurrentRevision, sts.Status.UpdateRevision)
}

// observeSTS reports the StatefulSet's generation as observed.
func observeSTS(t *testing.T, c client.Client, name string) {
	t.Helper()
	sts := getSTS(t, c, name)
	sts.Status.ObservedGeneration = sts.Generation
	require.NoError(t, c.Status().Update(context.Background(), sts))
}

// paceGeneration gives the StatefulSet an observed generation: a lag behind an
// unobserved one of zero is not seen.
func paceGeneration(t *testing.T, c client.Client, name string) {
	t.Helper()
	sts := getSTS(t, c, name)
	sts.Generation = 1
	require.NoError(t, c.Update(context.Background(), sts))
	observeSTS(t, c, name)
}

// The StatefulSet controller has yet to observe a replica change of a relay
// whose template is pending: the producer's wait is still the same one.
func TestPacePendingWaitSurvivesAnUnobservedReplicaChange(t *testing.T) {
	t.Parallel()
	r, c := paceFixture(t, paceRelay("relay", "preview"),
		paceProducer("bp", "preview", "relay"))
	paceGeneration(t, c, "relay")
	start := time.Now()
	now := start
	r.Now = func() time.Time { return now }
	require.NotEmpty(t, paceReconcile(t, r, c, "bp"))

	now = start.Add(30 * time.Minute)
	lagSTS(t, c, "relay")
	require.NotEmpty(t, paceReconcile(t, r, c, "bp"))

	now = start.Add(40 * time.Minute)
	observeSTS(t, c, "relay")
	require.NotEmpty(t, paceReconcile(t, r, c, "bp"))

	now = start.Add(paceMaxWait)
	assert.NotEmpty(t, paceReconcile(t, r, c, "bp"), "still inside the bound")
	now = now.Add(time.Second)
	assert.Empty(t, paceReconcile(t, r, c, "bp"))
	assert.False(t, templateStale(t, c, "bp"))
}

// A relay whose new template is applied but not yet observed is rolling.
func TestPaceProducerWaitsOnUnobservedRelayTemplate(t *testing.T) {
	t.Parallel()
	r, c := paceFixture(t, paceRelay("relay", "preview"),
		paceProducer("bp", "preview", "relay"))
	paceGeneration(t, c, "relay")
	require.Empty(t, paceReconcile(t, r, c, "relay"))
	lagSTS(t, c, "relay")

	assert.Equal(t, paceMessage("relay"), paceReconcile(t, r, c, "bp"))
	assert.True(t, templateStale(t, c, "bp"))
}

func TestPaceRelayRolloutIsANewWaitAfterItsPendingOne(t *testing.T) {
	t.Parallel()
	r, c := paceFixture(t, paceRelay("relay", "preview"),
		paceProducer("bp", "preview", "relay"))
	now := time.Now()
	r.Now = func() time.Time { return now }
	require.NotEmpty(t, paceReconcile(t, r, c, "bp"))

	now = now.Add(paceMaxWait - time.Minute)
	require.Empty(t, paceReconcile(t, r, c, "relay"))
	rollSTS(t, c, "relay")
	require.NotEmpty(t, paceReconcile(t, r, c, "bp"))
	now = now.Add(2 * time.Minute)
	assert.Equal(t, paceMessage("relay"), paceReconcile(t, r, c, "bp"),
		"time the relay spent waiting does not count against its rollout")
}

// A relay's Bark authorization is part of its template: unchanged, it holds no
// producer, and a new principal does until the relay has rolled it.
func TestPaceRelayRenderOptionsIncludeBarkTLS(t *testing.T) {
	t.Parallel()
	relay := paceRelay("relay", "preview")
	withPaceBarkTLS(relay)
	require.NoError(t, validateSpec(relay))
	r, c := paceFixture(t, relay,
		paceProducer("bp", "preview", "relay"))
	ctx := context.Background()
	ca, _ := testClientCertPair(t)
	require.NoError(t, c.Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster-ca", Namespace: paceNS},
		Data:       map[string]string{"ca.crt": string(ca)},
	}))
	addClient := func(name string) {
		require.NoError(t, c.Create(ctx, &dingov1alpha1.DingoClient{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: paceNS},
			Spec: dingov1alpha1.DingoClientSpec{
				NodeRefs:   []string{"relay"},
				CommonName: name,
				Services: []dingov1alpha1.BarkProtectedService{
					dingov1alpha1.BarkServiceDatabase,
				},
			},
		}))
	}
	addClient("backup")
	require.Empty(t, paceReconcile(t, r, c, "relay"))
	settleSTS(t, c, "relay")

	node := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(ctx,
		types.NamespacedName{Name: "relay", Namespace: paceNS}, node))
	opts, ok, err := r.relayRenderOptions(ctx, node, getSTS(t, c, "relay"))
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, opts.BarkTLS)
	assert.Contains(t, opts.BarkTLS.DatabaseCNs, "backup")

	require.Empty(t, paceReconcile(t, r, c, "bp"),
		"an applied Bark TLS template is not pending")
	require.False(t, templateStale(t, c, "bp"))
	settleSTS(t, c, "bp")

	addClient("restore")
	sts := getSTS(t, c, "bp")
	sts.Spec.Template.Annotations[staleAnnotation] = "true"
	require.NoError(t, c.Update(ctx, sts))
	assert.Equal(t, paceMessage("relay"), paceReconcile(t, r, c, "bp"))
	assert.True(t, templateStale(t, c, "bp"))
}

// A relay queued behind a stuck one has not had its chance to roll, so its
// hour must not run alongside the stuck relay's.
func TestPacePendingClockWaitsForStuckRelay(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name           string
		stuck, pending string
	}{
		{name: "stuck sorts first", stuck: "relay-a", pending: "relay-b"},
		{name: "pending sorts first", stuck: "relay-b", pending: "relay-a"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r, c := paceFixture(t, paceRelay(tt.stuck, "preview"),
				paceRelay(tt.pending, "preview"),
				paceProducer("bp", "preview", tt.stuck))
			now := time.Now()
			r.Now = func() time.Time { return now }
			rollSTS(t, c, tt.stuck)
			require.NotEmpty(t, paceReconcile(t, r, c, "bp"))

			now = now.Add(paceMaxWait + time.Second)
			assert.Equal(t, paceMessage(tt.pending),
				paceReconcile(t, r, c, "bp"),
				"the stuck relay is ignored, the queued one is not")

			now = now.Add(paceMaxWait)
			assert.NotEmpty(t, paceReconcile(t, r, c, "bp"),
				"still inside the queued relay's own bound")
			now = now.Add(time.Second)
			assert.Empty(t, paceReconcile(t, r, c, "bp"))
			assert.False(t, templateStale(t, c, "bp"))
		})
	}
}

// A relay waiting on its server certificate will roll once it is issued, so
// the producer must not go first.
func TestPaceProducerWaitsOnRelayBarkCertificate(t *testing.T) {
	t.Parallel()
	r, c := paceFixture(t, paceRelay("relay", "preview"),
		paceProducer("bp", "preview", "relay"))
	r.CertManagerCRD = true
	updatePaceNode(t, c, "relay", func(dn *dingov1alpha1.DingoNode) {
		dn.Spec.Image.Tag = resources.MinBarkTLSVersion
		dn.Spec.APIs = &dingov1alpha1.APISpec{
			Bark: 3003,
			BarkTLS: &dingov1alpha1.BarkTLSSpec{
				ClusterCA: &dingov1alpha1.BarkCASpec{
					IssuerRef: &dingov1alpha1.CertManagerIssuerRef{Name: "ca"},
				},
			},
		}
	})
	relay := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(context.Background(),
		types.NamespacedName{Name: "relay", Namespace: paceNS}, relay))
	require.NoError(t, validateSpec(relay))
	_, _, problem, err := r.resolveBarkTLS(context.Background(), relay)
	require.NoError(t, err)
	require.NotNil(t, problem)
	require.Equal(t, reasonBarkCertificatePending, problem.reason)

	assert.Equal(t, paceMessage("relay"), paceReconcile(t, r, c, "bp"))
	assert.True(t, templateStale(t, c, "bp"))
}

// A failed read of the relay's Bark TLS says nothing about its template, so it
// holds the producer, without failing its reconcile, for the usual bound.
func TestPaceProducerWaitsOnUnreadableRelayBarkTLS(t *testing.T) {
	t.Parallel()
	relay := paceRelay("relay", "preview")
	withPaceBarkTLS(relay)
	_, c := paceFixture(t, relay, paceProducer("bp", "preview", "relay"))
	failing := interceptor.NewClient(c, interceptor.Funcs{
		List: func(
			ctx context.Context,
			cl client.WithWatch,
			list client.ObjectList,
			opts ...client.ListOption,
		) error {
			if _, ok := list.(*dingov1alpha1.DingoClientList); ok {
				return apierrors.NewServiceUnavailable("later")
			}
			return cl.List(ctx, list, opts...)
		},
	})
	r := reconcilerFor(failing)
	now := time.Now()
	r.Now = func() time.Time { return now }

	assert.Equal(t, paceMessage("relay"), paceReconcile(t, r, c, "bp"))
	assert.True(t, templateStale(t, c, "bp"))

	now = now.Add(paceMaxWait + time.Second)
	assert.Empty(t, paceReconcile(t, r, c, "bp"))
	assert.False(t, templateStale(t, c, "bp"))
}

// Each relay here still has the aged template paceFixture gave it, except
// where the case says otherwise, but its own reconcile would not change it.
func TestPaceProducerIgnoresRelayWithNothingToRoll(t *testing.T) {
	t.Parallel()
	edit := func(
		mutate func(*dingov1alpha1.DingoNode),
	) func(*testing.T, *DingoNodeReconciler, client.Client) {
		return func(t *testing.T, _ *DingoNodeReconciler, c client.Client) {
			t.Helper()
			updatePaceNode(t, c, "relay", mutate)
		}
	}
	tests := []struct {
		name  string
		setup func(*testing.T, *DingoNodeReconciler, client.Client)
	}{
		{
			name: "no template change",
			setup: func(
				t *testing.T, r *DingoNodeReconciler, c client.Client,
			) {
				t.Helper()
				require.Empty(t, paceReconcile(t, r, c, "relay"))
				settleSTS(t, c, "relay")
			},
		},
		{
			name: "no template change and never Ready",
			setup: func(
				t *testing.T, r *DingoNodeReconciler, c client.Client,
			) {
				t.Helper()
				require.Empty(t, paceReconcile(t, r, c, "relay"))
				settleSTS(t, c, "relay")
				sts := getSTS(t, c, "relay")
				sts.Status.ReadyReplicas = 0
				require.NoError(t, c.Status().Update(context.Background(), sts))
			},
		},
		{
			name: "replica change only",
			setup: func(
				t *testing.T, r *DingoNodeReconciler, c client.Client,
			) {
				t.Helper()
				require.Empty(t, paceReconcile(t, r, c, "relay"))
				settleSTS(t, c, "relay")
				updatePaceNode(t, c, "relay",
					func(dn *dingov1alpha1.DingoNode) {
						dn.Generation++
						dn.Spec.Replicas = new(int32(2))
					})
			},
		},
		{
			name: "stopped",
			setup: edit(func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.Replicas = new(int32(0))
			}),
		},
		{
			name: "invalid spec",
			setup: edit(func(dn *dingov1alpha1.DingoNode) {
				// A capability version without a digest fails validateSpec.
				dn.Spec.Image.CapabilityVersion = "1"
			}),
		},
		{
			name: "missing peer snapshot",
			setup: edit(func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.Topology.PeerSnapshotRef = "missing"
			}),
		},
		{
			name: "missing Bark client CA",
			setup: edit(func(dn *dingov1alpha1.DingoNode) {
				withPaceBarkTLS(dn)
			}),
		},
		{
			name: "refused image downgrade",
			setup: func(
				t *testing.T, _ *DingoNodeReconciler, c client.Client,
			) {
				t.Helper()
				updatePaceNode(t, c, "relay",
					func(dn *dingov1alpha1.DingoNode) {
						dn.Spec.Image = digestImage("0.85.0", digestA)
					})
				dn := &dingov1alpha1.DingoNode{}
				require.NoError(t, c.Get(context.Background(),
					types.NamespacedName{Name: "relay", Namespace: paceNS}, dn))
				dn.Status.Image.HighestCapabilityVersion = "0.90.0"
				require.NoError(t, c.Status().Update(context.Background(), dn))
			},
		},
		{
			name: "selector mismatch",
			setup: func(
				t *testing.T, _ *DingoNodeReconciler, c client.Client,
			) {
				t.Helper()
				sts := getSTS(t, c, "relay")
				sts.Spec.Selector = &metav1.LabelSelector{
					MatchLabels: map[string]string{"app": "other"},
				}
				require.NoError(t, c.Update(context.Background(), sts))
			},
		},
		{
			name: "no StatefulSet",
			setup: func(
				t *testing.T, _ *DingoNodeReconciler, c client.Client,
			) {
				t.Helper()
				require.NoError(t, c.Delete(context.Background(),
					getSTS(t, c, "relay")))
			},
		},
		{
			name: "other network",
			setup: edit(func(dn *dingov1alpha1.DingoNode) {
				dn.Spec.Network = "preprod"
			}),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r, c := paceFixture(t, paceRelay("relay", "preview"),
				paceProducer("bp", "preview", "relay"))
			tt.setup(t, r, c)

			assert.Empty(t, paceReconcile(t, r, c, "bp"))
			assert.False(t, templateStale(t, c, "bp"))
		})
	}
}

// The API server refuses the relay's template, so the relay never rolls.
func TestPaceProducerIgnoresRelayTemplateTheAPIServerRefuses(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		err  error
		held bool
	}{
		{
			name: "invalid",
			err: apierrors.NewInvalid(
				appsv1.SchemeGroupVersion.WithKind("StatefulSet").GroupKind(),
				"relay", nil,
			),
		},
		{
			// Nothing shows that the relay has no update, and the wait ends.
			name: "comparison failed",
			err:  apierrors.NewServiceUnavailable("later"),
			held: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, c := paceFixture(t, paceRelay("relay", "preview"),
				paceProducer("bp", "preview", "relay"))
			refusing := interceptor.NewClient(c, interceptor.Funcs{
				Update: func(
					ctx context.Context,
					cl client.WithWatch,
					obj client.Object,
					opts ...client.UpdateOption,
				) error {
					if _, ok := obj.(*appsv1.StatefulSet); ok &&
						obj.GetName() == "relay" {
						return tt.err
					}
					return cl.Update(ctx, obj, opts...)
				},
			})

			msg := paceReconcile(t, reconcilerFor(refusing), c, "bp")
			assert.Equal(t, tt.held, msg != "")
			assert.Equal(t, tt.held, templateStale(t, c, "bp"))
		})
	}
}

// Only a real API server adds defaults to the live template, and only every
// template input together shows that the comparison renders the relay as its
// own reconcile does. A relay it got wrong would hold every producer.
func TestPaceSettledRelayDoesNotHoldProducerOnAPIServer(t *testing.T) {
	t.Parallel()
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, paceNS)
	r := reconcilerFor(c)
	r.PreStopSleep = true
	for name, data := range map[string]map[string]string{
		"bundle":   {"config.json": "{}"},
		"snapshot": {topology.PeerSnapshotFileName: "{}"},
	} {
		require.NoError(t, c.Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: paceNS},
			Data:       data,
		}))
	}
	relay := relayNode("relay", paceNS, "preview")
	relay.Spec.ConfigRef = "bundle"
	relay.Spec.Mithril.Enabled = new(false)
	relay.Spec.Persistence.Size = resource.MustParse("1Gi")
	relay.Spec.Topology.PeerSnapshotRef = "snapshot"
	relay.Spec.Topology.RelayRefs = []string{"bp"}
	withPaceBarkTLS(relay)
	ca, _ := testClientCertPair(t)
	require.NoError(t, c.Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster-ca", Namespace: paceNS},
		Data:       map[string]string{"ca.crt": string(ca)},
	}))
	// A claim an earlier operator made, whose name the StatefulSet takes.
	claim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: legacyDataVolumeName + "-relay-0", Namespace: paceNS,
			Labels: map[string]string{"cardano_network": "preview"},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{
				corev1.ReadWriteOnce,
			},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: relay.Spec.Persistence.Size,
				},
			},
		},
	}
	require.NoError(t, c.Create(ctx, claim))
	pool, keys := poolKeys(t)
	require.NoError(t, c.Create(ctx, keysSecret("keys", paceNS, keys)))
	bp := blockProducerNode("bp", paceNS, "keys", pool)
	for _, dn := range []*dingov1alpha1.DingoNode{relay, bp} {
		require.NoError(t, c.Create(ctx, dn))
	}
	// Twice: the first pass of each precedes the other's StatefulSet.
	for range 2 {
		for _, name := range []string{"relay", "bp"} {
			require.Empty(t, paceReconcile(t, r, c, name))
			markStatefulSetReady(t, c, types.NamespacedName{
				Name: name, Namespace: paceNS,
			}, "r1", "r1")
		}
	}
	image := func(name string) string {
		return getSTS(t, c, name).Spec.Template.Spec.Containers[0].Image
	}
	setTag := func(name, tag string) {
		updatePaceNode(t, c, name, func(dn *dingov1alpha1.DingoNode) {
			dn.Spec.Image.Tag = tag
		})
	}

	setTag("bp", "0.99.8")
	require.Empty(t, paceReconcile(t, r, c, "bp"),
		"a relay with no template change holds nothing")
	require.Contains(t, image("bp"), "0.99.8")
	markStatefulSetReady(t, c, client.ObjectKeyFromObject(bp), "r2", "r2")

	// A deleted bundle keeps the live checksum, so it is no change either.
	require.NoError(t, c.Delete(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "bundle", Namespace: paceNS},
	}))
	setTag("bp", "0.99.9")
	require.Empty(t, paceReconcile(t, r, c, "bp"))
	markStatefulSetReady(t, c, client.ObjectKeyFromObject(bp), "r3", "r3")

	setTag("bp", "0.104.1")
	setTag("relay", "0.104.1")
	before := getSTS(t, c, "relay").ResourceVersion
	assert.Equal(t, paceMessage("relay"), paceReconcile(t, r, c, "bp"))
	assert.Contains(t, image("bp"), "0.99.9")
	assert.Equal(t, before, getSTS(t, c, "relay").ResourceVersion,
		"the comparison must not write the relay")

	require.Empty(t, paceReconcile(t, r, c, "relay"))
	require.Contains(t, image("relay"), "0.104.1")
	markStatefulSetReady(t, c, client.ObjectKeyFromObject(relay), "r2", "r2")
	assert.Empty(t, paceReconcile(t, r, c, "bp"))
	assert.Contains(t, image("bp"), "0.104.1")
}
