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
	"testing"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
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
