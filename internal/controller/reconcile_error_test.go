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
	"crypto/rand"
	"errors"
	"testing"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/forgestatus"
	"github.com/blinklabs-io/dingo-operator/internal/onchain"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	"github.com/blinklabs-io/dingo-operator/internal/test/devnet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

var (
	errInjected        = errors.New("injected apply failure")
	errStatefulSetRead = errors.New("injected StatefulSet read failure")
)

// resourceErrorFixture is a running Auto-rotation block producer whose status
// last saw a healthy KES window, while the node now reports two periods left.
type resourceErrorFixture struct {
	*rotateFixture
	// Faults the next reconciles hit.
	rejectUpdate, failSecretRead, failAllSecretReads bool
	// failReadAfterReject fails every StatefulSet read once an update has
	// been rejected: earlier reads return before the apply is reached.
	failReadAfterReject, failStatefulSetRead bool
	// secretReads counts the Secret reads of the current reconcile.
	secretReads int
}

func newResourceErrorFixture(t *testing.T) *resourceErrorFixture {
	t.Helper()
	f := &resourceErrorFixture{rotateFixture: newRotateFixture(t)}
	secret := f.secret(t)
	secret.ResourceVersion = ""
	// The rotate fixture drives autoRotate alone; a whole Reconcile also
	// needs a spec that validates and the CRD's KES defaults.
	f.dn.Spec.Topology.RelayRefs = []string{"relay"}
	bp := f.dn.Spec.BlockProducer
	bp.SlotsPerKESPeriod, bp.MaxKESEvolutions = 129600, 62
	bp.Rotation.ColdSigner = dingov1alpha1.ColdSignerSpec{
		Type:          dingov1alpha1.ColdSignerBursa,
		Endpoint:      "https://bursa.invalid",
		MTLSSecretRef: "signer-mtls",
		ColdKeyHash:   bp.PoolID,
	}
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, dingov1alpha1.AddToScheme(scheme))
	base := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(secret, f.dn).
		WithStatusSubresource(f.dn, &appsv1.StatefulSet{}).Build()
	c := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(
			ctx context.Context,
			cl client.WithWatch,
			key client.ObjectKey,
			obj client.Object,
			opts ...client.GetOption,
		) error {
			if _, ok := obj.(*corev1.Secret); ok {
				f.secretReads++
				// The first read is the duplicate-forger check, which
				// returns before any resource is applied.
				if f.failAllSecretReads ||
					f.failSecretRead && f.secretReads > 1 {
					return errInjected
				}
			}
			if _, ok := obj.(*appsv1.StatefulSet); ok && f.failStatefulSetRead {
				return errStatefulSetRead
			}
			return cl.Get(ctx, key, obj, opts...)
		},
		Update: func(
			ctx context.Context,
			cl client.WithWatch,
			obj client.Object,
			opts ...client.UpdateOption,
		) error {
			if _, ok := obj.(*appsv1.StatefulSet); ok && f.rejectUpdate {
				f.failStatefulSetRead = f.failReadAfterReject
				return errInjected
			}
			return cl.Update(ctx, obj, opts...)
		},
	})
	f.c, f.r.Client, f.r.APIReader, f.r.Scheme = c, c, c, scheme
	f.r.OnChain = &stubOnChain{
		counter: onchain.Counter{Value: 3, Found: true},
	}

	f.report(50)
	require.NoError(t, f.reconcile())
	require.Zero(t, f.issuer.calls)

	sts := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(
		context.Background(), client.ObjectKeyFromObject(f.dn), sts,
	))
	sts.Status = appsv1.StatefulSetStatus{
		ObservedGeneration: sts.Generation,
		Replicas:           1,
		ReadyReplicas:      1,
		CurrentRevision:    "a",
		UpdateRevision:     "a",
	}
	require.NoError(t, c.Status().Update(context.Background(), sts))
	// Drift, so the next apply has an update to make.
	sts.Labels = nil
	require.NoError(t, c.Update(context.Background(), sts))

	f.report(2)
	return f
}

// report makes the node report remaining KES periods.
func (f *resourceErrorFixture) report(remaining int64) {
	f.r.ForgeStatus = &statusFetcher{st: &forgestatus.Status{
		HasKESData:            true,
		CurrentKESPeriod:      160,
		OpCertStartKESPeriod:  100,
		OpCertExpiryKESPeriod: 160 + remaining,
		RemainingKESPeriods:   remaining,
	}}
}

func (f *resourceErrorFixture) reconcile() error {
	f.secretReads, f.failStatefulSetRead = 0, false
	_, err := f.r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: client.ObjectKeyFromObject(f.dn),
	})
	return err
}

func (f *resourceErrorFixture) node(t *testing.T) *dingov1alpha1.DingoNode {
	t.Helper()
	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, f.c.Get(
		context.Background(), client.ObjectKeyFromObject(f.dn), got,
	))
	return got
}

// assertObserved checks that a failed apply is reported and that the running
// node was still observed.
func assertObserved(t *testing.T, got *dingov1alpha1.DingoNode) {
	t.Helper()
	degraded := meta.FindStatusCondition(got.Status.Conditions, condDegraded)
	require.NotNil(t, degraded)
	assert.Equal(t, metav1.ConditionTrue, degraded.Status)
	assert.Equal(t, "ReconcileFailed", degraded.Reason)
	assert.Contains(t, degraded.Message, errInjected.Error())
	assert.Equal(t, "Degraded", got.Status.Phase)
	// Ready follows the StatefulSet, which the failure did not touch.
	assert.True(t, meta.IsStatusConditionTrue(got.Status.Conditions, condReady))
	assert.Equal(t, int64(2), got.Status.KES.RemainingPeriods)
	assert.True(t, meta.IsStatusConditionTrue(
		got.Status.Conditions, condRotationDue,
	))
}

func TestReconcileRejectedUpdateKeepsObservingAndRotating(t *testing.T) {
	t.Parallel()
	f := newResourceErrorFixture(t)
	f.rejectUpdate = true

	require.ErrorIs(t, f.reconcile(), errInjected)

	got := f.node(t)
	assertObserved(t, got)
	assert.Equal(t, 1, f.issuer.calls, "Auto rotation must still run")
	state, err := validateKeysSecret(f.secret(t), f.dn)
	require.NoError(t, err)
	assert.Equal(t, int64(4), state.Counter)

	// A retry of the same failure is not a new transition, and the staged
	// bundle is not issued again.
	since := metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
	meta.FindStatusCondition(
		got.Status.Conditions, condDegraded,
	).LastTransitionTime = since
	require.NoError(t, f.c.Status().Update(context.Background(), got))

	require.ErrorIs(t, f.reconcile(), errInjected)

	got = f.node(t)
	assertObserved(t, got)
	assert.Equal(t, 1, f.issuer.calls)
	degraded := meta.FindStatusCondition(got.Status.Conditions, condDegraded)
	assert.True(
		t, since.Equal(&degraded.LastTransitionTime),
		"transition time moved to %s", degraded.LastTransitionTime,
	)

	f.rejectUpdate = false
	require.NoError(t, f.reconcile())
	assert.Nil(t, meta.FindStatusCondition(
		f.node(t).Status.Conditions, condDegraded,
	))
}

func TestReconcileUnreadableKeysSecretKeepsObserving(t *testing.T) {
	t.Parallel()
	f := newResourceErrorFixture(t)
	f.failSecretRead = true

	require.ErrorIs(t, f.reconcile(), errInjected)

	got := f.node(t)
	assertObserved(t, got)
	assert.Zero(t, f.issuer.calls)
}

// A bundle whose roll the API server refuses never reached the pod, so the
// rolled counter must not claim it did.
func TestReconcileRejectedUpdateDropsRolloutBookkeeping(t *testing.T) {
	t.Parallel()
	f := newResourceErrorFixture(t)
	dn := f.node(t)
	dn.Spec.BlockProducer.Rotation.ReloadInPlace = true
	require.NoError(t, f.c.Update(context.Background(), dn))
	data, err := f.keys.SecretData(4, 160)
	require.NoError(t, err)
	fresh, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	freshData, err := fresh.SecretData(4, 160)
	require.NoError(t, err)
	data[keyFileVRF] = freshData[keyFileVRF]
	secret := f.secret(t)
	secret.Data = data
	require.NoError(t, f.c.Update(context.Background(), secret))
	before := f.node(t).Status.OpCert
	f.rejectUpdate = true

	require.ErrorIs(t, f.reconcile(), errInjected)

	after := f.node(t).Status.OpCert
	require.Equal(t, int64(4), after.OnDiskCounter, "bundle was accepted")
	assert.Equal(t, before.RolledCounter, after.RolledCounter)
	assert.Equal(t, before.InPlaceReload, after.InPlaceReload)
}

// With no Secret readable the duplicate-forger check cannot run, so the node is
// observed but not rotated.
func TestReconcileFailedHolderCheckKeepsObserving(t *testing.T) {
	t.Parallel()
	f := newResourceErrorFixture(t)
	f.failAllSecretReads = true

	require.ErrorIs(t, f.reconcile(), errInjected)
	// autoRotate would read the keys Secret again.
	assert.Equal(t, 1, f.secretReads)
	assert.Zero(t, f.issuer.calls)

	got := f.node(t)
	degraded := meta.FindStatusCondition(got.Status.Conditions, condDegraded)
	require.NotNil(t, degraded)
	assert.Equal(t, metav1.ConditionTrue, degraded.Status)
	assert.Equal(t, "ReconcileFailed", degraded.Reason)
	assert.Contains(t, degraded.Message, errInjected.Error())
	assert.Equal(t, "Degraded", got.Status.Phase)
	assert.Equal(t, int64(2), got.Status.KES.RemainingPeriods)
	assert.True(t, meta.IsStatusConditionTrue(
		got.Status.Conditions, condRotationDue,
	))

	since := metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
	degraded.LastTransitionTime = since
	require.NoError(t, f.c.Status().Update(context.Background(), got))

	require.ErrorIs(t, f.reconcile(), errInjected)

	degraded = meta.FindStatusCondition(
		f.node(t).Status.Conditions, condDegraded,
	)
	require.NotNil(t, degraded)
	assert.True(
		t, since.Equal(&degraded.LastTransitionTime),
		"transition time moved to %s", degraded.LastTransitionTime,
	)

	f.failAllSecretReads = false
	require.NoError(t, f.reconcile())
	assert.Nil(t, meta.FindStatusCondition(
		f.node(t).Status.Conditions, condDegraded,
	))
}

// An in-place reload is approved before the apply that fails, so the node can
// load it anyway. The pending record must survive, or the next good pass rolls
// the pod.
func TestReconcileRejectedUpdateKeepsPendingReload(t *testing.T) {
	t.Parallel()
	f := newResourceErrorFixture(t)
	ctx := context.Background()
	dn := f.node(t)
	dn.Spec.BlockProducer.Rotation.ReloadInPlace = true
	require.NoError(t, f.c.Update(ctx, dn))
	report := func(counter int64) {
		f.report(50)
		st := f.r.ForgeStatus.(*statusFetcher).st
		st.OpCertCounter, st.HasOpCertCounter = counter, true
	}
	statefulSet := func() *appsv1.StatefulSet {
		sts := &appsv1.StatefulSet{}
		require.NoError(t, f.c.Get(ctx, client.ObjectKeyFromObject(dn), sts))
		return sts
	}
	report(3)
	require.NoError(t, f.reconcile())
	live := statefulSet().Spec.Template.Annotations
	require.NotEmpty(t, live[resources.KeysStaticChecksumAnnotation])

	data, err := f.keys.SecretData(4, 160)
	require.NoError(t, err)
	secret := f.secret(t)
	secret.Data = data
	require.NoError(t, f.c.Update(ctx, secret))
	// Drift, so the apply has an update to make.
	sts := statefulSet()
	sts.Labels = nil
	require.NoError(t, f.c.Update(ctx, sts))
	f.rejectUpdate = true

	require.ErrorIs(t, f.reconcile(), errInjected)
	pending := f.node(t).Status.OpCert.InPlaceReload
	require.NotNil(t, pending)
	require.Equal(t, int64(4), pending.Counter)

	report(4)
	require.ErrorIs(t, f.reconcile(), errInjected)

	f.rejectUpdate = false
	require.NoError(t, f.reconcile())
	assert.Equal(
		t,
		live[resources.KeysChecksumAnnotation],
		statefulSet().Spec.Template.Annotations[resources.KeysChecksumAnnotation],
		"pod rolled",
	)
	pending = f.node(t).Status.OpCert.InPlaceReload
	require.NotNil(t, pending)
	assert.True(t, pending.Applied)
}

// Ready must follow the StatefulSet even when the duplicate-forger check
// cannot run.
func TestReconcileFailedHolderCheckRefreshesReady(t *testing.T) {
	t.Parallel()
	tests := map[string]func(
		context.Context, client.Client, *appsv1.StatefulSet,
	) error{
		"StatefulSet missing": func(
			ctx context.Context, c client.Client, sts *appsv1.StatefulSet,
		) error {
			return c.Delete(ctx, sts)
		},
		"StatefulSet unready": func(
			ctx context.Context, c client.Client, sts *appsv1.StatefulSet,
		) error {
			sts.Status.ReadyReplicas = 0
			return c.Status().Update(ctx, sts)
		},
	}
	for name, breakWorkload := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newResourceErrorFixture(t)
			ctx := context.Background()
			f.report(50)
			require.NoError(t, f.reconcile())
			require.True(t, meta.IsStatusConditionTrue(
				f.node(t).Status.Conditions, condReady,
			))
			sts := &appsv1.StatefulSet{}
			require.NoError(t, f.c.Get(
				ctx, client.ObjectKeyFromObject(f.dn), sts,
			))
			require.NoError(t, breakWorkload(ctx, f.c, sts))
			f.report(2)
			f.failAllSecretReads = true

			require.ErrorIs(t, f.reconcile(), errInjected)

			// autoRotate would read the keys Secret again.
			assert.Equal(t, 1, f.secretReads)
			assert.Zero(t, f.issuer.calls)
			got := f.node(t)
			assert.True(t, meta.IsStatusConditionFalse(
				got.Status.Conditions, condReady,
			))
			degraded := meta.FindStatusCondition(
				got.Status.Conditions, condDegraded,
			)
			require.NotNil(t, degraded)
			assert.Equal(t, "ReconcileFailed", degraded.Reason)
			assert.Equal(t, "Degraded", got.Status.Phase)
			assert.Equal(t, int64(2), got.Status.KES.RemainingPeriods)
		})
	}
}

// A StatefulSet that cannot be read must not hide the failed apply.
func TestReconcileRejectedUpdateReportsWithoutStatefulSet(t *testing.T) {
	t.Parallel()
	f := newResourceErrorFixture(t)
	f.rejectUpdate, f.failReadAfterReject = true, true

	err := f.reconcile()
	require.ErrorIs(t, err, errInjected)
	require.ErrorIs(t, err, errStatefulSetRead)

	assert.Zero(t, f.issuer.calls)
	got := f.node(t)
	degraded := meta.FindStatusCondition(got.Status.Conditions, condDegraded)
	require.NotNil(t, degraded)
	assert.Equal(t, metav1.ConditionTrue, degraded.Status)
	assert.Equal(t, "ReconcileFailed", degraded.Reason)
	assert.Contains(t, degraded.Message, errInjected.Error())
	assert.Equal(t, "Degraded", got.Status.Phase)
	assert.Equal(t, int64(2), got.Status.KES.RemainingPeriods)
}
