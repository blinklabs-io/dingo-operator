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

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

const cloneSourceName = "synced-data"

func cloneNode(replicas int32) *dingov1alpha1.DingoNode {
	dn := storageNode()
	dn.Spec.Replicas = &replicas
	dn.Spec.Persistence.CloneFrom = &dingov1alpha1.VolumeCloneSource{
		ClaimName: cloneSourceName,
	}
	return dn
}

func cloneSource(namespace string) *corev1.PersistentVolumeClaim {
	class := "fast"
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: cloneSourceName, Namespace: namespace,
			UID: types.UID("source-" + namespace),
			Labels: map[string]string{
				"cardano_network":          "preview",
				resources.StorageModeLabel: "core",
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &class,
			VolumeName:       "source-volume",
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("30Gi"),
				},
			},
		},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase: corev1.ClaimBound,
			Capacity: corev1.ResourceList{
				corev1.ResourceStorage: resource.MustParse("30Gi"),
			},
		},
	}
}

func cloneReconciler(objs ...client.Object) (*DingoNodeReconciler, client.Client) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		panic(err)
	}
	if err := dingov1alpha1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	return reconcilerFor(c), c
}

func cloneOpts(replicas int32) resources.RenderOptions {
	return resources.RenderOptions{Replicas: replicas}
}

func getClaim(
	t *testing.T, c client.Client, name string,
) (*corev1.PersistentVolumeClaim, bool) {
	t.Helper()
	got := &corev1.PersistentVolumeClaim{}
	err := c.Get(context.Background(),
		types.NamespacedName{Name: name, Namespace: "nodes"}, got)
	if apierrors.IsNotFound(err) {
		return got, false
	}
	require.NoError(t, err)
	return got, true
}

func TestDataCloneUnsetChangesNothing(t *testing.T) {
	t.Parallel()
	dn := storageNode()
	r, c := cloneReconciler(cloneSource("nodes"))

	replicas, err := r.reconcileDataClone(context.Background(), dn, cloneOpts(2))

	require.NoError(t, err)
	assert.Equal(t, int32(2), replicas)
	claims := &corev1.PersistentVolumeClaimList{}
	require.NoError(t, c.List(context.Background(), claims))
	assert.Len(t, claims.Items, 1, "only the source exists")
	assert.Nil(t, meta.FindStatusCondition(dn.Status.Conditions, condDataClone))
}

func TestDataCloneRendersDataSourceAndIsIdempotent(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dn := cloneNode(2)
	src := cloneSource("nodes")
	r, c := cloneReconciler(src)

	for range 2 {
		replicas, err := r.reconcileDataClone(ctx, dn, cloneOpts(2))
		require.NoError(t, err)
		assert.Equal(t, int32(2), replicas)
	}

	for _, name := range []string{"dingo-data-relay-0", "dingo-data-relay-1"} {
		got, ok := getClaim(t, c, name)
		require.True(t, ok, name)
		require.NotNil(t, got.Spec.DataSource)
		assert.Equal(t, "PersistentVolumeClaim", got.Spec.DataSource.Kind)
		assert.Equal(t, cloneSourceName, got.Spec.DataSource.Name)
		assert.Nil(t, got.Spec.DataSource.APIGroup)
		require.NotNil(t, got.Spec.StorageClassName)
		assert.Equal(t, "fast", *got.Spec.StorageClassName)
		assert.Equal(t, "60Gi", got.Spec.Resources.Requests.Storage().String())
		assert.Equal(t, "preview", got.Labels["cardano_network"])
		assert.Equal(t, "core", got.Labels[resources.StorageModeLabel])
		assert.Equal(t, cloneSourceName, got.Annotations[resources.ClonedFromAnnotation])
		assert.Empty(t, got.OwnerReferences)
		assert.Empty(t, got.Spec.VolumeName)
	}
	cond := meta.FindStatusCondition(dn.Status.Conditions, condDataClone)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, "ClonePending", cond.Reason)

	for _, name := range []string{"dingo-data-relay-0", "dingo-data-relay-1"} {
		got, _ := getClaim(t, c, name)
		got.Status.Phase = corev1.ClaimBound
		require.NoError(t, c.Status().Update(ctx, got))
	}
	_, err := r.reconcileDataClone(ctx, dn, cloneOpts(2))
	require.NoError(t, err)
	cond = meta.FindStatusCondition(dn.Status.Conditions, condDataClone)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, "Cloned", cond.Reason)

	gotSrc := &corev1.PersistentVolumeClaim{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(src), gotSrc))
	assert.Equal(t, src.ResourceVersion, gotSrc.ResourceVersion, "source untouched")
}

func TestDataCloneRefusesUnusableSource(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		reason string
		dn     func(*dingov1alpha1.DingoNode)
		src    func(*corev1.PersistentVolumeClaim)
		extra  func() []client.Object
	}{
		{name: "missing", reason: "SourceNotFound",
			src: func(p *corev1.PersistentVolumeClaim) { p.Name = "other" }},
		{name: "only in another namespace", reason: "SourceNotFound",
			src: func(p *corev1.PersistentVolumeClaim) { p.Namespace = "elsewhere" }},
		{name: "not bound", reason: "SourceNotBound",
			src: func(p *corev1.PersistentVolumeClaim) { p.Status.Phase = corev1.ClaimPending }},
		{name: "other network", reason: "SourceIncompatible",
			src: func(p *corev1.PersistentVolumeClaim) { p.Labels["cardano_network"] = "mainnet" }},
		{name: "no network label", reason: "SourceIncompatible",
			src: func(p *corev1.PersistentVolumeClaim) { delete(p.Labels, "cardano_network") }},
		{name: "no format label", reason: "SourceIncompatible",
			src: func(p *corev1.PersistentVolumeClaim) { delete(p.Labels, resources.StorageModeLabel) }},
		{name: "other format", reason: "SourceIncompatible",
			src: func(p *corev1.PersistentVolumeClaim) { p.Labels[resources.StorageModeLabel] = "api" }},
		{name: "other storage class", reason: "StorageClassMismatch",
			dn: func(d *dingov1alpha1.DingoNode) { d.Spec.Persistence.StorageClass = new("slow") }},
		{name: "no storage class", reason: "StorageClassMismatch",
			src: func(p *corev1.PersistentVolumeClaim) { p.Spec.StorageClassName = nil }},
		{name: "block mode", reason: "SourceIncompatible",
			src: func(p *corev1.PersistentVolumeClaim) {
				mode := corev1.PersistentVolumeBlock
				p.Spec.VolumeMode = &mode
			}},
		{name: "larger than target", reason: "TargetTooSmall",
			src: func(p *corev1.PersistentVolumeClaim) {
				p.Status.Capacity[corev1.ResourceStorage] = resource.MustParse("100Gi")
			}},
		{name: "in use", reason: "SourceInUse",
			extra: func() []client.Object {
				return []client.Object{&corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: "user", Namespace: "nodes"},
					Spec: corev1.PodSpec{Volumes: []corev1.Volume{{
						Name: "data", VolumeSource: corev1.VolumeSource{
							PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
								ClaimName: cloneSourceName,
							},
						},
					}}},
					Status: corev1.PodStatus{Phase: corev1.PodRunning},
				}}
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dn := cloneNode(2)
			if tc.dn != nil {
				tc.dn(dn)
			}
			src := cloneSource("nodes")
			if tc.src != nil {
				tc.src(src)
			}
			objs := []client.Object{src}
			if tc.extra != nil {
				objs = append(objs, tc.extra()...)
			}
			r, c := cloneReconciler(objs...)

			replicas, err := r.reconcileDataClone(context.Background(), dn, cloneOpts(2))

			require.NoError(t, err)
			assert.Zero(t, replicas, "no pod may start on an empty claim")
			for _, name := range []string{"dingo-data-relay-0", "dingo-data-relay-1"} {
				_, ok := getClaim(t, c, name)
				assert.False(t, ok, "%s must not be created", name)
			}
			cond := meta.FindStatusCondition(dn.Status.Conditions, condDataClone)
			require.NotNil(t, cond)
			assert.Equal(t, metav1.ConditionFalse, cond.Status)
			assert.Equal(t, tc.reason, cond.Reason)
			assert.NotEmpty(t, cond.Message)
		})
	}
}

func TestDataCloneIgnoresFinishedPodsOfSource(t *testing.T) {
	t.Parallel()
	done := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "done", Namespace: "nodes"},
		Spec: corev1.PodSpec{Volumes: []corev1.Volume{{
			Name: "data", VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
					ClaimName: cloneSourceName,
				},
			},
		}}},
		Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
	}
	r, c := cloneReconciler(cloneSource("nodes"), done)

	replicas, err := r.reconcileDataClone(context.Background(), cloneNode(1), cloneOpts(1))

	require.NoError(t, err)
	assert.Equal(t, int32(1), replicas)
	_, ok := getClaim(t, c, "dingo-data-relay-0")
	assert.True(t, ok)
}

func TestDataCloneNeverOverwritesExistingTarget(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dn := cloneNode(2)
	existing := storageClaim("dingo-data-relay-0", "60Gi", "60Gi")
	src := cloneSource("nodes")
	r, c := cloneReconciler(existing, src)

	replicas, err := r.reconcileDataClone(ctx, dn, cloneOpts(2))

	require.NoError(t, err)
	assert.Equal(t, int32(2), replicas)
	got, _ := getClaim(t, c, "dingo-data-relay-0")
	assert.Nil(t, got.Spec.DataSource, "existing claim must keep its contents")
	assert.Equal(t, existing.Spec.VolumeName, got.Spec.VolumeName)
	assert.Empty(t, got.Annotations)
	assert.Equal(t, existing.ResourceVersion, got.ResourceVersion)
	cloned, ok := getClaim(t, c, "dingo-data-relay-1")
	require.True(t, ok)
	require.NotNil(t, cloned.Spec.DataSource)

	// With the source gone, the existing claim still stands and only the
	// missing ordinal is held back.
	require.NoError(t, c.Delete(ctx, cloned))
	require.NoError(t, c.Delete(ctx, src))
	replicas, err = r.reconcileDataClone(ctx, dn, cloneOpts(2))
	require.NoError(t, err)
	assert.Equal(t, int32(1), replicas)
	_, ok = getClaim(t, c, "dingo-data-relay-1")
	assert.False(t, ok)
}

func TestDataCloneDoesNotRecheckSourceOnceTargetExists(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dn := cloneNode(1)
	src := cloneSource("nodes")
	r, c := cloneReconciler(src)
	_, err := r.reconcileDataClone(ctx, dn, cloneOpts(1))
	require.NoError(t, err)

	// The source is deleted and then used by a pod: the pending clone stands.
	require.NoError(t, c.Delete(ctx, src))
	replicas, err := r.reconcileDataClone(ctx, dn, cloneOpts(1))

	require.NoError(t, err)
	assert.Equal(t, int32(1), replicas)
	cond := meta.FindStatusCondition(dn.Status.Conditions, condDataClone)
	require.NotNil(t, cond)
	assert.Equal(t, "ClonePending", cond.Reason)
}

func TestDataCloneConditionClearedWhenUnset(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dn := cloneNode(1)
	r, _ := cloneReconciler()
	_, err := r.reconcileDataClone(ctx, dn, cloneOpts(1))
	require.NoError(t, err)
	require.NotNil(t, meta.FindStatusCondition(dn.Status.Conditions, condDataClone))

	dn.Spec.Persistence.CloneFrom = nil
	_, err = r.reconcileDataClone(ctx, dn, cloneOpts(1))
	require.NoError(t, err)
	assert.Nil(t, meta.FindStatusCondition(dn.Status.Conditions, condDataClone))
}

func TestReconcileResourcesHoldsStatefulSetOnRefusedClone(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dn := cloneNode(2)
	src := cloneSource("nodes")
	src.Labels["cardano_network"] = "mainnet"
	r, c := cloneReconciler(src)

	require.NoError(t, r.reconcileResources(ctx, dn))

	sts := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), sts))
	require.NotNil(t, sts.Spec.Replicas)
	assert.Zero(t, *sts.Spec.Replicas, "an empty claim would start a full resync")
	_, ok := getClaim(t, c, "dingo-data-relay-0")
	assert.False(t, ok)
	cond := meta.FindStatusCondition(dn.Status.Conditions, condDataClone)
	require.NotNil(t, cond)
	assert.Equal(t, "SourceIncompatible", cond.Reason)
}

func TestReconcileResourcesBindsStatefulSetToClonedClaims(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dn := cloneNode(2)
	r, c := cloneReconciler(cloneSource("nodes"))

	require.NoError(t, r.reconcileResources(ctx, dn))
	require.NoError(t, r.reconcileResources(ctx, dn))

	sts := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), sts))
	assert.Equal(t, int32(2), *sts.Spec.Replicas)
	require.Len(t, sts.Spec.VolumeClaimTemplates, 1)
	assert.Equal(t, "dingo-data", sts.Spec.VolumeClaimTemplates[0].Name)
	assert.Nil(t, sts.Spec.VolumeClaimTemplates[0].Spec.DataSource,
		"the template stays plain so later ordinals never clone silently")
	for _, name := range []string{"dingo-data-relay-0", "dingo-data-relay-1"} {
		got, ok := getClaim(t, c, name)
		require.True(t, ok)
		assert.Equal(t, cloneSourceName, got.Spec.DataSource.Name)
	}
}
