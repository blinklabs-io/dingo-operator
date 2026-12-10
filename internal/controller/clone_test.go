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
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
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

func cloneReconciler(
	objs ...client.Object,
) (*DingoNodeReconciler, client.Client) {
	c := cloneClientBuilder(objs...).Build()
	return reconcilerFor(c), c
}

// cloneClientBuilder is a fake client that serves the Event field selectors
// the API server supports and the clone code uses.
func cloneClientBuilder(objs ...client.Object) *fake.ClientBuilder {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		panic(err)
	}
	if err := dingov1alpha1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithIndex(&corev1.Event{}, "reason", func(o client.Object) []string {
			return []string{o.(*corev1.Event).Reason}
		}).
		WithIndex(&corev1.Event{}, "involvedObject.kind",
			func(o client.Object) []string {
				return []string{o.(*corev1.Event).InvolvedObject.Kind}
			})
}

const cloneDriver = "csi.example.com"

func cloneClass() *storagev1.StorageClass {
	return &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "fast"},
		Provisioner: cloneDriver,
	}
}

func cloneVolume() *corev1.PersistentVolume {
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "source-volume"},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					Driver: cloneDriver, VolumeHandle: "vol-1",
				},
			},
			NodeAffinity: &corev1.VolumeNodeAffinity{
				Required: &corev1.NodeSelector{
					NodeSelectorTerms: []corev1.NodeSelectorTerm{{
						MatchExpressions: []corev1.NodeSelectorRequirement{{
							Key:      "topology.kubernetes.io/zone",
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"zone-a"},
						}},
					}},
				},
			},
		},
	}
}

// cloneStack is the source's storage class and volume, as a CSI driver that
// provisioned it leaves them.
func cloneStack() []client.Object {
	return []client.Object{cloneClass(), cloneVolume()}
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
	r, c := cloneReconciler(append(cloneStack(), cloneSource("nodes"))...)

	replicas, err := r.reconcileDataClone(
		context.Background(),
		dn,
		cloneOpts(2),
	)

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
	r, c := cloneReconciler(append(cloneStack(), src)...)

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
		assert.Equal(
			t,
			cloneSourceName,
			got.Annotations[resources.ClonedFromAnnotation],
		)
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
	assert.Equal(
		t,
		src.ResourceVersion,
		gotSrc.ResourceVersion,
		"source untouched",
	)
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
		{
			name: "missing", reason: "SourceNotFound",
			src: func(p *corev1.PersistentVolumeClaim) { p.Name = "other" },
		},
		{
			name: "only in another namespace", reason: "SourceNotFound",
			src: func(p *corev1.PersistentVolumeClaim) { p.Namespace = "elsewhere" },
		},
		{
			name: "not bound", reason: "SourceNotBound",
			src: func(p *corev1.PersistentVolumeClaim) { p.Status.Phase = corev1.ClaimPending },
		},
		{
			name: "other network", reason: "SourceIncompatible",
			src: func(p *corev1.PersistentVolumeClaim) { p.Labels["cardano_network"] = "mainnet" },
		},
		{
			name: "no network label", reason: "SourceIncompatible",
			src: func(p *corev1.PersistentVolumeClaim) { delete(p.Labels, "cardano_network") },
		},
		{
			name: "no format label", reason: "SourceIncompatible",
			src: func(p *corev1.PersistentVolumeClaim) { delete(p.Labels, resources.StorageModeLabel) },
		},
		{
			name: "other format", reason: "SourceIncompatible",
			src: func(p *corev1.PersistentVolumeClaim) { p.Labels[resources.StorageModeLabel] = "api" },
		},
		{
			name: "other storage class", reason: "StorageClassMismatch",
			dn: func(d *dingov1alpha1.DingoNode) { d.Spec.Persistence.StorageClass = new("slow") },
		},
		{
			name: "no storage class", reason: "StorageClassMismatch",
			src: func(p *corev1.PersistentVolumeClaim) { p.Spec.StorageClassName = nil },
		},
		{
			name: "block mode", reason: "SourceIncompatible",
			src: func(p *corev1.PersistentVolumeClaim) {
				mode := corev1.PersistentVolumeBlock
				p.Spec.VolumeMode = &mode
			},
		},
		{
			name: "larger than target", reason: "TargetTooSmall",
			src: func(p *corev1.PersistentVolumeClaim) {
				p.Status.Capacity[corev1.ResourceStorage] = resource.MustParse("100Gi")
			},
		},
		{
			name: "in use", reason: "SourceInUse",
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
			},
		},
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
			objs := append(cloneStack(), src)
			if tc.extra != nil {
				objs = append(objs, tc.extra()...)
			}
			r, c := cloneReconciler(objs...)

			replicas, err := r.reconcileDataClone(
				context.Background(),
				dn,
				cloneOpts(2),
			)

			require.NoError(t, err)
			assert.Zero(t, replicas, "no pod may start on an empty claim")
			for _, name := range []string{"dingo-data-relay-0", "dingo-data-relay-1"} {
				_, ok := getClaim(t, c, name)
				assert.False(t, ok, "%s must not be created", name)
			}
			cond := meta.FindStatusCondition(
				dn.Status.Conditions,
				condDataClone,
			)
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
	r, c := cloneReconciler(append(cloneStack(), cloneSource("nodes"), done)...)

	replicas, err := r.reconcileDataClone(
		context.Background(),
		cloneNode(1),
		cloneOpts(1),
	)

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
	r, c := cloneReconciler(append(cloneStack(), existing, src)...)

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
	r, c := cloneReconciler(append(cloneStack(), src)...)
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
	require.NotNil(
		t,
		meta.FindStatusCondition(dn.Status.Conditions, condDataClone),
	)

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
	r, c := cloneReconciler(append(cloneStack(), src)...)

	require.NoError(t, r.reconcileResources(ctx, dn))

	sts := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), sts))
	require.NotNil(t, sts.Spec.Replicas)
	assert.Zero(
		t,
		*sts.Spec.Replicas,
		"an empty claim would start a full resync",
	)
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
	r, c := cloneReconciler(append(cloneStack(), cloneSource("nodes"))...)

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

func TestDataCloneRefusesUnsupportedStorage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		reason string
		dn     func(*dingov1alpha1.DingoNode)
		class  func(*storagev1.StorageClass)
		volume func(*corev1.PersistentVolume)
		drop   string
	}{
		{
			name: "provisioner is not a CSI driver", reason: "CloningUnsupported",
			volume: func(pv *corev1.PersistentVolume) {
				// What rancher local-path leaves behind: a host path volume.
				pv.Spec.PersistentVolumeSource = corev1.PersistentVolumeSource{
					HostPath: &corev1.HostPathVolumeSource{Path: "/opt/local-path"},
				}
			},
		},
		{
			name: "volume made by another driver", reason: "CloningUnsupported",
			class: func(sc *storagev1.StorageClass) { sc.Provisioner = "rancher.io/local-path" },
		},
		{name: "storage class gone", reason: "StorageClassNotFound", drop: "class"},
		{name: "source volume gone", reason: "SourceVolumeNotFound", drop: "volume"},
		{
			name: "node selector excludes the source zone", reason: "ZoneMismatch",
			dn: func(d *dingov1alpha1.DingoNode) {
				d.Spec.NodeSelector = map[string]string{"topology.kubernetes.io/zone": "zone-b"}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dn := cloneNode(2)
			if tc.dn != nil {
				tc.dn(dn)
			}
			sc, pv := cloneClass(), cloneVolume()
			if tc.class != nil {
				tc.class(sc)
			}
			if tc.volume != nil {
				tc.volume(pv)
			}
			objs := []client.Object{cloneSource("nodes")}
			if tc.drop != "class" {
				objs = append(objs, sc)
			}
			if tc.drop != "volume" {
				objs = append(objs, pv)
			}
			r, c := cloneReconciler(objs...)

			replicas, err := r.reconcileDataClone(
				context.Background(),
				dn,
				cloneOpts(2),
			)

			require.NoError(t, err)
			assert.Zero(t, replicas, "no pod may start on an empty claim")
			for _, name := range []string{"dingo-data-relay-0", "dingo-data-relay-1"} {
				_, ok := getClaim(t, c, name)
				assert.False(t, ok, "%s must not be created", name)
			}
			cond := meta.FindStatusCondition(
				dn.Status.Conditions,
				condDataClone,
			)
			require.NotNil(t, cond)
			assert.Equal(t, metav1.ConditionFalse, cond.Status)
			assert.Equal(t, tc.reason, cond.Reason)
			assert.NotEmpty(t, cond.Message)
		})
	}
}

func TestDataCloneAcceptsNodeSelectorInSourceZone(t *testing.T) {
	t.Parallel()
	dn := cloneNode(1)
	dn.Spec.NodeSelector = map[string]string{
		"topology.kubernetes.io/zone": "zone-a", "disk": "ssd",
	}
	r, c := cloneReconciler(append(cloneStack(), cloneSource("nodes"))...)

	replicas, err := r.reconcileDataClone(
		context.Background(),
		dn,
		cloneOpts(1),
	)

	require.NoError(t, err)
	assert.Equal(t, int32(1), replicas)
	_, ok := getClaim(t, c, "dingo-data-relay-0")
	assert.True(t, ok)
}

func provisioningEvent(claim, reason, message string) *corev1.Event {
	return &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{
			Name:      claim + "." + reason,
			Namespace: "nodes",
		},
		InvolvedObject: corev1.ObjectReference{
			Kind: "PersistentVolumeClaim", Name: claim, Namespace: "nodes",
		},
		Reason: reason, Message: message, Type: corev1.EventTypeWarning,
	}
}

func TestDataClonePendingClaimReportsProvisioningFailure(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dn := cloneNode(2)
	r, c := cloneReconciler(append(cloneStack(), cloneSource("nodes"))...)
	_, err := r.reconcileDataClone(ctx, dn, cloneOpts(2))
	require.NoError(t, err)
	cond := meta.FindStatusCondition(dn.Status.Conditions, condDataClone)
	require.NotNil(t, cond)
	require.Equal(t, "ClonePending", cond.Reason)

	// Another claim's failure and an unrelated event on this one say nothing.
	require.NoError(
		t,
		c.Create(
			ctx,
			provisioningEvent("other", "ProvisioningFailed", "unrelated"),
		),
	)
	require.NoError(
		t,
		c.Create(
			ctx,
			provisioningEvent("dingo-data-relay-1", "Provisioning", "started"),
		),
	)
	replicas, err := r.reconcileDataClone(ctx, dn, cloneOpts(2))
	require.NoError(t, err)
	assert.Equal(t, int32(2), replicas)
	cond = meta.FindStatusCondition(dn.Status.Conditions, condDataClone)
	assert.Equal(t, "ClonePending", cond.Reason)

	require.NoError(t, c.Create(ctx, provisioningEvent("dingo-data-relay-1",
		"ProvisioningFailed", "source and clone must be in the same zone")))
	replicas, err = r.reconcileDataClone(ctx, dn, cloneOpts(2))

	require.NoError(t, err)
	assert.Equal(
		t,
		int32(2),
		replicas,
		"the claim exists and is never replaced",
	)
	cond = meta.FindStatusCondition(dn.Status.Conditions, condDataClone)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, "CloneProvisioningFailed", cond.Reason)
	assert.Contains(t, cond.Message, "dingo-data-relay-1")
	assert.Contains(
		t,
		cond.Message,
		"source and clone must be in the same zone",
	)

	// Once the claim binds the old failure no longer counts.
	for _, name := range []string{"dingo-data-relay-0", "dingo-data-relay-1"} {
		got, _ := getClaim(t, c, name)
		got.Status.Phase = corev1.ClaimBound
		require.NoError(t, c.Status().Update(ctx, got))
	}
	_, err = r.reconcileDataClone(ctx, dn, cloneOpts(2))
	require.NoError(t, err)
	cond = meta.FindStatusCondition(dn.Status.Conditions, condDataClone)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, "Cloned", cond.Reason)
}

// A StatefulSet starts its lower ordinals first, so a source that is one of the
// node's own data claims would be mounted again before its clone is taken.
func TestDataCloneRefusesOwnDataClaim(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		source   string
		replicas int32
		reason   string
	}{
		{
			name: "ordinal zero", source: "dingo-data-relay-0",
			replicas: 1, reason: "SourceIsOwnClaim",
		},
		{
			name: "retained ordinal", source: "dingo-data-relay-3",
			replicas: 0, reason: "SourceIsOwnClaim",
		},
		{
			name: "claim of another node", source: "dingo-data-relay-a-0",
			replicas: 2, reason: "ClonePending",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dn := cloneNode(2)
			dn.Spec.Persistence.CloneFrom.ClaimName = tc.source
			src := cloneSource("nodes")
			src.Name = tc.source
			r, c := cloneReconciler(append(cloneStack(), src)...)

			replicas, err := r.reconcileDataClone(
				context.Background(),
				dn,
				cloneOpts(2),
			)

			require.NoError(t, err)
			assert.Equal(t, tc.replicas, replicas)
			_, created := getClaim(t, c, "dingo-data-relay-1")
			assert.Equal(t, tc.reason == "ClonePending", created)
			cond := meta.FindStatusCondition(
				dn.Status.Conditions,
				condDataClone,
			)
			require.NotNil(t, cond)
			assert.Equal(t, tc.reason, cond.Reason)
		})
	}
}

// A cloned claim whose volume is gone is not waiting to bind: it never will.
func TestDataCloneReportsLostClonedClaim(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dn := cloneNode(1)
	r, c := cloneReconciler(append(cloneStack(), cloneSource("nodes"))...)
	_, err := r.reconcileDataClone(ctx, dn, cloneOpts(1))
	require.NoError(t, err)
	got, ok := getClaim(t, c, "dingo-data-relay-0")
	require.True(t, ok)
	got.Status.Phase = corev1.ClaimLost
	require.NoError(t, c.Status().Update(ctx, got))

	replicas, err := r.reconcileDataClone(ctx, dn, cloneOpts(1))

	require.NoError(t, err)
	assert.Equal(
		t,
		int32(1),
		replicas,
		"the claim exists and is never replaced",
	)
	_, ok = getClaim(t, c, "dingo-data-relay-0")
	assert.True(t, ok, "a lost claim is reported, not deleted")
	cond := meta.FindStatusCondition(dn.Status.Conditions, condDataClone)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, "CloneLost", cond.Reason)
	assert.Contains(t, cond.Message, "dingo-data-relay-0")
}

// With no replicas no claim is missing, so the source is never checked and
// nothing is cloned; the condition must not claim a clone succeeded.
func TestDataCloneZeroReplicasReportsNotChecked(t *testing.T) {
	t.Parallel()
	dn := cloneNode(0)
	r, _ := cloneReconciler()

	replicas, err := r.reconcileDataClone(
		context.Background(),
		dn,
		cloneOpts(0),
	)

	require.NoError(t, err)
	assert.Zero(t, replicas)
	cond := meta.FindStatusCondition(dn.Status.Conditions, condDataClone)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionUnknown, cond.Status)
	assert.Equal(t, "NoReplicas", cond.Reason)
}

func TestNodeSelectorReachesVolume(t *testing.T) {
	t.Parallel()
	const zone = "topology.kubernetes.io/zone"
	req := func(
		key string, op corev1.NodeSelectorOperator, values ...string,
	) corev1.NodeSelectorRequirement {
		return corev1.NodeSelectorRequirement{
			Key: key, Operator: op, Values: values,
		}
	}
	term := func(
		reqs ...corev1.NodeSelectorRequirement,
	) corev1.NodeSelectorTerm {
		return corev1.NodeSelectorTerm{MatchExpressions: reqs}
	}
	selector := map[string]string{zone: "zone-a"}
	for _, tc := range []struct {
		name  string
		terms []corev1.NodeSelectorTerm
		want  bool
	}{
		{
			name:  "In names the zone",
			terms: []corev1.NodeSelectorTerm{term(req(zone, "In", "zone-a"))},
			want:  true,
		},
		{
			name:  "In names another zone",
			terms: []corev1.NodeSelectorTerm{term(req(zone, "In", "zone-b"))},
		},
		{
			name:  "NotIn names the zone",
			terms: []corev1.NodeSelectorTerm{term(req(zone, "NotIn", "zone-a"))},
		},
		{
			name: "NotIn names another zone",
			terms: []corev1.NodeSelectorTerm{
				term(req(zone, "NotIn", "zone-b")),
			},
			want: true,
		},
		{
			name:  "Exists on the fixed key",
			terms: []corev1.NodeSelectorTerm{term(req(zone, "Exists"))},
			want:  true,
		},
		{
			name:  "DoesNotExist on the fixed key",
			terms: []corev1.NodeSelectorTerm{term(req(zone, "DoesNotExist"))},
		},
		{
			name: "DoesNotExist on a key left free",
			terms: []corev1.NodeSelectorTerm{
				term(req("disk", "DoesNotExist")),
			},
			want: true,
		},
		{
			name:  "In on a key left free",
			terms: []corev1.NodeSelectorTerm{term(req("disk", "In", "ssd"))},
			want:  true,
		},
		{
			name:  "Gt is left to the scheduler",
			terms: []corev1.NodeSelectorTerm{term(req(zone, "Gt", "1"))},
			want:  true,
		},
		{
			name: "one of two terms reachable",
			terms: []corev1.NodeSelectorTerm{
				term(req(zone, "NotIn", "zone-a")),
				term(req(zone, "In", "zone-a")),
			},
			want: true,
		},
		{
			name: "every term excluded",
			terms: []corev1.NodeSelectorTerm{
				term(req(zone, "NotIn", "zone-a")),
				term(req(zone, "In", "zone-b")),
			},
		},
		{
			name: "a later requirement of a term excludes it",
			terms: []corev1.NodeSelectorTerm{term(
				req(zone, "Exists"), req(zone, "DoesNotExist"),
			)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pv := cloneVolume()
			pv.Spec.NodeAffinity.Required.NodeSelectorTerms = tc.terms
			assert.Equal(t, tc.want, nodeSelectorReachesVolume(selector, pv))
		})
	}
}

// Pending cloned claims are checked for provisioning failures with one Event
// list per reconcile, narrowed by the API server, not one unfiltered list of
// the namespace per claim.
func TestDataCloneListsEventsOncePerReconcile(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var lists []*client.ListOptions
	c := cloneClientBuilder(append(cloneStack(), cloneSource("nodes"))...).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(
				ctx context.Context,
				c client.WithWatch,
				list client.ObjectList,
				opts ...client.ListOption,
			) error {
				if _, ok := list.(*corev1.EventList); ok {
					lo := &client.ListOptions{}
					lo.ApplyOptions(opts)
					lists = append(lists, lo)
				}
				return c.List(ctx, list, opts...)
			},
		}).Build()
	r := reconcilerFor(c)
	dn := cloneNode(2)
	_, err := r.reconcileDataClone(ctx, dn, cloneOpts(2))
	require.NoError(t, err)
	lists = nil

	_, err = r.reconcileDataClone(ctx, dn, cloneOpts(2))

	require.NoError(t, err)
	require.Len(t, lists, 1, "two pending claims, one Event list")
	assert.Equal(t, "nodes", lists[0].Namespace)
	require.NotNil(t, lists[0].FieldSelector)
	assert.False(t, lists[0].FieldSelector.Empty())
}

// The Event field selector is evaluated by a real API server: one it rejected
// would leave every provisioning failure reported as ClonePending.
func TestCloneProvisioningFailureFromAPIServer(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "clone-events")
	claim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: "dingo-data-relay-0", Namespace: "clone-events",
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{
				corev1.ReadWriteOnce,
			},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				},
			},
		},
	}
	require.NoError(t, c.Create(ctx, claim))
	event := func(name, kind, object, reason, message string) *corev1.Event {
		return &corev1.Event{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "clone-events",
			},
			InvolvedObject: corev1.ObjectReference{
				Kind: kind, Name: object, Namespace: "clone-events",
				UID: claim.UID,
			},
			Reason: reason, Message: message, Type: corev1.EventTypeWarning,
		}
	}
	for _, e := range []*corev1.Event{
		event("a", "PersistentVolumeClaim", claim.Name, "Provisioning", "started"),
		event("b", "Pod", claim.Name, "ProvisioningFailed", "a pod"),
		event("c", "PersistentVolumeClaim", claim.Name, "ProvisioningFailed",
			"clone source is in another zone"),
	} {
		require.NoError(t, c.Create(ctx, e))
	}
	r := reconcilerFor(c)

	got := r.cloneProvisioningFailure(
		ctx, "clone-events", []*corev1.PersistentVolumeClaim{claim},
	)

	assert.Contains(t, got, claim.Name)
	assert.Contains(t, got, "clone source is in another zone")
}
