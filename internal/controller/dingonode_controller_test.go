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
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/forgestatus"
	"github.com/blinklabs-io/dingo-operator/internal/onchain"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	"github.com/blinklabs-io/dingo-operator/internal/test/devnet"
	"github.com/blinklabs-io/dingo-operator/internal/topology"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

type fakeForgeStatusFetcher struct {
	err error
}

func (f fakeForgeStatusFetcher) Fetch(
	context.Context,
	string,
) (*forgestatus.Status, error) {
	return nil, f.err
}

// urlRecordingFetcher captures the scrape URL the reconciler builds.
type urlRecordingFetcher struct {
	url string
}

func (f *urlRecordingFetcher) Fetch(
	_ context.Context,
	metricsURL string,
) (*forgestatus.Status, error) {
	f.url = metricsURL
	return nil, errors.New("unused")
}

// TestMain silences controller-runtime's logging. Without a logger set,
// controller-runtime's delegating sink prints "log.SetLogger(...) was never
// called" plus a stack trace the first time anything logs more than 30 seconds
// into the run. Both envtest's own Start() and the reconciler's key-rejection
// path trip it, which is noise in an otherwise clean test output.
func TestMain(m *testing.M) {
	ctrl.SetLogger(logr.Discard())
	os.Exit(m.Run())
}

// startEnv brings up an envtest control plane with the DingoNode CRD installed.
// It skips the test when KUBEBUILDER_ASSETS is not configured (e.g. a plain
// `go test ./...` without `make test`).
func startEnv(t *testing.T) (client.Client, context.Context) {
	t.Helper()
	cfg := startEnvConfig(t)

	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, dingov1alpha1.AddToScheme(scheme))

	c, err := client.New(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)
	return c, context.Background()
}

// startEnvConfig brings up an envtest control plane with the DingoNode CRD
// installed and returns its REST config. It skips the test when
// KUBEBUILDER_ASSETS is not configured.
func startEnvConfig(t *testing.T) *rest.Config {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS not set; run via `make test`")
	}
	env := &envtest.Environment{
		CRDDirectoryPaths: []string{
			filepath.Join("..", "..", "config", "crd", "bases"),
		},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { _ = env.Stop() })
	return cfg
}

func reconcilerFor(c client.Client) *DingoNodeReconciler {
	return &DingoNodeReconciler{Client: c, Scheme: c.Scheme(), APIReader: c}
}

func createNamespace(
	t *testing.T,
	ctx context.Context,
	c client.Client,
	name string,
) {
	t.Helper()
	require.NoError(t, c.Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: name},
	}))
}

func reconcile(
	t *testing.T,
	ctx context.Context,
	r *DingoNodeReconciler,
	name, ns string,
) {
	t.Helper()
	_, err := r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: name, Namespace: ns},
	})
	require.NoError(t, err)
}

func TestReconcileRelay(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "relay-ns")

	dn := &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: "relay", Namespace: "relay-ns"},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:     dingov1alpha1.RoleRelay,
			Network:  "preview",
			Replicas: new(int32(2)),
		},
	}
	require.NoError(t, c.Create(ctx, dn))
	reconcile(t, ctx, reconcilerFor(c), "relay", "relay-ns")

	sts := &appsv1.StatefulSet{}
	require.NoError(
		t,
		c.Get(
			ctx,
			types.NamespacedName{Name: "relay", Namespace: "relay-ns"},
			sts,
		),
	)
	require.NotNil(t, sts.Spec.Replicas)
	assert.Equal(t, int32(2), *sts.Spec.Replicas)
	require.Len(t, sts.OwnerReferences, 1)
	assert.Equal(t, "relay", sts.OwnerReferences[0].Name)
	assert.True(t, ptr.Deref(sts.OwnerReferences[0].Controller, false))

	// Services and ServiceAccount exist.
	require.NoError(
		t,
		c.Get(
			ctx,
			types.NamespacedName{Name: "relay-headless", Namespace: "relay-ns"},
			&corev1.Service{},
		),
	)
	svc := &corev1.Service{}
	require.NoError(
		t,
		c.Get(
			ctx,
			types.NamespacedName{Name: "relay", Namespace: "relay-ns"},
			svc,
		),
	)
	require.NoError(
		t,
		c.Get(
			ctx,
			types.NamespacedName{Name: "relay", Namespace: "relay-ns"},
			&corev1.ServiceAccount{},
		),
	)
	wantIPFamilies := svc.Spec.IPFamilies
	wantIPFamilyPolicy := svc.Spec.IPFamilyPolicy
	reconcile(t, ctx, reconcilerFor(c), "relay", "relay-ns")
	require.NoError(
		t,
		c.Get(
			ctx,
			types.NamespacedName{Name: "relay", Namespace: "relay-ns"},
			svc,
		),
	)
	assert.Equal(t, wantIPFamilies, svc.Spec.IPFamilies)
	assert.Equal(t, wantIPFamilyPolicy, svc.Spec.IPFamilyPolicy)

	// A relay gets no block-producer PDB, but its metrics listener is
	// restricted by a NetworkPolicy.
	err := c.Get(
		ctx,
		types.NamespacedName{Name: "relay", Namespace: "relay-ns"},
		&policyv1.PodDisruptionBudget{},
	)
	assert.True(t, apierrors.IsNotFound(err))
	require.NoError(
		t,
		c.Get(
			ctx,
			types.NamespacedName{Name: "relay", Namespace: "relay-ns"},
			&networkingv1.NetworkPolicy{},
		),
	)
}

func TestReconcileLegacyImagePreservesSecurityContext(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, dingov1alpha1.AddToScheme(scheme))

	dn := &dingov1alpha1.DingoNode{
		TypeMeta: metav1.TypeMeta{
			APIVersion: dingov1alpha1.GroupVersion.String(),
			Kind:       "DingoNode",
		},
		ObjectMeta: metav1.ObjectMeta{Name: "legacy", Namespace: "legacy-ns"},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleRelay,
			Network: "preview",
			Image: dingov1alpha1.ImageSpec{
				Repository: "ghcr.io/blinklabs-io/dingo",
				Tag:        "0.69.0",
			},
		},
	}

	// Seed the workload produced by the previously deployed operator. The CR is
	// pinned to the legacy image, so reconciliation must preserve its /ipc
	// ownership contract.
	legacy := resources.BuildStatefulSet(
		dn,
		resources.RenderOptions{Replicas: 1},
	)
	legacy.Spec.Template.Spec.SecurityContext = &corev1.PodSecurityContext{
		RunAsNonRoot: new(true),
		RunAsUser:    new(int64(100)),
		RunAsGroup:   new(int64(101)),
		FSGroup:      new(int64(101)),
	}
	legacy.CreationTimestamp = metav1.Now()

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(legacy).Build()
	r := reconcilerFor(c)
	require.NoError(t, r.reconcileResources(context.Background(), dn))

	got := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(
		context.Background(),
		types.NamespacedName{Name: "legacy", Namespace: "legacy-ns"},
		got,
	))
	container := got.Spec.Template.Spec.Containers[0]
	assert.Equal(t, "ghcr.io/blinklabs-io/dingo:0.69.0", container.Image)
	securityContext := got.Spec.Template.Spec.SecurityContext
	require.NotNil(t, securityContext)
	assert.Equal(t, int64(100), *securityContext.RunAsUser)
	assert.Equal(t, int64(101), *securityContext.RunAsGroup)
	assert.Equal(t, int64(101), *securityContext.FSGroup)
}

func TestReconcileBlockProducer(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "bp-ns")

	dn := &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: "bp", Namespace: "bp-ns"},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleBlockProducer,
			Network: "preview",
			Topology: dingov1alpha1.TopologySpec{
				RelayRefs: []string{"relay"},
			},
			BlockProducer: &dingov1alpha1.BlockProducerSpec{
				PoolID:            strings.Repeat("ab", 28),
				SlotsPerKESPeriod: 129600,
				MaxKESEvolutions:  62,
				Keys: dingov1alpha1.KeysSpec{
					SecretRef: "pool-keys",
				},
				Rotation: dingov1alpha1.RotationSpec{
					Mode: dingov1alpha1.RotationModeMonitorOnly,
				},
			},
		},
	}
	require.NoError(t, c.Create(ctx, dn))
	reconcile(t, ctx, reconcilerFor(c), "bp", "bp-ns")

	// Block producer gets a StatefulSet that stages the keys Secret into a
	// private volume before Dingo starts.
	sts := &appsv1.StatefulSet{}
	require.NoError(
		t,
		c.Get(ctx, types.NamespacedName{Name: "bp", Namespace: "bp-ns"}, sts),
	)
	require.NotNil(t, sts.Spec.Replicas)
	assert.Equal(t, int32(1), *sts.Spec.Replicas)
	var sourceVolume, keysVolume *corev1.Volume
	for i := range sts.Spec.Template.Spec.Volumes {
		volume := &sts.Spec.Template.Spec.Volumes[i]
		switch volume.Name {
		case "block-producer-keys-source":
			sourceVolume = volume
		case "block-producer-keys":
			keysVolume = volume
		}
	}
	require.NotNil(t, sourceVolume)
	require.NotNil(t, sourceVolume.Secret)
	assert.Equal(t, "pool-keys", sourceVolume.Secret.SecretName)
	require.NotNil(t, keysVolume)
	require.NotNil(t, keysVolume.EmptyDir)
	var preparesKeys bool
	for _, container := range sts.Spec.Template.Spec.InitContainers {
		if container.Name == "prepare-block-producer-keys" {
			preparesKeys = true
		}
	}
	assert.True(t, preparesKeys)

	// Block producer gets a PDB and a NetworkPolicy.
	require.NoError(
		t,
		c.Get(
			ctx,
			types.NamespacedName{Name: "bp", Namespace: "bp-ns"},
			&policyv1.PodDisruptionBudget{},
		),
	)
	require.NoError(
		t,
		c.Get(
			ctx,
			types.NamespacedName{Name: "bp", Namespace: "bp-ns"},
			&networkingv1.NetworkPolicy{},
		),
	)
}

// blockProducerNode returns a MonitorOnly block producer bound to the given
// pool and keys Secret.
func blockProducerNode(
	name, ns, secretRef, poolID string,
) *dingov1alpha1.DingoNode {
	return &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleBlockProducer,
			Network: "preview",
			Topology: dingov1alpha1.TopologySpec{
				RelayRefs: []string{"relay"},
			},
			BlockProducer: &dingov1alpha1.BlockProducerSpec{
				PoolID:            poolID,
				SlotsPerKESPeriod: 129600,
				MaxKESEvolutions:  62,
				Keys:              dingov1alpha1.KeysSpec{SecretRef: secretRef},
				Rotation: dingov1alpha1.RotationSpec{
					Mode: dingov1alpha1.RotationModeMonitorOnly,
				},
			},
		},
	}
}

// KES status must stay observable while a node is unready. The client Service
// gates endpoints on readiness, so scraping it would blind the operator exactly
// when a node is behind, stalled or catching up -- when remaining KES periods
// matter most. The headless Service publishes not-ready addresses.
func TestRefreshForgeStatusScrapesHeadlessService(t *testing.T) {
	dn := blockProducerNode("bp", "bp-ns", "keys", "pool")
	fetcher := &urlRecordingFetcher{}
	r := &DingoNodeReconciler{ForgeStatus: fetcher}

	r.refreshForgeStatus(context.Background(), dn)

	assert.Equal(
		t,
		"http://bp-0.bp-headless.bp-ns.svc.cluster.local:12798/metrics",
		fetcher.url,
	)
}

func TestRefreshForgeStatusMarksRotationUnknownWhenMetricsFail(t *testing.T) {
	dn := blockProducerNode("bp", "bp-ns", "keys", "pool")
	meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
		Type: condRotationDue, Status: metav1.ConditionFalse, Reason: "KESHealthy",
		Message: "old scrape", ObservedGeneration: dn.Generation,
	})
	r := &DingoNodeReconciler{
		ForgeStatus: fakeForgeStatusFetcher{err: errors.New("denied")},
	}

	r.refreshForgeStatus(context.Background(), dn)

	condition := meta.FindStatusCondition(dn.Status.Conditions, condRotationDue)
	require.NotNil(t, condition)
	assert.Equal(t, metav1.ConditionUnknown, condition.Status)
	assert.Equal(t, "MetricsUnavailable", condition.Reason)
	assert.NotEqual(t, "old scrape", condition.Message)
}

// keysAnnotation returns the pod-template keys-checksum annotation currently on
// the node's StatefulSet.
func keysAnnotation(
	t *testing.T,
	ctx context.Context,
	c client.Client,
	name, ns string,
) string {
	t.Helper()
	sts := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(
		ctx,
		types.NamespacedName{Name: name, Namespace: ns},
		sts,
	))
	return sts.Spec.Template.Annotations[resources.KeysChecksumAnnotation]
}

// podTemplate returns the node StatefulSet's pod template, so a test can assert
// that a reconcile left it byte-identical (any change rolls the pod).
func podTemplate(
	t *testing.T,
	ctx context.Context,
	c client.Client,
	name, ns string,
) corev1.PodTemplateSpec {
	t.Helper()
	sts := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(
		ctx,
		types.NamespacedName{Name: name, Namespace: ns},
		sts,
	))
	return sts.Spec.Template
}

func TestBlockProducerKeysChecksumRollout(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "keys-ns")

	// Real generated key material: the operator now validates the bundle
	// before it will roll the pod onto it, so placeholder bytes would (and
	// should) be refused.
	keys, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	data, err := keys.SecretData(0, 0)
	require.NoError(t, err)

	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pool-keys",
			Namespace: "keys-ns",
		},
		Data: data,
	}))

	dn := blockProducerNode(
		"bp", "keys-ns", "pool-keys", hex.EncodeToString(keys.PoolID),
	)
	dn.Spec.BlockProducer.Rotation.Mode = dingov1alpha1.RotationModeAssisted
	require.NoError(t, c.Create(ctx, dn))
	reconcile(t, ctx, reconcilerFor(c), "bp", "keys-ns")

	first := keysAnnotation(t, ctx, c, "bp", "keys-ns")
	assert.NotEmpty(
		t,
		first,
		"keys-checksum annotation should be set from the Secret",
	)

	// A validated bundle also publishes its counter, which is what the
	// assisted-rotation status surface reports.
	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(
		ctx,
		types.NamespacedName{Name: "bp", Namespace: "keys-ns"},
		got,
	))
	assert.True(
		t,
		meta.IsStatusConditionTrue(got.Status.Conditions, condKeysValid),
		"KeysValid should be True",
	)

	// An assisted rotation (fresh KES key, counter+1) must change the checksum
	// so the pod rolls.
	require.NoError(t, keys.RotateKES(rand.Reader))
	rotated, err := keys.SecretData(1, 0)
	require.NoError(t, err)

	secret := &corev1.Secret{}
	require.NoError(t, c.Get(
		ctx,
		types.NamespacedName{Name: "pool-keys", Namespace: "keys-ns"},
		secret,
	))
	secret.Data = rotated
	require.NoError(t, c.Update(ctx, secret))

	reconcile(t, ctx, reconcilerFor(c), "bp", "keys-ns")
	second := keysAnnotation(t, ctx, c, "bp", "keys-ns")
	assert.NotEmpty(t, second)
	assert.NotEqual(
		t,
		first,
		second,
		"keys-checksum must change when key material changes",
	)

	require.NoError(t, c.Get(
		ctx,
		types.NamespacedName{Name: "bp", Namespace: "keys-ns"},
		got,
	))
	assert.Equal(
		t,
		int64(1),
		got.Status.OpCert.OnDiskCounter,
		"status.opcert.onDiskCounter must track the accepted certificate",
	)
}

func TestBlockProducerMonitorOnlyObservesKeysWithoutRollout(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "monitor-ns")

	keys, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	data, err := keys.SecretData(0, 0)
	require.NoError(t, err)
	data[keyFileVote] = voteEnvelope(t, 42)
	secretKey := types.NamespacedName{
		Name: "pool-keys", Namespace: "monitor-ns",
	}
	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: secretKey.Name, Namespace: secretKey.Namespace,
		},
		Data: data,
	}))

	dn := blockProducerNode(
		"bp", "monitor-ns", secretKey.Name, hex.EncodeToString(keys.PoolID),
	)
	dn.Spec.BlockProducer.Rotation.ReloadInPlace = true
	require.NoError(t, c.Create(ctx, dn))
	r := reconcilerFor(c)
	reconcile(t, ctx, r, dn.Name, dn.Namespace)
	before := podTemplate(t, ctx, c, dn.Name, dn.Namespace)
	reconcile(t, ctx, r, dn.Name, dn.Namespace)
	assert.Equal(t, before, podTemplate(t, ctx, c, dn.Name, dn.Namespace),
		"MonitorOnly must preserve an unchanged vote-key mount")

	require.NoError(t, keys.RotateKES(rand.Reader))
	rotated, err := keys.SecretData(1, 0)
	require.NoError(t, err)
	secret := &corev1.Secret{}
	require.NoError(t, c.Get(ctx, secretKey, secret))
	secret.Data = rotated
	require.NoError(t, c.Update(ctx, secret))
	approvalKey := types.NamespacedName{
		Name: resources.KeysApprovalConfigMapName(dn), Namespace: dn.Namespace,
	}
	approval := &corev1.ConfigMap{}
	require.NoError(t, c.Get(ctx, approvalKey, approval))
	approval.Data[resources.KeysApprovalKey] = approvedKeysDigest(rotated)
	require.NoError(t, c.Update(ctx, approval))

	reconcile(t, ctx, r, dn.Name, dn.Namespace)
	after := podTemplate(t, ctx, c, dn.Name, dn.Namespace)
	assert.Equal(t, before, after,
		"MonitorOnly must not deliver a replacement key bundle")
	require.NoError(t, c.Get(ctx, approvalKey, approval))
	assert.Empty(t, approval.Data,
		"MonitorOnly must withdraw a pending in-place approval")

	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), got))
	cond := meta.FindStatusCondition(got.Status.Conditions, condKeysValid)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, "OpCertObserved", cond.Reason)
	assert.Contains(t, cond.Message, "replacement observed without delivery")
	assert.Equal(t, int64(1), got.Status.OpCert.OnDiskCounter)
}

// templateEnv returns the named environment variable from the pod template's
// containers, and whether it is set.
func templateEnv(tpl corev1.PodTemplateSpec, name string) (string, bool) {
	for _, ctr := range tpl.Spec.Containers {
		for _, e := range ctr.Env {
			if e.Name == name {
				return e.Value, true
			}
		}
	}
	return "", false
}

func TestBlockProducerLeiosVoteKey(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "vote-ns")
	const voteEnv = "DINGO_LEIOS_VOTE_SIGNING_KEY_FILE"

	keys, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	good, err := keys.SecretData(2, 0)
	require.NoError(t, err)
	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pool-keys", Namespace: "vote-ns",
		},
		Data: good,
	}))
	dn := blockProducerNode(
		"bp", "vote-ns", "pool-keys", hex.EncodeToString(keys.PoolID),
	)
	dn.Spec.Network = "musashi"
	dn.Spec.BlockProducer.Rotation.Mode = dingov1alpha1.RotationModeAssisted
	require.NoError(t, c.Create(ctx, dn))

	// No vote.skey: existing three-key Secrets render exactly as before.
	reconcile(t, ctx, reconcilerFor(c), "bp", "vote-ns")
	network, ok := templateEnv(
		podTemplate(t, ctx, c, "bp", "vote-ns"),
		"CARDANO_NETWORK",
	)
	require.True(t, ok)
	assert.Equal(t, "musashi", network)
	_, ok = templateEnv(podTemplate(t, ctx, c, "bp", "vote-ns"), voteEnv)
	assert.False(t, ok, "no vote key in the Secret must set no vote env")
	before := keysAnnotation(t, ctx, c, "bp", "vote-ns")

	// Adding vote.skey wires the env and rolls the pod.
	secret := &corev1.Secret{}
	secretKey := types.NamespacedName{Name: "pool-keys", Namespace: "vote-ns"}
	require.NoError(t, c.Get(ctx, secretKey, secret))
	secret.Data["vote.skey"] = voteEnvelope(t, 42)
	require.NoError(t, c.Update(ctx, secret))
	reconcile(t, ctx, reconcilerFor(c), "bp", "vote-ns")
	got, ok := templateEnv(podTemplate(t, ctx, c, "bp", "vote-ns"), voteEnv)
	require.True(t, ok, "vote.skey in the Secret must set the vote env")
	assert.Equal(t, "/keys/vote.skey", got)
	withVote := keysAnnotation(t, ctx, c, "bp", "vote-ns")
	assert.NotEqual(t, before, withVote, "adding vote.skey must roll the pod")
	wantTemplate := podTemplate(t, ctx, c, "bp", "vote-ns")

	// A refused bundle (foreign opcert) must carry the vote wiring forward,
	// otherwise dropping the env would itself roll the pod onto rejected keys.
	other, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	foreign, err := other.SecretData(3, 0)
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, secretKey, secret))
	secret.Data["opcert.cert"] = foreign["opcert.cert"]
	require.NoError(t, c.Update(ctx, secret))
	r := reconcilerFor(c)
	r.Recorder = events.NewFakeRecorder(10)
	reconcile(t, ctx, r, "bp", "vote-ns")
	assert.Equal(
		t, wantTemplate, podTemplate(t, ctx, c, "bp", "vote-ns"),
		"a refused bundle must leave the vote wiring untouched",
	)

	// A malformed vote key refuses the bundle and does not roll.
	require.NoError(t, c.Get(ctx, secretKey, secret))
	secret.Data["opcert.cert"] = good["opcert.cert"]
	secret.Data["vote.skey"] = []byte("not-a-key")
	require.NoError(t, c.Update(ctx, secret))
	reconcile(t, ctx, r, "bp", "vote-ns")
	assert.Equal(
		t, wantTemplate, podTemplate(t, ctx, c, "bp", "vote-ns"),
		"a malformed vote key must not roll the pod",
	)
	node := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(
		ctx, types.NamespacedName{Name: "bp", Namespace: "vote-ns"}, node,
	))
	cond := meta.FindStatusCondition(node.Status.Conditions, condKeysValid)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Contains(t, cond.Message, "vote.skey")

	// A vote scalar at the BLS12-381 field modulus is well-formed but Dingo
	// refuses it at startup: it must be a refused rotation, not a roll.
	require.NoError(t, c.Get(ctx, secretKey, secret))
	secret.Data["vote.skey"] = rawKeyEnvelope(
		t, voteEnvelopeType, modulusScalar(t, 0),
	)
	require.NoError(t, c.Update(ctx, secret))
	reconcile(t, ctx, r, "bp", "vote-ns")
	assert.Equal(
		t, wantTemplate, podTemplate(t, ctx, c, "bp", "vote-ns"),
		"an out-of-range vote scalar must not roll the pod",
	)
	require.NoError(t, c.Get(
		ctx, types.NamespacedName{Name: "bp", Namespace: "vote-ns"}, node,
	))
	cond = meta.FindStatusCondition(node.Status.Conditions, condKeysValid)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Contains(t, cond.Message, "field modulus")

	// Removing the vote key drops the wiring (a deliberate change).
	require.NoError(t, c.Get(ctx, secretKey, secret))
	delete(secret.Data, "vote.skey")
	require.NoError(t, c.Update(ctx, secret))
	reconcile(t, ctx, reconcilerFor(c), "bp", "vote-ns")
	_, ok = templateEnv(podTemplate(t, ctx, c, "bp", "vote-ns"), voteEnv)
	assert.False(t, ok, "removing vote.skey must remove the vote env")

	// The dingo chart's bls.skey wires the same env.
	require.NoError(t, c.Get(ctx, secretKey, secret))
	secret.Data["bls.skey"] = voteEnvelope(t, 42)
	require.NoError(t, c.Update(ctx, secret))
	reconcile(t, ctx, reconcilerFor(c), "bp", "vote-ns")
	got, ok = templateEnv(podTemplate(t, ctx, c, "bp", "vote-ns"), voteEnv)
	require.True(t, ok, "bls.skey in the Secret must set the vote env")
	assert.Equal(t, "/keys/vote.skey", got)
	require.NoError(t, c.Get(ctx, secretKey, secret))
	delete(secret.Data, "bls.skey")
	require.NoError(t, c.Update(ctx, secret))
	reconcile(t, ctx, reconcilerFor(c), "bp", "vote-ns")

	// Restating the managed path in spec.environment passes validation, but
	// with no vote.skey staged the env must still be withheld: Dingo would
	// otherwise fail startup on the missing file.
	require.NoError(t, c.Get(
		ctx, types.NamespacedName{Name: "bp", Namespace: "vote-ns"}, node,
	))
	node.Spec.Environment = map[string]string{voteEnv: "/keys/vote.skey"}
	require.NoError(t, c.Update(ctx, node))
	reconcile(t, ctx, reconcilerFor(c), "bp", "vote-ns")
	_, ok = templateEnv(podTemplate(t, ctx, c, "bp", "vote-ns"), voteEnv)
	assert.False(
		t, ok,
		"an environment override must not set the vote env without vote.skey",
	)
}

// TestBlockProducerRejectedKeysDoNotRoll is the load-bearing test for the
// validation gate: an invalid bundle delivered over a known-good one must
// leave the pod template byte-identical. Asserting only "no error" would miss
// the failure mode that matters: dropping the keys-checksum annotation removes
// it from the template, which is itself a change and would roll the single
// forging pod onto the rejected keys.
func TestBlockProducerRejectedKeysDoNotRoll(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "reject-ns")

	keys, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	good, err := keys.SecretData(2, 0)
	require.NoError(t, err)

	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pool-keys",
			Namespace: "reject-ns",
		},
		Data: good,
	}))

	dn := blockProducerNode(
		"bp", "reject-ns", "pool-keys", hex.EncodeToString(keys.PoolID),
	)
	dn.Spec.BlockProducer.Rotation.Mode = dingov1alpha1.RotationModeAssisted
	require.NoError(t, c.Create(ctx, dn))
	reconcile(t, ctx, reconcilerFor(c), "bp", "reject-ns")

	accepted := keysAnnotation(t, ctx, c, "bp", "reject-ns")
	require.NotEmpty(t, accepted, "the good bundle must set the annotation")
	wantTemplate := podTemplate(t, ctx, c, "bp", "reject-ns")

	// Deliver a bundle that fails validation for a reason Dingo would only
	// catch at startup: a certificate issued by a different pool's cold key.
	other, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	foreign, err := other.SecretData(3, 0)
	require.NoError(t, err)

	secret := &corev1.Secret{}
	require.NoError(t, c.Get(
		ctx,
		types.NamespacedName{Name: "pool-keys", Namespace: "reject-ns"},
		secret,
	))
	secret.Data["opcert.cert"] = foreign["opcert.cert"]
	require.NoError(t, c.Update(ctx, secret))

	recorder := events.NewFakeRecorder(10)
	r := reconcilerFor(c)
	r.Recorder = recorder
	reconcile(t, ctx, r, "bp", "reject-ns")

	assert.Equal(
		t,
		accepted,
		keysAnnotation(t, ctx, c, "bp", "reject-ns"),
		"a rejected bundle must not change the keys-checksum annotation",
	)
	assert.Equal(
		t,
		wantTemplate,
		podTemplate(t, ctx, c, "bp", "reject-ns"),
		"a rejected bundle must leave the whole pod template unchanged",
	)

	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(
		ctx,
		types.NamespacedName{Name: "bp", Namespace: "reject-ns"},
		got,
	))
	cond := meta.FindStatusCondition(got.Status.Conditions, condKeysValid)
	require.NotNil(t, cond, "KeysValid condition should be set")
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, "OpCertRejected", cond.Reason)
	assert.Contains(t, cond.Message, "pool")
	assert.Equal(
		t,
		int64(2),
		got.Status.OpCert.OnDiskCounter,
		"onDiskCounter must keep reporting the accepted certificate",
	)
	// The node keeps forging on the keys its process already loaded, so
	// nothing else in status goes red. Degraded is the only signal that
	// rotation has stopped.
	deg := meta.FindStatusCondition(got.Status.Conditions, condDegraded)
	require.NotNil(t, deg, "a refused bundle must mark the node Degraded")
	assert.Equal(t, metav1.ConditionTrue, deg.Status)
	assert.Equal(t, "OpCertRejected", deg.Reason)

	select {
	case ev := <-recorder.Events:
		assert.Contains(t, ev, "Warning")
		assert.Contains(t, ev, "OpCertRejected")
	default:
		t.Error("no Event was recorded for the rejected key bundle")
	}

	// Recovery: a correctly signed replacement rolls as usual.
	require.NoError(t, c.Get(
		ctx,
		types.NamespacedName{Name: "pool-keys", Namespace: "reject-ns"},
		secret,
	))
	require.NoError(t, keys.RotateKES(rand.Reader))
	fixed, err := keys.SecretData(3, 0)
	require.NoError(t, err)
	secret.Data = fixed
	require.NoError(t, c.Update(ctx, secret))

	reconcile(t, ctx, reconcilerFor(c), "bp", "reject-ns")
	assert.NotEqual(
		t,
		accepted,
		keysAnnotation(t, ctx, c, "bp", "reject-ns"),
		"a valid replacement bundle must roll the pod",
	)
	require.NoError(t, c.Get(
		ctx,
		types.NamespacedName{Name: "bp", Namespace: "reject-ns"},
		got,
	))
	assert.True(
		t,
		meta.IsStatusConditionTrue(got.Status.Conditions, condKeysValid),
	)
	assert.Equal(t, int64(3), got.Status.OpCert.OnDiskCounter)
	assert.Nil(
		t,
		meta.FindStatusCondition(got.Status.Conditions, condDegraded),
		"accepting a replacement bundle must clear Degraded",
	)
}

// TestBlockProducerFirstReconcileRejectsBadKeys covers the no-StatefulSet case:
// there is no previous checksum to carry forward, so the annotation is simply
// absent — and must not be a checksum of the rejected material.
func TestBlockProducerFirstReconcileRejectsBadKeys(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "first-ns")

	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pool-keys",
			Namespace: "first-ns",
		},
		Data: map[string][]byte{
			"kes.skey":    []byte("kes-material"),
			"opcert.cert": []byte("opcert-material"),
			"vrf.skey":    []byte("vrf-material"),
		},
	}))

	dn := blockProducerNode(
		"bp", "first-ns", "pool-keys", strings.Repeat("ab", 28),
	)
	require.NoError(t, c.Create(ctx, dn))
	reconcile(t, ctx, reconcilerFor(c), "bp", "first-ns")

	assert.Empty(
		t,
		keysAnnotation(t, ctx, c, "bp", "first-ns"),
		"rejected material must never reach the pod-template annotation",
	)
	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(
		ctx,
		types.NamespacedName{Name: "bp", Namespace: "first-ns"},
		got,
	))
	cond := meta.FindStatusCondition(got.Status.Conditions, condKeysValid)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Zero(t, got.Status.OpCert.OnDiskCounter)
}

// keysPool returns the keys-pool annotation on the node's pod template.
func keysPool(
	t *testing.T,
	ctx context.Context,
	c client.Client,
	name, ns string,
) string {
	t.Helper()
	return podTemplate(t, ctx, c, name, ns).
		Annotations[resources.KeysPoolAnnotation]
}

// The keys pool is recorded only when the keys checksum changes, which rolls
// the pod anyway. A held template keeps the live value, and a template rendered
// before the annotation existed keeps its absence: upgrading the operator must
// not restart a running producer.
func TestBlockProducerKeysPoolAnnotation(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "pool-ns")
	key := types.NamespacedName{Name: "pool-keys", Namespace: "pool-ns"}

	keys, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	pool := hex.EncodeToString(keys.PoolID)
	good, err := keys.SecretData(2, 0)
	require.NoError(t, err)
	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace},
		Data:       good,
	}))
	dn := blockProducerNode("bp", "pool-ns", "pool-keys", pool)
	dn.Spec.BlockProducer.Rotation.Mode = dingov1alpha1.RotationModeAssisted
	require.NoError(t, c.Create(ctx, dn))
	r := reconcilerFor(c)
	reconcile(t, ctx, r, "bp", "pool-ns")
	require.Equal(t, pool, keysPool(t, ctx, c, "bp", "pool-ns"))

	// Keys signed by another pool are refused: the template, and the pool
	// its pod staged, stay.
	other, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	foreign, err := other.SecretData(3, 0)
	require.NoError(t, err)
	secret := &corev1.Secret{}
	require.NoError(t, c.Get(ctx, key, secret))
	secret.Data = foreign
	require.NoError(t, c.Update(ctx, secret))
	reconcile(t, ctx, r, "bp", "pool-ns")
	assert.Equal(t, pool, keysPool(t, ctx, c, "bp", "pool-ns"),
		"a refused bundle must not change the recorded pool")

	require.NoError(t, c.Delete(ctx, secret))
	reconcile(t, ctx, r, "bp", "pool-ns")
	assert.Equal(t, pool, keysPool(t, ctx, c, "bp", "pool-ns"),
		"a missing keys Secret must not change the recorded pool")

	// A template from before the annotation, with the keys unchanged.
	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace},
		Data:       good,
	}))
	sts := &appsv1.StatefulSet{}
	stsKey := types.NamespacedName{Name: "bp", Namespace: "pool-ns"}
	require.NoError(t, c.Get(ctx, stsKey, sts))
	delete(sts.Spec.Template.Annotations, resources.KeysPoolAnnotation)
	require.NoError(t, c.Update(ctx, sts))
	require.NoError(t, c.Get(ctx, stsKey, sts))
	legacy := sts.Spec.Template
	generation := sts.Generation
	reconcile(t, ctx, r, "bp", "pool-ns")
	require.NoError(t, c.Get(ctx, stsKey, sts))
	assert.Equal(t, legacy, sts.Spec.Template,
		"unchanged keys must not roll a template without the pool")
	assert.Equal(t, generation, sts.Generation)

	// New keys roll the pod, and the pool is recorded with them.
	require.NoError(t, keys.RotateKES(rand.Reader))
	rotated, err := keys.SecretData(3, 0)
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, key, secret))
	secret.Data = rotated
	require.NoError(t, c.Update(ctx, secret))
	reconcile(t, ctx, r, "bp", "pool-ns")
	assert.Equal(t, pool, keysPool(t, ctx, c, "bp", "pool-ns"))
}

// The keys counter is recorded with the keys checksum when the pod rolls onto
// a bundle, and kept while an in-place reload carries the checksum. A template
// rendered before the annotation existed keeps its absence, so upgrading the
// operator restarts no producer.
func TestBlockProducerKeysCounterAnnotation(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "counter-ns")
	key := types.NamespacedName{Name: "pool-keys", Namespace: "counter-ns"}
	nodeKey := types.NamespacedName{Name: "bp", Namespace: "counter-ns"}
	stsKey := nodeKey
	counter := func() string {
		return podTemplate(t, ctx, c, "bp", "counter-ns").
			Annotations[resources.KeysCounterAnnotation]
	}
	setSecret := func(data map[string][]byte) {
		secret := &corev1.Secret{}
		require.NoError(t, c.Get(ctx, key, secret))
		secret.Data = data
		require.NoError(t, c.Update(ctx, secret))
	}

	keys, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	first, err := keys.SecretData(2, 0)
	require.NoError(t, err)
	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace},
		Data:       first,
	}))
	dn := blockProducerNode(
		"bp", "counter-ns", "pool-keys", hex.EncodeToString(keys.PoolID),
	)
	dn.Spec.BlockProducer.Rotation.Mode = dingov1alpha1.RotationModeAssisted
	dn.Spec.BlockProducer.Rotation.ReloadInPlace = true
	require.NoError(t, c.Create(ctx, dn))
	r := reconcilerFor(c)
	reconcile(t, ctx, r, "bp", "counter-ns")
	assert.Equal(t, "2", counter(), "the first render records the counter")

	// The node has not reported a counter, so a new bundle rolls the pod
	// and records its counter.
	require.NoError(t, keys.RotateKES(rand.Reader))
	rolled, err := keys.SecretData(5, 0)
	require.NoError(t, err)
	setSecret(rolled)
	reconcile(t, ctx, r, "bp", "counter-ns")
	assert.Equal(t, "5", counter(), "a roll records the new counter")

	// The node reports it; the next bundle loads in place and the template,
	// counter included, stays.
	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(ctx, nodeKey, got))
	got.Status.OpCert.LoadedCounter = new(int64(5))
	require.NoError(t, c.Status().Update(ctx, got))
	before := podTemplate(t, ctx, c, "bp", "counter-ns")
	require.NoError(t, keys.RotateKES(rand.Reader))
	next, err := keys.SecretData(6, 0)
	require.NoError(t, err)
	setSecret(next)
	reconcile(t, ctx, r, "bp", "counter-ns")
	require.NoError(t, c.Get(ctx, nodeKey, got))
	require.NotNil(t, got.Status.OpCert.InPlaceReload,
		"the bundle is approved in place")
	assert.Equal(t, before, podTemplate(t, ctx, c, "bp", "counter-ns"),
		"an in-place reload leaves the template unchanged")

	// A template from before the annotation, with the keys unchanged.
	sts := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(ctx, stsKey, sts))
	delete(sts.Spec.Template.Annotations, resources.KeysCounterAnnotation)
	require.NoError(t, c.Update(ctx, sts))
	require.NoError(t, c.Get(ctx, stsKey, sts))
	legacy := sts.Spec.Template
	generation := sts.Generation
	reconcile(t, ctx, r, "bp", "counter-ns")
	require.NoError(t, c.Get(ctx, stsKey, sts))
	assert.Equal(t, legacy, sts.Spec.Template,
		"unchanged keys must not roll a template without the counter")
	assert.Equal(t, generation, sts.Generation)
}

// stubOnChain is a controllable onchain.Fetcher so the controller suite can
// exercise the on-chain counter path without a Cardano node.
type stubOnChain struct {
	counter onchain.Counter
	err     error
	calls   int
}

func (s *stubOnChain) Fetch(
	context.Context,
	onchain.Query,
) (onchain.Counter, error) {
	s.calls++
	return s.counter, s.err
}

// ageOnChainAttempt backdates the reconciler's remembered attempt time so the
// next reconcile's rate limit lets a dial through, without sleeping out the
// refresh interval. Attempts are in-memory (see onChainAttempts), so this is
// the only way to simulate the interval elapsing.
func ageOnChainAttempt(
	r *DingoNodeReconciler,
	key types.NamespacedName,
	age time.Duration,
) {
	r.onChainMu.Lock()
	defer r.onChainMu.Unlock()
	if attempt, ok := r.onChainAttempts[key]; ok {
		attempt.at = attempt.at.Add(-age)
		r.onChainAttempts[key] = attempt
	}
}

// TestBlockProducerOnChainCounter walks the whole feature: the counter is read
// before validation so it gates the very pass that rolls the pod, the fetch is
// rate-limited between passes, and a failed read neither clears the value nor
// fails the reconcile.
func TestBlockProducerOnChainCounter(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "onchain-ns")

	keys, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	// Counter 3, which the chain (stubbed at 5) has already moved past. This is
	// the restore-from-backup shape: a fresh CR, empty status, and a Secret
	// holding a below-chain certificate.
	data, err := keys.SecretData(3, 0)
	require.NoError(t, err)
	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pool-keys",
			Namespace: "onchain-ns",
		},
		Data: data,
	}))

	dn := blockProducerNode(
		"bp", "onchain-ns", "pool-keys", hex.EncodeToString(keys.PoolID),
	)
	dn.Spec.BlockProducer.NodeToClient.Enabled = true
	require.NoError(t, c.Create(ctx, dn))

	stub := &stubOnChain{counter: onchain.Counter{Value: 5, Found: true}}
	r := reconcilerFor(c)
	r.OnChain = stub

	// First pass, and the load-bearing assertion: the counter is fetched before
	// validation, so the below-chain bundle is refused on the *first* reconcile
	// and never reaches the pod template. Reading it afterwards would accept and
	// roll here, then notice on the next pass — a CrashLoop of the one forging
	// pod, which is what this check exists to prevent.
	reconcile(t, ctx, r, "bp", "onchain-ns")
	assert.Equal(t, 1, stub.calls)
	assert.Empty(
		t,
		keysAnnotation(t, ctx, c, "bp", "onchain-ns"),
		"a below-chain bundle must not reach the pod template, first pass "+
			"included",
	)

	got := &dingov1alpha1.DingoNode{}
	key := types.NamespacedName{Name: "bp", Namespace: "onchain-ns"}
	require.NoError(t, c.Get(ctx, key, got))
	assert.Equal(t, int64(5), got.Status.OpCert.OnChainCounter)
	require.NotNil(t, got.Status.OpCert.OnChainCounterAt)
	assert.True(
		t,
		meta.IsStatusConditionTrue(got.Status.Conditions, condOnChainCounter),
		"OnChainCounterAvailable should be True once the counter is read",
	)
	cond := meta.FindStatusCondition(got.Status.Conditions, condKeysValid)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Contains(t, cond.Message, "below the on-chain counter 5")
	assert.True(
		t,
		meta.IsStatusConditionTrue(got.Status.Conditions, condDegraded),
		"a refused bundle must show up as Degraded",
	)

	// Second pass: the observation is still fresh, so no new query — one dial per
	// node per refresh interval, not per reconcile. The floor still applies from
	// the stored value.
	reconcile(t, ctx, r, "bp", "onchain-ns")
	assert.Equal(
		t,
		1,
		stub.calls,
		"a fresh observation must not be re-fetched every reconcile",
	)
	require.NoError(t, c.Get(ctx, key, got))
	assert.Equal(t, int64(5), got.Status.OpCert.OnChainCounter)
	assert.True(
		t,
		meta.IsStatusConditionFalse(got.Status.Conditions, condKeysValid),
		"the stored floor must keep applying between refreshes",
	)

	// Age the attempt past the refresh interval and make the node unreachable.
	// The failed read must not clear the counter: the value is still a valid
	// lower bound, and zeroing it would silently disable the check.
	ageOnChainAttempt(r, key, onChainCounterRefreshInterval+time.Minute)
	stub.err = errors.New("dial node-to-client: connection refused")
	reconcile(t, ctx, r, "bp", "onchain-ns")
	assert.Equal(t, 2, stub.calls, "a stale observation must be re-fetched")
	require.NoError(t, c.Get(ctx, key, got))
	assert.Equal(
		t,
		int64(5),
		got.Status.OpCert.OnChainCounter,
		"a failed read must leave the last observed counter in place",
	)
	cond = meta.FindStatusCondition(got.Status.Conditions, condOnChainCounter)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, "QueryFailed", cond.Reason)
	assert.Contains(
		t,
		cond.Message,
		resources.NodeToClientAccessLabel,
		"the message should name the label a client needs to reach the port",
	)
}

// TestBlockProducerOnChainCounterRateLimitsFailedAttempts is the regression
// test for rate-limiting *attempts* rather than successes.
//
// A node that never answers never writes status.opcert.onChainCounterAt, so a
// gate keyed on that timestamp never fires and every reconcile dials again.
// That is the state this feature ships in — the Helm chart does not yet label
// operator for the node-to-client NetworkPolicy, and a default-deny CNI drops
// rather than refuses, so each attempt burns the full dial timeout. With
// MaxConcurrentReconciles at its default of 1, enough block producers in that
// state starve every other node's rollout.
func TestBlockProducerOnChainCounterRateLimitsFailedAttempts(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "ratelimit-ns")

	keys, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	data, err := keys.SecretData(1, 0)
	require.NoError(t, err)
	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pool-keys",
			Namespace: "ratelimit-ns",
		},
		Data: data,
	}))

	dn := blockProducerNode(
		"bp", "ratelimit-ns", "pool-keys", hex.EncodeToString(keys.PoolID),
	)
	dn.Spec.BlockProducer.NodeToClient.Enabled = true
	require.NoError(t, c.Create(ctx, dn))

	// Never succeeds, so nothing ever stamps onChainCounterAt.
	stub := &stubOnChain{err: errors.New("dial node-to-client: i/o timeout")}
	r := reconcilerFor(c)
	r.OnChain = stub
	key := types.NamespacedName{Name: "bp", Namespace: "ratelimit-ns"}

	for range 4 {
		reconcile(t, ctx, r, "bp", "ratelimit-ns")
	}
	assert.Equal(
		t,
		1,
		stub.calls,
		"a node that never answers must be dialled once per refresh "+
			"interval, not once per reconcile",
	)

	// The failure is still reported on every pass, from the remembered outcome —
	// rate-limiting the dial must not make the condition flap or vanish.
	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(ctx, key, got))
	cond := meta.FindStatusCondition(got.Status.Conditions, condOnChainCounter)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	// That one dial happened before this reconcile created the node's Service, so
	// the honest diagnosis is "the node is not up yet" — telling an operator to
	// check a NetworkPolicy label here would be misleading, and every healthy new
	// block producer passes through this state.
	assert.Equal(t, "NodeNotReady", cond.Reason)

	// Once the interval has elapsed, exactly one more dial.
	ageOnChainAttempt(r, key, onChainCounterRefreshInterval+time.Second)
	reconcile(t, ctx, r, "bp", "ratelimit-ns")
	reconcile(t, ctx, r, "bp", "ratelimit-ns")
	assert.Equal(t, 2, stub.calls, "one dial per elapsed interval")

	// The Service exists now, so the same failure is re-diagnosed as the
	// reachability problem it now is.
	require.NoError(t, c.Get(ctx, key, got))
	cond = meta.FindStatusCondition(got.Status.Conditions, condOnChainCounter)
	require.NotNil(t, cond)
	assert.Equal(t, "QueryFailed", cond.Reason)
	assert.Contains(t, cond.Message, resources.NodeToClientAccessLabel)

	// Validation kept working throughout: with no floor available it falls back
	// to the on-disk counter, which this bundle satisfies.
	require.NoError(t, c.Get(ctx, key, got))
	assert.True(
		t,
		meta.IsStatusConditionTrue(got.Status.Conditions, condKeysValid),
		"an unreachable node must not block a valid rotation",
	)
	assert.Equal(t, int64(1), got.Status.OpCert.OnDiskCounter)
}

// TestBlockProducerOnChainCounterSurvivesResourceFailure covers the other half
// of attempt-gating: a successful read is used by the same reconcile that took
// it, and a reconcile that errors after the read neither loses the observation
// nor re-dials on the controller-runtime backoff retry.
func TestBlockProducerOnChainCounterSurvivesResourceFailure(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "resfail-ns")

	keys, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	// Below the chain's counter (5): the floor must survive the retry, or the
	// retry would accept this bundle.
	data, err := keys.SecretData(2, 0)
	require.NoError(t, err)
	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pool-keys",
			Namespace: "resfail-ns",
		},
		Data: data,
	}))

	dn := blockProducerNode(
		"bp", "resfail-ns", "pool-keys", hex.EncodeToString(keys.PoolID),
	)
	dn.Spec.BlockProducer.NodeToClient.Enabled = true
	require.NoError(t, c.Create(ctx, dn))

	stub := &stubOnChain{counter: onchain.Counter{Value: 5, Found: true}}
	r := reconcilerFor(c)
	r.OnChain = stub
	key := types.NamespacedName{Name: "bp", Namespace: "resfail-ns"}

	// Simulate "reconcileResources failed after the fetch": run refresh on its
	// own working copy and throw the copy away without persisting status, exactly
	// as Reconcile does when it returns an error before reconcileStatus.
	lost := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(ctx, key, lost))
	r.refreshOnChainCounter(ctx, lost)
	require.Equal(t, 1, stub.calls)
	require.Equal(t, int64(5), lost.Status.OpCert.OnChainCounter)

	persisted := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(ctx, key, persisted))
	require.Zero(
		t,
		persisted.Status.OpCert.OnChainCounter,
		"precondition: the observation was not persisted",
	)

	// The retry must not re-dial, and must still have the floor.
	reconcile(t, ctx, r, "bp", "resfail-ns")
	assert.Equal(
		t,
		1,
		stub.calls,
		"a backoff retry inside the interval must not re-dial",
	)
	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(ctx, key, got))
	assert.Equal(
		t,
		int64(5),
		got.Status.OpCert.OnChainCounter,
		"the remembered observation must be restored into status",
	)
	cond := meta.FindStatusCondition(got.Status.Conditions, condKeysValid)
	require.NotNil(t, cond)
	assert.Equal(
		t,
		metav1.ConditionFalse,
		cond.Status,
		"the floor must apply on the retry, not just on the lost pass",
	)
	assert.Contains(t, cond.Message, "below the on-chain counter 5")
	assert.True(
		t,
		meta.IsStatusConditionTrue(got.Status.Conditions, condOnChainCounter),
		"the Observed condition must surface even though the fetching "+
			"reconcile never persisted it",
	)
}

// A poolId edit must not leave the previous pool's counter enforced: provenance
// is the whole justification for the freshness window, and the refresh interval
// would otherwise widen the window in which a foreign floor still bites.
func TestBlockProducerOnChainCounterClearedOnPoolChange(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "poolchange-ns")

	keys, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	data, err := keys.SecretData(3, 0)
	require.NoError(t, err)
	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pool-keys",
			Namespace: "poolchange-ns",
		},
		Data: data,
	}))

	// Start out pointed at another pool, with that pool's high counter observed.
	other, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	dn := blockProducerNode(
		"bp", "poolchange-ns", "pool-keys", hex.EncodeToString(other.PoolID),
	)
	dn.Spec.BlockProducer.Rotation.Mode = dingov1alpha1.RotationModeAssisted
	dn.Spec.BlockProducer.NodeToClient.Enabled = true
	require.NoError(t, c.Create(ctx, dn))

	stub := &stubOnChain{counter: onchain.Counter{Value: 9, Found: true}}
	r := reconcilerFor(c)
	r.OnChain = stub
	key := types.NamespacedName{Name: "bp", Namespace: "poolchange-ns"}
	reconcile(t, ctx, r, "bp", "poolchange-ns")

	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(ctx, key, got))
	require.Equal(t, int64(9), got.Status.OpCert.OnChainCounter)
	require.NotEmpty(t, got.Status.OpCert.OnChainCounterPoolID)

	// Repoint at the pool the Secret actually holds keys for. The old counter of
	// 9 would refuse this pool's counter-3 bundle for up to onChainCounterMaxAge
	// if it survived, so it must be discarded at once.
	stub.counter = onchain.Counter{Value: 1, Found: true}
	require.NoError(t, c.Get(ctx, key, got))
	got.Spec.BlockProducer.PoolID = hex.EncodeToString(keys.PoolID)
	require.NoError(t, c.Update(ctx, got))
	reconcile(t, ctx, r, "bp", "poolchange-ns")

	require.NoError(t, c.Get(ctx, key, got))
	assert.Equal(
		t,
		int64(1),
		got.Status.OpCert.OnChainCounter,
		"the counter must be re-read for the new pool, not carried over",
	)
	assert.Equal(t, 2, stub.calls, "a pool change must re-read immediately")
	assert.True(
		t,
		meta.IsStatusConditionTrue(got.Status.Conditions, condKeysValid),
		"the new pool's bundle must not be judged against the old pool's "+
			"counter",
	)
	assert.NotEmpty(t, keysAnnotation(t, ctx, c, "bp", "poolchange-ns"))

	// The same pool change, but with the previous read lost before it reached
	// status — so only the remembered attempt knows which pool it was of. Status
	// has nothing to compare against, so a gate that consulted status alone would
	// neither re-read nor notice, and would publish the other pool's counter under
	// a False condition reasoned "Observed".
	third, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, key, got))
	got.Status.OpCert = dingov1alpha1.OpCertStatus{}
	require.NoError(t, c.Status().Update(ctx, got))
	stub.counter = onchain.Counter{Value: 4, Found: true}
	require.NoError(t, c.Get(ctx, key, got))
	got.Spec.BlockProducer.PoolID = hex.EncodeToString(third.PoolID)
	require.NoError(t, c.Update(ctx, got))

	reconcile(t, ctx, r, "bp", "poolchange-ns")
	assert.Equal(
		t,
		3,
		stub.calls,
		"a remembered observation of another pool must be re-read, not reused",
	)
	require.NoError(t, c.Get(ctx, key, got))
	cond := meta.FindStatusCondition(got.Status.Conditions, condOnChainCounter)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, "Observed", cond.Reason)
	assert.Equal(t, int64(4), got.Status.OpCert.OnChainCounter)
	assert.NotEqual(
		t,
		hex.EncodeToString(keys.PoolID),
		got.Status.OpCert.OnChainCounterPoolID,
		"the recorded pool must track the spec, not the previous read",
	)
}

// A valid bundle at or above the chain's counter must still roll the pod: the
// floor rejects regressions, not rotations.
func TestBlockProducerOnChainCounterAcceptsForwardBundle(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "onchain-ok-ns")

	keys, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	data, err := keys.SecretData(6, 0)
	require.NoError(t, err)
	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pool-keys",
			Namespace: "onchain-ok-ns",
		},
		Data: data,
	}))

	dn := blockProducerNode(
		"bp", "onchain-ok-ns", "pool-keys", hex.EncodeToString(keys.PoolID),
	)
	dn.Spec.BlockProducer.NodeToClient.Enabled = true
	require.NoError(t, c.Create(ctx, dn))

	r := reconcilerFor(c)
	r.OnChain = &stubOnChain{counter: onchain.Counter{Value: 5, Found: true}}
	reconcile(t, ctx, r, "bp", "onchain-ok-ns")

	assert.NotEmpty(t, keysAnnotation(t, ctx, c, "bp", "onchain-ok-ns"))
	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(
		ctx,
		types.NamespacedName{Name: "bp", Namespace: "onchain-ok-ns"},
		got,
	))
	assert.True(
		t,
		meta.IsStatusConditionTrue(got.Status.Conditions, condKeysValid),
	)
	assert.Equal(t, int64(6), got.Status.OpCert.OnDiskCounter)
}

// TestBlockProducerOnChainCounterNotQueriedWhenDisabled pins the default: with
// node-to-client off, Dingo binds it to loopback, so the operator must not even
// try — and must not report a failure for a node that was never asked.
func TestBlockProducerOnChainCounterNotQueriedWhenDisabled(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "ntc-off-ns")

	keys, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	data, err := keys.SecretData(3, 0)
	require.NoError(t, err)
	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pool-keys",
			Namespace: "ntc-off-ns",
		},
		Data: data,
	}))

	dn := blockProducerNode(
		"bp", "ntc-off-ns", "pool-keys", hex.EncodeToString(keys.PoolID),
	)
	require.NoError(t, c.Create(ctx, dn))

	stub := &stubOnChain{counter: onchain.Counter{Value: 9, Found: true}}
	r := reconcilerFor(c)
	r.OnChain = stub
	reconcile(t, ctx, r, "bp", "ntc-off-ns")

	assert.Zero(t, stub.calls, "no query without spec nodeToClient.enabled")
	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(
		ctx,
		types.NamespacedName{Name: "bp", Namespace: "ntc-off-ns"},
		got,
	))
	assert.Zero(t, got.Status.OpCert.OnChainCounter)
	// Reported explicitly rather than by absence: an absent condition reads the
	// same as a feature that was never wired up.
	cond := meta.FindStatusCondition(got.Status.Conditions, condOnChainCounter)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, "Disabled", cond.Reason)
	assert.Contains(t, cond.Message, "nodeToClient.enabled")
	// The keys still validate against the on-disk floor, so nothing regresses.
	assert.True(
		t,
		meta.IsStatusConditionTrue(got.Status.Conditions, condKeysValid),
	)
}

// TestBlockProducerOnChainCounterPoolNotOnChain covers a normal state that must
// not look like a fault: a pool that has never minted has no counter, and the
// operator falls back to the on-disk floor.
func TestBlockProducerOnChainCounterPoolNotOnChain(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "new-pool-ns")

	keys, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	data, err := keys.SecretData(0, 0)
	require.NoError(t, err)
	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pool-keys",
			Namespace: "new-pool-ns",
		},
		Data: data,
	}))

	dn := blockProducerNode(
		"bp", "new-pool-ns", "pool-keys", hex.EncodeToString(keys.PoolID),
	)
	dn.Spec.BlockProducer.NodeToClient.Enabled = true
	require.NoError(t, c.Create(ctx, dn))

	r := reconcilerFor(c)
	r.OnChain = &stubOnChain{counter: onchain.Counter{Found: false}}
	reconcile(t, ctx, r, "bp", "new-pool-ns")
	reconcile(t, ctx, r, "bp", "new-pool-ns")

	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(
		ctx,
		types.NamespacedName{Name: "bp", Namespace: "new-pool-ns"},
		got,
	))
	assert.Zero(t, got.Status.OpCert.OnChainCounter)
	cond := meta.FindStatusCondition(got.Status.Conditions, condOnChainCounter)
	require.NotNil(t, cond)
	assert.Equal(t, "PoolNotOnChain", cond.Reason)
	assert.True(
		t,
		meta.IsStatusConditionTrue(got.Status.Conditions, condKeysValid),
		"counter 0 must still be accepted when the chain knows nothing",
	)
	assert.NotEmpty(t, keysAnnotation(t, ctx, c, "bp", "new-pool-ns"))
}

func TestConfigRefChecksumRollout(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "cfg-ns")

	require.NoError(t, c.Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "net-config", Namespace: "cfg-ns"},
		Data: map[string]string{
			"config.json":          `{"Protocol":"Cardano"}`,
			"shelley-genesis.json": `{"networkMagic":42}`,
		},
	}))

	dn := &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: "custom-node", Namespace: "cfg-ns"},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:         dingov1alpha1.RoleRelay,
			Network:      "custom",
			NetworkMagic: new(int64(42)),
			ConfigRef:    "net-config",
			// custom + configRef requires Mithril handled explicitly.
			Mithril: dingov1alpha1.MithrilSpec{Enabled: new(false)},
		},
	}
	require.NoError(t, c.Create(ctx, dn))
	reconcile(t, ctx, reconcilerFor(c), "custom-node", "cfg-ns")

	sts := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(
		ctx,
		types.NamespacedName{Name: "custom-node", Namespace: "cfg-ns"},
		sts,
	))
	first := sts.Spec.Template.Annotations["dingo.blinklabs.io/config-checksum"]
	assert.NotEmpty(
		t,
		first,
		"config-checksum should be set from the ConfigMap",
	)

	cm := &corev1.ConfigMap{}
	require.NoError(t, c.Get(
		ctx,
		types.NamespacedName{Name: "net-config", Namespace: "cfg-ns"},
		cm,
	))
	cm.Data["shelley-genesis.json"] = `{"networkMagic":42,"epochLength":500}`
	require.NoError(t, c.Update(ctx, cm))

	reconcile(t, ctx, reconcilerFor(c), "custom-node", "cfg-ns")
	require.NoError(t, c.Get(
		ctx,
		types.NamespacedName{Name: "custom-node", Namespace: "cfg-ns"},
		sts,
	))
	second := sts.Spec.Template.Annotations["dingo.blinklabs.io/config-checksum"]
	assert.NotEqual(
		t,
		first,
		second,
		"config-checksum must change when the config bundle changes",
	)
}

func TestPeerSnapshotRefRendersAndRolls(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "snapshot-ns")

	source := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ledger-peers", Namespace: "snapshot-ns",
		},
		BinaryData: map[string][]byte{
			topology.PeerSnapshotFileName: []byte(`{"snapshot":["first"]}`),
		},
	}
	require.NoError(t, c.Create(ctx, source))
	dn := &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: "relay", Namespace: "snapshot-ns"},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleRelay,
			Network: "musashi",
			Topology: dingov1alpha1.TopologySpec{
				PeerSnapshotRef: source.Name,
			},
		},
	}
	require.NoError(t, c.Create(ctx, dn))
	reconcile(t, ctx, reconcilerFor(c), dn.Name, dn.Namespace)

	managed := &corev1.ConfigMap{}
	managedKey := types.NamespacedName{
		Name: resources.TopologyConfigMapName(dn), Namespace: dn.Namespace,
	}
	require.NoError(t, c.Get(ctx, managedKey, managed))
	assert.Equal(
		t,
		source.BinaryData[topology.PeerSnapshotFileName],
		managed.BinaryData[topology.PeerSnapshotFileName],
	)
	assert.Contains(
		t,
		managed.Data["topology.json"],
		`"peerSnapshotFile": "peer-snapshot.json"`,
	)

	sts := &appsv1.StatefulSet{}
	stsKey := types.NamespacedName{Name: dn.Name, Namespace: dn.Namespace}
	require.NoError(t, c.Get(ctx, stsKey, sts))
	first := sts.Spec.Template.Annotations[resources.TopologyChecksumAnnotation]
	assert.NotEmpty(t, first)
	var mounted bool
	for _, volume := range sts.Spec.Template.Spec.Volumes {
		if volume.ConfigMap != nil && volume.ConfigMap.Name == managed.Name {
			mounted = true
		}
	}
	assert.True(t, mounted, "the managed topology ConfigMap must be mounted")
	env, ok := templateEnv(sts.Spec.Template, "CARDANO_TOPOLOGY")
	require.True(t, ok)
	assert.Equal(t, "/config/topology.json", env)

	require.NoError(t, c.Get(
		ctx,
		types.NamespacedName{Name: source.Name, Namespace: source.Namespace},
		source,
	))
	source.BinaryData[topology.PeerSnapshotFileName] = []byte(
		`{"snapshot":["second"]}`,
	)
	require.NoError(t, c.Update(ctx, source))
	reconcile(t, ctx, reconcilerFor(c), dn.Name, dn.Namespace)

	require.NoError(t, c.Get(ctx, managedKey, managed))
	assert.Equal(
		t,
		source.BinaryData[topology.PeerSnapshotFileName],
		managed.BinaryData[topology.PeerSnapshotFileName],
	)
	require.NoError(t, c.Get(ctx, stsKey, sts))
	assert.NotEqual(
		t,
		first,
		sts.Spec.Template.Annotations[resources.TopologyChecksumAnnotation],
		"changing snapshot bytes must roll the node",
	)
}

func TestReconcileInvalidSpecSetsDegraded(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "bad-ns")

	// network "custom" without networkMagic passes the CRD schema but fails the
	// controller-side cross-field validation, so it must be marked Degraded.
	dn := &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: "bad", Namespace: "bad-ns"},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleRelay,
			Network: "custom",
		},
	}
	require.NoError(t, c.Create(ctx, dn))
	reconcile(t, ctx, reconcilerFor(c), "bad", "bad-ns")

	got := &dingov1alpha1.DingoNode{}
	require.NoError(
		t,
		c.Get(ctx, types.NamespacedName{Name: "bad", Namespace: "bad-ns"}, got),
	)
	assert.Equal(t, "Degraded", got.Status.Phase)
	// No StatefulSet should have been created for an invalid spec.
	err := c.Get(
		ctx,
		types.NamespacedName{Name: "bad", Namespace: "bad-ns"},
		&appsv1.StatefulSet{},
	)
	assert.True(t, apierrors.IsNotFound(err))
}

func relayNodeForStatus(name, ns string) *dingov1alpha1.DingoNode {
	return &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleRelay,
			Network: "preview",
		},
	}
}

// statusFetcher returns a fixed Status, standing in for a live scrape.
type statusFetcher struct {
	st       *forgestatus.Status
	sequence []*forgestatus.Status
	urls     []string
}

func (f *statusFetcher) Fetch(
	_ context.Context,
	url string,
) (*forgestatus.Status, error) {
	f.urls = append(f.urls, url)
	if len(f.sequence) > 0 {
		idx := len(f.urls) - 1
		if idx < len(f.sequence) {
			return f.sequence[idx], nil
		}
	}
	return f.st, nil
}

// A wedged ledger pipeline keeps the process live and the pod Ready, so it is
// invisible to pod state and to the kubelet probes. It must surface as an
// explicit condition, and as Degraded, or a block producer goes on forging
// blocks nobody adopts.
func TestRefreshForgeStatusReportsPipelineWedge(t *testing.T) {
	tests := []struct {
		name       string
		st         *forgestatus.Status
		wantStatus metav1.ConditionStatus
		wantReason string
		degraded   bool
	}{
		{
			name: "following",
			st: &forgestatus.Status{
				HasPipelineStuckMetric: true, HasPipelineHaltedMetric: true,
			},
			wantStatus: metav1.ConditionTrue,
			wantReason: "Following",
		},
		{
			name:       "stuck",
			st:         &forgestatus.Status{PipelineStuck: true},
			wantStatus: metav1.ConditionFalse,
			wantReason: "LedgerPipelineStuck",
			degraded:   true,
		},
		{
			name: "halted outranks stuck",
			st: &forgestatus.Status{
				PipelineStuck:  true,
				PipelineHalted: true,
			},
			wantStatus: metav1.ConditionFalse,
			wantReason: "LedgerPipelineHalted",
			degraded:   true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dn := blockProducerNode("bp", "bp-ns", "keys", "pool")
			r := &DingoNodeReconciler{ForgeStatus: &statusFetcher{st: tt.st}}

			r.refreshForgeStatus(context.Background(), dn)

			cond := meta.FindStatusCondition(
				dn.Status.Conditions,
				condPipelineHealthy,
			)
			require.NotNil(t, cond)
			assert.Equal(t, tt.wantStatus, cond.Status)
			assert.Equal(t, tt.wantReason, cond.Reason)
			assert.Equal(
				t,
				tt.degraded,
				meta.IsStatusConditionTrue(dn.Status.Conditions, condDegraded),
			)
		})
	}
}

// Relays wedge too, and a relay serving a stale chain is the thing every
// downstream client reads.
func TestRefreshForgeStatusWatchesRelays(t *testing.T) {
	dn := relayNodeForStatus("relay", "relay-ns")
	r := &DingoNodeReconciler{
		ForgeStatus: &statusFetcher{st: &forgestatus.Status{
			PipelineHalted:         true,
			HasPipelineStuckMetric: true, HasPipelineHaltedMetric: true,
		}},
	}

	r.refreshForgeStatus(context.Background(), dn)

	assert.True(
		t,
		meta.IsStatusConditionFalse(dn.Status.Conditions, condPipelineHealthy),
	)
}

func TestRefreshForgeStatusAggregatesRelayReplicas(t *testing.T) {
	dn := relayNodeForStatus("relay", "relay-ns")
	dn.Spec.Replicas = new(int32(2))
	fetcher := &statusFetcher{sequence: []*forgestatus.Status{
		{HasPipelineStuckMetric: true, HasPipelineHaltedMetric: true},
		{
			HasPipelineStuckMetric: true, HasPipelineHaltedMetric: true,
			PipelineStuck: true,
		},
	}}
	r := &DingoNodeReconciler{ForgeStatus: fetcher}

	r.refreshForgeStatus(context.Background(), dn)

	assert.Equal(t, []string{
		"http://relay-0.relay-headless.relay-ns.svc.cluster.local:12798/metrics",
		"http://relay-1.relay-headless.relay-ns.svc.cluster.local:12798/metrics",
	}, fetcher.urls)
	assert.True(
		t,
		meta.IsStatusConditionFalse(dn.Status.Conditions, condPipelineHealthy),
	)
}

func TestRefreshForgeStatusZeroRelayReplicasIsUnknown(t *testing.T) {
	dn := relayNodeForStatus("relay", "relay-ns")
	dn.Spec.Replicas = new(int32(0))
	fetcher := &statusFetcher{st: &forgestatus.Status{
		HasPipelineStuckMetric: true, HasPipelineHaltedMetric: true,
	}}
	r := &DingoNodeReconciler{ForgeStatus: fetcher}

	r.refreshForgeStatus(context.Background(), dn)

	assert.Empty(t, fetcher.urls, "there are no replicas to scrape")
	cond := meta.FindStatusCondition(dn.Status.Conditions, condPipelineHealthy)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionUnknown, cond.Status)
	assert.Equal(t, "NoReplicas", cond.Reason)
}

func TestRefreshForgeStatusMissingPipelineGaugesIsUnknown(t *testing.T) {
	dn := relayNodeForStatus("relay", "relay-ns")
	r := &DingoNodeReconciler{
		ForgeStatus: &statusFetcher{st: &forgestatus.Status{}},
	}

	r.refreshForgeStatus(context.Background(), dn)

	cond := meta.FindStatusCondition(dn.Status.Conditions, condPipelineHealthy)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionUnknown, cond.Status)
	assert.Equal(t, "PipelineMetricsUnavailable", cond.Reason)
}

// An unreadable scrape is unknown, never healthy. Reading a failed fetch as
// "no wedge reported" is how wedge detection goes blind precisely when a node
// is in trouble.
func TestRefreshForgeStatusUnreadableMetricsAreNotHealthy(t *testing.T) {
	dn := blockProducerNode("bp", "bp-ns", "keys", "pool")
	r := &DingoNodeReconciler{
		ForgeStatus: fakeForgeStatusFetcher{
			err: errors.New("connection refused"),
		},
	}

	r.refreshForgeStatus(context.Background(), dn)

	cond := meta.FindStatusCondition(dn.Status.Conditions, condPipelineHealthy)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionUnknown, cond.Status)
}

func TestRefreshForgeStatusScrapeFailurePreservesUnhealthyCondition(
	t *testing.T,
) {
	dn := blockProducerNode("bp", "bp-ns", "keys", "pool")
	dn.Status.Conditions = append(dn.Status.Conditions, metav1.Condition{
		Type: condPipelineHealthy, Status: metav1.ConditionFalse,
		Reason: "LedgerPipelineHalted", Message: "terminal pipeline failure",
	})
	dn.Status.Conditions = append(dn.Status.Conditions, metav1.Condition{
		Type: condDegraded, Status: metav1.ConditionTrue,
		Reason: "LedgerPipelineHalted", Message: "terminal pipeline failure",
	})
	r := &DingoNodeReconciler{
		ForgeStatus: fakeForgeStatusFetcher{
			err: errors.New("connection refused"),
		},
	}

	r.refreshForgeStatus(context.Background(), dn)

	cond := meta.FindStatusCondition(dn.Status.Conditions, condPipelineHealthy)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, "LedgerPipelineHalted", cond.Reason)
	assert.True(
		t,
		meta.IsStatusConditionTrue(dn.Status.Conditions, condDegraded),
	)
}

func TestCRDRejectsInvalidTracingAndLogging(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "tracing-ns")

	for _, tc := range []struct {
		name    string
		mutate  func(*dingov1alpha1.DingoNodeSpec)
		wantErr string
	}{
		{
			name: "endpoint without enabled",
			mutate: func(s *dingov1alpha1.DingoNodeSpec) {
				s.Tracing.Endpoint = "http://otel:4318"
			},
			wantErr: "require enabled=true",
		},
		{
			name: "endpoint not a URL",
			mutate: func(s *dingov1alpha1.DingoNodeSpec) {
				s.Tracing = dingov1alpha1.TracingSpec{Enabled: true, Endpoint: "otel:4318"}
			},
			wantErr: "endpoint",
		},
		{
			name: "sample ratio above one",
			mutate: func(s *dingov1alpha1.DingoNodeSpec) {
				s.Tracing = dingov1alpha1.TracingSpec{Enabled: true, SampleRatio: "1.5"}
			},
			wantErr: "sampleRatio",
		},
		{
			name: "always-sample pools without enabled",
			mutate: func(s *dingov1alpha1.DingoNodeSpec) {
				s.Tracing.AlwaysSamplePools = []string{
					"0123456789abcdef0123456789abcdef0123456789abcdef01234567",
				}
			},
			wantErr: "require enabled=true",
		},
		{
			name: "always-sample pool not a pool ID",
			mutate: func(s *dingov1alpha1.DingoNodeSpec) {
				s.Tracing = dingov1alpha1.TracingSpec{
					Enabled:           true,
					AlwaysSamplePools: []string{"not-a-pool"},
				}
			},
			wantErr: "alwaysSamplePools",
		},
		{
			name: "unknown OTLP protocol",
			mutate: func(s *dingov1alpha1.DingoNodeSpec) {
				s.OTLP = &dingov1alpha1.OTLPSpec{
					Logs:     true,
					Protocol: dingov1alpha1.OTLPProtocol("http/json"),
				}
			},
			wantErr: "protocol",
		},
		{
			name: "OTLP endpoint not a URL",
			mutate: func(s *dingov1alpha1.DingoNodeSpec) {
				s.OTLP = &dingov1alpha1.OTLPSpec{
					Logs:     true,
					Endpoint: "otel:4317",
				}
			},
			wantErr: "endpoint",
		},
		{
			name: "unknown log level",
			mutate: func(s *dingov1alpha1.DingoNodeSpec) {
				s.Logging.Level = dingov1alpha1.LogLevel("trace")
			},
			wantErr: "level",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dn := &dingov1alpha1.DingoNode{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "bad",
					Namespace: "tracing-ns",
				},
				Spec: dingov1alpha1.DingoNodeSpec{
					Role:    dingov1alpha1.RoleRelay,
					Network: "preview",
				},
			}
			tc.mutate(&dn.Spec)
			require.ErrorContains(t, c.Create(ctx, dn), tc.wantErr)
		})
	}

	ok := &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: "ok", Namespace: "tracing-ns"},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleRelay,
			Network: "preview",
			Tracing: dingov1alpha1.TracingSpec{
				Enabled:     true,
				Endpoint:    "http://otel:4318",
				SampleRatio: "0.5",
				AlwaysSamplePools: []string{
					"0123456789abcdef0123456789abcdef0123456789abcdef01234567",
					"pool1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq",
				},
			},
			OTLP: &dingov1alpha1.OTLPSpec{
				Endpoint: "http://otel:4317",
				Protocol: dingov1alpha1.OTLPProtocol("grpc"),
				Logs:     true,
				Metrics:  true,
			},
			Logging: dingov1alpha1.LoggingSpec{
				Level:  dingov1alpha1.LogLevel("warn"),
				Format: dingov1alpha1.LogFormat("json"),
			},
		},
	}
	require.NoError(t, c.Create(ctx, ok))
}

func TestCRDHistoryExpiryFrequencyRequiresEnabled(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "history-expiry-ns")
	frequency := &metav1.Duration{Duration: 30 * time.Minute}
	node := func(
		name string,
		spec dingov1alpha1.HistoryExpirySpec,
	) *dingov1alpha1.DingoNode {
		return &dingov1alpha1.DingoNode{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "history-expiry-ns",
			},
			Spec: dingov1alpha1.DingoNodeSpec{
				Role:          dingov1alpha1.RoleRelay,
				Network:       "preview",
				HistoryExpiry: spec,
			},
		}
	}

	require.ErrorContains(t,
		c.Create(ctx, node("frequency-only",
			dingov1alpha1.HistoryExpirySpec{Frequency: frequency})),
		"frequency requires enabled=true")
	require.NoError(t, c.Create(ctx, node("enabled-with-frequency",
		dingov1alpha1.HistoryExpirySpec{Enabled: true, Frequency: frequency})))
	require.NoError(t, c.Create(ctx, node("unset",
		dingov1alpha1.HistoryExpirySpec{})))
	// Dingo refuses a negative frequency at startup, which would crash-loop
	// the pod instead of failing at admission.
	require.ErrorContains(t,
		c.Create(ctx, node("negative-frequency",
			dingov1alpha1.HistoryExpirySpec{
				Enabled:   true,
				Frequency: &metav1.Duration{Duration: -5 * time.Minute},
			})),
		"frequency must be positive")
	require.ErrorContains(t,
		c.Create(ctx, node("zero-frequency",
			dingov1alpha1.HistoryExpirySpec{
				Enabled:   true,
				Frequency: &metav1.Duration{},
			})),
		"frequency must be positive")
}

func TestReconcileKeepsLegacyDataVolumeName(t *testing.T) {
	t.Parallel()
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, dingov1alpha1.AddToScheme(scheme))
	dn := &dingov1alpha1.DingoNode{
		TypeMeta: metav1.TypeMeta{
			APIVersion: dingov1alpha1.GroupVersion.String(),
			Kind:       "DingoNode",
		},
		ObjectMeta: metav1.ObjectMeta{Name: "old", Namespace: "old-ns"},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleRelay,
			Network: "preview",
			Image: dingov1alpha1.ImageSpec{
				Repository: "ghcr.io/blinklabs-io/dingo",
				Tag:        "0.69.0",
			},
		},
	}
	existing := resources.BuildStatefulSet(
		dn,
		resources.RenderOptions{Replicas: 1, DataVolumeName: "data"},
	)
	existing.CreationTimestamp = metav1.Now()
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(existing).
		Build()
	require.NoError(
		t,
		reconcilerFor(c).reconcileResources(context.Background(), dn),
	)

	got := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(context.Background(),
		types.NamespacedName{Name: "old", Namespace: "old-ns"}, got))
	require.Len(t, got.Spec.VolumeClaimTemplates, 1)
	assert.Equal(t, "data", got.Spec.VolumeClaimTemplates[0].Name)
	pod := got.Spec.Template.Spec
	require.Greater(
		t,
		len(pod.InitContainers),
		0,
		"mithril init container expected",
	)
	assertDataMounts(t, pod, "data")
	for _, c := range append(append([]corev1.Container{}, pod.InitContainers...), pod.Containers...) {
		assert.NotContains(t, volumeMountNames(c.VolumeMounts), "dingo-data")
	}
}

// assertDataMounts checks that the node container and the init containers
// that work on the chain database mount the data volume under want, and that
// every other container mounting /data uses the same volume. Containers that
// do not need the data volume may omit it.
func assertDataMounts(t *testing.T, pod corev1.PodSpec, want string) {
	t.Helper()
	mount := corev1.VolumeMount{Name: want, MountPath: "/data"}
	require.NotEmpty(t, pod.Containers)
	assert.Contains(t, pod.Containers[0].VolumeMounts, mount)
	for _, ctr := range pod.InitContainers {
		if ctr.Name == "data-volume-sticky-bit" || ctr.Name == "mithril-sync" {
			assert.Contains(t, ctr.VolumeMounts, mount, ctr.Name)
		}
	}
	for _, ctr := range append(append([]corev1.Container{}, pod.InitContainers...), pod.Containers...) {
		for _, m := range ctr.VolumeMounts {
			if m.MountPath == "/data" {
				assert.Equal(t, want, m.Name, ctr.Name)
			}
		}
	}
}

func volumeMountNames(mounts []corev1.VolumeMount) []string {
	names := make([]string, 0, len(mounts))
	for _, m := range mounts {
		names = append(names, m.Name)
	}
	return names
}

func dataNameNode() *dingov1alpha1.DingoNode {
	return &dingov1alpha1.DingoNode{
		TypeMeta: metav1.TypeMeta{
			APIVersion: dingov1alpha1.GroupVersion.String(),
			Kind:       "DingoNode",
		},
		ObjectMeta: metav1.ObjectMeta{Name: "old", Namespace: "old-ns"},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleRelay,
			Network: "preview",
			Image: dingov1alpha1.ImageSpec{
				Repository: "ghcr.io/blinklabs-io/dingo",
				Tag:        "0.69.0",
			},
		},
	}
}

func dataNameClaim(name string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name:      name,
		Namespace: "old-ns",
		Labels:    map[string]string{"cardano_network": "preview"},
	}}
}

func assertDataVolume(t *testing.T, c client.Client, want string) {
	t.Helper()
	got := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(context.Background(),
		types.NamespacedName{Name: "old", Namespace: "old-ns"}, got))
	require.Len(t, got.Spec.VolumeClaimTemplates, 1)
	assert.Equal(t, want, got.Spec.VolumeClaimTemplates[0].Name)
	assertDataMounts(t, got.Spec.Template.Spec, want)
}

func TestReconcileReusesRetainedDataClaims(t *testing.T) {
	t.Parallel()
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, dingov1alpha1.AddToScheme(scheme))
	for _, tc := range []struct {
		name   string
		claims []string
		want   string
	}{
		{"none", nil, "dingo-data"},
		{"legacy", []string{"data-old-0"}, "data"},
		{"chart", []string{"dingo-data-old-0"}, "dingo-data"},
		{"both", []string{"data-old-0", "dingo-data-old-0"}, "dingo-data"},
		{"other node", []string{"data-old-other-0", "data-older-0"}, "dingo-data"},
		{"malformed ordinal", []string{"data-old-01"}, "dingo-data"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := fake.NewClientBuilder().WithScheme(scheme)
			for _, name := range tc.claims {
				b = b.WithObjects(dataNameClaim(name))
			}
			c := b.Build()
			dn := dataNameNode()
			require.NoError(
				t,
				reconcilerFor(c).reconcileResources(context.Background(), dn),
			)
			assertDataVolume(t, c, tc.want)
		})
	}
}

// Kubernetes binds a claim template to an existing PVC by name alone, so a
// retained claim of another network under the selected name would mount that
// network's database. Such claims must stop the reconcile, while one under a
// name the node will not mount must not.
func TestReconcileRefusesConflictingRetainedDataClaims(t *testing.T) {
	t.Parallel()
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, dingov1alpha1.AddToScheme(scheme))
	labelled := func(name string, labels map[string]string) *corev1.PersistentVolumeClaim {
		pvc := dataNameClaim(name)
		pvc.Labels = labels
		return pvc
	}
	mainnet := map[string]string{"cardano_network": "mainnet"}
	preview := map[string]string{"cardano_network": "preview"}
	for _, tc := range []struct {
		name    string
		claims  []*corev1.PersistentVolumeClaim
		refused string
		want    string
	}{
		{
			name:    "default name of another network",
			claims:  []*corev1.PersistentVolumeClaim{labelled("dingo-data-old-0", mainnet)},
			refused: "dingo-data-old-0",
		},
		{
			name: "selected name with an ordinal of another network",
			claims: []*corev1.PersistentVolumeClaim{
				labelled("dingo-data-old-0", preview),
				labelled("dingo-data-old-1", mainnet),
			},
			refused: "dingo-data-old-1",
		},
		{
			name: "legacy name of another network",
			claims: []*corev1.PersistentVolumeClaim{
				labelled("data-old-0", preview),
				labelled("data-old-1", mainnet),
			},
			refused: "data-old-1",
		},
		{
			name:    "unlabelled claim under the default name",
			claims:  []*corev1.PersistentVolumeClaim{labelled("dingo-data-old-0", nil)},
			refused: "dingo-data-old-0",
		},
		{
			name:   "unmounted legacy name of another network",
			claims: []*corev1.PersistentVolumeClaim{labelled("data-old-0", mainnet)},
			want:   "dingo-data",
		},
		{
			name: "unmounted default name of another network",
			claims: []*corev1.PersistentVolumeClaim{
				labelled("data-old-0", preview),
				labelled("dingo-data-old-0", mainnet),
			},
			want: "data",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := fake.NewClientBuilder().WithScheme(scheme)
			for _, pvc := range tc.claims {
				b = b.WithObjects(pvc)
			}
			c := b.Build()
			err := reconcilerFor(
				c,
			).reconcileResources(context.Background(), dataNameNode())
			if tc.refused == "" {
				require.NoError(t, err)
				assertDataVolume(t, c, tc.want)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.refused)
			sts := &appsv1.StatefulSet{}
			assert.True(t, apierrors.IsNotFound(c.Get(context.Background(),
				types.NamespacedName{Name: "old", Namespace: "old-ns"}, sts)))
		})
	}
}

// The data volume must come from the StatefulSet CreateOrUpdate itself read, so
// a stale earlier read cannot render a mount for a claim template it lacks.
func TestUpsertStatefulSetUsesFetchedClaimTemplate(t *testing.T) {
	t.Parallel()
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, dingov1alpha1.AddToScheme(scheme))
	dn := dataNameNode()
	existing := resources.BuildStatefulSet(
		dn,
		resources.RenderOptions{Replicas: 1, DataVolumeName: "data"},
	)
	existing.CreationTimestamp = metav1.Now()
	stsGets := 0
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(existing).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey,
				obj client.Object, opts ...client.GetOption,
			) error {
				if _, ok := obj.(*appsv1.StatefulSet); ok {
					stsGets++
					if stsGets == 1 {
						return apierrors.NewNotFound(
							appsv1.Resource("statefulsets"),
							key.Name,
						)
					}
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		}).Build()
	require.NoError(
		t,
		reconcilerFor(c).reconcileResources(context.Background(), dn),
	)
	assertDataVolume(t, c, "data")
}

type countingFetcher struct{ calls int }

func (f *countingFetcher) Fetch(
	context.Context,
	string,
) (*forgestatus.Status, error) {
	f.calls++
	return nil, errors.New("unused")
}

// A peer snapshot that cannot be read blocks the rollout but must not stop the
// running producer's KES observation, nor hide the cause from status.
func TestReconcileObservesKESWhilePeerSnapshotUnreadable(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, dingov1alpha1.AddToScheme(scheme))
	dn := blockProducerNode("bp", "snap-ns", "keys", "pool")
	dn.Spec.Topology.PeerSnapshotRef = "missing-snapshot"
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&dingov1alpha1.DingoNode{}).
		WithObjects(dn).Build()
	fetcher := &countingFetcher{}
	r := reconcilerFor(c)
	r.ForgeStatus = fetcher
	ctx := context.Background()

	_, err := r.Reconcile(ctx, ctrl.Request{
		NamespacedName: client.ObjectKeyFromObject(dn),
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing-snapshot")
	assert.Positive(t, fetcher.calls, "KES must still be observed")
	assert.True(t, apierrors.IsNotFound(c.Get(
		ctx, client.ObjectKeyFromObject(dn), &appsv1.StatefulSet{},
	)), "the rollout must stay blocked")
	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), got))
	degraded := meta.FindStatusCondition(got.Status.Conditions, condDegraded)
	require.NotNil(t, degraded)
	assert.Equal(t, reasonPeerSnapshotUnavailable, degraded.Reason)
	assert.Contains(t, degraded.Message, "missing-snapshot")
}
