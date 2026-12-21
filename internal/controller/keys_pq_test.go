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
	"encoding/json"
	"testing"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	"github.com/blinklabs-io/dingo-operator/internal/test/devnet"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

const (
	pqKESType    = "KesSigningKeyPQ_sum6kes_fndsa512_EXPERIMENTAL"
	pqKESHCType  = "KesSigningKeyPQ_sum6kes_fndsa512_hashed_compact_EXPERIMENTAL"
	pqKESMLType  = "KesSigningKeyPQ_sum6kes_mldsa44_EXPERIMENTAL"
	pqVRFType    = "VrfSigningKeyPQ_lav128_EXPERIMENTAL"
	pqOpCertType = "NodeOperationalCertificatePQ_EXPERIMENTAL"
)

// pqEnvelope renders payload (any CBOR-encodable value) as a text envelope.
func pqEnvelope(t *testing.T, envType string, payload any) []byte {
	t.Helper()
	enc, err := cbor.Encode(payload)
	require.NoError(t, err)
	return pqEnvelopeHex(t, envType, hex.EncodeToString(enc))
}

func pqEnvelopeHex(t *testing.T, envType, cborHex string) []byte {
	t.Helper()
	out, err := json.Marshal(map[string]string{
		"type": envType, "description": "test", "cborHex": cborHex,
	})
	require.NoError(t, err)
	return out
}

// pqBundle returns a key bundle whose files carry post-quantum envelopes with
// structured (non byte string) payloads.
func pqBundle(t *testing.T) map[string][]byte {
	t.Helper()
	return map[string][]byte{
		keyFileKES: pqEnvelope(t, pqKESType, []any{
			uint64(0), []byte("kes-state"),
		}),
		keyFileVRF: pqEnvelope(t, pqVRFType, []byte("vrf-seed")),
		keyFileOpCert: pqEnvelope(t, pqOpCertType, []any{
			[]any{[]byte("hot"), uint64(7), uint64(3), []byte("sig")},
			[]byte("cold"),
		}),
	}
}

func pqNode(poolID string) *dingov1alpha1.DingoNode {
	return &dingov1alpha1.DingoNode{
		Spec: dingov1alpha1.DingoNodeSpec{
			Role: dingov1alpha1.RoleBlockProducer,
			BlockProducer: &dingov1alpha1.BlockProducerSpec{
				PoolID:           poolID,
				MaxKESEvolutions: 62,
				Keys:             dingov1alpha1.KeysSpec{SecretRef: "keys"},
			},
		},
	}
}

func TestValidateKeysSecretPostQuantum(t *testing.T) {
	t.Parallel()
	classical, err := mustClassical(t).SecretData(3, 5)
	require.NoError(t, err)

	tests := []struct {
		name    string
		data    map[string][]byte
		wantPQ  bool
		wantErr string
	}{
		{name: "structural PQ bundle", data: pqBundle(t), wantPQ: true},
		{
			name: "hashed-compact KES variant",
			data: withKey(pqBundle(t), keyFileKES, pqEnvelope(
				t, pqKESHCType, []any{uint64(0), []byte("x")},
			)),
			wantPQ: true,
		},
		{
			name: "ML-DSA KES variant",
			data: withKey(pqBundle(t), keyFileKES, pqEnvelope(
				t, pqKESMLType, []any{uint64(0), []byte("x")},
			)),
			wantPQ: true,
		},
		{
			name:   "node.cert name",
			data:   renameKey(pqBundle(t), keyFileOpCert, keyFileNodeCert),
			wantPQ: true,
		},
		{
			name:    "mixed: classical KES with PQ VRF and opcert",
			data:    withKey(pqBundle(t), keyFileKES, classical[keyFileKES]),
			wantErr: "mixes post-quantum and classical",
		},
		{
			name: "mixed: classical opcert",
			data: withKey(
				pqBundle(t),
				keyFileOpCert,
				classical[keyFileOpCert],
			),
			wantErr: "mixes post-quantum and classical",
		},
		{
			name:    "mixed: classical VRF",
			data:    withKey(pqBundle(t), keyFileVRF, classical[keyFileVRF]),
			wantErr: "mixes post-quantum and classical",
		},
		{
			name: "wrong kind: VRF file holds a KES type",
			data: withKey(pqBundle(t), keyFileVRF, pqEnvelope(
				t, pqKESType, []byte("x"),
			)),
			wantErr: keyFileVRF,
		},
		{
			name: "wrong kind: opcert file holds a VRF type",
			data: withKey(pqBundle(t), keyFileOpCert, pqEnvelope(
				t, pqVRFType, []byte("x"),
			)),
			wantErr: keyFileOpCert,
		},
		{
			name: "bad hex",
			data: withKey(pqBundle(t), keyFileKES,
				pqEnvelopeHex(t, pqKESType, "zz")),
			wantErr: "cborHex",
		},
		{
			name: "empty cborHex",
			data: withKey(pqBundle(t), keyFileVRF,
				pqEnvelopeHex(t, pqVRFType, "")),
			wantErr: "holds no key material",
		},
		{
			name: "truncated cbor",
			data: withKey(pqBundle(t), keyFileKES,
				pqEnvelopeHex(t, pqKESType, "8200")),
			wantErr: "cbor",
		},
		{
			name: "trailing bytes",
			data: withKey(pqBundle(t), keyFileKES,
				pqEnvelopeHex(t, pqKESType, "4100"+"00")),
			wantErr: "trailing",
		},
		{
			name:    "not json",
			data:    withKey(pqBundle(t), keyFileOpCert, []byte("nope")),
			wantErr: keyFileOpCert,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// A pool ID that matches nothing in the bundle: the pool-ID
			// check does not apply to a post-quantum bundle.
			dn := pqNode(
				"00112233445566778899aabbccddeeff00112233445566778899aabb",
			)
			state, err := validateKeysSecret(
				&corev1.Secret{Data: tc.data}, dn,
			)
			if tc.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantPQ, state.PostQuantum)
			assert.Zero(t, state.Counter)
		})
	}
}

func TestValidateKeysSecretClassicalNotPostQuantum(t *testing.T) {
	t.Parallel()
	keys := mustClassical(t)
	data, err := keys.SecretData(3, 5)
	require.NoError(t, err)
	dn := pqNode(hex.EncodeToString(keys.PoolID))
	state, err := validateKeysSecret(&corev1.Secret{Data: data}, dn)
	require.NoError(t, err)
	assert.False(t, state.PostQuantum)
	assert.Equal(t, int64(3), state.Counter)
}

func mustClassical(t *testing.T) *devnet.PoolKeys {
	t.Helper()
	keys, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	return keys
}

func renameKey(m map[string][]byte, from, to string) map[string][]byte {
	out := withKey(m, to, m[from])
	delete(out, from)
	return out
}

// A post-quantum bundle must not hold the pod template: a spec change rolls
// the pod, and status says the keys were only checked structurally.
func TestBlockProducerPostQuantumKeysDoNotHoldTemplate(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "pq-ns")

	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-keys", Namespace: "pq-ns"},
		Data:       pqBundle(t),
	}))
	dn := blockProducerNode(
		"bp",
		"pq-ns",
		"pool-keys",
		"00112233445566778899aabbccddeeff00112233445566778899aabb",
	)
	dn.Spec.BlockProducer.Rotation.Mode = dingov1alpha1.RotationModeAssisted
	require.NoError(t, c.Create(ctx, dn))
	reconcile(t, ctx, reconcilerFor(c), "bp", "pq-ns")

	key := types.NamespacedName{Name: "bp", Namespace: "pq-ns"}
	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(ctx, key, got))
	cond := meta.FindStatusCondition(got.Status.Conditions, condKeysValid)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, reasonPostQuantumStructural, cond.Reason)
	assert.Contains(t, cond.Message, "structurally")
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, condDegraded))
	assert.Zero(t, got.Status.OpCert.OnDiskCounter)

	// A spec change that alters the pod template must reach the pod.
	require.NoError(t, c.Get(ctx, key, got))
	got.Spec.Image.Tag = "pq-roll"
	require.NoError(t, c.Update(ctx, got))
	reconcile(t, ctx, reconcilerFor(c), "bp", "pq-ns")
	assert.Equal(t, "ghcr.io/blinklabs-io/dingo:pq-roll",
		podTemplate(t, ctx, c, "bp", "pq-ns").Spec.Containers[0].Image,
		"a validated post-quantum bundle must not hold the template")

	// A malformed PQ file is rejected and holds the template again.
	secret := &corev1.Secret{}
	skey := types.NamespacedName{Name: "pool-keys", Namespace: "pq-ns"}
	require.NoError(t, c.Get(ctx, skey, secret))
	secret.Data[keyFileKES] = pqEnvelopeHex(t, pqKESType, "zz")
	require.NoError(t, c.Update(ctx, secret))
	require.NoError(t, c.Get(ctx, key, got))
	got.Spec.Image.Tag = "held"
	require.NoError(t, c.Update(ctx, got))
	reconcile(t, ctx, reconcilerFor(c), "bp", "pq-ns")
	assert.Equal(t, "ghcr.io/blinklabs-io/dingo:pq-roll",
		podTemplate(t, ctx, c, "bp", "pq-ns").Spec.Containers[0].Image,
		"a malformed post-quantum bundle must hold the template")
	require.NoError(t, c.Get(ctx, key, got))
	cond = meta.FindStatusCondition(got.Status.Conditions, condKeysValid)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
}

// The operator cannot generate post-quantum keys, so Auto rotation refuses
// them instead of failing to parse the staged opcert.
func TestAutoRotateRefusesPostQuantumKeys(t *testing.T) {
	t.Parallel()
	f := newRotateFixture(t)
	secret := f.secret(t)
	secret.Data = pqBundle(t)
	require.NoError(t, f.c.Update(context.Background(), secret))

	f.r.autoRotate(context.Background(), f.dn)

	assert.Zero(t, f.issuer.calls)
	cond := f.issued(t)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, "PostQuantumKeysUnsupported", cond.Reason)
	assert.Equal(t, pqBundle(t), f.secret(t).Data)
}

// A remote signing agent serves classical KES keys only, so a post-quantum
// opcert it cannot sign for is refused rather than rolled onto.
func TestValidateKeysSecretPostQuantumRefusesSigningAgent(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"without kes.skey", "with kes.skey"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			data := pqBundle(t)
			if name == "without kes.skey" {
				delete(data, keyFileKES)
			}
			dn := pqNode(
				"00112233445566778899aabbccddeeff00112233445566778899aabb",
			)
			dn.Spec.BlockProducer.SigningAgent = &dingov1alpha1.SigningAgentSpec{
				Address: "agent:3002",
			}
			_, err := validateKeysSecret(&corev1.Secret{Data: data}, dn)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "signing agent")
			// A pool list requires a signing agent, so the message must not
			// tell the user to remove one.
			assert.Contains(t, err.Error(), "pool list")
			assert.NotContains(t, err.Error(), "remove")
		})
	}
}

// A post-quantum bundle reports a counter that is never above the counter the
// node loaded, so reloadInPlace rolls the pod onto it rather than asking the
// node to reload it in place.
func TestPostQuantumBundleRollsWithReloadInPlace(t *testing.T) {
	t.Parallel()
	state, err := validateKeysSecret(
		&corev1.Secret{Data: pqBundle(t)},
		pqNode("00112233445566778899aabbccddeeff00112233445566778899aabb"),
	)
	require.NoError(t, err)
	for _, loaded := range []*int64{nil, new(int64(0)), new(int64(4))} {
		live := liveKeys{
			exists: true, checksum: "old", static: "static",
			pool: "pool", counter: new(int64(4)),
		}
		out := decideKeysRollout(
			true, live, "new", "static", "pool", state.Counter,
			loaded, new(int64(4)), nil, metav1.Now().Time,
		)
		assert.Equal(t, "new", out.checksum)
		assert.Nil(t, out.pending)
		assert.False(t, out.approve, "the pod must roll, not reload in place")
	}
}

// MonitorOnly keeps the machine-readable structural-only reason for a
// post-quantum bundle while still reporting that the replacement was not
// delivered.
func TestBlockProducerMonitorOnlyPostQuantumKeepsStructuralReason(
	t *testing.T,
) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, "pq-mon-ns")
	secretKey := types.NamespacedName{Name: "pool-keys", Namespace: "pq-mon-ns"}
	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: secretKey.Name, Namespace: secretKey.Namespace,
		},
		Data: pqBundle(t),
	}))
	dn := blockProducerNode(
		"bp", "pq-mon-ns", secretKey.Name,
		"00112233445566778899aabbccddeeff00112233445566778899aabb",
	)
	dn.Spec.BlockProducer.Rotation.Mode = dingov1alpha1.RotationModeMonitorOnly
	require.NoError(t, c.Create(ctx, dn))
	r := reconcilerFor(c)
	reconcile(t, ctx, r, dn.Name, dn.Namespace)

	secret := &corev1.Secret{}
	require.NoError(t, c.Get(ctx, secretKey, secret))
	secret.Data[keyFileKES] = pqEnvelope(t, pqKESType, []any{
		uint64(1), []byte("kes-state-2"),
	})
	require.NoError(t, c.Update(ctx, secret))
	reconcile(t, ctx, r, dn.Name, dn.Namespace)

	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), got))
	cond := meta.FindStatusCondition(got.Status.Conditions, condKeysValid)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, reasonPostQuantumStructural, cond.Reason)
	assert.Contains(t, cond.Message, "structurally")
	assert.Contains(t, cond.Message, "replacement observed without delivery")
}

func pqSecret(
	t *testing.T,
	name, ns string,
	data map[string][]byte,
) *corev1.Secret {
	t.Helper()
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Data:       data,
	}
}

// Two nodes with different Secret names and declared pool IDs that stage the
// same post-quantum key material are one forger: the operator cannot derive a
// pool ID from a post-quantum opcert, so the key material names the pool.
func TestForgerHeldPostQuantumSharedKeyMaterial(t *testing.T) {
	t.Parallel()
	otherVRF := withKey(pqBundle(t), keyFileVRF, pqEnvelope(
		t, pqVRFType, []byte("another-vrf-seed"),
	))
	tests := []struct {
		name string
		data map[string][]byte
		held bool
	}{
		{
			name: "same bundle under another Secret",
			data: pqBundle(t),
			held: true,
		},
		{name: "different key material", data: otherVRF, held: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			first := forgerNode(
				"bp-1",
				"ns-a",
				conflictPoolID,
				"keys-a",
				time.Hour,
			)
			second := forgerNode("bp-2", "ns-a", otherPoolID, "keys-b", 0)
			scheme := runtime.NewScheme()
			require.NoError(t, clientgoscheme.AddToScheme(scheme))
			require.NoError(t, dingov1alpha1.AddToScheme(scheme))
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
				first, second,
				pqSecret(t, "keys-a", "ns-a", pqBundle(t)),
				pqSecret(t, "keys-b", "ns-a", tt.data),
			).Build()
			r := reconcilerFor(c)

			// No StatefulSet or pod exists for either node yet: the
			// identity alone must fence the second.
			err := r.forgerHeld(
				ctx, second, []dingov1alpha1.DingoNode{*first, *second},
			)
			if tt.held {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "bp-1")
				return
			}
			assert.NoError(t, err)
		})
	}
}

// A post-quantum block producer stages kes.skey on its persistent data volume
// and disables in-place key reload (including removing any stale approval
// ConfigMap) even when reloadInPlace is set.
func TestBlockProducerPostQuantumStagesWritableKESKey(t *testing.T) {
	c, ctx := startEnv(t)
	ns := "pq-writable-ns"
	createNamespace(t, ctx, c, ns)

	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-keys", Namespace: ns},
		Data:       pqBundle(t),
	}))
	dn := blockProducerNode(
		"bp",
		ns,
		"pool-keys",
		"00112233445566778899aabbccddeeff00112233445566778899aabb",
	)
	dn.Spec.BlockProducer.Rotation.Mode = dingov1alpha1.RotationModeAssisted
	dn.Spec.BlockProducer.Rotation.ReloadInPlace = true
	require.NoError(t, c.Create(ctx, dn))

	// Pre-create a stale approval ConfigMap to confirm the controller deletes
	// it once it sees a post-quantum bundle.
	staleApproval := resources.BuildKeysApprovalConfigMap(dn, "stale")
	require.NoError(t, c.Create(ctx, staleApproval))

	reconcile(t, ctx, reconcilerFor(c), "bp", ns)

	tpl := podTemplate(t, ctx, c, "bp", ns)
	kesEnv, ok := templateEnv(tpl, resources.KESKeyEnv)
	require.True(t, ok)
	assert.Equal(t, "/data/.pq-kes/kes.skey", kesEnv)
	_, hasWatch := templateEnv(tpl, resources.KeyWatchIntervalEnv)
	assert.False(t, hasWatch)
	assert.Len(t, tpl.Spec.Containers, 1, "no keys sync sidecar for PQ")

	var keysInit *corev1.Container
	for i := range tpl.Spec.InitContainers {
		if tpl.Spec.InitContainers[i].Name == "prepare-block-producer-keys" {
			keysInit = &tpl.Spec.InitContainers[i]
			break
		}
	}
	require.NotNil(t, keysInit)
	var hasDataMount bool
	for _, m := range keysInit.VolumeMounts {
		if m.MountPath == "/data" && !m.ReadOnly {
			hasDataMount = true
			break
		}
	}
	assert.True(t, hasDataMount, "prepare-block-producer-keys must mount /data")

	approval := &corev1.ConfigMap{}
	err := c.Get(ctx, types.NamespacedName{
		Name:      resources.KeysApprovalConfigMapName(dn),
		Namespace: ns,
	}, approval)
	assert.True(
		t,
		apierrors.IsNotFound(err),
		"stale approval ConfigMap must be deleted",
	)
}

// A MonitorOnly block producer whose StatefulSet was created before its keys
// validated (leaving no keys-checksum annotation) initializes its template
// once the bundle validates, and still holds subsequent replacements.
func TestBlockProducerMonitorOnlyInitializesUnstampedTemplate(t *testing.T) {
	c, ctx := startEnv(t)
	ns := "pq-mon-init-ns"
	createNamespace(t, ctx, c, ns)

	secretKey := types.NamespacedName{Name: "pool-keys", Namespace: ns}
	dn := blockProducerNode(
		"bp",
		ns,
		secretKey.Name,
		"00112233445566778899aabbccddeeff00112233445566778899aabb",
	)
	dn.Spec.BlockProducer.Rotation.Mode = dingov1alpha1.RotationModeMonitorOnly
	require.NoError(t, c.Create(ctx, dn))

	// First reconcile with the Secret absent creates an owned StatefulSet with
	// no keys-checksum annotation, matching a node whose keys were rejected
	// before an operator upgrade.
	r := reconcilerFor(c)
	reconcile(t, ctx, r, dn.Name, ns)

	sts := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), sts))
	require.Empty(
		t,
		sts.Spec.Template.Annotations[resources.KeysChecksumAnnotation],
	)

	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: secretKey.Name, Namespace: secretKey.Namespace,
		},
		Data: pqBundle(t),
	}))
	reconcile(t, ctx, r, dn.Name, ns)

	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), sts))
	stampedChecksum := sts.Spec.Template.Annotations[resources.KeysChecksumAnnotation]
	assert.NotEmpty(
		t,
		stampedChecksum,
		"unstamped MonitorOnly StatefulSet must be initialized",
	)
	kesEnv, ok := templateEnv(sts.Spec.Template, resources.KESKeyEnv)
	require.True(t, ok)
	assert.Equal(t, "/data/.pq-kes/kes.skey", kesEnv)

	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), got))
	cond := meta.FindStatusCondition(got.Status.Conditions, condKeysValid)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, reasonPostQuantumStructural, cond.Reason)
	assert.NotContains(t, cond.Message, "replacement observed without delivery")
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, condDegraded))

	// Once stamped, a later replacement in MonitorOnly mode is held.
	secret := &corev1.Secret{}
	require.NoError(t, c.Get(ctx, secretKey, secret))
	secret.Data[keyFileKES] = pqEnvelope(t, pqKESType, []any{
		uint64(1), []byte("kes-state-2"),
	})
	require.NoError(t, c.Update(ctx, secret))
	reconcile(t, ctx, r, dn.Name, ns)

	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), sts))
	assert.Equal(
		t,
		stampedChecksum,
		sts.Spec.Template.Annotations[resources.KeysChecksumAnnotation],
		"subsequent MonitorOnly replacement must keep the stamped template",
	)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), got))
	cond = meta.FindStatusCondition(got.Status.Conditions, condKeysValid)
	require.NotNil(t, cond)
	assert.Contains(t, cond.Message, "replacement observed without delivery")
}
