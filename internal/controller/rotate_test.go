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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/coldsigner"
	"github.com/blinklabs-io/dingo-operator/internal/forgestatus"
	"github.com/blinklabs-io/dingo-operator/internal/kesagent"
	"github.com/blinklabs-io/dingo-operator/internal/onchain"
	"github.com/blinklabs-io/dingo-operator/internal/test/devnet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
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

// countingIssuer wraps an Issuer and counts the opcerts it was asked for.
type countingIssuer struct {
	inner coldsigner.Issuer
	err   error
	calls int
	vkeys [][]byte
	// atts holds the attestation each request carried, nil for none.
	atts []*kesagent.StagedKeyAttestation
	// authorize, when set, decides each request before it is signed, as a
	// signer's grant does.
	authorize func(kesVkey []byte, att *kesagent.StagedKeyAttestation) error
}

func (c *countingIssuer) SignOpCertFromChain(
	ctx context.Context,
	kesVkey []byte,
	chainCounter, kesPeriod uint64,
) (*coldsigner.OpCertResult, error) {
	return c.SignOpCertWithAttestation(
		ctx, kesVkey, chainCounter, kesPeriod, nil,
	)
}

func (c *countingIssuer) SignOpCertWithAttestation(
	ctx context.Context,
	kesVkey []byte,
	chainCounter, kesPeriod uint64,
	att *kesagent.StagedKeyAttestation,
) (*coldsigner.OpCertResult, error) {
	c.calls++
	c.atts = append(c.atts, att)
	c.vkeys = append(c.vkeys, append([]byte(nil), kesVkey...))
	if c.authorize != nil {
		if err := c.authorize(kesVkey, att); err != nil {
			return nil, err
		}
	}
	if c.err != nil {
		return nil, c.err
	}
	return c.inner.SignOpCertFromChain(ctx, kesVkey, chainCounter, kesPeriod)
}

type rotateFixture struct {
	keys   *devnet.PoolKeys
	dn     *dingov1alpha1.DingoNode
	c      client.Client
	r      *DingoNodeReconciler
	issuer *countingIssuer
}

// newRotateFixture builds a block producer on Auto rotation whose running
// opcert (counter 3, start period 100) has two KES periods left, with the
// pool's on-chain counter read a minute ago as 3.
func newRotateFixture(t *testing.T) *rotateFixture {
	t.Helper()
	keys, err := devnet.GeneratePoolKeys(rand.Reader)
	require.NoError(t, err)
	data, err := keys.SecretData(3, 100)
	require.NoError(t, err)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "keys", Namespace: "pools"},
		Data:       data,
	}
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(secret).Build()

	poolID := hex.EncodeToString(keys.PoolID)
	dn := &dingov1alpha1.DingoNode{
		ObjectMeta: metav1.ObjectMeta{Name: "bp", Namespace: "pools"},
		Spec: dingov1alpha1.DingoNodeSpec{
			Role:    dingov1alpha1.RoleBlockProducer,
			Network: "preview",
			BlockProducer: &dingov1alpha1.BlockProducerSpec{
				PoolID:       poolID,
				Keys:         dingov1alpha1.KeysSpec{SecretRef: "keys"},
				NodeToClient: dingov1alpha1.NodeToClientSpec{Enabled: true},
				Rotation: dingov1alpha1.RotationSpec{
					Mode:               dingov1alpha1.RotationModeAuto,
					RenewBeforePeriods: 8,
				},
			},
		},
	}
	dn.Status.KES = dingov1alpha1.KESStatus{
		CurrentPeriod:    160,
		OpCertKESPeriod:  100,
		ExpiryPeriod:     162,
		RemainingPeriods: 2,
	}
	dn.Status.OpCert.OnDiskCounter = 3
	observedOnChain(dn, 3, time.Minute)
	meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
		Type: condRotationDue, Status: metav1.ConditionTrue,
		Reason: "KESExpiringSoon",
	})

	cold, err := coldsigner.NewSecretSigner(keys.ColdSKey)
	require.NoError(t, err)
	issuer := &countingIssuer{inner: cold}
	r := &DingoNodeReconciler{
		Client:    c,
		APIReader: c,
		Scheme:    scheme,
		ColdSigner: func(
			context.Context, *dingov1alpha1.DingoNode,
		) (coldsigner.Issuer, error) {
			return issuer, nil
		},
	}
	return &rotateFixture{keys: keys, dn: dn, c: c, r: r, issuer: issuer}
}

func (f *rotateFixture) secret(t *testing.T) *corev1.Secret {
	t.Helper()
	s := &corev1.Secret{}
	require.NoError(t, f.c.Get(
		context.Background(),
		types.NamespacedName{Name: "keys", Namespace: "pools"},
		s,
	))
	return s
}

func (f *rotateFixture) issued(t *testing.T) *metav1.Condition {
	t.Helper()
	return meta.FindStatusCondition(f.dn.Status.Conditions, condOpCertIssued)
}

func TestAutoRotateIssuesFromOnChainCounter(t *testing.T) {
	f := newRotateFixture(t)
	before := f.secret(t)

	f.r.autoRotate(context.Background(), f.dn)

	require.Equal(t, 1, f.issuer.calls)
	after := f.secret(t)
	state, err := validateKeysSecret(after, f.dn)
	require.NoError(t, err)
	assert.Equal(t, int64(4), state.Counter)
	assert.Equal(t, int64(160), state.KESPeriod)
	assert.NotEqual(t, before.Data[keyFileKES], after.Data[keyFileKES])
	assert.Equal(t, before.Data[keyFileVRF], after.Data[keyFileVRF])
	cond := f.issued(t)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
}

// The running pod keeps reporting the old opcert until it rolls and is
// scraped again, so RotationDue stays True across several reconciles. Only
// the first may issue.
func TestAutoRotateIssuesOnce(t *testing.T) {
	f := newRotateFixture(t)

	f.r.autoRotate(context.Background(), f.dn)
	staged := f.secret(t)
	f.r.autoRotate(context.Background(), f.dn)

	assert.Equal(t, 1, f.issuer.calls)
	assert.Equal(t, staged.Data, f.secret(t).Data)
}

// A Secret that only carries the dingo chart's node.cert keeps that name.
func TestAutoRotateKeepsNodeCertName(t *testing.T) {
	f := newRotateFixture(t)
	s := f.secret(t)
	s.Data[keyFileNodeCert] = s.Data[keyFileOpCert]
	delete(s.Data, keyFileOpCert)
	require.NoError(t, f.c.Update(context.Background(), s))

	f.r.autoRotate(context.Background(), f.dn)

	after := f.secret(t)
	assert.Empty(t, after.Data[keyFileOpCert])
	state, err := validateKeysSecret(after, f.dn)
	require.NoError(t, err)
	assert.Equal(t, int64(4), state.Counter)
}

func TestAutoRotateSkips(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*rotateFixture)
	}{
		{
			name: "assisted mode",
			mutate: func(f *rotateFixture) {
				rotation := &f.dn.Spec.BlockProducer.Rotation
				rotation.Mode = dingov1alpha1.RotationModeAssisted
			},
		},
		{
			name: "rotation not due",
			mutate: func(f *rotateFixture) {
				meta.SetStatusCondition(
					&f.dn.Status.Conditions,
					metav1.Condition{
						Type: condRotationDue, Status: metav1.ConditionFalse,
						Reason: "KESHealthy",
					},
				)
			},
		},
		{
			// A pod of several that cannot be scraped mid-roll.
			name: "rotation unknown",
			mutate: func(f *rotateFixture) {
				setRotationDueUnknown(
					f.dn, "MetricsUnavailable", "one replica unscrapable",
				)
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newRotateFixture(t)
			tc.mutate(f)
			before := f.secret(t)

			f.r.autoRotate(context.Background(), f.dn)

			assert.Zero(t, f.issuer.calls)
			assert.Equal(t, before.Data, f.secret(t).Data)
			assert.Nil(t, f.issued(t))
		})
	}
}

func TestAutoRotateRefuses(t *testing.T) {
	tests := []struct {
		name       string
		mutate     func(*testing.T, *rotateFixture)
		wantReason string
		wantCalls  int
	}{
		{
			name: "on-chain counter stale",
			mutate: func(_ *testing.T, f *rotateFixture) {
				observedOnChain(f.dn, 3, time.Hour)
			},
			wantReason: "OnChainCounterUnknown",
		},
		{
			name: "KES period not scraped",
			mutate: func(_ *testing.T, f *rotateFixture) {
				f.dn.Status.KES = dingov1alpha1.KESStatus{}
			},
			wantReason: "KESPeriodUnknown",
		},
		{
			name: "signer unavailable",
			mutate: func(_ *testing.T, f *rotateFixture) {
				f.r.ColdSigner = func(
					context.Context, *dingov1alpha1.DingoNode,
				) (coldsigner.Issuer, error) {
					return nil, errors.New("mtls secret missing")
				}
			},
			wantReason: "ColdSignerUnavailable",
		},
		{
			name: "signer refuses",
			mutate: func(_ *testing.T, f *rotateFixture) {
				f.issuer.err = coldsigner.ErrCounterConflict
			},
			wantReason: "IssueFailed",
			wantCalls:  1,
		},
		{
			// Another pool's cold key signs a self-consistent opcert: the
			// operator must not stage it.
			name: "signer holds another pool's key",
			mutate: func(t *testing.T, f *rotateFixture) {
				other, err := devnet.GeneratePoolKeys(rand.Reader)
				require.NoError(t, err)
				cold, err := coldsigner.NewSecretSigner(other.ColdSKey)
				require.NoError(t, err)
				f.issuer.inner = cold
			},
			wantReason: "IssuedBundleRejected",
			wantCalls:  1,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newRotateFixture(t)
			tc.mutate(t, f)
			before := f.secret(t)

			f.r.autoRotate(context.Background(), f.dn)

			assert.Equal(t, tc.wantCalls, f.issuer.calls)
			assert.Equal(t, before.Data, f.secret(t).Data)
			cond := f.issued(t)
			require.NotNil(t, cond)
			assert.Equal(t, metav1.ConditionFalse, cond.Status)
			assert.Equal(t, tc.wantReason, cond.Reason)
		})
	}
}

func TestIssuerForReadsSignerSecrets(t *testing.T) {
	f := newRotateFixture(t)
	f.r.ColdSigner = nil
	ctx := context.Background()
	coldEnv := rawKeyEnvelope(
		t, "StakePoolSigningKey_ed25519", f.keys.ColdSKey.Seed(),
	)
	require.NoError(t, f.c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "cold", Namespace: "pools"},
		Data:       map[string][]byte{keyFileCold: coldEnv},
	}))
	f.dn.Spec.BlockProducer.Rotation.ColdSigner = dingov1alpha1.ColdSignerSpec{
		Type:      dingov1alpha1.ColdSignerSecret,
		SecretRef: "cold",
	}

	f.r.autoRotate(ctx, f.dn)

	state, err := validateKeysSecret(f.secret(t), f.dn)
	require.NoError(t, err)
	assert.Equal(t, int64(4), state.Counter)

	f.dn.Spec.BlockProducer.Rotation.ColdSigner = dingov1alpha1.ColdSignerSpec{
		Type:          dingov1alpha1.ColdSignerBursa,
		Endpoint:      "https://signer:8443",
		MTLSSecretRef: "absent",
	}
	_, err = f.r.issuerFor(ctx, f.dn)
	require.ErrorContains(t, err, "absent")

	// A Secret without a client certificate would sign in unauthenticated.
	f.dn.Spec.BlockProducer.Rotation.ColdSigner.MTLSSecretRef = "cold"
	_, err = f.r.issuerFor(ctx, f.dn)
	require.ErrorContains(t, err, signerSecretCert)
}

// A failure after the signer was reached must not reach it again on the next
// reconcile: a signer that is down would otherwise cost a round trip, or a
// timeout, on every pass.
func TestAutoRotateBacksOffAfterFailure(t *testing.T) {
	f := newRotateFixture(t)
	f.issuer.err = errors.New("signer unreachable")
	ctx := context.Background()

	f.r.autoRotate(ctx, f.dn)
	f.r.autoRotate(ctx, f.dn)

	assert.Equal(t, 1, f.issuer.calls)
	cond := f.issued(t)
	require.NotNil(t, cond)
	assert.Equal(t, "IssueFailed", cond.Reason)

	// Once the retry interval has passed, the next pass tries again.
	f.r.issueMu.Lock()
	at := f.r.issueFailures[client.ObjectKeyFromObject(f.dn)]
	at.at = at.at.Add(-issueRetryInterval)
	f.r.issueFailures[client.ObjectKeyFromObject(f.dn)] = at
	f.r.issueMu.Unlock()
	f.r.autoRotate(ctx, f.dn)
	assert.Equal(t, 2, f.issuer.calls)
	require.Len(t, f.issuer.vkeys, 2)
	assert.NotEqual(t, f.issuer.vkeys[0], f.issuer.vkeys[1],
		"a signer without exact-key grants gets a fresh retry key")
}

// Bursa grants opcert issuance to exact KES verification keys. A refused
// request must retain its generated key so granting the reported key makes the
// next attempt succeed instead of requesting a different, ungranted key.
func TestAutoRotateReusesBursaGrantedKey(t *testing.T) {
	f := newRotateFixture(t)
	rotation := &f.dn.Spec.BlockProducer.Rotation
	rotation.ColdSigner.Type = dingov1alpha1.ColdSignerBursa
	f.issuer.err = errors.New("KES verification key is not granted")
	ctx := context.Background()

	f.r.autoRotate(ctx, f.dn)

	require.Len(t, f.issuer.vkeys, 1)
	first := append([]byte(nil), f.issuer.vkeys[0]...)
	pending := f.secret(t)
	require.NotEmpty(t, pending.Data[keyFilePendingKES])
	assert.Equal(t, staticKeysChecksum(pending.Data),
		staticKeysChecksum(mapWithout(pending.Data, keyFilePendingKES)))
	assert.Equal(t,
		keysChecksum(&corev1.Secret{Data: pending.Data}),
		keysChecksum(&corev1.Secret{
			Data: mapWithout(pending.Data, keyFilePendingKES),
		}),
		"a retained pending key must not change the rollout checksum")
	cond := f.issued(t)
	require.NotNil(t, cond)
	assert.Contains(t, cond.Message, hex.EncodeToString(first))

	f.issuer.err = nil
	f.r.issueMu.Lock()
	at := f.r.issueFailures[client.ObjectKeyFromObject(f.dn)]
	at.at = at.at.Add(-issueRetryInterval)
	f.r.issueFailures[client.ObjectKeyFromObject(f.dn)] = at
	f.r.issueMu.Unlock()
	f.r.autoRotate(ctx, f.dn)

	require.Len(t, f.issuer.vkeys, 2)
	assert.Equal(t, first, f.issuer.vkeys[1])
	after := f.secret(t)
	assert.NotContains(t, after.Data, keyFilePendingKES)
	active, err := pendingKESVKey(after.Data[keyFileKES])
	require.NoError(t, err)
	assert.Equal(t, first, active)
}

func mapWithout(data map[string][]byte, key string) map[string][]byte {
	result := make(map[string][]byte, len(data))
	for name, value := range data {
		if name != key {
			result[name] = value
		}
	}
	return result
}

// Without update access to the keys Secret the write would fail after the
// signer had signed; the operator checks the write first and never asks.
func TestAutoRotateChecksWriteBeforeSigning(t *testing.T) {
	f := newRotateFixture(t)
	s := f.secret(t)
	s.ResourceVersion = ""
	denied := fake.NewClientBuilder().WithScheme(f.c.Scheme()).WithObjects(s).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(
				context.Context, client.WithWatch, client.Object,
				...client.UpdateOption,
			) error {
				return apierrors.NewForbidden(
					corev1.Resource("secrets"), "keys",
					errors.New("update not granted"),
				)
			},
		}).Build()
	f.c, f.r.Client, f.r.APIReader = denied, denied, denied

	f.r.autoRotate(context.Background(), f.dn)

	assert.Zero(t, f.issuer.calls)
	cond := f.issued(t)
	require.NotNil(t, cond)
	assert.Equal(t, "SecretUpdateFailed", cond.Reason)
}

// A pool that has forged on its first opcert has an on-chain counter of 0.
// That is a known counter, not a missing one.
func TestAutoRotateFromOnChainCounterZero(t *testing.T) {
	f := newRotateFixture(t)
	s := f.secret(t)
	data, err := f.keys.SecretData(0, 100)
	require.NoError(t, err)
	s.Data = data
	require.NoError(t, f.c.Update(context.Background(), s))
	f.dn.Status.OpCert.OnDiskCounter = 0
	observedOnChain(f.dn, 0, time.Minute)

	f.r.autoRotate(context.Background(), f.dn)

	require.Equal(t, 1, f.issuer.calls)
	state, err := validateKeysSecret(f.secret(t), f.dn)
	require.NoError(t, err)
	assert.Equal(t, int64(1), state.Counter)
}

// A renewal window at least as long as the KES window makes every new bundle
// due the moment it is staged; issuing would never stop.
func TestAutoRotateRefusesRenewWindowAtKESWindow(t *testing.T) {
	f := newRotateFixture(t)
	f.dn.Spec.BlockProducer.Rotation.RenewBeforePeriods = 62

	f.r.autoRotate(context.Background(), f.dn)

	assert.Zero(t, f.issuer.calls)
	cond := f.issued(t)
	require.NotNil(t, cond)
	assert.Equal(t, "RenewWindowTooLong", cond.Reason)
}

// A staged bundle that fails validation (here, below the on-chain counter)
// is no reason to wait: it can never be rolled out.
func TestAutoRotateReplacesRejectedStagedBundle(t *testing.T) {
	f := newRotateFixture(t)
	s := f.secret(t)
	data, err := f.keys.SecretData(3, 160)
	require.NoError(t, err)
	s.Data = data
	require.NoError(t, f.c.Update(context.Background(), s))
	observedOnChain(f.dn, 4, time.Minute)

	f.r.autoRotate(context.Background(), f.dn)

	require.Equal(t, 1, f.issuer.calls)
	state, err := validateKeysSecret(f.secret(t), f.dn)
	require.NoError(t, err)
	assert.Equal(t, int64(5), state.Counter)
}

// Issue = on-chain + 1 even when the staged opcert already carries that
// number: the pool has not forged with it, so it is reissued for a new key.
func TestAutoRotateReissuesUnforgedCounter(t *testing.T) {
	f := newRotateFixture(t)
	observedOnChain(f.dn, 2, time.Minute)

	f.r.autoRotate(context.Background(), f.dn)

	state, err := validateKeysSecret(f.secret(t), f.dn)
	require.NoError(t, err)
	assert.Equal(t, int64(3), state.Counter)
	assert.Equal(t, int64(160), state.KESPeriod)
}

// An invalid spec is reported, but must not blind the operator to a running
// node: KES status and RotationDue keep updating, and the node is requeued so
// they keep updating once nothing else triggers a reconcile. Nothing is issued
// under a spec validateSpec rejected, since that would bypass the checks
// validateAutoRotation applies.
func TestReconcileInvalidSpecKeepsObservingKES(t *testing.T) {
	t.Parallel()
	f := newRotateFixture(t)
	// Not caught by a CRD rule; only validateSpec rejects it.
	f.dn.Spec.Network = ""
	f.dn.Status.KES = dingov1alpha1.KESStatus{}
	meta.RemoveStatusCondition(&f.dn.Status.Conditions, condRotationDue)
	require.Error(t, validateSpec(f.dn))

	secret := f.secret(t)
	secret.ResourceVersion = ""
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, dingov1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(secret, f.dn).WithStatusSubresource(f.dn).Build()
	f.r.Client, f.r.APIReader, f.r.Scheme = c, c, scheme
	f.r.ForgeStatus = &statusFetcher{st: &forgestatus.Status{
		HasKESData:            true,
		CurrentKESPeriod:      160,
		OpCertStartKESPeriod:  100,
		OpCertExpiryKESPeriod: 162,
		RemainingKESPeriods:   2,
	}}

	res, err := f.r.Reconcile(
		context.Background(),
		ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.dn)},
	)
	require.NoError(t, err)
	assert.Positive(t, res.RequeueAfter, "node must be requeued")

	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(
		context.Background(), client.ObjectKeyFromObject(f.dn), got,
	))
	assert.Equal(t, int64(160), got.Status.KES.CurrentPeriod)
	assert.True(t, meta.IsStatusConditionTrue(
		got.Status.Conditions, condRotationDue,
	))
	assert.Zero(t, f.issuer.calls, "no issuance under a rejected spec")

	degraded := meta.FindStatusCondition(got.Status.Conditions, condDegraded)
	require.NotNil(t, degraded)
	assert.Equal(t, "InvalidSpec", degraded.Reason)
	ready := meta.FindStatusCondition(got.Status.Conditions, condReady)
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionFalse, ready.Status)
	assert.Equal(t, "InvalidSpec", ready.Reason)
	assert.Equal(t, "Degraded", got.Status.Phase)
}

// A rejected spec must neither issue nor dial node-to-client for the on-chain
// counter. The stub answers with a usable counter, so a stale observation that
// a reconcile refreshed would let Auto rotation issue.
func TestReconcileInvalidSpecNeverIssues(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		counter time.Duration
		mutate  func(*dingov1alpha1.DingoNode)
	}{
		{"mainnet secret signer", time.Minute, func(dn *dingov1alpha1.DingoNode) {
			dn.Spec.Network = "mainnet"
			rotation := &dn.Spec.BlockProducer.Rotation
			rotation.ColdSigner.Type = dingov1alpha1.ColdSignerSecret
		}},
		// Rejected for a field Auto rotation does not read, on a known
		// network, so a refreshed counter alone would let it issue.
		{"stale counter", 20 * time.Minute, func(dn *dingov1alpha1.DingoNode) {
			dn.Spec.RelayService.NodePort = 30001
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newRotateFixture(t)
			tc.mutate(f.dn)
			observedOnChain(f.dn, 3, tc.counter)
			require.Error(t, validateSpec(f.dn))

			secret := f.secret(t)
			secret.ResourceVersion = ""
			scheme := runtime.NewScheme()
			require.NoError(t, clientgoscheme.AddToScheme(scheme))
			require.NoError(t, dingov1alpha1.AddToScheme(scheme))
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithObjects(secret, f.dn).WithStatusSubresource(f.dn).Build()
			f.r.Client, f.r.APIReader, f.r.Scheme = c, c, scheme
			f.r.ForgeStatus = &statusFetcher{st: &forgestatus.Status{
				HasKESData:            true,
				CurrentKESPeriod:      160,
				OpCertStartKESPeriod:  100,
				OpCertExpiryKESPeriod: 162,
				RemainingKESPeriods:   2,
			}}
			stub := &stubOnChain{
				counter: onchain.Counter{Value: 3, Found: true},
			}
			f.r.OnChain = stub
			_, err := f.r.Reconcile(
				context.Background(),
				ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.dn)},
			)
			require.NoError(t, err)
			assert.Zero(t, f.issuer.calls, "no issuance under a rejected spec")
			assert.Zero(t, stub.calls, "no on-chain dial under a rejected spec")
		})
	}
}

// A block producer rejected for a missing spec.blockProducer cannot be
// observed for KES, so earlier KES status and RotationDue must not be left as
// if they were current.
func TestReconcileInvalidSpecWithoutBlockProducerClearsKES(t *testing.T) {
	t.Parallel()
	f := newRotateFixture(t)
	f.dn.Spec.BlockProducer = nil
	f.dn.Status.KES = dingov1alpha1.KESStatus{
		CurrentPeriod: 150, RemainingPeriods: 12,
	}
	meta.SetStatusCondition(&f.dn.Status.Conditions, metav1.Condition{
		Type: condRotationDue, Status: metav1.ConditionFalse,
		Reason: "KESHealthy", Message: "12 KES periods remaining",
	})
	require.Error(t, validateSpec(f.dn))

	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, dingov1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(f.dn).WithStatusSubresource(f.dn).Build()
	f.r.Client, f.r.APIReader, f.r.Scheme = c, c, scheme
	f.r.ForgeStatus = &statusFetcher{st: &forgestatus.Status{
		HasKESData:            true,
		CurrentKESPeriod:      160,
		OpCertStartKESPeriod:  100,
		OpCertExpiryKESPeriod: 162,
		RemainingKESPeriods:   2,
	}}

	_, err := f.r.Reconcile(
		context.Background(),
		ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.dn)},
	)
	require.NoError(t, err)

	got := &dingov1alpha1.DingoNode{}
	require.NoError(t, c.Get(
		context.Background(), client.ObjectKeyFromObject(f.dn), got,
	))
	assert.Equal(t, dingov1alpha1.KESStatus{}, got.Status.KES)
	due := meta.FindStatusCondition(got.Status.Conditions, condRotationDue)
	require.NotNil(t, due)
	assert.Equal(t, metav1.ConditionUnknown, due.Status)
	assert.Equal(t, "InvalidSpec", due.Reason)
}

// Ledger pipeline health and tip-stall tracking must keep updating under an
// invalid spec too, and their result must reach the persisted status.
func TestReconcileInvalidSpecKeepsObservingPipeline(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		st     *forgestatus.Status
		scrape int
		reason string
	}{
		{"wedged pipeline", &forgestatus.Status{
			HasPipelineStuckMetric: true, HasPipelineHaltedMetric: true,
			PipelineStuck: true, TipSlot: 1000, HasTipSlot: true,
		}, 1, "LedgerPipelineStuck"},
		{"stalled tip", tipStatus(1000), 2, reasonTipNotAdvancing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newRotateFixture(t)
			f.dn.Spec.Network = ""
			require.Error(t, validateSpec(f.dn))

			secret := f.secret(t)
			secret.ResourceVersion = ""
			scheme := runtime.NewScheme()
			require.NoError(t, clientgoscheme.AddToScheme(scheme))
			require.NoError(t, dingov1alpha1.AddToScheme(scheme))
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithObjects(secret, f.dn).WithStatusSubresource(f.dn).Build()
			clock := &tipClock{
				now: time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC),
			}
			f.r.Client, f.r.APIReader, f.r.Scheme = c, c, scheme
			f.r.ForgeStatus = &statusFetcher{st: tc.st}
			f.r.TipStallThreshold = tipThreshold
			f.r.Now = clock.Now

			for range tc.scrape {
				_, err := f.r.Reconcile(
					context.Background(),
					ctrl.Request{
						NamespacedName: client.ObjectKeyFromObject(f.dn),
					},
				)
				require.NoError(t, err)
				clock.now = clock.now.Add(tipThreshold + time.Minute)
			}

			got := &dingov1alpha1.DingoNode{}
			require.NoError(t, c.Get(
				context.Background(), client.ObjectKeyFromObject(f.dn), got,
			))
			cond := meta.FindStatusCondition(
				got.Status.Conditions, condPipelineHealthy,
			)
			require.NotNil(t, cond)
			assert.Equal(t, metav1.ConditionFalse, cond.Status)
			assert.Equal(t, tc.reason, cond.Reason)
			assert.Equal(t, int64(1000), got.Status.Tip.Slot)
			require.NotNil(t, got.Status.Tip.LastProgressAt)
			assert.Zero(t, f.issuer.calls, "no issuance under a rejected spec")
		})
	}
}

// The profile of the cold signer spec must reach the signer request; without
// it a signer holding the key in several profiles refuses to choose.
func TestIssuerForSendsBursaProfile(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, profile string
	}{
		{"set", "otg@preview"},
		{"empty", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newRotateFixture(t)
			f.r.ColdSigner = nil
			ctx := context.Background()

			got := make(chan map[string]any, 1)
			srv := httptest.NewTLSServer(http.HandlerFunc(
				func(w http.ResponseWriter, r *http.Request) {
					body := map[string]any{}
					_ = json.NewDecoder(r.Body).Decode(&body)
					got <- body
					http.Error(w, "stop", http.StatusBadGateway)
				},
			))
			t.Cleanup(srv.Close)

			priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
			require.NoError(t, err)
			tmpl := &x509.Certificate{
				SerialNumber: big.NewInt(1),
				Subject:      pkix.Name{CommonName: "dingo-operator"},
				NotBefore:    time.Now().Add(-time.Hour),
				NotAfter:     time.Now().Add(time.Hour),
				ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
			}
			der, err := x509.CreateCertificate(
				rand.Reader, tmpl, tmpl, &priv.PublicKey, priv,
			)
			require.NoError(t, err)
			keyDER, err := x509.MarshalECPrivateKey(priv)
			require.NoError(t, err)
			require.NoError(t, f.c.Create(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name: "signer-mtls", Namespace: "pools",
				},
				Data: map[string][]byte{
					signerSecretCert: pem.EncodeToMemory(
						&pem.Block{Type: "CERTIFICATE", Bytes: der},
					),
					signerSecretKey: pem.EncodeToMemory(
						&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER},
					),
					signerSecretCA: pem.EncodeToMemory(&pem.Block{
						Type: "CERTIFICATE", Bytes: srv.Certificate().Raw,
					}),
				},
			}))
			rotation := &f.dn.Spec.BlockProducer.Rotation
			rotation.ColdSigner = dingov1alpha1.ColdSignerSpec{
				Type:          dingov1alpha1.ColdSignerBursa,
				Endpoint:      srv.URL,
				MTLSSecretRef: "signer-mtls",
				ColdKeyHash:   strings.Repeat("ab", 28),
				Profile:       tc.profile,
			}

			issuer, err := f.r.issuerFor(ctx, f.dn)
			require.NoError(t, err)
			_, err = issuer.SignOpCertFromChain(ctx, make([]byte, 32), 4, 900)
			require.Error(t, err) // the stub signer refuses

			select {
			case body := <-got:
				if tc.profile == "" {
					assert.NotContains(t, body, "profile")
				} else {
					assert.Equal(t, tc.profile, body["profile"])
				}
			case <-time.After(10 * time.Second):
				t.Fatal("signer received no request")
			}
		})
	}
}
