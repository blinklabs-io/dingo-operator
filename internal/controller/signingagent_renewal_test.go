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

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const priorCertChecksum = "written-by-an-earlier-operator"

// agentCertProducer returns a producer "bp" that presents a client certificate
// to its signing agent, as a single-pool or a pool-list node, with the Secrets
// it needs.
func agentCertProducer(
	t *testing.T,
	ns string,
	poolList bool,
	image dingov1alpha1.ImageSpec,
) (*dingov1alpha1.DingoNode, []client.Object) {
	t.Helper()
	pools := newTestPools(t, "a", "b")
	crt, key := testClientCertPair(t)
	objs := []client.Object{&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "agent-client", Namespace: ns},
		Data:       map[string][]byte{"tls.crt": crt, "tls.key": key},
	}}
	var dn *dingov1alpha1.DingoNode
	if poolList {
		dn = poolListNode("bp", ns, 0, pools...)
		dn.CreationTimestamp = metav1.Time{}
		for _, p := range pools {
			objs = append(objs, poolSecret(t, ns, p, 1))
		}
	} else {
		dn = blockProducerNode("bp", ns, pools[0].secret, pools[0].id)
		dn.Spec.BlockProducer.Rotation.Mode = dingov1alpha1.RotationModeAssisted
		dn.Spec.BlockProducer.SigningAgent = &dingov1alpha1.SigningAgentSpec{
			Address:          "kes-agent.signing.svc:7000",
			ServerSPKISHA256: testSPKIPin,
		}
		objs = append(objs, poolSecret(t, ns, pools[0], 1))
	}
	dn.Spec.Image = image
	dn.Spec.BlockProducer.SigningAgent.ClientCertSecretRef = "agent-client"
	return dn, objs
}

func producerSTS(
	t *testing.T,
	c client.Client,
	ns string,
) *appsv1.StatefulSet {
	t.Helper()
	sts := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(
		context.Background(), types.NamespacedName{Name: "bp", Namespace: ns},
		sts,
	))
	return sts
}

// setLiveCertChecksum makes the live template carry sum, or no checksum when
// sum is empty, as an earlier operator left it.
func setLiveCertChecksum(t *testing.T, c client.Client, ns, sum string) {
	t.Helper()
	sts := producerSTS(t, c, ns)
	if sum == "" {
		delete(
			sts.Spec.Template.Annotations,
			resources.SigningAgentCertChecksumAnnotation,
		)
	} else {
		sts.Spec.Template.
			Annotations[resources.SigningAgentCertChecksumAnnotation] = sum
	}
	require.NoError(t, c.Update(context.Background(), sts))
}

// renewAgentCert replaces the agent client certificate and returns the
// checksum of the new pair.
func renewAgentCert(t *testing.T, c client.Client, ns string) string {
	t.Helper()
	ctx := context.Background()
	secret := &corev1.Secret{}
	require.NoError(t, c.Get(ctx, types.NamespacedName{
		Name: "agent-client", Namespace: ns,
	}, secret))
	crt, key := testClientCertPair(t)
	secret.Data = map[string][]byte{"tls.crt": crt, "tls.key": key}
	require.NoError(t, c.Update(ctx, secret))
	return signingAgentCertChecksum(secret.Data)
}

// A renewed agent client certificate, and an operator upgrade onto a pod with
// or without the checksum, leave the pod alone on an image that reloads the
// pair, and roll it on one that is older or of unknown version.
func TestSigningAgentCertRenewal(t *testing.T) {
	c, ctx := startEnv(t)
	digest := "sha256:" + strings.Repeat("a", 64)
	images := []struct {
		name  string
		image dingov1alpha1.ImageSpec
		rolls bool
	}{
		{
			name: "reloads",
			image: dingov1alpha1.ImageSpec{
				Tag: resources.MinBarkTLSVersion,
			},
		},
		{
			name: "declared",
			image: dingov1alpha1.ImageSpec{
				Digest:            digest,
				CapabilityVersion: resources.MinBarkTLSVersion,
			},
		},
		{
			name:  "older",
			image: dingov1alpha1.ImageSpec{Tag: "0.103.3"},
			rolls: true,
		},
		{
			name: "unknown",
			image: dingov1alpha1.ImageSpec{
				Repository: "example.com/dingo", Tag: "nightly",
			},
			rolls: true,
		},
	}
	for _, img := range images {
		for mode, poolList := range map[string]bool{
			"single": false, "pools": true,
		} {
			for prior, sum := range map[string]string{
				"annotated": priorCertChecksum, "bare": "",
			} {
				ns := "renew-" + img.name + "-" + mode + "-" + prior
				t.Run(ns, func(t *testing.T) {
					createNamespace(t, ctx, c, ns)
					dn, objs := agentCertProducer(t, ns, poolList, img.image)
					for _, o := range append(objs, dn) {
						require.NoError(t, c.Create(ctx, o))
					}
					r := reconcilerFor(c)
					reconcile(t, ctx, r, "bp", ns)
					_, created := producerSTS(t, c, ns).Spec.Template.
						Annotations[resources.SigningAgentCertChecksumAnnotation]
					assert.Equal(t, img.rolls, created,
						"checksum on a new StatefulSet")
					setLiveCertChecksum(t, c, ns, sum)
					before := producerSTS(t, c, ns)

					renewed := renewAgentCert(t, c, ns)
					reconcile(t, ctx, r, "bp", ns)

					after := producerSTS(t, c, ns)
					got := after.Spec.Template.
						Annotations[resources.SigningAgentCertChecksumAnnotation]
					if img.rolls {
						assert.Equal(t, renewed, got)
						assert.Greater(t, after.Generation, before.Generation)
						return
					}
					assert.Equal(t, sum, got)
					assert.Equal(t, before.Spec.Template, after.Spec.Template)
					assert.Equal(t, before.Generation, after.Generation,
						"a renewal must not start a rollout")
				})
			}
		}
	}
}

// The API server refuses a new digest without a capabilityVersion, but one
// stored before that rule stays. Its tag proves nothing about the content.
func TestSigningAgentCertRenewalRollsUndeclaredDigest(t *testing.T) {
	t.Parallel()
	for name, poolList := range map[string]bool{"single": false, "pools": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			dn, objs := agentCertProducer(
				t, "ns", poolList, dingov1alpha1.ImageSpec{
					Tag:    resources.MinBarkTLSVersion,
					Digest: "sha256:" + strings.Repeat("a", 64),
				},
			)
			dn.UID = "bp-uid"
			c := conflictClient(t, append(objs, dn)...)
			r := reconcilerFor(c)
			require.NoError(t, r.reconcileResources(ctx, dn))
			sts := producerSTS(t, c, "ns")
			// The API server stamps this; the update path keys on it.
			sts.CreationTimestamp = metav1.Now()
			require.NoError(t, c.Update(ctx, sts))

			renewed := renewAgentCert(t, c, "ns")
			require.NoError(t, r.reconcileResources(ctx, dn))
			assert.Equal(t, renewed, producerSTS(t, c, "ns").Spec.Template.
				Annotations[resources.SigningAgentCertChecksumAnnotation])
		})
	}
}

// A checksum that differs from the live one exempts a node from pacing, so a
// renewal the pod does not need must not look like one: another template
// change would then roll the producer beside a node already rolling.
func TestSigningAgentCertRenewalKeepsPacing(t *testing.T) {
	c, ctx := startEnv(t)
	createNamespace(t, ctx, c, paceNS)
	peer := paceRelay("a", "preview")
	peer.UID = ""
	dn, objs := agentCertProducer(t, paceNS, false, dingov1alpha1.ImageSpec{
		Tag: resources.MinBarkTLSVersion,
	})
	for _, o := range append(objs, peer, dn) {
		require.NoError(t, c.Create(ctx, o))
	}
	r := reconcilerFor(c)
	reconcile(t, ctx, r, "a", paceNS)
	reconcile(t, ctx, r, "bp", paceNS)
	setLiveCertChecksum(t, c, paceNS, priorCertChecksum)
	settleSTS(t, c, "bp")
	rollSTS(t, c, "a")
	pending := func() bool {
		got := &dingov1alpha1.DingoNode{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), got))
		return meta.IsStatusConditionTrue(
			got.Status.Conditions, condTemplateUpdatePending,
		)
	}

	// The renewal alone has nothing to wait for.
	before := producerSTS(t, c, paceNS)
	renewAgentCert(t, c, paceNS)
	reconcile(t, ctx, r, "bp", paceNS)
	assert.False(t, pending())
	assert.Equal(t, before.Generation, producerSTS(t, c, paceNS).Generation)

	// With another template change, the change waits for the peer.
	sts := getSTS(t, c, "bp")
	sts.Spec.Template.Annotations[staleAnnotation] = "1"
	require.NoError(t, c.Update(ctx, sts))
	settleSTS(t, c, "bp")
	renewAgentCert(t, c, paceNS)
	reconcile(t, ctx, r, "bp", paceNS)
	assert.True(t, pending())
	assert.True(t, templateStale(t, c, "bp"),
		"a renewal must not let the change skip the peer's rollout")

	settleSTS(t, c, "a")
	reconcile(t, ctx, r, "bp", paceNS)
	assert.False(t, pending())
	assert.False(t, templateStale(t, c, "bp"))
	assert.Equal(t, priorCertChecksum, producerSTS(t, c, paceNS).Spec.Template.
		Annotations[resources.SigningAgentCertChecksumAnnotation])
}

// Validation of the pair does not depend on who loads it: a broken renewal is
// reported on an image that reloads the pair too.
func TestSigningAgentCertStillValidatedWhenReloaded(t *testing.T) {
	c, ctx := startEnv(t)
	for mode, poolList := range map[string]bool{"single": false, "pools": true} {
		t.Run(mode, func(t *testing.T) {
			ns := "renew-broken-" + mode
			createNamespace(t, ctx, c, ns)
			dn, objs := agentCertProducer(
				t,
				ns,
				poolList,
				dingov1alpha1.ImageSpec{
					Tag: resources.MinBarkTLSVersion,
				},
			)
			for _, o := range append(objs, dn) {
				require.NoError(t, c.Create(ctx, o))
			}
			r := reconcilerFor(c)
			reconcile(t, ctx, r, "bp", ns)
			before := producerSTS(t, c, ns)

			secret := &corev1.Secret{}
			require.NoError(t, c.Get(ctx, types.NamespacedName{
				Name: "agent-client", Namespace: ns,
			}, secret))
			delete(secret.Data, "tls.key")
			require.NoError(t, c.Update(ctx, secret))
			reconcile(t, ctx, r, "bp", ns)

			got := &dingov1alpha1.DingoNode{}
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dn), got))
			cond := meta.FindStatusCondition(
				got.Status.Conditions,
				condKeysValid,
			)
			require.NotNil(t, cond)
			assert.Equal(t, metav1.ConditionFalse, cond.Status)
			assert.Equal(t, reasonSigningAgentCertInvalid, cond.Reason)
			assert.Equal(t, before.Spec.Template,
				producerSTS(t, c, ns).Spec.Template)
		})
	}
}

// The update reads the StatefulSet again, so the checksum it keeps is the one
// on that read, not one an earlier, possibly stale read put in the options.
func TestUpsertStatefulSetKeepsLiveAgentCertChecksum(t *testing.T) {
	t.Parallel()
	for tag, want := range map[string]string{
		resources.MinBarkTLSVersion: priorCertChecksum,
		"0.103.3":                   "from-options",
	} {
		t.Run(tag, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			dn, objs := agentCertProducer(
				t, "ns", false, dingov1alpha1.ImageSpec{Tag: tag},
			)
			dn.UID = "bp-uid"
			c := conflictClient(t, append(objs, dn)...)
			r := reconcilerFor(c)
			require.NoError(t, r.reconcileResources(ctx, dn))
			sts := producerSTS(t, c, "ns")
			sts.CreationTimestamp = metav1.Now()
			require.NoError(t, c.Update(ctx, sts))
			setLiveCertChecksum(t, c, "ns", priorCertChecksum)

			_, err := r.upsertStatefulSet(ctx, dn, resources.RenderOptions{
				Replicas:                 1,
				MountKeys:                true,
				SigningAgentCertChecksum: "from-options",
			}, false)
			require.NoError(t, err)
			assert.Equal(t, want, producerSTS(t, c, "ns").Spec.Template.
				Annotations[resources.SigningAgentCertChecksumAnnotation])
		})
	}
}
