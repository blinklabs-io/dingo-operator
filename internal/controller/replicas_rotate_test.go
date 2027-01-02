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
	"testing"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/forgestatus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// twoReplicaAgentFixture is an Auto agent-signed producer with two replicas,
// stored in its client so that reconcileStatus can write its status. Nothing
// is known of its keys until a scrape reports them.
func twoReplicaAgentFixture(t *testing.T) *agentRotateFixture {
	t.Helper()
	f := newAgentRotateFixture(t, nil)
	f.dn.Spec.Replicas = new(int32(2))
	f.dn.Spec.BlockProducer.Rotation.ReloadInPlace = true
	f.dn.Status.KES = dingov1alpha1.KESStatus{}
	f.dn.Status.Conditions = nil

	require.NoError(t, dingov1alpha1.AddToScheme(f.r.Scheme))
	control := &corev1.Secret{}
	require.NoError(t, f.c.Get(
		t.Context(),
		types.NamespacedName{Name: "control-tls", Namespace: "pools"},
		control,
	))
	c := fake.NewClientBuilder().
		WithScheme(f.r.Scheme).
		WithObjects(f.secret(t), control, f.dn.DeepCopy()).
		WithStatusSubresource(&dingov1alpha1.DingoNode{}).
		Build()
	f.c, f.r.Client, f.r.APIReader = c, c, c
	return f
}

// survivorScrape is the scrape of a pod in KES period 160 running the opcert
// issued at period 100.
func survivorScrape(remaining, counter int64) *forgestatus.Status {
	st := kesScrape(remaining, 100, counter)
	st.CurrentKESPeriod = 160
	st.OpCertExpiryKESPeriod = 160 + remaining
	return st
}

// One unreachable replica must not keep the KES key from being rotated.
func TestReconcileStatusPartialScrapeRotatesThroughAgent(t *testing.T) {
	t.Parallel()
	f := twoReplicaAgentFixture(t)
	f.r.ForgeStatus = podFetcher{"bp-1": survivorScrape(2, 3)}

	require.NoError(t, f.r.reconcileStatus(t.Context(), f.dn))

	assert.Equal(t, 1, f.issuer.calls)
	_, issue := f.agent.Active("pool-a")
	assert.Equal(t, uint64(4), issue)
	state, err := validateKeysSecret(f.secret(t), f.dn)
	require.NoError(t, err)
	assert.Equal(t, int64(4), state.Counter)
	assert.Equal(t, int64(2), f.dn.Status.KES.RemainingPeriods)
	// What a subset cannot prove stays unknown.
	pipeline := meta.FindStatusCondition(
		f.dn.Status.Conditions, condPipelineHealthy,
	)
	require.NotNil(t, pipeline)
	assert.Equal(t, metav1.ConditionUnknown, pipeline.Status)
	assert.Nil(t, meta.FindStatusCondition(
		f.dn.Status.Conditions, condOpCertConsistent,
	))
}

// A partial scrape that finds the rotation still due does not pass through
// Unknown, which would stamp a new transition time on every reconcile.
func TestRefreshForgeStatusPartialScrapeKeepsRotationDueSince(t *testing.T) {
	t.Parallel()
	f := twoReplicaAgentFixture(t)
	since := metav1.NewTime(time.Now().Add(-time.Hour))
	meta.SetStatusCondition(&f.dn.Status.Conditions, metav1.Condition{
		Type: condRotationDue, Status: metav1.ConditionTrue,
		Reason: "KESExpiringSoon", LastTransitionTime: since,
	})
	f.r.ForgeStatus = podFetcher{"bp-1": survivorScrape(2, 3)}

	require.True(t, f.r.refreshForgeStatus(t.Context(), f.dn))

	due := meta.FindStatusCondition(f.dn.Status.Conditions, condRotationDue)
	require.NotNil(t, due)
	assert.Equal(t, metav1.ConditionTrue, due.Status)
	assert.Equal(t, since, due.LastTransitionTime)
}

// The surviving replica confirms an in-place reload, so keysReloadTimeout does
// not roll it while the other pod stays down.
func TestReconcileStatusPartialScrapeConfirmsReload(t *testing.T) {
	t.Parallel()
	f := twoReplicaAgentFixture(t)
	f.dn.Status.OpCert.LoadedCounter = new(int64(3))
	f.dn.Status.OpCert.InPlaceReload = &dingov1alpha1.InPlaceReloadStatus{
		Checksum: "next", Counter: 4, RequestedAt: metav1.Now(),
	}
	f.r.ForgeStatus = podFetcher{"bp-1": survivorScrape(62, 4)}

	require.NoError(t, f.r.reconcileStatus(t.Context(), f.dn))

	require.NotNil(t, f.dn.Status.OpCert.LoadedCounter)
	assert.Equal(t, int64(4), *f.dn.Status.OpCert.LoadedCounter)
	assert.True(t, f.dn.Status.OpCert.InPlaceReload.Applied)
}

// A reload confirmed by the surviving replica is judged again once every pod
// answers, and a lagging one gets a whole reload window.
func TestReconcileStatusFullScrapeRechecksPartialReload(t *testing.T) {
	t.Parallel()
	f := twoReplicaAgentFixture(t)
	requested := metav1.NewTime(f.r.now().Add(-time.Hour))
	f.dn.Status.OpCert.LoadedCounter = new(int64(3))
	f.dn.Status.OpCert.InPlaceReload = &dingov1alpha1.InPlaceReloadStatus{
		Checksum: "next", Counter: 4, RequestedAt: requested,
	}
	f.r.ForgeStatus = podFetcher{"bp-1": survivorScrape(62, 4)}
	require.NoError(t, f.r.reconcileStatus(t.Context(), f.dn))
	require.True(t, f.dn.Status.OpCert.InPlaceReload.Applied)

	f.r.ForgeStatus = podFetcher{
		"bp-0": survivorScrape(62, 3),
		"bp-1": survivorScrape(62, 4),
	}
	require.NoError(t, f.r.reconcileStatus(t.Context(), f.dn))

	reload := f.dn.Status.OpCert.InPlaceReload
	require.NotNil(t, reload)
	assert.False(t, reload.Applied)
	assert.WithinDuration(t, f.r.now(), reload.RequestedAt.Time, time.Minute)
	require.NotNil(t, f.dn.Status.OpCert.LoadedCounter)
	assert.Equal(t, int64(3), *f.dn.Status.OpCert.LoadedCounter)

	// Later full scrapes leave that window running.
	earlier := metav1.NewTime(f.r.now().Add(-5 * time.Minute))
	reload.RequestedAt = earlier
	require.NoError(t, f.r.reconcileStatus(t.Context(), f.dn))

	reload = f.dn.Status.OpCert.InPlaceReload
	require.NotNil(t, reload)
	assert.False(t, reload.Applied)
	assert.WithinDuration(t, earlier.Time, reload.RequestedAt.Time, time.Second)
}

// A replica that reports no opcert counter has not confirmed the reload.
func TestReconcileStatusFullScrapeRechecksPartialReloadMissingCounter(
	t *testing.T,
) {
	t.Parallel()
	f := twoReplicaAgentFixture(t)
	f.dn.Status.OpCert.InPlaceReload = &dingov1alpha1.InPlaceReloadStatus{
		Checksum: "next", Counter: 4, Applied: true,
		RequestedAt: metav1.NewTime(f.r.now().Add(-time.Hour)),
	}
	unloaded := survivorScrape(62, 0)
	unloaded.HasOpCertCounter = false
	f.r.ForgeStatus = podFetcher{
		"bp-0": unloaded,
		"bp-1": survivorScrape(62, 4),
	}

	require.NoError(t, f.r.reconcileStatus(t.Context(), f.dn))

	reload := f.dn.Status.OpCert.InPlaceReload
	require.NotNil(t, reload)
	assert.False(t, reload.Applied)
	assert.WithinDuration(t, f.r.now(), reload.RequestedAt.Time, time.Minute)
}

// Partial confirmations between full scrapes must not move the deadline of a
// lagging replica, and a confirmation by every replica ends it.
func TestReconcileStatusFullScrapeRechecksPartialReloadKeepsDeadline(
	t *testing.T,
) {
	t.Parallel()
	for name, applied := range map[string]bool{
		"confirmed before":   true,
		"unconfirmed before": false,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := twoReplicaAgentFixture(t)
			now := time.Unix(1_700_000_000, 0)
			f.r.Now = func() time.Time { return now }
			f.dn.Status.OpCert.LoadedCounter = new(int64(3))
			f.dn.Status.OpCert.InPlaceReload = &dingov1alpha1.InPlaceReloadStatus{
				Checksum: "next", Counter: 4, Applied: applied,
				RequestedAt: metav1.NewTime(now),
			}
			scrape := func(pods podFetcher) *dingov1alpha1.InPlaceReloadStatus {
				f.r.ForgeStatus = pods
				require.NoError(t, f.r.reconcileStatus(t.Context(), f.dn))
				require.NotNil(t, f.dn.Status.OpCert.InPlaceReload)
				return f.dn.Status.OpCert.InPlaceReload
			}
			lagging := podFetcher{
				"bp-0": survivorScrape(62, 3),
				"bp-1": survivorScrape(62, 4),
			}
			partial := podFetcher{"bp-1": survivorScrape(62, 4)}
			full := podFetcher{
				"bp-0": survivorScrape(62, 4),
				"bp-1": survivorScrape(62, 4),
			}
			first := now

			scrape(lagging)
			now = now.Add(6 * time.Minute)
			assert.True(t, scrape(partial).Applied)
			now = now.Add(6 * time.Minute)
			reload := scrape(lagging)
			assert.False(t, reload.Applied)
			assert.True(t, reload.RequestedAt.Time.Equal(first))

			out := decideKeysRollout(
				true,
				liveKeys{
					exists: true, checksum: "old",
					static: "static", pool: "pool",
				},
				"next", "static", "pool", 4,
				f.dn.Status.OpCert.LoadedCounter, nil, reload, now,
			)
			assert.True(t, out.timedOut)

			assert.True(t, scrape(full).Applied)
			now = now.Add(time.Hour)
			reload = scrape(lagging)
			assert.False(t, reload.Applied)
			assert.True(t, reload.RequestedAt.Time.Equal(now))
		})
	}
}

func TestReconcileStatusNoReplicaScrapedDoesNotRotate(t *testing.T) {
	t.Parallel()
	f := twoReplicaAgentFixture(t)
	f.r.ForgeStatus = podFetcher{}

	require.NoError(t, f.r.reconcileStatus(t.Context(), f.dn))

	assert.Zero(t, f.issuer.calls)
	assert.Zero(t, f.agent.Connections())
	due := meta.FindStatusCondition(f.dn.Status.Conditions, condRotationDue)
	require.NotNil(t, due)
	assert.Equal(t, metav1.ConditionUnknown, due.Status)
}

// With the first pod down, the survivor's unlabelled series belong to the pool
// the survivor stages, not to the one the unreachable pod stages.
func TestReconcileStatusPartialScrapeAttributesPoolsToSurvivor(t *testing.T) {
	t.Parallel()
	f := newPoolRotateFixture(t)
	a, b := f.pools[0], f.pools[1]
	f.makeDue(t, b)
	f.dn.Spec.Replicas = new(int32(2))
	for _, p := range f.pools {
		poolStatus(f.dn, p.id).KeysValid = true
	}
	for name, p := range map[string]testPool{"bp-0": a, "bp-1": b} {
		pod := scrapedPoolPodNamed(name, "uid-"+name, p.id)
		pod.Namespace = f.dn.Namespace
		require.NoError(t, f.r.Create(t.Context(), pod))
	}
	f.r.ForgeStatus = podFetcher{"bp-1": survivorScrape(2, 3)}

	require.NoError(t, f.r.reconcileStatus(t.Context(), f.dn))

	assert.Zero(t, f.issuers[0].calls)
	assert.Empty(t, f.commandsFor(a.profile))
	assert.Equal(t, 1, f.issuers[1].calls)
}
