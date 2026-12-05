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
	"errors"
	"strings"
	"testing"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/forgestatus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// A loaded opcert is reported while its counter is more than one above the
// chain's.
func TestReconcileStatusReportsOpCertAheadOfChain(t *testing.T) {
	t.Parallel()
	pool, err := parsePoolID(conflictPoolID)
	require.NoError(t, err)

	for _, tc := range []struct {
		name   string
		loaded int64
		age    time.Duration
		want   metav1.ConditionStatus // empty: no condition
	}{
		{"equal", 5, 0, metav1.ConditionTrue},
		{"one above", 6, 0, metav1.ConditionTrue},
		{"two above", 7, 0, metav1.ConditionFalse},
		{"two above, reading stale", 7, onChainCounterMaxAge + time.Second, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dn := agentProducer(1)
			at := metav1.NewTime(time.Now().Add(-tc.age))
			dn.Status.OpCert = dingov1alpha1.OpCertStatus{
				OnChainCounter: 5, OnChainCounterAt: &at,
				OnChainCounterPoolID: pool.String(),
			}
			c := conflictClient(t, dn)
			r := &DingoNodeReconciler{
				Client: c, Scheme: c.Scheme(),
				ForgeStatus: &statusFetcher{
					st: kesScrape(3, 2, tc.loaded),
				},
			}

			require.NoError(t, r.reconcileStatus(t.Context(), dn))

			cond := meta.FindStatusCondition(
				dn.Status.Conditions, condOpCertConsistent,
			)
			if tc.want == "" {
				assert.Nil(t, cond)
				return
			}
			require.NotNil(t, cond)
			assert.Equal(t, tc.want, cond.Status)
			if tc.want == metav1.ConditionFalse {
				assert.Equal(t, reasonOpCertAheadOfChain, cond.Reason)
				assert.Contains(t, cond.Message, "counter 7")
				assert.Contains(t, cond.Message, "counter 5")
			}
		})
	}
}

// Each pool is judged against its own on-chain counter, and the message names
// the pools that are ahead.
func TestSetOpCertConsistencyPerPool(t *testing.T) {
	t.Parallel()
	pools := newTestPools(t, "a", "b", "c")
	now := time.Now()
	fresh := metav1.NewTime(now)
	stale := metav1.NewTime(now.Add(-onChainCounterMaxAge - time.Second))

	dn := poolListNode("bp", "ns", 0, pools...)
	syncPoolStatuses(dn)
	loaded := map[string]int64{}
	for _, p := range pools {
		ps := poolStatus(dn, p.id)
		ps.OnChainCounter = 5
		ps.OnChainCounterAt = &fresh
		loaded[p.id] = 6
	}
	// pool a is two above, b is one above, c is two above on a stale reading.
	loaded[pools[0].id] = 7
	loaded[pools[2].id] = 7
	poolStatus(dn, pools[2].id).OnChainCounterAt = &stale

	setOpCertConsistency(dn, now, loadedCounters{pools: loaded})

	cond := meta.FindStatusCondition(dn.Status.Conditions, condOpCertConsistent)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Contains(t, cond.Message, "pool "+pools[0].id)
	assert.NotContains(t, cond.Message, pools[1].id)
	assert.NotContains(t, cond.Message, pools[2].id)
	assert.NotContains(t, cond.Message, "rejected",
		"the immutable-tip counter can lag the chain, so no rejection is claimed")

	loaded[pools[0].id] = 6
	setOpCertConsistency(dn, now, loadedCounters{pools: loaded})
	cond = meta.FindStatusCondition(dn.Status.Conditions, condOpCertConsistent)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
}

// A pool's counters from several replicas are judged by the highest.
func TestNoteLoadedKeepsHighest(t *testing.T) {
	t.Parallel()
	loaded := map[string]int64{}
	noteLoaded(loaded, map[string]*forgestatus.PoolMetrics{
		"a": {OpCertCounter: 6, HasOpCertCounter: true},
		"b": {OpCertUnloaded: true},
	})
	noteLoaded(loaded, map[string]*forgestatus.PoolMetrics{
		"a": {OpCertCounter: 7, HasOpCertCounter: true},
		"b": {OpCertCounter: 3, HasOpCertCounter: true},
	})
	noteLoaded(loaded, map[string]*forgestatus.PoolMetrics{
		"a": {OpCertCounter: 5, HasOpCertCounter: true},
	})
	assert.Equal(t, map[string]int64{"a": 7, "b": 3}, loaded)
}

// opCertScrapes serves each pod of a two-replica producer its own scrape, or
// fails a pod whose scrape is nil.
type opCertScrapes struct {
	pods map[string]*forgestatus.Status
}

func (f *opCertScrapes) Fetch(
	_ context.Context,
	url string,
) (*forgestatus.Status, error) {
	for pod, st := range f.pods {
		if strings.Contains(url, "//"+pod+".") {
			if st == nil {
				return nil, errors.New("scrape failed")
			}
			return st, nil
		}
	}
	return nil, errors.New("unknown pod " + url)
}

// One replica ahead of the chain is reported even when another is not, and
// the condition is removed once a scrape leaves nothing to compare: a failed
// scrape, or every replica reporting no loaded opcert.
func TestOpCertConsistencyAcrossReplicas(t *testing.T) {
	t.Parallel()
	pool, err := parsePoolID(conflictPoolID)
	require.NoError(t, err)
	dn := agentProducer(2)
	at := metav1.NewTime(time.Now())
	dn.Status.OpCert = dingov1alpha1.OpCertStatus{
		OnChainCounter: 5, OnChainCounterAt: &at,
		OnChainCounterPoolID: pool.String(),
	}
	c := conflictClient(t, dn)
	fetch := &opCertScrapes{pods: map[string]*forgestatus.Status{
		"bp-0": kesScrape(3, 2, 6),
		"bp-1": kesScrape(3, 2, 7),
	}}
	r := &DingoNodeReconciler{
		Client: c, Scheme: c.Scheme(), ForgeStatus: fetch,
	}
	cond := func() *metav1.Condition {
		return meta.FindStatusCondition(
			dn.Status.Conditions, condOpCertConsistent,
		)
	}

	require.NoError(t, r.reconcileStatus(t.Context(), dn))
	require.NotNil(t, cond())
	assert.Equal(t, metav1.ConditionFalse, cond().Status,
		"bp-1 is two above the chain while bp-0 is one above")
	assert.Contains(t, cond().Message, "counter 7")

	fetch.pods["bp-1"] = nil
	require.NoError(t, r.reconcileStatus(t.Context(), dn))
	assert.Nil(t, cond(), "a failed scrape leaves no counter to compare")

	unloaded := kesScrape(3, 2, 0)
	unloaded.HasOpCertCounter = false
	unloaded.OpCertUnloaded = true
	fetch.pods["bp-0"] = kesScrape(3, 2, 7)
	fetch.pods["bp-1"] = kesScrape(3, 2, 7)
	require.NoError(t, r.reconcileStatus(t.Context(), dn))
	require.NotNil(t, cond())
	require.Equal(t, metav1.ConditionFalse, cond().Status)
	fetch.pods["bp-0"] = unloaded
	fetch.pods["bp-1"] = unloaded
	require.NoError(t, r.reconcileStatus(t.Context(), dn))
	assert.Nil(t, cond(),
		"no replica reports a loaded opcert, so nothing is ahead of the chain")
}

// With no replica there is no loaded opcert to judge, so a verdict about the
// pods that are gone is removed rather than left standing.
func TestOpCertConsistencyRemovedWithoutReplicas(t *testing.T) {
	t.Parallel()
	pool, err := parsePoolID(conflictPoolID)
	require.NoError(t, err)
	dn := agentProducer(1)
	at := metav1.NewTime(time.Now())
	dn.Status.OpCert = dingov1alpha1.OpCertStatus{
		OnChainCounter: 5, OnChainCounterAt: &at,
		OnChainCounterPoolID: pool.String(),
	}
	c := conflictClient(t, dn)
	r := &DingoNodeReconciler{
		Client: c, Scheme: c.Scheme(),
		ForgeStatus: &statusFetcher{st: kesScrape(3, 2, 7)},
	}
	require.NoError(t, r.reconcileStatus(t.Context(), dn))
	require.True(t, meta.IsStatusConditionFalse(
		dn.Status.Conditions, condOpCertConsistent,
	))

	dn.Spec.Replicas = new(int32(0))
	require.NoError(t, r.reconcileStatus(t.Context(), dn))

	assert.Nil(t, meta.FindStatusCondition(
		dn.Status.Conditions, condOpCertConsistent,
	))
}
