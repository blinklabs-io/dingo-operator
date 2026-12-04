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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// A loaded opcert is valid while its counter is at most the chain's plus one;
// above that the chain rejects every block forged with it.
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
	for _, p := range pools {
		ps := poolStatus(dn, p.id)
		ps.OnChainCounter = 5
		ps.OnChainCounterAt = &fresh
		ps.LoadedCounter = new(int64(6))
	}
	// pool a is two above, b is one above, c is two above on a stale reading.
	poolStatus(dn, pools[0].id).LoadedCounter = new(int64(7))
	poolStatus(dn, pools[2].id).LoadedCounter = new(int64(7))
	poolStatus(dn, pools[2].id).OnChainCounterAt = &stale

	setOpCertConsistency(dn, now)

	cond := meta.FindStatusCondition(dn.Status.Conditions, condOpCertConsistent)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Contains(t, cond.Message, "pool "+pools[0].id)
	assert.NotContains(t, cond.Message, pools[1].id)
	assert.NotContains(t, cond.Message, pools[2].id)

	poolStatus(dn, pools[0].id).LoadedCounter = new(int64(6))
	setOpCertConsistency(dn, now)
	cond = meta.FindStatusCondition(dn.Status.Conditions, condOpCertConsistent)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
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
