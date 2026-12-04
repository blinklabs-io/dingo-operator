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
	"fmt"
	"strings"
	"time"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/forgestatus"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const reasonOpCertAheadOfChain = "AheadOfChain"

// storedCounterFresh reports whether a stored on-chain counter is within
// onChainCounterMaxAge of a newer reading taken at readAt. A reading lower
// than a fresh stored one is stale; against an older one it is the chain's
// current answer, since a rollback can have lowered the counter.
func storedCounterFresh(stored *metav1.Time, readAt time.Time) bool {
	return stored != nil &&
		readAt.Sub(stored.Time) <= onChainCounterMaxAge
}

// opCertAhead describes a loaded opcert whose counter is more than one above
// the on-chain counter. That counter is read at the immutable tip, which can
// lag the chain, so this reports the difference and claims no rejection.
func opCertAhead(label string, loaded, chain int64) string {
	return fmt.Sprintf(
		"%sloaded opcert counter %d is more than one above the on-chain "+
			"counter %d read at the immutable tip",
		label, loaded, chain,
	)
}

// loadedCounters holds the highest opcert counter any replica reported loaded
// in the current scrape: node for a single-pool node, pools by pool ID for a
// pool list. A replica that reports no counter adds nothing.
type loadedCounters struct {
	node  *int64
	pools map[string]int64
}

// noteLoaded raises pools[id] to each pool counter in byID that a replica
// reports loaded.
func noteLoaded(
	pools map[string]int64,
	byID map[string]*forgestatus.PoolMetrics,
) {
	for id, pm := range byID {
		if pm == nil || !pm.HasOpCertCounter {
			continue
		}
		if v, ok := pools[id]; !ok || pm.OpCertCounter > v {
			pools[id] = pm.OpCertCounter
		}
	}
}

// highestLoaded is the highest opcert counter any of statuses reports loaded,
// or nil when none does.
func highestLoaded(statuses []*forgestatus.Status) *int64 {
	var out *int64
	for _, st := range statuses {
		if st == nil || !st.HasOpCertCounter {
			continue
		}
		if out == nil || st.OpCertCounter > *out {
			out = new(st.OpCertCounter)
		}
	}
	return out
}

// setOpCertConsistency reports, as OpCertCounterConsistent=False, a replica
// whose loaded opcert counter is ahead of the chain. It only reports: nothing
// is reissued. It compares the highest counter any replica loaded in this
// scrape, so one replica ahead is not hidden behind another; a counter that no
// replica reports, or an on-chain reading that is missing or older than
// onChainCounterMaxAge, says nothing, and removes the condition.
func setOpCertConsistency(
	dn *dingov1alpha1.DingoNode,
	now time.Time,
	loaded loadedCounters,
) {
	var ahead []string
	compared := 0
	if resources.UsesPoolList(dn) {
		for _, ps := range dn.Status.Pools {
			v, ok := loaded.pools[ps.PoolID]
			if !ok || ps.OnChainCounterAt == nil ||
				now.Sub(ps.OnChainCounterAt.Time) > onChainCounterMaxAge {
				continue
			}
			compared++
			if v > ps.OnChainCounter+1 {
				ahead = append(ahead, opCertAhead(
					"pool "+ps.PoolID+": ", v, ps.OnChainCounter,
				))
			}
		}
	} else if loaded.node != nil {
		if chain, ok := observedOnChainCounter(dn, now); ok {
			compared++
			if *loaded.node > chain+1 {
				ahead = append(ahead, opCertAhead("", *loaded.node, chain))
			}
		}
	}
	switch {
	case compared == 0:
		meta.RemoveStatusCondition(&dn.Status.Conditions, condOpCertConsistent)
	case len(ahead) > 0:
		meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
			Type:               condOpCertConsistent,
			Status:             metav1.ConditionFalse,
			Reason:             reasonOpCertAheadOfChain,
			Message:            strings.Join(ahead, "; "),
			ObservedGeneration: dn.Generation,
		})
	default:
		meta.SetStatusCondition(&dn.Status.Conditions, metav1.Condition{
			Type:               condOpCertConsistent,
			Status:             metav1.ConditionTrue,
			Reason:             "WithinChain",
			Message:            "no loaded opcert counter is more than one above the on-chain counter",
			ObservedGeneration: dn.Generation,
		})
	}
}

// observeOpCertConsistency evaluates OpCertCounterConsistent for a block
// producer from this scrape's loaded counters, and removes it from any other
// node.
func (r *DingoNodeReconciler) observeOpCertConsistency(
	dn *dingov1alpha1.DingoNode,
	loaded loadedCounters,
) {
	if !resources.IsBlockProducer(dn) {
		clearOpCertConsistency(dn)
		return
	}
	setOpCertConsistency(dn, r.now(), loaded)
}

// clearOpCertConsistency removes OpCertCounterConsistent when a scrape leaves
// no loaded counter to compare.
func clearOpCertConsistency(dn *dingov1alpha1.DingoNode) {
	meta.RemoveStatusCondition(&dn.Status.Conditions, condOpCertConsistent)
}
