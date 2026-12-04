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
// the chain's: the ledger accepts a counter of at most the chain's plus one, so
// the node's blocks are rejected.
func opCertAhead(label string, loaded, chain int64) string {
	return fmt.Sprintf(
		"%sloaded opcert counter %d is more than one above the on-chain "+
			"counter %d; blocks forged with it are rejected",
		label, loaded, chain,
	)
}

// setOpCertConsistency reports a loaded opcert that is ahead of the chain as
// OpCertCounterConsistent=False. It only reports: nothing is reissued. A
// loaded counter or an on-chain reading that is missing or older than
// onChainCounterMaxAge says nothing, and removes the condition.
func setOpCertConsistency(dn *dingov1alpha1.DingoNode, now time.Time) {
	var ahead []string
	compared := 0
	if resources.UsesPoolList(dn) {
		for _, ps := range dn.Status.Pools {
			if ps.LoadedCounter == nil || ps.OnChainCounterAt == nil ||
				now.Sub(ps.OnChainCounterAt.Time) > onChainCounterMaxAge {
				continue
			}
			compared++
			if *ps.LoadedCounter > ps.OnChainCounter+1 {
				ahead = append(ahead, opCertAhead(
					"pool "+ps.PoolID+": ",
					*ps.LoadedCounter, ps.OnChainCounter,
				))
			}
		}
	} else if loaded := dn.Status.OpCert.LoadedCounter; loaded != nil {
		if chain, ok := observedOnChainCounter(dn, now); ok {
			compared++
			if *loaded > chain+1 {
				ahead = append(ahead, opCertAhead("", *loaded, chain))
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
			Message:            "loaded opcert counters are not above the chain's by more than one",
			ObservedGeneration: dn.Generation,
		})
	}
}
