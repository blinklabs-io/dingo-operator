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

package onchain

import (
	"net"
	"sync"
	"testing"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testNetworkMagic = 42

// ntcServer is a node-to-client listener that answers an opcert counter query
// with a different value for each point it was acquired at, so a read shows
// which point it was taken at.
type ntcServer struct {
	addr string

	mu       sync.Mutex
	acquires []localstatequery.AcquireTarget
	volatile bool
}

// chainDepState encodes the Praos chain-dependent state with one counter.
func chainDepState(pool common.Blake2b224, counter uint64) []any {
	neutral := []any{0}
	return []any{[]any{0, []any{
		[]any{1, uint64(100)},
		map[common.Blake2b224]uint64{pool: counter},
		neutral, neutral, neutral, neutral, neutral, neutral,
	}}}
}

// newNtCServer answers immutable-tip reads with immutable and every other read
// with volatile.
func newNtCServer(
	t *testing.T,
	pool common.Blake2b224,
	immutable, volatile uint64,
) *ntcServer {
	t.Helper()
	srv := &ntcServer{}
	cfg := localstatequery.NewConfig(
		localstatequery.WithAcquireFunc(
			func(
				_ localstatequery.CallbackContext,
				target localstatequery.AcquireTarget,
				_ bool,
			) error {
				srv.mu.Lock()
				defer srv.mu.Unlock()
				srv.acquires = append(srv.acquires, target)
				_, isImmutable := target.(localstatequery.AcquireImmutableTip)
				srv.volatile = !isImmutable
				return nil
			},
		),
		localstatequery.WithQueryFunc(
			func(
				_ localstatequery.CallbackContext,
				q localstatequery.QueryWrapper,
			) (any, error) {
				if block, ok := q.Query.(*localstatequery.BlockQuery); ok {
					if _, era := block.Query.(*localstatequery.HardForkQuery); era {
						return 6, nil
					}
				}
				srv.mu.Lock()
				defer srv.mu.Unlock()
				if srv.volatile {
					return chainDepState(pool, volatile), nil
				}
				return chainDepState(pool, immutable), nil
			},
		),
		localstatequery.WithReleaseFunc(
			func(localstatequery.CallbackContext) error { return nil },
		),
	)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	srv.addr = ln.Addr().String()
	go func() {
		for {
			conn, aerr := ln.Accept()
			if aerr != nil {
				return
			}
			go func() {
				oConn, nerr := ouroboros.New(
					ouroboros.WithConnection(conn),
					ouroboros.WithServer(true),
					ouroboros.WithNetworkMagic(testNetworkMagic),
					ouroboros.WithNodeToNode(false),
					ouroboros.WithLocalStateQueryConfig(cfg),
				)
				if nerr != nil {
					_ = conn.Close()
					return
				}
				go func() {
					for range oConn.ErrorChan() { //nolint:revive // drain
					}
				}()
			}()
		}
	}()
	return srv
}

func (s *ntcServer) targets() []localstatequery.AcquireTarget {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]localstatequery.AcquireTarget(nil), s.acquires...)
}

// A counter read at the volatile tip drops back when a block is rolled back, so
// the read must be taken at the immutable tip.
func TestFetchReadsCountersAtImmutableTip(t *testing.T) {
	t.Parallel()
	pool := testPool(1)
	f := &NtCFetcher{MaxDuration: 10 * time.Second}

	t.Run("Fetch", func(t *testing.T) {
		t.Parallel()
		srv := newNtCServer(t, pool, 5, 6)
		got, err := f.Fetch(t.Context(), Query{
			Address: srv.addr, NetworkMagic: testNetworkMagic, PoolID: pool,
		})
		require.NoError(t, err)
		assert.Equal(t, Counter{Value: 5, Found: true}, got)
		assert.Equal(
			t,
			[]localstatequery.AcquireTarget{
				localstatequery.AcquireImmutableTip{},
			},
			srv.targets(),
		)
	})
	t.Run("FetchPools", func(t *testing.T) {
		t.Parallel()
		srv := newNtCServer(t, pool, 5, 6)
		got, err := f.FetchPools(t.Context(), Query{
			Address: srv.addr, NetworkMagic: testNetworkMagic,
		}, []common.Blake2b224{pool})
		require.NoError(t, err)
		assert.Equal(
			t,
			map[common.Blake2b224]Counter{pool: {Value: 5, Found: true}},
			got,
		)
		assert.Equal(
			t,
			[]localstatequery.AcquireTarget{
				localstatequery.AcquireImmutableTip{},
			},
			srv.targets(),
		)
	})
}
