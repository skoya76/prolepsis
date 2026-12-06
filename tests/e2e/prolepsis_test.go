// Copyright 2026 The etcd Authors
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

//go:build !cluster_proxy

package e2e

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/prolepsis"
	"go.etcd.io/etcd/tests/v3/framework/e2e"
)

const (
	prolepsisRequestKey   = "prolepsis-request"
	prolepsisProleptorKey = "prolepsis-proleptor"
)

func newProlepsisCluster(t *testing.T, size int) *e2e.EtcdProcessCluster {
	t.Helper()
	return newEtcdCluster(t, size, map[string]string{"ETCD_EXPERIMENTAL_PROLEPSIS": "true", "ETCD_PRE_VOTE": "false"})
}

func newEtcdCluster(t *testing.T, size int, env map[string]string) *e2e.EtcdProcessCluster {
	t.Helper()
	epc, err := e2e.NewEtcdProcessCluster(t.Context(), t, e2e.WithClusterSize(size), e2e.WithEnvVars(env))
	require.NoError(t, err)
	t.Cleanup(func() { _ = epc.Close() })
	return epc
}

func newProlepsisClient(t *testing.T, endpoints []string) *prolepsis.Client {
	t.Helper()
	cli, err := prolepsis.New(clientv3.Config{Endpoints: endpoints, DialTimeout: 5 * time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

func newPlainClient(t *testing.T, endpoints ...string) *clientv3.Client {
	t.Helper()
	cli, err := clientv3.New(clientv3.Config{Endpoints: endpoints, DialTimeout: 5 * time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

// leaderOf returns the index of the leader and its term, asking the running members only.
func leaderOf(t *testing.T, epc *e2e.EtcdProcessCluster, down ...int) (idx int, term uint64) {
	t.Helper()
	for i, ep := range epc.EndpointsGRPC() {
		if slices.Contains(down, i) {
			continue
		}
		cli := newPlainClient(t, ep)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		resp, err := cli.Status(ctx, ep)
		cancel()
		require.NoError(t, err)
		if resp.Header.GetMemberId() == resp.Leader {
			return i, resp.RaftTerm
		}
	}
	require.FailNow(t, "no leader")
	return 0, 0
}

// nomineeOf returns the proleptor that the leader at index i has nominated, as its Status reports.
func nomineeOf(t *testing.T, epc *e2e.EtcdProcessCluster, i int) uint64 {
	t.Helper()
	ep := epc.EndpointsGRPC()[i]
	var named atomic.Value
	record := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		var md metadata.MD
		err := invoker(ctx, method, req, reply, cc, append(opts, grpc.Header(&md))...)
		if v := md.Get(prolepsisProleptorKey); err == nil && len(v) > 0 {
			named.Store(v[0])
		}
		return err
	}
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{ep},
		DialTimeout: 5 * time.Second,
		DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(record)},
	})
	require.NoError(t, err)
	defer cli.Close()
	var id uint64
	require.Eventuallyf(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		if _, serr := cli.Status(ctx, ep); serr != nil {
			return false
		}
		v, ok := named.Load().(string)
		if !ok {
			return false
		}
		id, err = strconv.ParseUint(v, 16, 64)
		return err == nil
	}, 10*time.Second, 200*time.Millisecond, "the leader has no committed nomination")
	return id
}

// requireFastPath checks that the leader after a failure is the proleptor that the old leader
// had nominated.
func requireFastPath(t *testing.T, epc *e2e.EtcdProcessCluster, nominee, term uint64, down ...int) {
	t.Helper()
	var idx int
	var newTerm uint64
	require.Eventually(t, func() bool {
		defer func() { _ = recover() }()
		for i, ep := range epc.EndpointsGRPC() {
			if slices.Contains(down, i) {
				continue
			}
			cli, err := clientv3.New(clientv3.Config{Endpoints: []string{ep}, DialTimeout: 3 * time.Second})
			if err != nil {
				return false
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			resp, err := cli.Status(ctx, ep)
			cancel()
			_ = cli.Close()
			if err == nil && resp.Header.GetMemberId() == resp.Leader {
				idx, newTerm = i, resp.RaftTerm
				return true
			}
		}
		return false
	}, 15*time.Second, 200*time.Millisecond, "no leader after the failure")
	require.Greater(t, newTerm, term)
	require.Equalf(t, nominee, memberID(t, epc, idx), "the leader is not the proleptor that the old leader nominated")
}

func memberID(t *testing.T, epc *e2e.EtcdProcessCluster, i int) uint64 {
	t.Helper()
	ep := epc.EndpointsGRPC()[i]
	cli := newPlainClient(t, ep)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	resp, err := cli.Status(ctx, ep)
	require.NoError(t, err)
	return resp.Header.GetMemberId()
}

// writers put unique keys until finish is called.
type writers struct {
	stop  chan struct{}
	wg    sync.WaitGroup
	mu    sync.Mutex
	acked []string
}

func startWriters(t *testing.T, endpoints []string, n int, prefix string) *writers {
	t.Helper()
	w := &writers{stop: make(chan struct{})}
	for id := range n {
		cli := newProlepsisClient(t, endpoints) // one outstanding request per client
		w.wg.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-w.stop:
					return
				default:
				}
				key := fmt.Sprintf("%s%d/%d", prefix, id, i)
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				_, err := cli.Put(ctx, key, "v")
				cancel()
				if err != nil {
					t.Errorf("put %s: %v", key, err)
					return
				}
				w.mu.Lock()
				w.acked = append(w.acked, key)
				w.mu.Unlock()
			}
		})
	}
	return w
}

// finish stops the writers and returns the acknowledged keys.
func (w *writers) finish() []string {
	close(w.stop)
	w.wg.Wait()
	return w.acked
}

// requireOnce checks that every key was executed exactly once on the member at ep
// and that the member holds no other key under prefix.
func requireOnce(t *testing.T, ep string, keys []string, prefix string) {
	t.Helper()
	cli := newPlainClient(t, ep)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	resp, err := cli.Get(ctx, prefix, clientv3.WithPrefix())
	require.NoError(t, err)
	require.Len(t, resp.Kvs, len(keys), "%s holds a different number of keys than were acknowledged", ep)
	for _, kv := range resp.Kvs {
		require.EqualValues(t, 1, kv.Version, "%s was executed more than once on %s", kv.Key, ep)
	}
}

func requireOnceEverywhere(t *testing.T, epc *e2e.EtcdProcessCluster, keys []string, down ...int) {
	t.Helper()
	for i, ep := range epc.EndpointsGRPC() {
		if !slices.Contains(down, i) {
			requireOnce(t, ep, keys, "/w")
		}
	}
}

func revisionOf(t *testing.T, ep string) int64 {
	t.Helper()
	resp, err := newPlainClient(t, ep).Get(t.Context(), "/revision-probe")
	require.NoError(t, err)
	return resp.Header.Revision
}

func TestProlepsisLeaderCrashAndRejoin(t *testing.T) {
	epc := newProlepsisCluster(t, 3)
	leader, term := leaderOf(t, epc)
	nominee := nomineeOf(t, epc, leader)

	w := startWriters(t, epc.EndpointsGRPC(), 4, "/w")
	time.Sleep(1500 * time.Millisecond)
	require.NoError(t, epc.Procs[leader].Kill())
	time.Sleep(4 * time.Second)
	acked := w.finish()
	require.NotEmpty(t, acked)

	requireFastPath(t, epc, nominee, term, leader)
	requireOnceEverywhere(t, epc, acked, leader)

	// The crashed leader restarts, catches up and holds the same data.
	require.NoError(t, epc.Procs[leader].Restart(t.Context()))
	requireOnceEverywhere(t, epc, acked)
}

func TestProlepsisLeaderAndNextProleptorCrash(t *testing.T) {
	epc := newProlepsisCluster(t, 5)
	leader, _ := leaderOf(t, epc)
	nominee := nomineeOf(t, epc, leader)
	victims := []int{leader}
	for i := range epc.Procs {
		if i != leader && memberID(t, epc, i) == nominee {
			victims = append(victims, i)
		}
	}

	w := startWriters(t, epc.EndpointsGRPC(), 4, "/w")
	time.Sleep(1500 * time.Millisecond)
	for _, v := range victims {
		require.NoError(t, epc.Procs[v].Kill())
	}
	time.Sleep(6 * time.Second)
	acked := w.finish()
	require.NotEmpty(t, acked)

	requireOnceEverywhere(t, epc, acked, victims...)
}

func TestProlepsisLeaderPause(t *testing.T) {
	epc := newProlepsisCluster(t, 3)
	leader, term := leaderOf(t, epc)
	nominee := nomineeOf(t, epc, leader)

	w := startWriters(t, epc.EndpointsGRPC(), 4, "/w")
	time.Sleep(1500 * time.Millisecond)
	require.NoError(t, epc.Procs[leader].Pause())
	resumed := false
	defer func() {
		if !resumed {
			_ = epc.Procs[leader].Resume()
		}
	}()
	time.Sleep(5 * time.Second) // longer than the election timeout, so another member takes over
	requireFastPath(t, epc, nominee, term, leader)
	require.NoError(t, epc.Procs[leader].Resume())
	resumed = true
	time.Sleep(3 * time.Second)
	acked := w.finish()
	require.NotEmpty(t, acked)

	newLeader, _ := leaderOf(t, epc)
	require.NotEqual(t, leader, newLeader, "the paused leader must not lead again")
	requireOnceEverywhere(t, epc, acked)
}

func TestProlepsisRestartAfterFailover(t *testing.T) {
	epc := newProlepsisCluster(t, 3)
	leader, _ := leaderOf(t, epc)

	w := startWriters(t, epc.EndpointsGRPC(), 4, "/w")
	time.Sleep(1500 * time.Millisecond)
	require.NoError(t, epc.Procs[leader].Kill())
	time.Sleep(3 * time.Second)
	acked := w.finish()
	require.NotEmpty(t, acked)

	// Every member, including the crashed one, restarts with the stage entries
	// of the failover in its log.
	require.NoError(t, epc.Procs[leader].Stop())
	require.NoError(t, epc.Restart(t.Context()))
	requireOnceEverywhere(t, epc, acked)

	w = startWriters(t, epc.EndpointsGRPC(), 2, "/w-after")
	time.Sleep(2 * time.Second)
	after := w.finish()
	require.NotEmpty(t, after)
	for _, ep := range epc.EndpointsGRPC() {
		requireOnce(t, ep, after, "/w-after")
	}
}

// TestProlepsisTxnAndDeleteAcrossCrash runs requests that are not idempotent
// while the leader crashes. Each increment of the counter and each put or
// delete must take effect once, which shows in the final value and revision.
func TestProlepsisTxnAndDeleteAcrossCrash(t *testing.T) {
	epc := newProlepsisCluster(t, 3)
	leader, _ := leaderOf(t, epc)
	eps := epc.EndpointsGRPC()
	survivor := eps[(leader+1)%3]
	rev0 := revisionOf(t, survivor)

	txnCli := newProlepsisClient(t, eps)
	delCli := newProlepsisClient(t, eps)
	reader := newPlainClient(t, eps...)
	var txns, deletes int
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			cur := 0
			cmp := clientv3.Compare(clientv3.CreateRevision("/counter"), "=", 0)
			for {
				resp, err := reader.Get(ctx, "/counter")
				if err != nil {
					if ctx.Err() != nil {
						t.Errorf("get the counter: %v", err)
						cancel()
						return
					}
					continue
				}
				if len(resp.Kvs) == 1 {
					cur = len(resp.Kvs[0].Value) // the counter is the length of its value
					cmp = clientv3.Compare(clientv3.Value("/counter"), "=", string(resp.Kvs[0].Value))
				}
				break
			}
			resp, err := txnCli.Txn(ctx, []clientv3.Cmp{cmp},
				[]clientv3.Op{clientv3.OpPut("/counter", strings.Repeat("x", cur+1))}, nil)
			cancel()
			if err != nil || !resp.Succeeded {
				t.Errorf("txn: err %v, succeeded %v", err, resp != nil && resp.Succeeded)
				return
			}
			txns++
		}
	})
	wg.Go(func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			key := fmt.Sprintf("/d/%d", i)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			_, err := delCli.Put(ctx, key, "v")
			if err == nil {
				_, err = delCli.Delete(ctx, key)
			}
			cancel()
			if err != nil {
				t.Errorf("put and delete %s: %v", key, err)
				return
			}
			deletes++
		}
	})
	time.Sleep(1500 * time.Millisecond)
	require.NoError(t, epc.Procs[leader].Kill())
	time.Sleep(4 * time.Second)
	close(stop)
	wg.Wait()
	require.NotZero(t, txns)
	require.NotZero(t, deletes)

	cli := newPlainClient(t, survivor)
	counter, err := cli.Get(t.Context(), "/counter")
	require.NoError(t, err)
	require.Len(t, counter.Kvs[0].Value, txns, "a counter increment ran more or less than once")
	left, err := cli.Get(t.Context(), "/d/", clientv3.WithPrefix())
	require.NoError(t, err)
	require.Empty(t, left.Kvs)
	// One revision for each Txn, and two for each put and delete.
	require.EqualValues(t, int64(txns+2*deletes), counter.Header.Revision-rev0)
}

// TestProlepsisWatchAndReadAfterFailover checks that a watcher on a surviving
// member sees each acknowledged write once, in order, and that the new leader
// serves linearizable reads of all of them.
func TestProlepsisWatchAndReadAfterFailover(t *testing.T) {
	epc := newProlepsisCluster(t, 3)
	leader, _ := leaderOf(t, epc)
	eps := epc.EndpointsGRPC()
	survivor := eps[(leader+1)%3]

	wcli := newPlainClient(t, survivor)
	wctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	events := wcli.Watch(wctx, "/w", clientv3.WithPrefix())
	var mu sync.Mutex
	seen := map[string]int{}
	var revs []int64
	go func() {
		for resp := range events {
			mu.Lock()
			for _, ev := range resp.Events {
				seen[string(ev.Kv.Key)]++
				revs = append(revs, ev.Kv.ModRevision)
			}
			mu.Unlock()
		}
	}()

	w := startWriters(t, eps, 4, "/w")
	time.Sleep(1500 * time.Millisecond)
	require.NoError(t, epc.Procs[leader].Kill())
	time.Sleep(4 * time.Second)
	acked := w.finish()
	require.NotEmpty(t, acked)

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(seen) == len(acked)
	}, 20*time.Second, 200*time.Millisecond, "the watcher missed acknowledged writes")
	mu.Lock()
	for key, n := range seen {
		require.Equal(t, 1, n, "the watcher saw %s more than once", key)
	}
	require.True(t, slices.IsSorted(revs), "the watcher saw revisions out of order")
	mu.Unlock()

	newLeader, _ := leaderOf(t, epc, leader)
	resp, err := newPlainClient(t, eps[newLeader]).Get(t.Context(), "/w", clientv3.WithPrefix())
	require.NoError(t, err)
	require.Len(t, resp.Kvs, len(acked))
}

func TestProlepsisLeaseSurvivesFailover(t *testing.T) {
	epc := newProlepsisCluster(t, 3)
	leader, _ := leaderOf(t, epc)
	eps := epc.EndpointsGRPC()
	cli := newPlainClient(t, eps[leader])
	lease, err := cli.Grant(t.Context(), 60)
	require.NoError(t, err)
	_, err = cli.Put(t.Context(), "/leased", "v", clientv3.WithLease(lease.ID))
	require.NoError(t, err)

	require.NoError(t, epc.Procs[leader].Kill())
	survivor := newPlainClient(t, eps[(leader+1)%3], eps[(leader+2)%3])
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		resp, err := survivor.TimeToLive(ctx, lease.ID, clientv3.WithAttachedKeys())
		return err == nil && resp.TTL > 0 && len(resp.Keys) == 1
	}, 20*time.Second, 300*time.Millisecond, "the lease or its key was lost in the failover")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err = survivor.KeepAliveOnce(ctx, lease.ID)
	require.NoError(t, err)
}

func TestProlepsisDuplicateRequestRunsOnce(t *testing.T) {
	epc := newProlepsisCluster(t, 3)
	leader, _ := leaderOf(t, epc)
	eps := epc.EndpointsGRPC()

	send := func(ep, id string, op func(ctx context.Context, cli *clientv3.Client) error) error {
		cli := newPlainClient(t, ep)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		return op(metadata.AppendToOutgoingContext(ctx, prolepsisRequestKey, id), cli)
	}
	put := func(ctx context.Context, cli *clientv3.Client) error {
		_, err := cli.Put(ctx, "/dup", "v")
		return err
	}
	read := func() (version, revision int64) {
		resp, err := newPlainClient(t, eps[leader]).Get(t.Context(), "/dup")
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		return resp.Kvs[0].Version, resp.Header.Revision
	}

	const id = "424242:1"
	require.NoError(t, send(eps[leader], id, put))
	version, revision := read()
	require.EqualValues(t, 1, version)

	// The leader answers a retry without running it again. A member that only
	// buffers the request may time out, which is fine.
	require.NoError(t, send(eps[leader], id, put))
	for _, ep := range eps {
		_ = send(ep, id, put)
	}
	version, revision2 := read()
	require.EqualValues(t, 1, version)
	require.Equal(t, revision, revision2)

	// The record of the request survives a restart of the whole cluster.
	require.NoError(t, epc.Restart(t.Context()))
	for _, ep := range eps {
		_ = send(ep, id, put)
	}
	version, revision3 := read()
	require.EqualValues(t, 1, version)
	require.Equal(t, revision, revision3)
}

// TestProlepsisDuplicateTxnAfterRestart checks that a retried Txn is not run
// again after a restart even though its result is gone; the server then says so.
func TestProlepsisDuplicateTxnAfterRestart(t *testing.T) {
	epc := newProlepsisCluster(t, 3)
	leader, _ := leaderOf(t, epc)
	eps := epc.EndpointsGRPC()

	txn := func(ep string) error {
		cli := newPlainClient(t, ep)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		ctx = metadata.AppendToOutgoingContext(ctx, prolepsisRequestKey, "737373:1")
		_, err := cli.Txn(ctx).
			If(clientv3.Compare(clientv3.CreateRevision("/txn"), "=", 0)).
			Then(clientv3.OpPut("/txn", "v")).Commit()
		return err
	}
	require.NoError(t, txn(eps[leader]))
	require.NoError(t, epc.Restart(t.Context()))
	leader, _ = leaderOf(t, epc)

	err := txn(eps[leader])
	require.Error(t, err)
	require.Contains(t, err.Error(), "already applied")
	resp, err := newPlainClient(t, eps[leader]).Get(t.Context(), "/txn")
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1)
	require.EqualValues(t, 1, resp.Kvs[0].Version)
}

// TestProlepsisClientOnPlainEtcd checks that the dual-send client does not run a
// write twice when the servers do not have Prolepsis enabled.
func TestProlepsisClientOnPlainEtcd(t *testing.T) {
	epc := newEtcdCluster(t, 3, nil)
	w := startWriters(t, epc.EndpointsGRPC(), 2, "/w")
	time.Sleep(3 * time.Second)
	acked := w.finish()
	require.NotEmpty(t, acked)
	requireOnceEverywhere(t, epc, acked)
}
