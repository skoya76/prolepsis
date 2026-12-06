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

// Package prolepsis is a client that sends each write to the leader and to the
// next proleptor of an etcd cluster running with --experimental-prolepsis, so
// that a write survives a leader failure without waiting for a new election.
// The servers run each write once.
package prolepsis

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	attemptTimeout = time.Second
	statusTimeout  = 500 * time.Millisecond
	retryBackoff   = 100 * time.Millisecond
)

// Client sends one write at a time; a retry keeps the request id.
type Client struct {
	endpoints []string
	clients   map[string]*clientv3.Client // one single-endpoint client per endpoint
	clientID  uint64

	reqMu     sync.Mutex // one outstanding request
	requestID uint64

	proleptors sync.Map // endpoint -> the proleptor that its latest Status named, in hex

	mu         sync.Mutex
	targets    []string          // the leader and the next proleptor, nil if unknown
	endpointOf map[uint64]string // the endpoint of each member, from the latest lookup
}

// New creates a Client with one connection per endpoint in cfg.
func New(cfg clientv3.Config) (*Client, error) {
	c := &Client{endpoints: cfg.Endpoints, clients: map[string]*clientv3.Client{}, clientID: rand.Uint64()}
	for _, ep := range cfg.Endpoints {
		ecfg := cfg
		ecfg.Endpoints = []string{ep}
		ecfg.DialOptions = append(slices.Clone(cfg.DialOptions), grpc.WithChainUnaryInterceptor(c.recordProleptor(ep)))
		cli, err := clientv3.New(ecfg)
		if err != nil {
			c.Close()
			return nil, err
		}
		c.clients[ep] = cli
	}
	return c, nil
}

// recordProleptor remembers the proleptor that a Status response of ep names.
func (c *Client) recordProleptor(ep string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		var md metadata.MD
		err := invoker(ctx, method, req, reply, cc, append(opts, grpc.Header(&md))...)
		if v := md.Get(rpctypes.MetadataProleptorKey); err == nil && len(v) > 0 {
			c.proleptors.Store(ep, v[0])
			// The lookup of the targets calls Status while it holds c.mu, so only the
			// responses to writes can change the targets here.
			if !strings.HasSuffix(method, "/Status") {
				c.followProleptor(ep, v[0])
			}
		}
		return err
	}
}

// followProleptor sends the next requests to the proleptor that the leader at ep
// names in a response, when it is not the one that the client sends to.
func (c *Client) followProleptor(ep, hex string) {
	id, err := strconv.ParseUint(hex, 16, 64)
	if err != nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	proleptor, ok := c.endpointOf[id]
	if !ok || len(c.targets) == 0 || c.targets[0] != ep {
		return
	}
	c.targets = []string{ep}
	if proleptor != ep {
		c.targets = append(c.targets, proleptor)
	}
}

// Close closes the connections to all endpoints.
func (c *Client) Close() error {
	var errs []error
	for _, cli := range c.clients {
		errs = append(errs, cli.Close())
	}
	return errors.Join(errs...)
}

func (c *Client) Put(ctx context.Context, key, val string, opts ...clientv3.OpOption) (*clientv3.PutResponse, error) {
	r, err := c.Do(ctx, clientv3.OpPut(key, val, opts...))
	return r.Put(), err
}

func (c *Client) Delete(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.DeleteResponse, error) {
	r, err := c.Do(ctx, clientv3.OpDelete(key, opts...))
	return r.Del(), err
}

func (c *Client) Txn(ctx context.Context, cmps []clientv3.Cmp, thenOps, elseOps []clientv3.Op) (*clientv3.TxnResponse, error) {
	r, err := c.Do(ctx, clientv3.OpTxn(cmps, thenOps, elseOps))
	return r.Txn(), err
}

// Do sends a write to the leader and to the next proleptor, returns the first
// success, and retries with the same request id until ctx is done.
func (c *Client) Do(ctx context.Context, op clientv3.Op) (clientv3.OpResponse, error) {
	c.reqMu.Lock()
	defer c.reqMu.Unlock()
	c.requestID++
	mctx := metadata.AppendToOutgoingContext(ctx, rpctypes.MetadataProlepsisRequestKey,
		strconv.FormatUint(c.clientID, 10)+":"+strconv.FormatUint(c.requestID, 10))
	for {
		resp, err := c.send(mctx, op)
		if err == nil {
			return resp, nil
		}
		select {
		case <-ctx.Done():
			return clientv3.OpResponse{}, errors.Join(ctx.Err(), err)
		case <-time.After(retryBackoff):
		}
	}
}

func (c *Client) send(ctx context.Context, op clientv3.Op) (clientv3.OpResponse, error) {
	targets := c.findTargets(ctx)
	if len(targets) == 0 {
		return clientv3.OpResponse{}, errors.New("prolepsis: no leader or proleptor found")
	}
	ctx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	type result struct {
		resp clientv3.OpResponse
		err  error
	}
	results := make(chan result, len(targets))
	for _, ep := range targets {
		go func() {
			r, err := c.clients[ep].Do(ctx, op)
			results <- result{r, err}
		}()
	}
	var err error
	for range targets {
		r := <-results
		if r.err == nil {
			return r.resp, nil
		}
		err = r.err
		c.mu.Lock()
		c.targets = nil // a server failed: look up the targets again
		c.mu.Unlock()
	}
	return clientv3.OpResponse{}, err
}

// findTargets returns the endpoints of the leader and of the proleptor that the
// leader nominated.
func (c *Client) findTargets(ctx context.Context) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.targets != nil {
		return c.targets
	}
	var (
		wg         sync.WaitGroup
		smu        sync.Mutex
		endpointOf = map[uint64]string{}
		leader     uint64
		term       uint64
		from       string // the endpoint of the latest term
	)
	for _, ep := range c.endpoints {
		wg.Go(func() {
			sctx, cancel := context.WithTimeout(ctx, statusTimeout)
			defer cancel()
			st, err := c.clients[ep].Status(sctx, ep)
			if err != nil {
				return
			}
			smu.Lock()
			defer smu.Unlock()
			endpointOf[st.Header.MemberId] = ep
			if st.RaftTerm > term || st.RaftTerm == term && st.Leader != 0 {
				leader, term, from = st.Leader, st.RaftTerm, ep
			}
		})
	}
	wg.Wait()
	var proleptor uint64
	if v, ok := c.proleptors.Load(from); ok {
		proleptor, _ = strconv.ParseUint(v.(string), 16, 64)
	}
	var targets []string
	for _, id := range []uint64{leader, proleptor} {
		if ep, ok := endpointOf[id]; ok && !slices.Contains(targets, ep) {
			targets = append(targets, ep)
		}
	}
	c.targets = targets
	c.endpointOf = endpointOf
	return targets
}
