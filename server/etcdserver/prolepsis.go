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

package etcdserver

import (
	"context"
	"errors"

	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/pkg/v3/wait"
	"go.etcd.io/etcd/server/v3/etcdserver/api/membership"
	"go.etcd.io/etcd/server/v3/etcdserver/apply"
	"go.etcd.io/etcd/server/v3/etcdserver/prolepsis"
	"go.etcd.io/etcd/server/v3/storage/schema"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

var (
	errProlepsisInProgress = errors.New("etcdserver: the request is in progress")
	errProlepsisResultLost = errors.New("etcdserver: the request was already applied; its result is lost")
)

// prolepsisResult is the result of the last request of a client that ran on
// this server, kept in memory to answer a retry.
type prolepsisResult struct {
	requestID uint64
	result    *apply.Result
}

// prolepsisRequest returns the identity of a write that the client sent to both
// the leader and the next proleptor. Such a write can be logged twice, and only
// the first copy is applied.
func prolepsisRequest(ctx context.Context, r *pb.InternalRaftRequest) (clientID, requestID uint64, ok bool) {
	if r.Put == nil && r.DeleteRange == nil && r.Txn == nil {
		return 0, 0, false
	}
	return prolepsis.FromContext(ctx)
}

// registerProlepsisWait registers the wait of a dual-sent write, whose id is the
// same on all servers and for all retries.
func (s *EtcdServer) registerProlepsisWait(id uint64) (<-chan any, error) {
	s.prolepsisMu.Lock()
	defer s.prolepsisMu.Unlock()
	if s.w.IsRegistered(id) {
		return nil, errProlepsisInProgress
	}
	return s.w.Register(id), nil
}

// proposeProlepsis proposes a dual-sent write, marked so that the next
// proleptor keeps it instead of forwarding it to the leader.
func (s *EtcdServer) proposeProlepsis(ctx context.Context, data []byte, clientID, requestID uint64) error {
	return s.r.Step(ctx, &raftpb.Message{
		Type:    raftpb.MsgProp.Enum(),
		Context: raft.KeepAtNextProleptor,
		Entries: []*raftpb.Entry{{Data: prolepsis.Wrap(data, clientID, requestID)}},
	})
}

// applyNormal applies a normal entry, skipping a copy of a request that has
// already been applied.
func (s *EtcdServer) applyNormal(e *raftpb.Entry, shouldApplyV3 membership.ShouldApplyV3) (*apply.Result, uint64) {
	data, clientID, requestID, ok := prolepsis.Unwrap(e.Data)
	if !ok {
		return apply.Apply(s.lg, e, s.uberApply, s.w, shouldApplyV3)
	}
	e = &raftpb.Entry{Term: e.Term, Index: e.Index, Type: e.Type, Data: data}
	if !shouldApplyV3 {
		return apply.Apply(s.lg, e, s.uberApply, s.w, shouldApplyV3)
	}
	id := prolepsis.WaitID(clientID, requestID)
	sessions := s.beHooks.Sessions
	if last, ok := sessions.Get(clientID); ok && (requestID < last.RequestID || requestID == last.RequestID && e.GetIndex() != last.Index) {
		if !s.w.IsRegistered(id) {
			return nil, id
		}
		return s.prolepsisDuplicateResult(data, clientID, requestID), id
	}
	// If the backend commits the session before the request runs and the server
	// restarts, this entry is applied again; its index tells it apart from a copy.
	sessions.Set(clientID, schema.ProlepsisSession{RequestID: requestID, Index: e.GetIndex()})
	// Run the request in full, including ranges, so that the result can answer a
	// retry.
	ar, id := apply.Apply(s.lg, e, s.uberApply, registeredWait{s.w}, shouldApplyV3)
	if ar != nil {
		if s.prolepsisResults == nil {
			s.prolepsisResults = map[uint64]prolepsisResult{}
		}
		s.prolepsisResults[clientID] = prolepsisResult{requestID: requestID, result: cloneResult(ar)}
	}
	return ar, id
}

func (s *EtcdServer) prolepsisDuplicateResult(data []byte, clientID, requestID uint64) *apply.Result {
	if r, ok := s.prolepsisResults[clientID]; ok && r.requestID == requestID {
		return cloneResult(r.result)
	}
	var req pb.InternalRaftRequest
	if err := proto.Unmarshal(data, &req); err != nil {
		s.lg.Panic("failed to unmarshal raft entry", zap.Error(err))
	}
	switch {
	case req.Put != nil:
		return &apply.Result{Resp: &pb.PutResponse{Header: &pb.ResponseHeader{}}}
	case req.DeleteRange != nil:
		return &apply.Result{Resp: &pb.DeleteRangeResponse{Header: &pb.ResponseHeader{}}}
	}
	return &apply.Result{Err: errProlepsisResultLost}
}

// cloneResult copies the response, which the caller's goroutine modifies.
func cloneResult(r *apply.Result) *apply.Result {
	c := &apply.Result{Err: r.Err}
	if r.Resp != nil {
		c.Resp = proto.Clone(r.Resp)
	}
	return c
}

type registeredWait struct{ wait.Wait }

func (registeredWait) IsRegistered(uint64) bool { return true }
