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

package storage

import (
	"maps"
	"sync"

	"go.etcd.io/etcd/server/v3/storage/backend"
	"go.etcd.io/etcd/server/v3/storage/schema"
)

// ProlepsisSessions holds the last request applied per client. Changes are
// saved by BackendHooks in the same backend commit as the consistent index.
// Sessions are never evicted.
type ProlepsisSessions struct {
	mu    sync.Mutex
	m     map[uint64]schema.ProlepsisSession
	dirty map[uint64]schema.ProlepsisSession
}

// Load replaces the table with the one in be, dropping unsaved changes.
func (s *ProlepsisSessions) Load(be backend.Backend) {
	tx := be.ReadTx()
	tx.RLock()
	m := schema.UnsafeReadProlepsisSessions(tx)
	tx.RUnlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m, s.dirty = m, nil
}

// Get returns the session of clientID.
func (s *ProlepsisSessions) Get(clientID uint64) (schema.ProlepsisSession, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.m[clientID]
	return v, ok
}

// Set updates the session of clientID; the change is saved on the next backend
// commit.
func (s *ProlepsisSessions) Set(clientID uint64, v schema.ProlepsisSession) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.m == nil {
		s.m = map[uint64]schema.ProlepsisSession{}
	}
	if s.dirty == nil {
		s.dirty = map[uint64]schema.ProlepsisSession{}
	}
	s.m[clientID] = v
	s.dirty[clientID] = v
}

func (s *ProlepsisSessions) unsafeSave(tx backend.UnsafeReadWriter) {
	s.mu.Lock()
	dirty := maps.Clone(s.dirty)
	s.dirty = nil
	s.mu.Unlock()
	if len(dirty) > 0 {
		schema.UnsafeSaveProlepsisSessions(tx, dirty)
	}
}
