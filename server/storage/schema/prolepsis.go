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

package schema

import (
	"encoding/binary"

	"go.etcd.io/etcd/server/v3/storage/backend"
)

// ProlepsisSession is the last request of a client that was applied, and the
// raft index of the entry that applied it.
type ProlepsisSession struct {
	RequestID uint64
	Index     uint64
}

// UnsafeReadProlepsisSessions reads all sessions, keyed by client id.
func UnsafeReadProlepsisSessions(tx backend.UnsafeReader) map[uint64]ProlepsisSession {
	m := map[uint64]ProlepsisSession{}
	tx.UnsafeForEach(ProlepsisSessions, func(k, v []byte) error {
		m[binary.BigEndian.Uint64(k)] = ProlepsisSession{RequestID: binary.BigEndian.Uint64(v), Index: binary.BigEndian.Uint64(v[8:])}
		return nil
	})
	return m
}

// UnsafeSaveProlepsisSessions saves the sessions, but never moves a client back
// to an older request.
func UnsafeSaveProlepsisSessions(tx backend.UnsafeReadWriter, sessions map[uint64]ProlepsisSession) {
	tx.UnsafeCreateBucket(ProlepsisSessions)
	for clientID, s := range sessions {
		k := binary.BigEndian.AppendUint64(nil, clientID)
		if _, vs := tx.UnsafeRange(ProlepsisSessions, k, nil, 0); len(vs) == 1 && binary.BigEndian.Uint64(vs[0]) > s.RequestID {
			continue
		}
		tx.UnsafePut(ProlepsisSessions, k, binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, s.RequestID), s.Index))
	}
}
