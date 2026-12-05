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

// Package prolepsis carries the identity of a write that a client sends to
// both the leader and the next proleptor, so that the write runs only once.
package prolepsis

import (
	"bytes"
	"context"
	"encoding/binary"
	"strconv"
	"strings"

	"google.golang.org/grpc/metadata"
)

const (
	// MetadataKey is the gRPC metadata key of a request identity, "clientID:requestID".
	MetadataKey = "prolepsis-request"
	// ProleptorKey is the key of the response header of Status that names the
	// proleptor of the current nomination, as a member ID in hex.
	ProleptorKey = "prolepsis-proleptor"
)

// magic starts a wrapped entry. A marshalled request never starts with 0x00
// (field number 0 is not a valid protobuf tag).
var magic = []byte("\x00prl")

const headerLen = 4 + 8 + 8

// FromContext returns the request identity in the incoming gRPC metadata.
func FromContext(ctx context.Context) (clientID, requestID uint64, ok bool) {
	vs := metadata.ValueFromIncomingContext(ctx, MetadataKey)
	if len(vs) != 1 {
		return 0, 0, false
	}
	c, r, found := strings.Cut(vs[0], ":")
	if !found {
		return 0, 0, false
	}
	clientID, err1 := strconv.ParseUint(c, 10, 64)
	requestID, err2 := strconv.ParseUint(r, 10, 64)
	return clientID, requestID, err1 == nil && err2 == nil
}

// Wrap prefixes the entry data with the request identity.
func Wrap(data []byte, clientID, requestID uint64) []byte {
	b := make([]byte, headerLen, headerLen+len(data))
	copy(b, magic)
	binary.BigEndian.PutUint64(b[4:], clientID)
	binary.BigEndian.PutUint64(b[12:], requestID)
	return append(b, data...)
}

// Unwrap returns the data inside a wrapped entry, or data itself if it is not wrapped.
func Unwrap(data []byte) (inner []byte, clientID, requestID uint64, ok bool) {
	if len(data) < headerLen || !bytes.HasPrefix(data, magic) {
		return data, 0, 0, false
	}
	return data[headerLen:], binary.BigEndian.Uint64(data[4:]), binary.BigEndian.Uint64(data[12:]), true
}

// WaitID is the id under which every server waits for the result of a request,
// so that a server learns the result whichever copy of the request runs.
func WaitID(clientID, requestID uint64) uint64 {
	return (clientID ^ requestID*0x9e3779b97f4a7c15) | 1
}
