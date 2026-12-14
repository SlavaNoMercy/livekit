// Copyright 2026 LiveKit, Inc.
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

package service

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"

	"google.golang.org/protobuf/proto"

	"github.com/livekit/protocol/livekit"
)

func egressRequestFingerprint(req *livekit.StartEgressRequest) (string, error) {
	request := proto.Clone(req).(*livekit.StartEgressRequest)
	request.IdempotencyKey = ""
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(request)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func egressIdempotencyKeyHash(apiKey, idempotencyKey string) string {
	hash := sha256.New()
	var size [8]byte
	binary.BigEndian.PutUint64(size[:], uint64(len(apiKey)))
	_, _ = hash.Write(size[:])
	_, _ = hash.Write([]byte(apiKey))
	binary.BigEndian.PutUint64(size[:], uint64(len(idempotencyKey)))
	_, _ = hash.Write(size[:])
	_, _ = hash.Write([]byte(idempotencyKey))
	return hex.EncodeToString(hash.Sum(nil))
}
