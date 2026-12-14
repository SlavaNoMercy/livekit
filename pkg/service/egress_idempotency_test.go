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
	"testing"

	"github.com/livekit/protocol/livekit"
)

func TestEgressRequestFingerprintIgnoresIdempotencyKey(t *testing.T) {
	first := &livekit.StartEgressRequest{
		RoomName:       "room",
		IdempotencyKey: "first-key",
	}
	second := &livekit.StartEgressRequest{
		RoomName:       "room",
		IdempotencyKey: "second-key",
	}

	firstFingerprint, err := egressRequestFingerprint(first)
	if err != nil {
		t.Fatal(err)
	}
	secondFingerprint, err := egressRequestFingerprint(second)
	if err != nil {
		t.Fatal(err)
	}
	if firstFingerprint != secondFingerprint {
		t.Fatal("fingerprint changed when only the idempotency key changed")
	}

	second.RoomName = "other-room"
	changedFingerprint, err := egressRequestFingerprint(second)
	if err != nil {
		t.Fatal(err)
	}
	if firstFingerprint == changedFingerprint {
		t.Fatal("fingerprint did not change when the request changed")
	}
}

func TestEgressIdempotencyKeyHashIsScoped(t *testing.T) {
	keyHash := egressIdempotencyKeyHash("project-one-key", "stable-token")
	if keyHash == egressIdempotencyKeyHash("project-two-key", "stable-token") {
		t.Fatal("same token produced the same hash for different API keys")
	}
	if keyHash == egressIdempotencyKeyHash("project-one-key", "different-token") {
		t.Fatal("different tokens produced the same hash for one API key")
	}
}
