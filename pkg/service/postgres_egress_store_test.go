package service

import (
	"context"
	"database/sql"
	"os"
	"sync"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/livekit/protocol/livekit"
	"google.golang.org/protobuf/proto"
)

// Run only against an empty disposable PostgreSQL database. The test is gated
// so normal unit tests never connect to an operator database.
func TestPostgresEgressConcurrentReservation(t *testing.T) {
	dsn := os.Getenv("LIVEKIT_EGRESS_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("set LIVEKIT_EGRESS_POSTGRES_TEST_DSN to an empty disposable PostgreSQL database")
	}
	db1, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db1.Close()
	db2, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	s1, err := NewPostgresEgressStore(db1)
	if err != nil {
		t.Fatal(err)
	}
	s2, err := NewPostgresEgressStore(db2)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	suffix := time.Now().UTC().Format("20060102150405.000000000")
	key := "test-key-hash-" + t.Name() + "-" + suffix
	r1 := EgressIdempotencyRecord{Fingerprint: "fp", EgressID: "eg_test_a_" + suffix}
	r2 := EgressIdempotencyRecord{Fingerprint: "fp", EgressID: "eg_test_b_" + suffix}
	var wg sync.WaitGroup
	wg.Add(2)
	type result struct {
		record  EgressIdempotencyRecord
		created bool
		err     error
	}
	out := make(chan result, 2)
	go func() { defer wg.Done(); r, c, e := s1.ReserveEgressIdempotency(ctx, key, r1); out <- result{r, c, e} }()
	go func() { defer wg.Done(); r, c, e := s2.ReserveEgressIdempotency(ctx, key, r2); out <- result{r, c, e} }()
	wg.Wait()
	close(out)
	created := 0
	var id string
	for x := range out {
		if x.err != nil {
			t.Fatal(x.err)
		}
		if x.created {
			created++
		}
		if id == "" {
			id = x.record.EgressID
		} else if id != x.record.EgressID {
			t.Fatalf("racing stores reserved different IDs: %s vs %s", id, x.record.EgressID)
		}
	}
	if created != 1 {
		t.Fatalf("expected one reservation winner, got %d", created)
	}
}

func TestPostgresEgressSnapshotsAndActiveStatuses(t *testing.T) {
	dsn := os.Getenv("LIVEKIT_EGRESS_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("set LIVEKIT_EGRESS_POSTGRES_TEST_DSN to an empty disposable PostgreSQL database")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := NewPostgresEgressStore(db)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	id := "eg_snapshot_" + time.Now().UTC().Format("20060102150405.000000000")
	info := &livekit.EgressInfo{EgressId: id, RoomName: "snapshot-room", Status: livekit.EgressStatus_EGRESS_STARTING, UpdatedAt: 100}
	created, err := s.CreateEgress(ctx, info)
	if err != nil || !created {
		t.Fatalf("first create = %v, %v", created, err)
	}
	if created, err = s.CreateEgress(ctx, info); err != nil || created {
		t.Fatalf("duplicate create = %v, %v", created, err)
	}
	newer := proto.Clone(info).(*livekit.EgressInfo)
	newer.UpdatedAt = 101
	newer.RoomId = "room-snapshot"
	accepted, changed, err := s.ApplyEgressUpdate(ctx, newer)
	if err != nil || !accepted || !changed {
		t.Fatalf("same-status newer snapshot = %v, %v, %v", accepted, changed, err)
	}
	stale := proto.Clone(newer).(*livekit.EgressInfo)
	stale.UpdatedAt = 100
	if accepted, _, err = s.ApplyEgressUpdate(ctx, stale); err != nil || accepted {
		t.Fatalf("stale snapshot = %v, %v", accepted, err)
	}
	active := proto.Clone(newer).(*livekit.EgressInfo)
	active.Status, active.UpdatedAt = livekit.EgressStatus_EGRESS_ACTIVE, 102
	if accepted, _, err = s.ApplyEgressUpdate(ctx, active); err != nil || !accepted {
		t.Fatalf("active transition = %v, %v", accepted, err)
	}
	if created, err = s.CreateEgress(ctx, newer); err != nil || created {
		t.Fatalf("old create reverted active row: %v, %v", created, err)
	}
	items, err := s.ListEgress(ctx, "snapshot-room", true)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, item := range items {
		if item.EgressId == id {
			found = true
		}
	}
	if !found {
		t.Fatal("active list omitted active egress")
	}
	complete := proto.Clone(active).(*livekit.EgressInfo)
	complete.Status, complete.UpdatedAt = livekit.EgressStatus_EGRESS_COMPLETE, 103
	if accepted, _, err = s.ApplyEgressUpdate(ctx, complete); err != nil || !accepted {
		t.Fatalf("terminal transition = %v, %v", accepted, err)
	}
	if accepted, _, err = s.ApplyEgressUpdate(ctx, complete); err != nil || accepted {
		t.Fatalf("duplicate terminal = %v, %v", accepted, err)
	}
	items, err = s.ListEgress(ctx, "snapshot-room", true)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		if item.EgressId == id {
			t.Fatal("active list included COMPLETE")
		}
	}
}

func TestPostgresEgressCreateTelemetryAndRoomIdentity(t *testing.T) {
	dsn := os.Getenv("LIVEKIT_EGRESS_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("set LIVEKIT_EGRESS_POSTGRES_TEST_DSN to an empty disposable PostgreSQL database")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := NewPostgresEgressStore(db)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	id := "eg_create_once_" + time.Now().UTC().Format("20060102150405.000000000")
	first := &livekit.EgressInfo{EgressId: id, RoomName: "known-room", Status: livekit.EgressStatus_EGRESS_STARTING, UpdatedAt: 100}
	created, err := s.CreateEgress(ctx, first)
	if err != nil || !created {
		t.Fatalf("first Create = %v, %v", created, err)
	}
	second := proto.Clone(first).(*livekit.EgressInfo)
	second.UpdatedAt, second.RoomId = 101, "enriched-room"
	created, err = s.CreateEgress(ctx, second)
	if err != nil || created {
		t.Fatalf("later changed Create = %v, %v; want snapshot update without another start event", created, err)
	}
	got, err := s.LoadEgress(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if got.RoomId != "enriched-room" || got.RoomName != "known-room" {
		t.Fatalf("enriched snapshot identity = room %q, room id %q", got.RoomName, got.RoomId)
	}
	withoutRoom := proto.Clone(got).(*livekit.EgressInfo)
	withoutRoom.UpdatedAt++
	withoutRoom.RoomName = ""
	accepted, changed, err := s.ApplyEgressUpdate(ctx, withoutRoom)
	if err != nil || !accepted || !changed {
		t.Fatalf("empty-room update = %v, %v, %v", accepted, changed, err)
	}
	got, err = s.LoadEgress(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if got.RoomName != "known-room" {
		t.Fatalf("empty callback erased room identity: %q", got.RoomName)
	}
	items, err := s.ListEgress(ctx, "known-room", false)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		if item.EgressId == id {
			return
		}
	}
	t.Fatal("room-filtered listing lost egress after empty-name callback")
}
