package service

import (
	"context"
	"database/sql"
	"os"
	"sync"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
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
