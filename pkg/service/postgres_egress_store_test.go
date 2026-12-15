package service

import (
	"context"
	"database/sql"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/livekit/livekit-server/pkg/telemetry/telemetryfakes"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/rpc"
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

func TestPostgresDefiniteStartFailureRetainsKeyAndDoesNotOverwriteCallback(t *testing.T) {
	dsn := os.Getenv("LIVEKIT_EGRESS_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("set LIVEKIT_EGRESS_POSTGRES_TEST_DSN to an empty disposable PostgreSQL database")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := NewPostgresEgressStore(db)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	suffix := time.Now().UTC().Format("20060102150405.000000000")
	key := "test-terminal-key-" + suffix
	id := "eg_terminal_" + suffix
	_, created, err := store.ReserveEgressStart(ctx, key, EgressIdempotencyRecord{Fingerprint: "fp", EgressID: id}, &rpc.StartEgressRequest{EgressId: id, Request: &rpc.StartEgressRequest_Egress{Egress: &livekit.StartEgressRequest{RoomName: "terminal-room"}}})
	if err != nil || !created {
		t.Fatalf("reserve created=%v err=%v", created, err)
	}
	ended := time.Now().UTC()
	changed, err := store.FailEgressStartIfUnstarted(ctx, id, "no workers available", ended)
	if err != nil || !changed {
		t.Fatalf("terminalize changed=%v err=%v", changed, err)
	}
	info, err := store.LoadEgress(ctx, id)
	if err != nil || info.Status != livekit.EgressStatus_EGRESS_FAILED || info.Error != "no workers available" || info.EndedAt != ended.UnixNano() {
		t.Fatalf("info=%v err=%v", info, err)
	}
	r, found, err := store.LookupEgressIdempotency(ctx, key)
	if err != nil || !found || r.EgressID != id {
		t.Fatalf("key record=%+v found=%v err=%v", r, found, err)
	}
	replay, replayed, err := store.ReserveEgressStart(ctx, key, EgressIdempotencyRecord{Fingerprint: "other", EgressID: "eg_other"}, &rpc.StartEgressRequest{EgressId: "eg_other", Request: &rpc.StartEgressRequest_Egress{Egress: &livekit.StartEgressRequest{RoomName: "terminal-room"}}})
	if err != nil || replayed || replay.EgressID != id {
		t.Fatalf("replay=%+v created=%v err=%v", replay, replayed, err)
	}
	history, err := db.QueryContext(ctx, `SELECT status FROM livekit_egress_history WHERE egress_id=$1 ORDER BY revision`, id)
	if err != nil {
		t.Fatal(err)
	}
	defer history.Close()
	var statuses []int32
	for history.Next() {
		var status int32
		if err := history.Scan(&status); err != nil {
			t.Fatal(err)
		}
		statuses = append(statuses, status)
	}
	if len(statuses) != 2 || livekit.EgressStatus(statuses[1]) != livekit.EgressStatus_EGRESS_FAILED {
		t.Fatalf("history=%v", statuses)
	}
	// A callback that made the reservation active first wins the row lock/state check.
	activeID := "eg_terminal_active_" + suffix
	_, _, err = store.ReserveEgressStart(ctx, key+"-active", EgressIdempotencyRecord{Fingerprint: "fp", EgressID: activeID}, &rpc.StartEgressRequest{EgressId: activeID, Request: &rpc.StartEgressRequest_Egress{Egress: &livekit.StartEgressRequest{RoomName: "terminal-room"}}})
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = store.ApplyEgressUpdate(ctx, &livekit.EgressInfo{EgressId: activeID, RoomName: "terminal-room", Status: livekit.EgressStatus_EGRESS_ACTIVE, UpdatedAt: ended.UnixNano() + 1})
	if err != nil {
		t.Fatal(err)
	}
	changed, err = store.FailEgressStartIfUnstarted(ctx, activeID, "late failure", ended)
	info, loadErr := store.LoadEgress(ctx, activeID)
	if err != nil || changed || loadErr != nil || info.Status != livekit.EgressStatus_EGRESS_ACTIVE {
		t.Fatalf("late failure changed=%v info=%v err=%v load=%v", changed, info, err, loadErr)
	}
	createdID := "eg_terminal_created_" + suffix
	createdInfo := &livekit.EgressInfo{EgressId: createdID, RoomName: "terminal-room", Status: livekit.EgressStatus_EGRESS_STARTING, UpdatedAt: ended.UnixNano() + 2}
	if _, err = store.CreateEgress(ctx, createdInfo); err != nil {
		t.Fatal(err)
	}
	changed, err = store.FailEgressStartIfUnstarted(ctx, createdID, "late failure", ended)
	info, loadErr = store.LoadEgress(ctx, createdID)
	if err != nil || changed || loadErr != nil || info.Status != livekit.EgressStatus_EGRESS_STARTING {
		t.Fatalf("create callback overwritten changed=%v info=%v err=%v load=%v", changed, info, err, loadErr)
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

func TestPostgresEgressConcurrentCreateAndReserve(t *testing.T) {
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
	telemetry := &telemetryfakes.FakeTelemetryService{}
	io1, err := NewIOInfoService(nil, s1, nil, nil, telemetry)
	if err != nil {
		t.Fatal(err)
	}
	io2, err := NewIOInfoService(nil, s2, nil, nil, telemetry)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	suffix := time.Now().UTC().Format("20060102150405.000000000")
	id := "eg_create_race_" + suffix
	first := &livekit.EgressInfo{EgressId: id, RoomName: "same-room", Status: livekit.EgressStatus_EGRESS_STARTING, UpdatedAt: 100}
	second := proto.Clone(first).(*livekit.EgressInfo)
	second.UpdatedAt = 101
	second.RoomId = "worker-room"
	start := make(chan struct{})
	results := make(chan struct {
		created bool
		err     error
	}, 2)
	for _, pair := range []struct {
		s *PostgresEgressStore
		i *livekit.EgressInfo
	}{{s1, first}, {s2, second}} {
		io := io1
		if pair.s == s2 {
			io = io2
		}
		go func(io *IOInfoService, i *livekit.EgressInfo) {
			<-start
			_, e := io.CreateEgress(ctx, i)
			results <- struct {
				created bool
				err     error
			}{false, e}
		}(io, pair.i)
	}
	close(start)
	for range 2 {
		r := <-results
		if r.err != nil {
			t.Fatal(r.err)
		}
	}
	if telemetry.EgressStartedCallCount() != 1 {
		t.Fatalf("concurrent first Create EgressStarted count = %d, want 1", telemetry.EgressStartedCallCount())
	}

	racedID := "eg_create_reserve_race_" + suffix
	key := "eg-create-reserve-key-" + suffix
	callback := &livekit.EgressInfo{EgressId: racedID, RoomName: "reserved-room", Status: livekit.EgressStatus_EGRESS_STARTING, UpdatedAt: 200}
	start = make(chan struct{})
	type reserveResult struct {
		created bool
		err     error
	}
	reserveOut := make(chan reserveResult, 1)
	createOut := make(chan reserveResult, 1)
	go func() {
		<-start
		_, c, e := s1.ReserveEgressIdempotency(ctx, key, EgressIdempotencyRecord{Fingerprint: "fp", EgressID: racedID})
		reserveOut <- reserveResult{c, e}
	}()
	go func() { <-start; _, e := io2.CreateEgress(ctx, callback); createOut <- reserveResult{true, e} }()
	close(start)
	rsv, cr := <-reserveOut, <-createOut
	if rsv.err != nil || cr.err != nil {
		t.Fatalf("reserve/create race errors: reserve=%v create=%v", rsv.err, cr.err)
	}
	if !rsv.created {
		t.Fatal("reserve race did not durably create idempotency key")
	}
	if !cr.created {
		t.Fatal("Create/reserve race failed to execute Create callback")
	}
	if telemetry.EgressStartedCallCount() != 2 {
		t.Fatalf("total EgressStarted calls after two races = %d, want exactly 2", telemetry.EgressStartedCallCount())
	}
	// If reserve won the row race, exactly its first callback acceptance emits
	// telemetry; if Create won, reserve attaches the key to that same row.
	if got, err := s1.LoadEgress(ctx, racedID); err != nil || got.RoomName != "reserved-room" {
		t.Fatalf("reserve/Create identity = %#v, %v", got, err)
	}
}

func TestPostgresEgressV1UpgradeSuppressesDuplicateCreateTelemetry(t *testing.T) {
	dsn := os.Getenv("LIVEKIT_EGRESS_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("set LIVEKIT_EGRESS_POSTGRES_TEST_DSN to an empty disposable PostgreSQL database")
	}
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	schema := "egress_upgrade_" + time.Now().UTC().Format("150405000000")
	if _, err = admin.Exec(`CREATE SCHEMA ` + schema); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec(`DROP SCHEMA ` + schema + ` CASCADE`)
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	upgradeDB, err := sql.Open("pgx", dsn+sep+"search_path="+schema)
	if err != nil {
		t.Fatal(err)
	}
	defer upgradeDB.Close()
	_, err = upgradeDB.Exec(`CREATE TABLE livekit_egress_schema_version(version integer PRIMARY KEY); INSERT INTO livekit_egress_schema_version VALUES(1);
CREATE TABLE livekit_egress_state(egress_id text PRIMARY KEY, room_name text NOT NULL DEFAULT '', request_type text NOT NULL DEFAULT '', status integer NOT NULL, info bytea NOT NULL, revision bigint NOT NULL DEFAULT 1, created_at timestamptz NOT NULL DEFAULT now(), ended_at timestamptz, updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE livekit_egress_keys(key_hash text PRIMARY KEY, fingerprint text NOT NULL, egress_id text NOT NULL UNIQUE REFERENCES livekit_egress_state(egress_id) ON DELETE CASCADE, created_at timestamptz NOT NULL DEFAULT now(), expires_at timestamptz);
CREATE TABLE livekit_egress_history(egress_id text NOT NULL REFERENCES livekit_egress_state(egress_id) ON DELETE CASCADE, revision bigint NOT NULL, status integer NOT NULL, updated_at timestamptz NOT NULL, PRIMARY KEY(egress_id, revision))`)
	if err != nil {
		t.Fatal(err)
	}
	oldInfo, err := proto.Marshal(&livekit.EgressInfo{EgressId: "eg_previously_started", Status: livekit.EgressStatus_EGRESS_STARTING})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = upgradeDB.Exec(`INSERT INTO livekit_egress_state(egress_id,status,info) VALUES('eg_previously_started',$1,$2)`, livekit.EgressStatus_EGRESS_STARTING, oldInfo); err != nil {
		t.Fatal(err)
	}
	if _, err = upgradeDB.Exec(`INSERT INTO livekit_egress_history(egress_id,revision,status,updated_at) VALUES('eg_previously_started',1,$1,now())`, livekit.EgressStatus_EGRESS_STARTING); err != nil {
		t.Fatal(err)
	}
	store, err := NewPostgresEgressStore(upgradeDB)
	if err != nil {
		t.Fatal(err)
	}
	var accepted bool
	if err = upgradeDB.QueryRow(`SELECT create_accepted FROM livekit_egress_state WHERE egress_id='eg_previously_started'`).Scan(&accepted); err != nil {
		t.Fatal(err)
	}
	if !accepted {
		t.Fatal("v1 existing row must suppress duplicate start telemetry after upgrade")
	}
	created, err := store.CreateEgress(context.Background(), &livekit.EgressInfo{EgressId: "eg_previously_started", Status: livekit.EgressStatus_EGRESS_STARTING, UpdatedAt: 100})
	if err != nil || created {
		t.Fatalf("upgraded accepted Create = %v, %v", created, err)
	}
}

func TestPostgresEgressUnversionedSQLUpgrade(t *testing.T) {
	dsn := os.Getenv("LIVEKIT_EGRESS_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("set LIVEKIT_EGRESS_POSTGRES_TEST_DSN to an empty disposable PostgreSQL database")
	}
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	schema := "egress_raw_upgrade_" + time.Now().UTC().Format("150405000000")
	if _, err = admin.Exec(`CREATE SCHEMA ` + schema); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec(`DROP SCHEMA ` + schema + ` CASCADE`)
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	db, err := sql.Open("pgx", dsn+sep+"search_path="+schema)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Exec(`CREATE TABLE livekit_egress_state (egress_id text PRIMARY KEY, room_name text NOT NULL DEFAULT '', request_type text NOT NULL DEFAULT '', status integer NOT NULL, info bytea NOT NULL, revision bigint NOT NULL DEFAULT 1, created_at timestamptz NOT NULL DEFAULT now(), ended_at timestamptz, updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE livekit_egress_keys (key_hash text PRIMARY KEY, fingerprint text NOT NULL, egress_id text NOT NULL UNIQUE REFERENCES livekit_egress_state(egress_id) ON DELETE CASCADE, created_at timestamptz NOT NULL DEFAULT now(), expires_at timestamptz);
CREATE TABLE livekit_egress_history (egress_id text NOT NULL REFERENCES livekit_egress_state(egress_id) ON DELETE CASCADE, revision bigint NOT NULL, status integer NOT NULL, updated_at timestamptz NOT NULL, PRIMARY KEY(egress_id,revision))`)
	if err != nil {
		t.Fatal(err)
	}
	info, err := proto.Marshal(&livekit.EgressInfo{EgressId: "eg_raw_existing", Status: livekit.EgressStatus_EGRESS_STARTING})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`INSERT INTO livekit_egress_state(egress_id,status,info) VALUES('eg_raw_existing',$1,$2)`, livekit.EgressStatus_EGRESS_STARTING, info); err != nil {
		t.Fatal(err)
	}
	store, err := NewPostgresEgressStore(db)
	if err != nil {
		t.Fatal(err)
	}
	var accepted bool
	if err = db.QueryRow(`SELECT create_accepted FROM livekit_egress_state WHERE egress_id='eg_raw_existing'`).Scan(&accepted); err != nil {
		t.Fatal(err)
	}
	if !accepted {
		t.Fatal("pre-version row must be marked as already accepted")
	}
	var version int
	if err = db.QueryRow(`SELECT version FROM livekit_egress_schema_version`).Scan(&version); err != nil || version != 2 {
		t.Fatalf("migrated version = %d, %v", version, err)
	}
	if _, _, err = store.ReserveEgressIdempotency(context.Background(), "raw-upgrade-key", EgressIdempotencyRecord{Fingerprint: "fp", EgressID: "eg_new_reservation"}); err != nil {
		t.Fatal(err)
	}
	var newAccepted bool
	if err = db.QueryRow(`SELECT create_accepted FROM livekit_egress_state WHERE egress_id='eg_new_reservation'`).Scan(&newAccepted); err != nil {
		t.Fatal(err)
	}
	if newAccepted {
		t.Fatal("new reservation must retain false telemetry marker")
	}
	prepared := &rpc.StartEgressRequest{EgressId: "eg_prepared", RoomId: "RM_room", Request: &rpc.StartEgressRequest_Egress{Egress: &livekit.StartEgressRequest{RoomName: "prepared-room"}}}
	if _, created, err := store.ReserveEgressStart(context.Background(), "prepared-key", EgressIdempotencyRecord{Fingerprint: "prepared-fp", EgressID: prepared.EgressId}, prepared); err != nil || !created {
		t.Fatalf("atomic prepared reservation created=%v err=%v", created, err)
	}
	preparedInfo, err := store.LoadEgress(context.Background(), prepared.EgressId)
	if err != nil || preparedInfo.RoomName != "prepared-room" || preparedInfo.RoomId != "RM_room" {
		t.Fatalf("prepared state=%v err=%v", preparedInfo, err)
	}
	conflict := proto.Clone(prepared).(*rpc.StartEgressRequest)
	conflict.Request = &rpc.StartEgressRequest_Egress{Egress: &livekit.StartEgressRequest{RoomName: "different-room"}}
	if _, _, err = store.ReserveEgressStart(context.Background(), "conflicting-key", EgressIdempotencyRecord{Fingerprint: "conflict", EgressID: prepared.EgressId}, conflict); err == nil {
		t.Fatal("expected prepared state identity conflict")
	}
	if _, found, err := store.LookupEgressIdempotency(context.Background(), "conflicting-key"); err != nil || found {
		t.Fatalf("failed prepared reservation leaked key: found=%v err=%v", found, err)
	}
}

func TestPostgresEgressRejectsInvalidV2Shape(t *testing.T) {
	dsn := os.Getenv("LIVEKIT_EGRESS_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("set LIVEKIT_EGRESS_POSTGRES_TEST_DSN to an empty disposable PostgreSQL database")
	}
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	schema := "egress_invalid_v2_" + time.Now().UTC().Format("150405000000")
	if _, err = admin.Exec(`CREATE SCHEMA ` + schema); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec(`DROP SCHEMA ` + schema + ` CASCADE`)
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	db, err := sql.Open("pgx", dsn+sep+"search_path="+schema)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store := &PostgresEgressStore{db: db}
	if err = store.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`ALTER TABLE livekit_egress_state ALTER COLUMN status TYPE text USING status::text`); err != nil {
		t.Fatal(err)
	}
	if err = store.Migrate(context.Background()); err == nil {
		t.Fatal("invalid v2 column type was accepted")
	}
	if _, err = db.Exec(`ALTER TABLE livekit_egress_state ALTER COLUMN status TYPE integer USING status::integer; ALTER TABLE livekit_egress_state DROP CONSTRAINT livekit_egress_state_pkey CASCADE`); err != nil {
		t.Fatal(err)
	}
	if err = store.Migrate(context.Background()); err == nil {
		t.Fatal("v2 schema missing required primary/foreign keys was accepted")
	}
}

type closeTrackingEgressStore struct {
	EgressStore
	closes atomic.Int32
}

func (s *closeTrackingEgressStore) Close() error { s.closes.Add(1); return nil }

func TestIOInfoServiceStopDrainsOperationsAndClosesOnce(t *testing.T) {
	store := &closeTrackingEgressStore{}
	service := &IOInfoService{es: store, shutdown: make(chan struct{})}
	if !service.beginStoreOperation() {
		t.Fatal("operation rejected before shutdown")
	}
	done := make(chan struct{})
	go func() { service.Stop(); close(done) }()
	select {
	case <-done:
		t.Fatal("Stop closed pool before the active operation completed")
	case <-time.After(25 * time.Millisecond):
	}
	if store.closes.Load() != 0 {
		t.Fatal("pool closed before active operation drained")
	}
	service.endStoreOperation()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Stop did not finish after operation drain")
	}
	service.Stop()
	if store.closes.Load() != 1 {
		t.Fatalf("Close calls = %d, want 1", store.closes.Load())
	}
	if service.beginStoreOperation() {
		service.endStoreOperation()
		t.Fatal("operation accepted after Stop")
	}
}

func TestPostgresEgressUnknownRequestTypeIsNotAuthoritative(t *testing.T) {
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
	for _, storedType := range []string{"", "unknown"} {
		id := "eg_unknown_type_" + storedType + "_" + time.Now().UTC().Format("150405000000")
		info := &livekit.EgressInfo{EgressId: id, RoomName: "type-room", Status: livekit.EgressStatus_EGRESS_STARTING}
		if err = s.StoreEgress(ctx, info); err != nil {
			t.Fatal(err)
		}
		if _, err = db.ExecContext(ctx, `UPDATE livekit_egress_state SET request_type=$2 WHERE egress_id=$1`, id, storedType); err != nil {
			t.Fatal(err)
		}
		noRequest := proto.Clone(info).(*livekit.EgressInfo)
		noRequest.UpdatedAt = 100
		if accepted, _, err := s.ApplyEgressUpdate(ctx, noRequest); err != nil || !accepted {
			t.Fatalf("no-Request callback type %q = accepted %v, err %v", storedType, accepted, err)
		}
		var afterUnknown string
		if err = db.QueryRowContext(ctx, `SELECT request_type FROM livekit_egress_state WHERE egress_id=$1`, id).Scan(&afterUnknown); err != nil {
			t.Fatal(err)
		}
		if afterUnknown != storedType {
			t.Fatalf("unknown callback changed request_type %q to %q", storedType, afterUnknown)
		}
		known := proto.Clone(noRequest).(*livekit.EgressInfo)
		// Request is redacted before persistence, so this has the exact same
		// stored body and timestamp as the preceding callback without Request.
		known.UpdatedAt = 100
		known.Request = &livekit.EgressInfo_Web{Web: &livekit.WebEgressRequest{}}
		if created, err := s.CreateEgress(ctx, known); err != nil || !created {
			t.Fatalf("known Web callback after %q = created %v, err %v", storedType, created, err)
		}
		var authoritative string
		if err = db.QueryRowContext(ctx, `SELECT request_type FROM livekit_egress_state WHERE egress_id=$1`, id).Scan(&authoritative); err != nil {
			t.Fatal(err)
		}
		if authoritative != "web" {
			t.Fatalf("known type was not persisted: %q", authoritative)
		}
		conflict := proto.Clone(known).(*livekit.EgressInfo)
		conflict.UpdatedAt = 102
		conflict.Request = &livekit.EgressInfo_RoomComposite{RoomComposite: &livekit.RoomCompositeEgressRequest{}}
		if _, err = s.CreateEgress(ctx, conflict); err == nil {
			t.Fatal("conflicting known request type was accepted")
		}
	}
}
