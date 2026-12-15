// Copyright 2026 LiveKit, Inc.
// Licensed under the Apache License, Version 2.0.

package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/rpc"
	"google.golang.org/protobuf/proto"
)

// PostgresEgressStore persists redacted Egress snapshots and idempotency keys
// in one PostgreSQL database. Migrations are explicit and versioned.
type PostgresEgressStore struct{ db *sql.DB }

func (s *PostgresEgressStore) Close() error { return s.db.Close() }

func NewPostgresEgressStore(db *sql.DB) (*PostgresEgressStore, error) {
	if db == nil {
		return nil, errors.New("postgres egress: database is required")
	}
	s := &PostgresEgressStore{db: db}
	if err := s.Migrate(context.Background()); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *PostgresEgressStore) Migrate(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(731942108)`); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS livekit_egress_schema_version (version integer PRIMARY KEY)`); err != nil {
		return err
	}
	var version int
	err = tx.QueryRowContext(ctx, `SELECT version FROM livekit_egress_schema_version FOR UPDATE`).Scan(&version)
	if err != nil && err != sql.ErrNoRows {
		return err
	}
	if version > 2 {
		return fmt.Errorf("postgres egress schema version %d is newer than supported version 2", version)
	}
	if version == 0 {
		var hadState bool
		if err = tx.QueryRowContext(ctx, `SELECT to_regclass('livekit_egress_state') IS NOT NULL`).Scan(&hadState); err != nil {
			return err
		}
		statements := []string{
			`CREATE TABLE IF NOT EXISTS livekit_egress_state (egress_id text PRIMARY KEY, room_name text NOT NULL DEFAULT '', request_type text NOT NULL DEFAULT '', status integer NOT NULL, info bytea NOT NULL, revision bigint NOT NULL DEFAULT 1, created_at timestamptz NOT NULL DEFAULT now(), ended_at timestamptz, updated_at timestamptz NOT NULL DEFAULT now(), create_accepted boolean NOT NULL DEFAULT false)`,
			`CREATE INDEX IF NOT EXISTS livekit_egress_state_room ON livekit_egress_state(room_name)`,
			`CREATE TABLE IF NOT EXISTS livekit_egress_keys (key_hash text PRIMARY KEY, fingerprint text NOT NULL, egress_id text NOT NULL UNIQUE REFERENCES livekit_egress_state(egress_id) ON DELETE CASCADE, created_at timestamptz NOT NULL DEFAULT now(), expires_at timestamptz)`,
			`CREATE TABLE IF NOT EXISTS livekit_egress_history (egress_id text NOT NULL REFERENCES livekit_egress_state(egress_id) ON DELETE CASCADE, revision bigint NOT NULL, status integer NOT NULL, updated_at timestamptz NOT NULL, PRIMARY KEY(egress_id, revision))`,
			`INSERT INTO livekit_egress_schema_version(version) VALUES (2)`,
		}
		for _, q := range statements {
			if _, err = tx.ExecContext(ctx, q); err != nil {
				return err
			}
		}
		// The historical standalone SQL file created v1 tables without a
		// version marker. Upgrade that shape in place and mark old rows as
		// already observed by telemetry. Fresh rows keep the false default.
		if _, err = tx.ExecContext(ctx, `ALTER TABLE livekit_egress_state ADD COLUMN IF NOT EXISTS create_accepted boolean NOT NULL DEFAULT false`); err != nil {
			return err
		}
		if hadState {
			if _, err = tx.ExecContext(ctx, `UPDATE livekit_egress_state SET create_accepted=true`); err != nil {
				return err
			}
		}
	}
	if version == 1 {
		if _, err = tx.ExecContext(ctx, `ALTER TABLE livekit_egress_state ADD COLUMN IF NOT EXISTS create_accepted boolean NOT NULL DEFAULT false`); err != nil {
			return err
		}
		// A v1 row may already have emitted EgressStarted even when its STARTING
		// snapshot did not change. Suppress duplicate telemetry after upgrade;
		// newly inserted v2 rows retain the false default until first Create.
		if _, err = tx.ExecContext(ctx, `UPDATE livekit_egress_state SET create_accepted=true`); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE livekit_egress_schema_version SET version=2 WHERE version=1`); err != nil {
			return err
		}
	}
	// A version row is only trustworthy when the complete v2 shape is present.
	// This also makes hand-applied or interrupted schemas fail during startup,
	// before any callback can rely on missing columns or tables.
	var missing int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM (VALUES
	 ('livekit_egress_state','egress_id'),('livekit_egress_state','room_name'),('livekit_egress_state','request_type'),('livekit_egress_state','status'),('livekit_egress_state','info'),('livekit_egress_state','revision'),('livekit_egress_state','created_at'),('livekit_egress_state','ended_at'),('livekit_egress_state','updated_at'),('livekit_egress_state','create_accepted'),
	 ('livekit_egress_keys','key_hash'),('livekit_egress_keys','fingerprint'),('livekit_egress_keys','egress_id'),('livekit_egress_keys','created_at'),('livekit_egress_keys','expires_at'),
	 ('livekit_egress_history','egress_id'),('livekit_egress_history','revision'),('livekit_egress_history','status'),('livekit_egress_history','updated_at')
	) AS required(table_name,column_name) WHERE NOT EXISTS (SELECT 1 FROM information_schema.columns c WHERE c.table_schema=current_schema() AND c.table_name=required.table_name AND c.column_name=required.column_name)`).Scan(&missing); err != nil {
		return err
	}
	if missing != 0 {
		return fmt.Errorf("postgres egress schema is incomplete: %d required columns are missing", missing)
	}
	var malformed int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM (VALUES
	 ('livekit_egress_state','egress_id','text',true),('livekit_egress_state','room_name','text',true),('livekit_egress_state','request_type','text',true),('livekit_egress_state','status','integer',true),('livekit_egress_state','info','bytea',true),('livekit_egress_state','revision','bigint',true),('livekit_egress_state','created_at','timestamp with time zone',true),('livekit_egress_state','ended_at','timestamp with time zone',false),('livekit_egress_state','updated_at','timestamp with time zone',true),('livekit_egress_state','create_accepted','boolean',true),
	 ('livekit_egress_keys','key_hash','text',true),('livekit_egress_keys','fingerprint','text',true),('livekit_egress_keys','egress_id','text',true),('livekit_egress_keys','created_at','timestamp with time zone',true),('livekit_egress_keys','expires_at','timestamp with time zone',false),
	 ('livekit_egress_history','egress_id','text',true),('livekit_egress_history','revision','bigint',true),('livekit_egress_history','status','integer',true),('livekit_egress_history','updated_at','timestamp with time zone',true)
	) AS expected(table_name,column_name,data_type,not_null) WHERE NOT EXISTS (
	 SELECT 1 FROM pg_class t JOIN pg_namespace n ON n.oid=t.relnamespace JOIN pg_attribute a ON a.attrelid=t.oid
	 WHERE n.nspname=current_schema() AND t.relname=expected.table_name AND a.attname=expected.column_name AND a.attnum>0 AND NOT a.attisdropped
	 AND format_type(a.atttypid,a.atttypmod)=expected.data_type AND a.attnotnull=expected.not_null
	)`).Scan(&malformed); err != nil {
		return err
	}
	if malformed != 0 {
		return fmt.Errorf("postgres egress schema has %d columns with an invalid type or nullability", malformed)
	}
	var constraintsMissing int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM (VALUES
	 ('livekit_egress_state','p','egress_id'),('livekit_egress_keys','p','key_hash'),('livekit_egress_keys','u','egress_id'),('livekit_egress_history','p','egress_id,revision')
	) AS expected(table_name,contype,columns) WHERE NOT EXISTS (
	 SELECT 1 FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid JOIN pg_namespace n ON n.oid=t.relnamespace
	 WHERE n.nspname=current_schema() AND t.relname=expected.table_name AND c.contype=expected.contype
	 AND (SELECT string_agg(a.attname,',' ORDER BY k.ord) FROM unnest(c.conkey) WITH ORDINALITY k(attnum,ord) JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=k.attnum)=expected.columns
	)`).Scan(&constraintsMissing); err != nil {
		return err
	}
	if constraintsMissing != 0 {
		return fmt.Errorf("postgres egress schema is missing %d required primary or unique constraints", constraintsMissing)
	}
	var missingForeignKeys int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM (VALUES ('livekit_egress_keys'),('livekit_egress_history')) expected(table_name) WHERE NOT EXISTS(SELECT 1 FROM pg_constraint c JOIN pg_class src ON src.oid=c.conrelid JOIN pg_namespace sn ON sn.oid=src.relnamespace JOIN pg_class dst ON dst.oid=c.confrelid JOIN pg_namespace dn ON dn.oid=dst.relnamespace WHERE c.contype='f' AND sn.nspname=current_schema() AND src.relname=expected.table_name AND dn.nspname=current_schema() AND dst.relname='livekit_egress_state' AND (SELECT string_agg(a.attname,',' ORDER BY k.ord) FROM unnest(c.conkey) WITH ORDINALITY k(attnum,ord) JOIN pg_attribute a ON a.attrelid=src.oid AND a.attnum=k.attnum)='egress_id' AND (SELECT string_agg(a.attname,',' ORDER BY k.ord) FROM unnest(c.confkey) WITH ORDINALITY k(attnum,ord) JOIN pg_attribute a ON a.attrelid=dst.oid AND a.attnum=k.attnum)='egress_id' AND c.confdeltype='c')`).Scan(&missingForeignKeys); err != nil {
		return err
	}
	if missingForeignKeys != 0 {
		return fmt.Errorf("postgres egress schema is missing %d cascading Egress foreign keys", missingForeignKeys)
	}
	return tx.Commit()
}

// PrepareEgress commits STARTING before the first worker RPC, including requests
// without a public idempotency key. It never removes a reservation after RPC errors.
func (s *PostgresEgressStore) PrepareEgress(ctx context.Context, req *rpc.StartEgressRequest) error {
	kind, room := egressRequestIdentity(req)
	info := &livekit.EgressInfo{EgressId: req.EgressId, RoomId: req.RoomId, RoomName: room, Status: livekit.EgressStatus_EGRESS_STARTING}
	b, err := proto.Marshal(info)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO livekit_egress_state(egress_id,room_name,request_type,status,info) VALUES($1,$2,$3,$4,$5) ON CONFLICT(egress_id) DO NOTHING`, req.EgressId, room, kind, info.Status, b)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO livekit_egress_history(egress_id,revision,status,updated_at) VALUES($1,1,$2,now()) ON CONFLICT DO NOTHING`, req.EgressId, info.Status); err != nil {
		return err
	}
	var oldRoom, oldKind string
	err = tx.QueryRowContext(ctx, `SELECT room_name,request_type FROM livekit_egress_state WHERE egress_id=$1 FOR UPDATE`, req.EgressId).Scan(&oldRoom, &oldKind)
	if err != nil {
		return err
	}
	if oldRoom != "" && oldRoom != room || oldKind != "" && oldKind != kind {
		return fmt.Errorf("egress %s reservation identity conflict", req.EgressId)
	}
	_, err = tx.ExecContext(ctx, `UPDATE livekit_egress_state SET room_name=$2,request_type=$3 WHERE egress_id=$1 AND request_type=''`, req.EgressId, room, kind)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func egressRequestIdentity(req *rpc.StartEgressRequest) (string, string) {
	switch v := req.Request.(type) {
	case *rpc.StartEgressRequest_Egress:
		return "legacy", v.Egress.GetRoomName()
	case *rpc.StartEgressRequest_RoomComposite:
		return "room", v.RoomComposite.GetRoomName()
	case *rpc.StartEgressRequest_Web:
		return "web", ""
	case *rpc.StartEgressRequest_Participant:
		return "participant", v.Participant.GetRoomName()
	case *rpc.StartEgressRequest_TrackComposite:
		return "track_composite", v.TrackComposite.GetRoomName()
	case *rpc.StartEgressRequest_Track:
		return "track", v.Track.GetRoomName()
	}
	return "unknown", ""
}

func redactEgressInfo(src *livekit.EgressInfo) *livekit.EgressInfo {
	dst := proto.Clone(src).(*livekit.EgressInfo)
	// The request contains output credentials and URLs; those are not required
	// to serve status/list/stop operations and must not be persisted.
	dst.Request = nil
	for _, result := range dst.StreamResults {
		result.Url = ""
	}
	for _, result := range dst.FileResults {
		result.Filename = ""
		result.Location = ""
	}
	for _, result := range dst.SegmentResults {
		result.PlaylistName = ""
	}
	dst.ImageResults = nil
	return dst
}
func (s *PostgresEgressStore) StoreEgress(ctx context.Context, info *livekit.EgressInfo) error {
	b, e := proto.Marshal(redactEgressInfo(info))
	if e != nil {
		return e
	}
	_, e = s.db.ExecContext(ctx, `INSERT INTO livekit_egress_state(egress_id,room_name,status,info,updated_at) VALUES($1,$2,$3,$4,now()) ON CONFLICT(egress_id) DO UPDATE SET room_name=EXCLUDED.room_name,status=EXCLUDED.status,info=EXCLUDED.info,revision=livekit_egress_state.revision+1,updated_at=now()`, info.EgressId, info.RoomName, info.Status, b)
	return e
}
func (s *PostgresEgressStore) LoadEgress(ctx context.Context, id string) (*livekit.EgressInfo, error) {
	var b []byte
	e := s.db.QueryRowContext(ctx, `SELECT info FROM livekit_egress_state WHERE egress_id=$1`, id).Scan(&b)
	if e == sql.ErrNoRows {
		return nil, ErrEgressNotFound
	}
	if e != nil {
		return nil, e
	}
	info := new(livekit.EgressInfo)
	e = proto.Unmarshal(b, info)
	return info, e
}
func (s *PostgresEgressStore) ListEgress(ctx context.Context, room livekit.RoomName, active bool) ([]*livekit.EgressInfo, error) {
	q := `SELECT info FROM livekit_egress_state WHERE ($1='' OR room_name=$1) AND (NOT $2 OR status IN ($3,$4,$5)) ORDER BY created_at`
	rows, e := s.db.QueryContext(ctx, q, string(room), active,
		livekit.EgressStatus_EGRESS_STARTING, livekit.EgressStatus_EGRESS_ACTIVE, livekit.EgressStatus_EGRESS_ENDING)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	var out []*livekit.EgressInfo
	for rows.Next() {
		var b []byte
		if e = rows.Scan(&b); e != nil {
			return nil, e
		}
		i := new(livekit.EgressInfo)
		if e = proto.Unmarshal(b, i); e != nil {
			return nil, e
		}
		out = append(out, i)
	}
	return out, rows.Err()
}
func (s *PostgresEgressStore) CreateEgress(ctx context.Context, info *livekit.EgressInfo) (bool, error) {
	// Create is allowed to materialize an IO callback whose reservation was
	// made outside this store. ON CONFLICT preserves a concurrent reservation;
	// the row lock below serializes repeated callbacks and updates.
	created, _, err := s.createOrUpdateEgress(ctx, info, true)
	return created, err
}

func egressInfoRequestType(i *livekit.EgressInfo) string {
	switch i.Request.(type) {
	case *livekit.EgressInfo_Egress:
		return "legacy"
	case *livekit.EgressInfo_RoomComposite:
		return "room"
	case *livekit.EgressInfo_Web:
		return "web"
	case *livekit.EgressInfo_Participant:
		return "participant"
	case *livekit.EgressInfo_TrackComposite:
		return "track_composite"
	case *livekit.EgressInfo_Track:
		return "track"
	}
	return "unknown"
}

func (s *PostgresEgressStore) UpdateEgress(ctx context.Context, info *livekit.EgressInfo) error {
	_, _, err := s.ApplyEgressUpdate(ctx, info)
	return err
}

func (s *PostgresEgressStore) ApplyEgressUpdate(ctx context.Context, info *livekit.EgressInfo) (bool, bool, error) {
	return s.createOrUpdateEgress(ctx, info, false)
}

func (s *PostgresEgressStore) createOrUpdateEgress(ctx context.Context, info *livekit.EgressInfo, allowCreate bool) (bool, bool, error) {
	b, e := proto.Marshal(redactEgressInfo(info))
	if e != nil {
		return false, false, e
	}
	tx, e := s.db.BeginTx(ctx, nil)
	if e != nil {
		return false, false, e
	}
	defer tx.Rollback()
	inserted := false
	if allowCreate {
		kind := egressInfoRequestType(info)
		res, execErr := tx.ExecContext(ctx, `INSERT INTO livekit_egress_state(egress_id,room_name,request_type,status,info,create_accepted) VALUES($1,$2,$3,$4,$5,true) ON CONFLICT(egress_id) DO NOTHING`, info.EgressId, info.RoomName, kind, info.Status, b)
		e = execErr
		if e != nil {
			return false, false, e
		}
		if n, _ := res.RowsAffected(); n == 1 {
			inserted = true
		}
	}
	var old int32
	var rev int64
	var prior []byte
	var oldRoom, oldType string
	var createAccepted bool
	e = tx.QueryRowContext(ctx, `SELECT status,revision,info,room_name,request_type,create_accepted FROM livekit_egress_state WHERE egress_id=$1 FOR UPDATE`, info.EgressId).Scan(&old, &rev, &prior, &oldRoom, &oldType, &createAccepted)
	if e != nil {
		if e == sql.ErrNoRows {
			return false, false, ErrEgressNotFound
		}
		return false, false, e
	}
	if oldRoom != "" && info.RoomName != "" && oldRoom != info.RoomName {
		return false, false, fmt.Errorf("egress %s room identity conflict", info.EgressId)
	}
	newType := egressInfoRequestType(info)
	if oldType != "" && oldType != "unknown" && newType != "unknown" && oldType != newType {
		return false, false, fmt.Errorf("egress %s request type identity conflict", info.EgressId)
	}
	previous := new(livekit.EgressInfo)
	if e = proto.Unmarshal(prior, previous); e != nil {
		return false, false, e
	}
	if inserted {
		if _, e = tx.ExecContext(ctx, `INSERT INTO livekit_egress_history(egress_id,revision,status,updated_at) VALUES($1,1,$2,now())`, info.EgressId, info.Status); e != nil {
			return false, false, e
		}
		if e = tx.Commit(); e != nil {
			return false, false, e
		}
		return true, true, nil
	}
	if terminalEgressStatus(livekit.EgressStatus(old)) {
		return false, false, nil
	}
	if allowCreate && old != int32(livekit.EgressStatus_EGRESS_STARTING) {
		return false, false, nil
	}
	if old != int32(info.Status) && !validEgressTransition(livekit.EgressStatus(old), info.Status) {
		return false, false, nil
	}
	// Worker UpdatedAt is assigned by the worker lifecycle. It can reject a
	// reordered older callback when both records carry a timestamp; equal/zero
	// timestamps cannot distinguish ordering, so legal transitions remain the guard.
	placeholder := previous.EgressId == "" || previous.Status == livekit.EgressStatus_EGRESS_STARTING && previous.RoomName == "" && previous.UpdatedAt == 0
	if !placeholder && previous.UpdatedAt != 0 && info.UpdatedAt != 0 && info.UpdatedAt < previous.UpdatedAt {
		return false, false, nil
	}
	if old == int32(info.Status) {
		if proto.Equal(previous, redactEgressInfo(info)) || !placeholder && previous.UpdatedAt != 0 && info.UpdatedAt != 0 && info.UpdatedAt <= previous.UpdatedAt {
			firstCreate := allowCreate && !createAccepted
			// The redacted snapshot intentionally omits Request. Preserve the
			// first compatible known type even when that snapshot is otherwise an
			// exact duplicate, so a later conflicting type cannot claim identity.
			if firstCreate || oldType == "" && newType != "unknown" || oldType == "unknown" && newType != "unknown" {
				if _, e = tx.ExecContext(ctx, `UPDATE livekit_egress_state SET request_type=CASE WHEN (request_type='' OR request_type='unknown') AND $2<>'unknown' THEN $2 ELSE request_type END,create_accepted=create_accepted OR $3 WHERE egress_id=$1`, info.EgressId, newType, allowCreate); e != nil {
					return false, false, e
				}
				if e = tx.Commit(); e != nil {
					return false, false, e
				}
				return firstCreate, false, nil
			}
			return false, false, nil
		}
	}
	if info.RoomName == "" && oldRoom != "" {
		info = proto.Clone(info).(*livekit.EgressInfo)
		info.RoomName = oldRoom
		b, e = proto.Marshal(redactEgressInfo(info))
		if e != nil {
			return false, false, e
		}
	}
	ended := any(nil)
	if info.EndedAt != 0 {
		ended = time.Unix(0, info.EndedAt)
	}
	_, e = tx.ExecContext(ctx, `UPDATE livekit_egress_state SET room_name=CASE WHEN $2='' THEN room_name ELSE $2 END,request_type=CASE WHEN (request_type='' OR request_type='unknown') AND $8<>'unknown' THEN $8 ELSE request_type END,status=$3,info=$4,revision=$5,updated_at=now(),ended_at=$6,create_accepted=create_accepted OR $7 WHERE egress_id=$1`, info.EgressId, info.RoomName, info.Status, b, rev+1, ended, allowCreate, newType)
	if e != nil {
		return false, false, e
	}
	_, e = tx.ExecContext(ctx, `INSERT INTO livekit_egress_history(egress_id,revision,status,updated_at) VALUES($1,$2,$3,now())`, info.EgressId, rev+1, info.Status)
	if e != nil {
		return false, false, e
	}
	if ended != nil {
		_, e = tx.ExecContext(ctx, `UPDATE livekit_egress_keys SET expires_at=$2 WHERE egress_id=$1`, info.EgressId, time.Unix(0, info.EndedAt).Add(24*time.Hour))
		if e != nil {
			return false, false, e
		}
	}
	if e = tx.Commit(); e != nil {
		return false, false, e
	}
	return !allowCreate || !createAccepted, true, nil
}
func terminalEgressStatus(s livekit.EgressStatus) bool {
	switch s {
	case livekit.EgressStatus_EGRESS_COMPLETE, livekit.EgressStatus_EGRESS_FAILED, livekit.EgressStatus_EGRESS_ABORTED, livekit.EgressStatus_EGRESS_LIMIT_REACHED:
		return true
	}
	return false
}

func validEgressTransition(from, to livekit.EgressStatus) bool {
	if terminalEgressStatus(to) {
		return true
	}
	switch from {
	case livekit.EgressStatus_EGRESS_STARTING:
		return to == livekit.EgressStatus_EGRESS_ACTIVE || to == livekit.EgressStatus_EGRESS_ENDING
	case livekit.EgressStatus_EGRESS_ACTIVE:
		return to == livekit.EgressStatus_EGRESS_ENDING
	default:
		return false
	}
}

func (s *PostgresEgressStore) ReserveEgressIdempotency(ctx context.Context, key string, r EgressIdempotencyRecord) (EgressIdempotencyRecord, bool, error) {
	return s.reserveEgressIdempotency(ctx, key, r, nil)
}

func (s *PostgresEgressStore) ReserveEgressStart(ctx context.Context, key string, r EgressIdempotencyRecord, req *rpc.StartEgressRequest) (EgressIdempotencyRecord, bool, error) {
	return s.reserveEgressIdempotency(ctx, key, r, req)
}

func (s *PostgresEgressStore) reserveEgressIdempotency(ctx context.Context, key string, r EgressIdempotencyRecord, req *rpc.StartEgressRequest) (EgressIdempotencyRecord, bool, error) {
	tx, e := s.db.BeginTx(ctx, nil)
	if e != nil {
		return EgressIdempotencyRecord{}, false, e
	}
	defer tx.Rollback()
	starting := &livekit.EgressInfo{EgressId: r.EgressID, Status: livekit.EgressStatus_EGRESS_STARTING}
	kind, room := "", ""
	if req != nil {
		kind, room = egressRequestIdentity(req)
		starting.RoomId = req.RoomId
		starting.RoomName = room
	}
	info, e := proto.Marshal(starting)
	if e != nil {
		return EgressIdempotencyRecord{}, false, e
	}
	_, e = tx.ExecContext(ctx, `INSERT INTO livekit_egress_state(egress_id,room_name,request_type,status,info) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, r.EgressID, room, kind, livekit.EgressStatus_EGRESS_STARTING, info)
	if e != nil {
		return EgressIdempotencyRecord{}, false, e
	}
	if _, e = tx.ExecContext(ctx, `INSERT INTO livekit_egress_history(egress_id,revision,status,updated_at) VALUES($1,1,$2,now()) ON CONFLICT DO NOTHING`, r.EgressID, livekit.EgressStatus_EGRESS_STARTING); e != nil {
		return EgressIdempotencyRecord{}, false, e
	}
	res, e := tx.ExecContext(ctx, `INSERT INTO livekit_egress_keys(key_hash,fingerprint,egress_id) VALUES($1,$2,$3) ON CONFLICT(key_hash) DO NOTHING`, key, r.Fingerprint, r.EgressID)
	if e != nil {
		return EgressIdempotencyRecord{}, false, e
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		var old EgressIdempotencyRecord
		e = tx.QueryRowContext(ctx, `SELECT fingerprint,egress_id FROM livekit_egress_keys WHERE key_hash=$1`, key).Scan(&old.Fingerprint, &old.EgressID)
		if e != nil {
			return old, false, e
		}
		return old, false, nil
	}
	if req != nil {
		var oldRoom, oldKind string
		e = tx.QueryRowContext(ctx, `SELECT room_name,request_type FROM livekit_egress_state WHERE egress_id=$1 FOR UPDATE`, r.EgressID).Scan(&oldRoom, &oldKind)
		if e != nil {
			return EgressIdempotencyRecord{}, false, e
		}
		if (oldRoom != "" && oldRoom != room) || (oldKind != "" && oldKind != kind) {
			return EgressIdempotencyRecord{}, false, fmt.Errorf("egress %s reservation identity conflict", r.EgressID)
		}
		if _, e = tx.ExecContext(ctx, `UPDATE livekit_egress_state SET room_name=CASE WHEN room_name='' THEN $2 ELSE room_name END,request_type=CASE WHEN request_type='' THEN $3 ELSE request_type END,info=CASE WHEN room_name='' OR request_type='' THEN $4 ELSE info END WHERE egress_id=$1`, r.EgressID, room, kind, info); e != nil {
			return EgressIdempotencyRecord{}, false, e
		}
	}
	return r, true, tx.Commit()
}
func (s *PostgresEgressStore) LookupEgressIdempotency(ctx context.Context, key string) (EgressIdempotencyRecord, bool, error) {
	var r EgressIdempotencyRecord
	err := s.db.QueryRowContext(ctx, `SELECT fingerprint,egress_id FROM livekit_egress_keys WHERE key_hash=$1`, key).Scan(&r.Fingerprint, &r.EgressID)
	if err == sql.ErrNoRows {
		return EgressIdempotencyRecord{}, false, nil
	}
	return r, err == nil, err
}
func (s *PostgresEgressStore) ReleaseEgressIdempotency(context.Context, string, string) error {
	return errors.New("postgres egress idempotency reservations are durable and cannot be released")
}
func (s *PostgresEgressStore) CompleteEgressIdempotency(ctx context.Context, id string, t time.Time) error {
	_, e := s.db.ExecContext(ctx, `UPDATE livekit_egress_keys SET expires_at=$2 WHERE egress_id=$1`, id, t.Add(24*time.Hour))
	return e
}

// FailEgressStartIfUnstarted records a terminal result only while the durable
// reservation remains STARTING. The row lock serializes this with callbacks;
// a callback that already moved the row to ACTIVE or terminal wins.
func (s *PostgresEgressStore) FailEgressStartIfUnstarted(ctx context.Context, id, reason string, endedAt time.Time) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var status int32
	var revision int64
	var raw []byte
	var createAccepted bool
	if err = tx.QueryRowContext(ctx, `SELECT status,revision,info,create_accepted FROM livekit_egress_state WHERE egress_id=$1 FOR UPDATE`, id).Scan(&status, &revision, &raw, &createAccepted); err != nil {
		if err == sql.ErrNoRows {
			return false, ErrEgressNotFound
		}
		return false, err
	}
	if livekit.EgressStatus(status) != livekit.EgressStatus_EGRESS_STARTING || createAccepted {
		return false, tx.Commit()
	}
	info := new(livekit.EgressInfo)
	if err = proto.Unmarshal(raw, info); err != nil {
		return false, err
	}
	info.Status = livekit.EgressStatus_EGRESS_FAILED
	info.Error = reason
	info.EndedAt = endedAt.UnixNano()
	encoded, err := proto.Marshal(redactEgressInfo(info))
	if err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE livekit_egress_state SET status=$2,info=$3,revision=$4,updated_at=now(),ended_at=$5 WHERE egress_id=$1`, id, info.Status, encoded, revision+1, endedAt); err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO livekit_egress_history(egress_id,revision,status,updated_at) VALUES($1,$2,$3,now())`, id, revision+1, info.Status); err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE livekit_egress_keys SET expires_at=$2 WHERE egress_id=$1`, id, endedAt.Add(24*time.Hour)); err != nil {
		return false, err
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func (s *PostgresEgressStore) CleanExpired(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM livekit_egress_state WHERE ended_at IS NOT NULL AND ended_at <= now() - interval '24 hours'`)
	return err
}
