-- PostgreSQL Egress state schema. Applied transactionally by PostgresEgressStore.Migrate.
CREATE TABLE livekit_egress_state (
  egress_id text PRIMARY KEY,
  room_name text NOT NULL DEFAULT '',
  request_type text NOT NULL DEFAULT '',
  status integer NOT NULL,
  info bytea NOT NULL,
  revision bigint NOT NULL DEFAULT 1,
  created_at timestamptz NOT NULL DEFAULT now(),
  ended_at timestamptz,
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE livekit_egress_keys (
  key_hash text PRIMARY KEY,
  fingerprint text NOT NULL,
  egress_id text NOT NULL UNIQUE REFERENCES livekit_egress_state(egress_id) ON DELETE CASCADE,
  created_at timestamptz NOT NULL DEFAULT now(),
  expires_at timestamptz
);
CREATE TABLE livekit_egress_history (
  egress_id text NOT NULL REFERENCES livekit_egress_state(egress_id) ON DELETE CASCADE,
  revision bigint NOT NULL,
  status integer NOT NULL,
  updated_at timestamptz NOT NULL,
  PRIMARY KEY (egress_id, revision)
);
