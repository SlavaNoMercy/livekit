# PostgreSQL Egress state (preview)

Set `postgres.dsn` to enable PostgreSQL as the Egress state store. When enabled,
startup fails if PostgreSQL is unreachable or its schema cannot be initialized;
Redis remains responsible for RTC and PSRPC transport. Egress rows contain a
redacted snapshot, a revision and transition history; idempotency keys are stored
as scoped hashes. Terminal rows and their keys are retained for 24 hours.

For an existing Redis deployment, drain Egress workers and API traffic, backfill
live state and keys, then enable PostgreSQL on every API/IO node as one coordinated
cutover. This release does not import or switch production data. Rollback to Redis
is safe only before PostgreSQL accepts writes, or after a reverse backfill while
traffic is drained; two stores must not accept concurrent Egress writes.

The store does not automatically retry or take over ambiguous Start RPCs. A
durable `STARTING` row means the request must be reconciled by an operator or a
future reconciler. Updates received during a prolonged database outage can still
be lost; durable worker-to-store delivery is a separate reliability change.

To run the PostgreSQL regression, point `LIVEKIT_EGRESS_POSTGRES_TEST_DSN` at an
empty disposable database and run `go test ./pkg/service -run Postgres`. The test
creates the versioned Egress schema there; do not use a shared or production DB.
