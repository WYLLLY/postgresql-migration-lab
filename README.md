# PostgreSQL Migration Lab

A synthetic FastAPI/PostgreSQL lab: evolve an active EUR amounts API from
decimal euros to integer cents without taking writes offline. The project
tests correctness during coexistence, live backfill, validated read cutover,
and application rollback. It is not a migration tool for existing databases
or a claim of production availability.

## Quick start

Requirements: Python 3.14, Git, Docker and Compose. The database is a pinned
PostgreSQL 17 image; the APIs and demo run on the host. The Compose database
is disposable and publishes only to loopback. It uses local trust
authentication deliberately; never run it on a shared or production server.

```bash
docker compose up -d --wait db
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt -c requirements-lock.txt
export MIGRATION_LAB_TEST_DSN=postgresql://postgres@127.0.0.1:55439/migration_lab_core
python -m pytest -q -rs
```

Set `MIGRATION_LAB_PG_PORT` when the default 55439 is already occupied; update
the host DSNs correspondingly. Use only a newly provisioned lab database.
See [the demo guide](docs/demo.md) for reproduction and interpretation, and the
[recorded JSON](examples/verified-demo-macos.json) for one verified native run.
Use `docker compose down --volumes` only for this disposable project when
you want to discard its synthetic data.

## Migration contract

```mermaid
flowchart LR
  A[V1 reads euros] --> P[(Canonical decimal euros)]
  B[V2 writes exact converted euros] --> P
  P --> T[Database trigger]
  T --> C[(Derived integer cents)]
  F[Bounded, restartable backfill] --> C
  P --> V[Full validation]
  C --> V
  V --> R[V2 reads cents after cutover]
  P --> L[Rollback reads euros]
  P --> J[(Atomic mutation receipts)]
```

- **One authority:** applications write exact decimal EUR values. The database
  derives cents in the same transaction. Both paths use mutation IDs and
  return the original receipt for a matching retry. No floating-point money.
- **Add, expand, backfill, validate:** old readers remain valid throughout.
  Backfill uses bounded transactions and row locks. A batch that skips locked
  rows may be empty even when work is still pending.
- **Cutover and rollback:** activate cents reads only after validated parity.
  Roll back the read path, not the database. The legacy column and bridge
  remain present; removing them is explicitly outside this release.
- **Evidence:** reconcile offered, acknowledged and committed mutation IDs,
  plus the final row amounts and versions. Runtime latency is an observation
  for a specified fixture, machine and workload, not an SLA.

## Engineering workflow

The [independently reviewed plan](docs/plan.md) defines the milestones and
acceptance criteria. Functional tests use real PostgreSQL. Controlled lock
and crash checks are isolated from the measured benchmark. The synthetic
benchmark results are not evidence about live traffic or payments.

## Reproduction limits

Two API modes run as separate local processes of the same versioned source.
The rollout kills a backfill worker between transactions; it does not kill
PostgreSQL. Lock waits are sampled, and the benchmark uses short synthetic
runs with one connection per application operation. It is not a scaling
claim. The V2 API exposes integer JSON amounts; real JavaScript clients
would need lossless handling above their safe integer range. The lab's
small synthetic amounts do not exercise that consumer limitation.

For a hand-provisioned disposable PostgreSQL instance, create the lab databases
with UTF-8 server encoding. The connection guard rejects other encodings.

Mutation transactions use a 250 ms lock budget and a 750 ms statement budget.
A database wait or canceled statement returns HTTP 503 with `Retry-After: 1`.
Repeat the same mutation ID and payload to retrieve the original receipt if
it committed, or to apply the mutation after the lock clears. These budgets
apply to PostgreSQL statements, separately from connection establishment.

For larger synthetic runs, call `migration_lab.db.prepare_backfill_index(dsn)`
after expansion and before backfill. Run it from one operator process. It
creates a partial index concurrently, with bounded waits, and retries an
invalid index left by interruption. Parity validation still checks all rows.
