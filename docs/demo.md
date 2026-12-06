# Reproduce the migration and compare both strategies

The demo uses a disposable, loopback-only PostgreSQL 17 cluster and actual HTTP
against two separately running local FastAPI/Uvicorn processes, one serving V1
and one serving V2. It makes no cloud,
production, zero-downtime, scale, or SLA claim. Never use a real database or
load profile. Python and the regular project dependencies are required.

## Set up isolated databases

Use the single synthetic PostgreSQL container from the root README or your own
dedicated disposable PostgreSQL cluster. On that cluster only, create three
fresh, empty databases named `migration_lab_naive`, `migration_lab_phased`
and `migration_lab_demo`; use three distinct DSNs bound to `127.0.0.1`.
Configure each DSN as an environment variable
(`MIGRATION_LAB_NAIVE_DSN`, `MIGRATION_LAB_PHASED_DSN`,
`MIGRATION_LAB_DEMO_DSN`). The DSN may include the disposable cluster's
credentials but no query or fragment. The runner rejects other hosts,
database names, nonempty public schemas, and inherited `PG*` environment
variables. Never store a real DSN in this repository.

```bash
mkdir -p output
python -m demo.run --rows 12000 --requests 360 --interval-ms 8 \
  --workers 6 --batch-size 200 > output/demo.json
```

The runner leaves the three synthetic databases intact for inspection. Use fresh,
uniquely suffixed names (e.g. `migration_lab_naive_second`) for repetitions.
Tests are separate: `python -m pytest -q tests/test_demo_model.py tests/test_demo_runtime.py`
covers schedule reproducibility, deduplication, independent reconciliation,
quantiles, route/DSN guards, and strict HTTP observation. A real PostgreSQL demo
is not substituted with these unit tests.

## Controlled comparison

Both arms start with the same seeded accounts, use the same canonical EUR column
and decimal-to-cents bridge, and cut over only after parity. A deterministic
schedule specifies the same V1/V2 requests, duplicate logical writes, reads and
write values, fixed monotonic arrival times, request timeout and client
concurrency limit. No driver retries are hidden. The same seed alone does not
guarantee the same server-side scheduling or per-account receipt ordering under
concurrency.

| Arm | Transaction boundaries |
| --- | --- |
| Naive | Add the column and bridge, backfill all rows and validate/cut over in one transaction. |
| Phased | Commit expand first, repeatedly commit short backfill batches, confirm parity and commit cutover. |

Each arm records wall time from initial DDL to cutover, nearest-rank p95/p99
transport durations, p95/p99 from scheduled arrival to completion (includes
driver lateness/queueing), attempts/s, successful responses/s, status/timeout
counts, and transports that overlap the migration. Rates measure completed
offered attempts for this bounded workload, not maximum capacity. The driver
has at most six in-flight requests by default, but an intentionally finite
queue can form if the target slows; report its p99 rather than treating dispatch
as exact. The migration starts near the same scheduled slot in each arm. The
lock observer samples waiters in the same PostgreSQL database approximately
every 5 ms, not every lock acquisition; zero observed waiters is not proof of
zero blocking. The 250 ms budget is a PostgreSQL lock timeout, not an SLA or a
limit on total migration wall time. Compare multiple fresh runs, alternate
`--first naive` / `--first phased` to mitigate order effects, and record
runner conditions before drawing conclusions.

## Separate interrupted rollout

The third database runs an independent walkthrough under its own continuous
sequence of HTTP requests. It expands the schema, verifies V2 still reads the
legacy value, and starts a worker process. The worker reports one committed
batch, then is stopped by an actual **SIGKILL** (between transactions). Traffic
must still obtain a success while the backfill is paused. The demo reads the
incomplete parity directly in SQL before resuming the backfill. It independently
checks all rows for parity, cuts V2 reads over to cents, observes additional
traffic, and rolls routing back to EUR. An HTTP probe confirms the fallback via
V2 and legacy reads via V1, and direct SQL checks that shadow-column parity and
the additive schema survive rollback. At least one successful scheduled HTTP
request on **each** version must start after each of interruption, cutover and rollback. This does
not simulate a killed PostgreSQL server or claim a transaction was killed halfway
through its commit.

## Independent accuracy oracle

After the workload, direct SQL (not the application read or parity method)
reads every account and every durable receipt. The oracle verifies that:

1. All offered HTTP attempt indices were classified exactly once.
2. Every receipt corresponds to an offered logical mutation, both amounts and
   accounts agree, and every valid HTTP acknowledgement has the identical
   committed receipt, including its assigned account version.
3. Per-account committed versions start at 1 and have no duplicates or gaps.
   The final V1 decimal and V2 cents, and the final version, agree with an
   integer replay for **every** seeded account. Intermediate successful HTTP
   reads agree with the receipt at the version they observed.
4. Offered mutations not committed and receipts committed without an
   acknowledgement are explicitly counted and are not an acknowledged data loss.

The report exits nonzero for an integrity mismatch or an incomplete migration.
A complete run can still contain transport/HTTP errors, which are visible in
the outcomes; these are not silently retried or rewritten as successes.

## Example observed result, not a threshold

One native run on macOS arm64, PostgreSQL 17.11, and Python 3.14.6 used the
command above (12,000 rows, 360 attempts per benchmark arm, seed 8255, nominal
125 requests/s). Both versions ran as separate server processes in each arm.

| Metric | Naive | Phased |
| --- | ---: | ---: |
| Wall time through verified cents cutover | 45.60 ms | 438.43 ms |
| HTTP transport p95 / p99 | 6.95 / 22.01 ms | 6.49 / 7.20 ms |
| Successful responses | 360/360 | 360/360 |
| Successful responses/s | 125.11 | 124.99 |
| Lock-wait samples / total samples | 5/6 (peak 5 waiters) | 0/63 |
| Distinct acknowledged and committed mutations | 196 | 196 |
| Accounts reconciled (all values and versions) | 12,000 | 12,000 |

The phased migration took longer overall yet reduced observed HTTP tail
latency in this small run. Both arms processed the same schedule, with no
missing receipts or reconciliation discrepancies. There were only six
overlapping transport samples in the naive arm, so this is not a robust
estimate of a general p99 effect; run multiple alternated trials.

The separate interrupted rollout had 600/600 successful HTTP responses.
The worker was killed after a 200-row committed batch; 11,788 rows still
needed backfill at the pause and none disagreed. Both API processes served
successful scheduled requests after interruption, validated cutover and
rollback. Independently verified parity after rollback was 12,000 total, zero
missing and zero mismatched. All 328 unique committed mutation receipts and
12,000 account versions reconciled.
