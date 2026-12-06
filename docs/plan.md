# PostgreSQL Migration Lab
Independently reviewed plan: evolve a synthetic EUR-only amounts API from decimal euros to integer cents under concurrent local traffic, measure interruption and recovery, and preserve application rollback until the legacy field is retired (contract is out of V1).

- M1: synthetic seed/reference app and independent operation receipts, recorded atomically with source-state mutations; deterministic validation and truly concurrent duplicate tests.
- M2: additive schema and one-way database bridge to cents; exact Decimal conversion, bounded lock timeout, OLD column remains canonical for both application versions.
- M3: restartable short backfill transactions using row locks, same-transaction derivation, explain SKIP LOCKED and full verification independent of batch emptiness. Fail closed if absence/equivalence checks fail.
- M4: validate before reading from integer cents, then route reads back to V1 without reversing the schema. Inject held DDL and row locks, interruption and concurrent writes/rollback. Do not remove old column.
- M5: measure phased versus single-transaction conversion on identical synthetic input/schedule, independently reconcile every offered/confirmed/committed logical mutation and final row state. Report timings, limits and exact lab outcomes, not a production SLA.

No code or migration runs against a real system; ports and database are disposable. No credentials in Git, no cloud services. Infrastructure/app API and demonstration are tested and documented separately.
