from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4
from unittest.mock import Mock
import os

from psycopg import sql
from psycopg.conninfo import make_conninfo
import pytest

from migration_lab import db


@pytest.fixture
def dsn():
    base = os.environ.get("MIGRATION_LAB_TEST_DSN")
    if not base:
        pytest.skip("Set MIGRATION_LAB_TEST_DSN to an explicitly disposable loopback PostgreSQL database")
    schema = f"lab_test_{uuid4().hex}"
    with db.connect(base) as connection:
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    try:
        yield make_conninfo(base, options=f"-c search_path={schema}")
    finally:
        with db.connect(base) as connection:
            connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def test_connect_requires_utf8_server_encoding(monkeypatch):
    connection = Mock()
    connection.info.parameter_status.return_value = "SQL_ASCII"
    monkeypatch.setattr(db.psycopg, "connect", Mock(return_value=connection))

    with pytest.raises(ValueError, match="UTF-8 encoded"):
        db.connect("postgresql://127.0.0.1/migration_lab_core")

    connection.close.assert_called_once_with()


def test_backfill_preparation_rejects_an_index_with_the_wrong_key(dsn):
    db.bootstrap(dsn, 3)
    db.expand(dsn)
    with db.connect(dsn) as connection:
        connection.execute(
            "CREATE INDEX lab_pending_backfill ON accounts(version) WHERE amount_cents IS NULL"
        )
    with pytest.raises(db.MigrationNotReady, match="unexpected backfill index definition"):
        db.prepare_backfill_index(dsn)


def test_pre_expansion_legacy_reads_and_exact_receipt(dsn):
    db.bootstrap(dsn, 4)
    assert db.phase(dsn) == "legacy"
    assert db.read(dsn, 4) == {
        "account_id": 4, "amount_cents": 4, "amount_eur": "0.04", "version": 0, "source": "legacy",
    }
    receipt = db.mutate(dsn, "a", 4, -999_999_999_999_999_999)
    assert receipt == {"mutation_id": "a", "account_id": 4, "amount_cents": -999_999_999_999_999_999, "version": 1}
    assert db.read(dsn, 4)["amount_eur"] == "-9999999999999999.99"
    assert db.mutate(dsn, "a", 4, receipt["amount_cents"]) == receipt
    with pytest.raises(db.IdempotencyConflict):
        db.mutate(dsn, "a", 4, 27)
    with pytest.raises(db.UnknownAccount):
        db.mutate(dsn, "missing", 9, 0)
    with db.connect(dsn) as c:
        assert c.execute("SELECT COUNT(*) AS n FROM mutation_receipts").fetchone()["n"] == 1


def test_duplicate_overlapping_calls_and_distinct_concurrent_updates(dsn):
    db.bootstrap(dsn, 1)
    barrier = Barrier(8)

    def call(i):
        barrier.wait(timeout=5)
        return db.mutate(dsn, "same" if i < 4 else f"unique-{i}", 1, 150 if i < 4 else i)

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(call, range(8)))
    assert results[:4] == [results[0]] * 4
    unique = {result["mutation_id"]: result for result in results}
    assert sorted(x["version"] for x in unique.values()) == [1, 2, 3, 4, 5]
    last = max(unique.values(), key=lambda row: row["version"])
    assert db.read(dsn, 1)["amount_cents"] == last["amount_cents"]
    with db.connect(dsn) as c:
        assert c.execute("SELECT COUNT(*) AS n FROM mutation_receipts").fetchone()["n"] == 5


def test_remote_connections_and_boolean_amount_rejected():
    with pytest.raises(ValueError):
        db.connect("postgresql://postgres@example.invalid/migration_lab_elsewhere")
    with pytest.raises(ValueError):
        db.connect("host=127.0.0.1 hostaddr=192.0.2.1 dbname=migration_lab_test")
    with pytest.raises(ValueError):
        db.mutate("not parsed; should fail before connecting", "a", 1, True)


@pytest.mark.parametrize(("raw", "expected"), [("1.2", 120), ("-0.01", -1), ("9999999999999999.99", 999999999999999999)])
def test_exact_decimal(raw, expected):
    assert db.parse_eur(raw) == expected
    assert db.parse_eur(db.format_eur(expected)) == expected


@pytest.mark.parametrize("raw", [True, 1.2, "1.001", "1e2", "NaN", "01", " 1", "10000000000000000.00", "1."])
def test_malformed_decimal_rejected(raw):
    with pytest.raises(ValueError):
        db.parse_eur(raw)


def test_expand_dual_writes_without_backfill_or_v1_schema_dependency(dsn):
    db.bootstrap(dsn, 3)
    db.expand(dsn)
    db.expand(dsn)
    assert db.phase(dsn) == "expanded"
    assert db.read(dsn, 2, use_cents=True)["source"] == "legacy"
    db.mutate(dsn, "after-expand", 2, -17)
    with db.connect(dsn) as c:
        persisted = c.execute("SELECT id,amount_cents,version FROM accounts ORDER BY id").fetchall()
    assert persisted == [{"id": 1, "amount_cents": None, "version": 0},
                         {"id": 2, "amount_cents": -17, "version": 1},
                         {"id": 3, "amount_cents": None, "version": 0}]


def test_expand_respects_ddl_lock_budget_and_leaves_phase_atomic(dsn):
    from time import monotonic
    from psycopg.errors import LockNotAvailable

    db.bootstrap(dsn, 1)
    with db.connect(dsn) as blocker:
        blocker.execute("LOCK TABLE accounts IN ACCESS SHARE MODE")
        started = monotonic()
        with pytest.raises(LockNotAvailable):
            db.expand(dsn, lock_timeout_ms=100)
        assert monotonic() - started < 2
        assert db.phase(dsn) == "legacy"
        assert db.read(dsn, 1)["amount_cents"] == 1
        assert blocker.execute("""
            SELECT count(*) AS n FROM information_schema.columns
            WHERE table_schema=current_schema() AND table_name='accounts' AND column_name='amount_cents'
        """).fetchone()["n"] == 0
    db.expand(dsn)
    assert db.phase(dsn) == "expanded"


def test_skip_locked_zero_batch_is_not_completion_and_restart_drains(dsn):
    db.bootstrap(dsn, 3)
    db.expand(dsn)
    with db.connect(dsn) as blocker:
        blocker.execute("SELECT id FROM accounts ORDER BY id FOR UPDATE")
        assert db.backfill_batch(dsn, 2) == 0
        assert db.validate(dsn) == {"total": 3, "missing": 3, "mismatched": 0}
    assert db.backfill_batch(dsn, 2) == 2  # A separate committed transaction.
    assert db.validate(dsn)["missing"] == 1
    assert db.backfill_batch(dsn, 2) == 1  # A new connection resumes by checking remaining NULLs.
    assert db.backfill_batch(dsn, 2) == 0
    assert db.validate(dsn) == {"total": 3, "missing": 0, "mismatched": 0}
    with db.connect(dsn) as c:
        assert c.execute("SELECT sum(version) AS versions FROM accounts").fetchone()["versions"] == 0
        assert c.execute("SELECT count(*) AS receipts FROM mutation_receipts").fetchone()["receipts"] == 0


def test_independent_parity_detects_missing_and_nonmissing_drift(dsn):
    db.bootstrap(dsn, 3)
    assert db.validate(dsn) == {"total": 3, "missing": 3, "mismatched": 0}
    db.expand(dsn)
    assert db.backfill_batch(dsn, 3) == 3
    with db.connect(dsn) as c:
        c.execute("ALTER TABLE accounts DISABLE TRIGGER lab_accounts_canonical_eur")
        c.execute("UPDATE accounts SET amount_cents=NULL WHERE id=1")
        c.execute("UPDATE accounts SET amount_cents=-1 WHERE id=2")
        c.execute("ALTER TABLE accounts ENABLE TRIGGER lab_accounts_canonical_eur")
    assert db.validate(dsn) == {"total": 3, "missing": 1, "mismatched": 1}
    assert db.backfill_batch(dsn, 3) == 1
    assert db.validate(dsn) == {"total": 3, "missing": 0, "mismatched": 1}


def test_cutover_fails_closed_under_locked_or_corrupt_rows(dsn):
    db.bootstrap(dsn, 2)
    with pytest.raises(db.MigrationNotReady):
        db.cutover(dsn)
    db.expand(dsn)
    with db.connect(dsn) as blocker:
        blocker.execute("SELECT id FROM accounts WHERE id=2 FOR UPDATE")
        assert db.backfill_batch(dsn, 10) == 1
        with pytest.raises(db.MigrationNotReady):
            db.cutover(dsn)
        assert db.phase(dsn) == "expanded"
    assert db.backfill_batch(dsn, 10) == 1
    with db.connect(dsn) as c:
        c.execute("ALTER TABLE accounts DISABLE TRIGGER lab_accounts_canonical_eur")
        c.execute("UPDATE accounts SET amount_cents=0 WHERE id=2")
        c.execute("ALTER TABLE accounts ENABLE TRIGGER lab_accounts_canonical_eur")
    with pytest.raises(db.MigrationNotReady, match="1 mismatched"):
        db.cutover(dsn)
    db.mutate(dsn, "repair", 2, 2)
    assert db.cutover(dsn) == {"total": 2, "missing": 0, "mismatched": 0}
    assert db.read(dsn, 1, use_cents=True)["source"] == "cents"
    assert db.read(dsn, 1)["source"] == "legacy"


def test_rollback_routes_v2_to_legacy_during_waiting_mutation(dsn):
    from time import monotonic, sleep

    db.bootstrap(dsn, 3)
    db.expand(dsn)
    db.backfill_batch(dsn, 999)
    db.cutover(dsn)
    application_name = "concurrent_" + uuid4().hex
    operation_dsn = make_conninfo(dsn, application_name=application_name)
    with ThreadPoolExecutor(max_workers=1) as pool:
        with db.connect(dsn) as blocker:
            blocker.execute("SELECT id FROM accounts WHERE id=1 FOR UPDATE")
            waiting = pool.submit(db.mutate, operation_dsn, "during-rollback", 1, -22)
            deadline = monotonic() + 5
            while monotonic() < deadline:
                # Read every sample from a fresh transaction; pg_stat_activity caches within one.
                with db.connect(dsn) as observer:
                    entry = observer.execute("""
                        SELECT wait_event_type FROM pg_stat_activity WHERE application_name=%s
                    """, (application_name,)).fetchone()
                if entry and entry["wait_event_type"] == "Lock":
                    break
                sleep(0.01)
            else:
                pytest.fail("the concurrent mutation never waited on a PostgreSQL lock")
            assert not waiting.done()
            db.rollback(dsn)
            assert db.phase(dsn) == "expanded"
            assert db.read(dsn, 2, use_cents=True)["source"] == "legacy"
        assert waiting.result(timeout=5)["amount_cents"] == -22
    assert db.read(dsn, 1, use_cents=True)["amount_cents"] == -22
    assert db.validate(dsn) == {"total": 3, "missing": 0, "mismatched": 0}
    db.cutover(dsn)
    assert db.read(dsn, 1, use_cents=True)["source"] == "cents"


def test_all_at_once_baseline_has_atomic_schema_and_parity(dsn):
    from psycopg.errors import LockNotAvailable

    db.bootstrap(dsn, 3)
    db.mutate(dsn, "before-bulk", 3, -789)
    with db.connect(dsn) as blocker:
        blocker.execute("LOCK TABLE accounts IN ACCESS SHARE MODE")
        with pytest.raises(LockNotAvailable):
            db.migrate_in_one_transaction(dsn, lock_timeout_ms=80)
    assert db.phase(dsn) == "legacy"
    assert db.migrate_in_one_transaction(dsn) == {"total": 3, "missing": 0, "mismatched": 0}
    assert db.phase(dsn) == "cents"
    assert db.read(dsn, 3, use_cents=True)["amount_cents"] == -789
    with pytest.raises(db.MigrationNotReady):
        db.migrate_in_one_transaction(dsn)


def test_backfill_index_is_idempotent_and_preserves_cutover_parity(dsn):
    db.bootstrap(dsn, 4)
    with pytest.raises(db.MigrationNotReady):
        db.prepare_backfill_index(dsn)
    db.expand(dsn)
    db.prepare_backfill_index(dsn)
    db.prepare_backfill_index(dsn)
    with db.connect(dsn) as c:
        assert c.execute(
            "SELECT indisvalid FROM pg_index WHERE indexrelid='lab_pending_backfill'::regclass"
        ).fetchone()["indisvalid"]
    assert db.backfill_batch(dsn, 10) == 4
    assert db.validate(dsn) == {"total": 4, "missing": 0, "mismatched": 0}
    db.cutover(dsn)
    assert db.read(dsn, 4, use_cents=True)["amount_cents"] == 4
