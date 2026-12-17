"""Transactional data access and forward-compatible migration stages."""
import re
from decimal import Decimal, localcontext

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.rows import dict_row

MAX_CENTS = 10**18 - 1
MAX_ID = 2**63 - 1
EUR = re.compile(r"-?(?:0|[1-9][0-9]{0,15})(?:\.[0-9]{1,2})?")
MUTATION_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}")


class UnknownAccount(LookupError):
    """The account ID has no seeded row."""


class IdempotencyConflict(ValueError):
    """A mutation ID was previously committed with a different payload."""


class MigrationNotReady(RuntimeError):
    """The requested migration phase is not safe yet."""


def connect(dsn: str):
    """Only allow explicit loopback access to a named disposable database."""
    address = conninfo_to_dict(dsn)
    host = address.get("host")
    if host not in ("127.0.0.1", "::1", "localhost") or address.get("service"):
        raise ValueError("use an explicit loopback PostgreSQL DSN")
    hostaddr = "127.0.0.1" if host == "localhost" else host
    if address.get("hostaddr") not in (None, hostaddr):
        raise ValueError("hostaddr must match the loopback address")
    if not re.fullmatch(r"migration_lab(?:_[a-z0-9_]+)?", address.get("dbname", "")):
        raise ValueError("use a dedicated migration_lab database")
    connection = psycopg.connect(
        make_conninfo(dsn, hostaddr=hostaddr, connect_timeout=3), row_factory=dict_row
    )
    if connection.info.parameter_status("server_encoding") != "UTF8":
        connection.close()
        raise ValueError("use a UTF-8 encoded migration_lab database")
    return connection


def _require_int(value: int, low: int, high: int, label: str) -> None:
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{label} must be an integer in [{low}, {high}]")


def parse_eur(value: str) -> int:
    if not isinstance(value, str) or EUR.fullmatch(value) is None:
        raise ValueError("amount_eur must be a plain decimal string with at most two fractional digits")
    with localcontext() as ctx:
        ctx.prec = 30
        return int(Decimal(value) * 100)


def format_eur(cents: int) -> str:
    _require_int(cents, -MAX_CENTS, MAX_CENTS, "amount_cents")
    with localcontext() as ctx:
        ctx.prec = 30
        return f"{Decimal(cents) / 100:.2f}"


def bootstrap(dsn: str, rows: int) -> None:
    _require_int(rows, 1, 1_000_000, "rows")
    with connect(dsn) as c:
        c.execute("""
            CREATE TABLE accounts (
                id bigint PRIMARY KEY CHECK (id > 0),
                amount_eur numeric(18,2) NOT NULL,
                version bigint NOT NULL DEFAULT 0 CHECK (version >= 0)
            )
        """)
        c.execute("""
            CREATE TABLE mutation_receipts (
                mutation_id text PRIMARY KEY,
                account_id bigint NOT NULL REFERENCES accounts(id),
                amount_cents bigint NOT NULL CHECK (amount_cents BETWEEN -999999999999999999 AND 999999999999999999),
                version bigint NOT NULL CHECK (version > 0),
                UNIQUE(account_id, version)
            )
        """)
        c.execute("""
            CREATE TABLE migration_state (
                singleton boolean PRIMARY KEY CHECK (singleton),
                phase text NOT NULL CHECK (phase IN ('legacy','expanded','cents'))
            )
        """)
        c.execute("INSERT INTO migration_state VALUES (true, 'legacy')")
        c.execute("INSERT INTO accounts(id,amount_eur) SELECT n, n::numeric / 100 FROM generate_series(1,%s) AS n",
                  (rows,))


def _phase(c, *, lock: bool = False) -> str:
    suffix = " FOR UPDATE" if lock else ""
    row = c.execute("SELECT phase FROM migration_state WHERE singleton" + suffix).fetchone()
    if row is None:
        raise MigrationNotReady("missing migration state")
    return row["phase"]


def phase(dsn: str) -> str:
    with connect(dsn) as c:
        return _phase(c)


def mutate(dsn: str, mutation_id: str, account_id: int, amount_cents: int) -> dict:
    if not isinstance(mutation_id, str) or MUTATION_ID.fullmatch(mutation_id) is None:
        raise ValueError("invalid mutation_id")
    _require_int(account_id, 1, MAX_ID, "account_id")
    canonical = Decimal(format_eur(amount_cents))
    with connect(dsn) as c:
        # Budget both advisory and row waits before taking either lock.
        _lock_budget(c, 250)
        c.execute("SET LOCAL statement_timeout = '750ms'")
        # A hash collision only serializes otherwise independent mutation IDs.
        c.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (mutation_id,))
        existing = c.execute("SELECT * FROM mutation_receipts WHERE mutation_id=%s", (mutation_id,)).fetchone()
        if existing is not None:
            if (existing["account_id"], existing["amount_cents"]) != (account_id, amount_cents):
                raise IdempotencyConflict("mutation_id already committed with another payload")
            return existing
        account = c.execute("""
            UPDATE accounts SET amount_eur=%s, version=version+1
            WHERE id=%s RETURNING version
        """, (canonical, account_id)).fetchone()
        if account is None:
            raise UnknownAccount(account_id)
        return c.execute("""
            INSERT INTO mutation_receipts(mutation_id,account_id,amount_cents,version)
            VALUES (%s,%s,%s,%s) RETURNING mutation_id,account_id,amount_cents,version
        """, (mutation_id, account_id, amount_cents, account["version"])).fetchone()


def read(dsn: str, account_id: int, use_cents: bool = False) -> dict:
    _require_int(account_id, 1, MAX_ID, "account_id")
    with connect(dsn) as c:
        from_cents = use_cents and _phase(c) == "cents"
        amount = "amount_cents" if from_cents else "amount_eur"
        row = c.execute(f"SELECT id,version,{amount} AS amount FROM accounts WHERE id=%s",
                        (account_id,)).fetchone()
        if row is None:
            raise UnknownAccount(account_id)
        if row["amount"] is None:
            raise MigrationNotReady("validated cents value unexpectedly missing")
        cents = row["amount"] if from_cents else parse_eur(str(row["amount"]))
        return {
            "account_id": row["id"], "version": row["version"], "amount_cents": cents,
            "amount_eur": format_eur(cents), "source": "cents" if from_cents else "legacy",
        }


def _lock_budget(c, lock_timeout_ms: int) -> None:
    _require_int(lock_timeout_ms, 1, 10000, "lock_timeout_ms")
    c.execute("SELECT set_config('lock_timeout', %s, true)", (f"{lock_timeout_ms}ms",))


def _expand(c) -> bool:
    if _phase(c, lock=True) != "legacy":
        return False
    c.execute("ALTER TABLE accounts ADD COLUMN amount_cents bigint")
    c.execute("""
        CREATE FUNCTION lab_derive_cents() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            NEW.amount_cents := (NEW.amount_eur * 100)::bigint;
            RETURN NEW;
        END
        $$
    """)
    c.execute("""
        CREATE TRIGGER lab_accounts_canonical_eur
        BEFORE INSERT OR UPDATE ON accounts
        FOR EACH ROW EXECUTE FUNCTION lab_derive_cents()
    """)
    c.execute("UPDATE migration_state SET phase='expanded' WHERE singleton")
    return True


def expand(dsn: str, *, lock_timeout_ms: int = 250) -> None:
    """Add a nullable cents field and bridge, or leave no change on timeout."""
    with connect(dsn) as c:
        _lock_budget(c, lock_timeout_ms)
        _expand(c)


def prepare_backfill_index(dsn: str) -> None:
    """Optional one-operator index preparation after expansion, with writes open."""
    with connect(dsn) as c:
        c.autocommit = True
        if _phase(c) == "legacy":
            raise MigrationNotReady("expand before preparing the backfill index")
        c.execute("SET lock_timeout='250ms'")
        c.execute("SET statement_timeout='5s'")
        existing = c.execute("""
            SELECT i.indisvalid, i.indrelid='accounts'::regclass AS owns_accounts,
                   pg_get_indexdef(i.indexrelid) AS definition
            FROM pg_index i WHERE i.indexrelid=to_regclass('lab_pending_backfill')
        """).fetchone()
        if existing:
            if not existing["owns_accounts"] or not existing["definition"].endswith(
                " USING btree (id) WHERE (amount_cents IS NULL)"
            ):
                raise MigrationNotReady("unexpected backfill index definition")
            if existing["indisvalid"]:
                return
            c.execute("DROP INDEX CONCURRENTLY lab_pending_backfill")
        c.execute("""
            CREATE INDEX CONCURRENTLY lab_pending_backfill
            ON accounts(id) WHERE amount_cents IS NULL
        """)


def backfill_batch(dsn: str, batch_size: int) -> int:
    """Commit a short batch of rows currently available; zero does not prove parity."""
    _require_int(batch_size, 1, 100000, "batch_size")
    with connect(dsn) as c:
        if _phase(c) == "legacy":
            raise MigrationNotReady("expand before backfill")
        update = c.execute("""
            WITH batch AS (
                SELECT id FROM accounts
                WHERE amount_cents IS NULL
                ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED
            )
            UPDATE accounts AS account
            SET amount_cents=(account.amount_eur * 100)::bigint
            FROM batch WHERE account.id=batch.id
        """, (batch_size,))
        return update.rowcount


def _validate(c, active_phase: str) -> dict:
    if active_phase == "legacy":
        return c.execute("SELECT count(*) AS total, count(*) AS missing, 0::bigint AS mismatched FROM accounts").fetchone()
    return c.execute("""
        SELECT count(*) AS total,
            count(*) FILTER (WHERE amount_cents IS NULL) AS missing,
            count(*) FILTER (WHERE amount_cents IS NOT NULL AND amount_cents <> (amount_eur * 100)::bigint)
                AS mismatched
        FROM accounts
    """).fetchone()


def validate(dsn: str) -> dict:
    """Read direct parity from an MVCC snapshot, independently of batching."""
    with connect(dsn) as c:
        return _validate(c, _phase(c))


def _cutover(c) -> dict:
    active_phase = _phase(c, lock=True)
    if active_phase == "legacy":
        raise MigrationNotReady("expand and backfill before cutover")
    parity = _validate(c, active_phase)
    if parity["missing"] or parity["mismatched"]:
        raise MigrationNotReady(f"not ready: {parity['missing']} missing and {parity['mismatched']} mismatched")
    c.execute("UPDATE migration_state SET phase='cents' WHERE singleton")
    return parity


def cutover(dsn: str, *, lock_timeout_ms: int = 250) -> dict:
    """Check all rows before switching V2 readers; the bridge remains active."""
    with connect(dsn) as c:
        _lock_budget(c, lock_timeout_ms)
        return _cutover(c)


def rollback(dsn: str, *, lock_timeout_ms: int = 250) -> None:
    """Route V2 readers back to EUR without reverting schema or blocking writers."""
    with connect(dsn) as c:
        _lock_budget(c, lock_timeout_ms)
        if _phase(c, lock=True) == "cents":
            c.execute("UPDATE migration_state SET phase='expanded' WHERE singleton")


def migrate_in_one_transaction(dsn: str, *, lock_timeout_ms: int = 250) -> dict:
    """Comparator: same schema, trigger and check but with one full update and DDL lock."""
    with connect(dsn) as c:
        _lock_budget(c, lock_timeout_ms)
        if not _expand(c):
            raise MigrationNotReady("single transaction comparator requires a fresh legacy schema")
        c.execute("""
            UPDATE accounts SET amount_cents=(amount_eur * 100)::bigint WHERE amount_cents IS NULL
        """)
        return _cutover(c)
