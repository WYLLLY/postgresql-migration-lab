"""Reproduce the benchmark and rollout on separate, disposable loopback databases."""

import argparse
from collections import Counter
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from decimal import Decimal
import hashlib
import json
import os
import platform
import re
import select
import socket
import subprocess
import sys
import threading
import time
from urllib.parse import urlsplit

import httpx
import psycopg

from demo.model import Account, Acknowledgement, Receipt, Request, quantile, reconcile, schedule
from migration_lab import db


def checked_dsn(raw: str, purpose: str) -> str:
    parsed = urlsplit(raw)
    if (
        parsed.scheme != "postgresql"
        or parsed.hostname != "127.0.0.1"
        or not parsed.port
        or not parsed.username
        or parsed.query
        or parsed.fragment
        or not re.fullmatch(rf"/migration_lab_{purpose}(?:_[a-z0-9_]{{1,16}})?", parsed.path)
    ):
        raise ValueError(f"{purpose} requires its named disposable PostgreSQL database on loopback")
    return raw


def clean_pg_env() -> dict[str, str]:
    # Only the validated, named loopback DSN determines database routing.
    safe = {"PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "PYTHONPATH", "PYTHONUNBUFFERED"}
    return {key: value for key, value in os.environ.items() if key in safe}


def fresh(dsn: str, rows: int) -> None:
    with psycopg.connect(dsn, connect_timeout=3) as connection:
        count = connection.execute(
            "SELECT count(*) FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','S','f')"
        ).fetchone()
        if count != (0,):
            raise ValueError("the demo refuses a database that already contains user relations")
    db.bootstrap(dsn, rows)


@contextmanager
def process(args: list[str], env: dict[str, str], *, pass_fds=(), stdout=None):
    child = subprocess.Popen(
        [sys.executable, "-m", *args], env=env, pass_fds=pass_fds,
        stdin=subprocess.DEVNULL, stdout=stdout, stderr=subprocess.DEVNULL,
    )
    try:
        yield child
    finally:
        if child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=3)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(timeout=3)
        if child.stdout is not None:
            child.stdout.close()


@contextmanager
def server(dsn: str, api: str):
    # Reserve the exact loopback listener until Uvicorn inherits it.
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        listener.listen()
        env = dict(clean_pg_env(), MIGRATION_LAB_DSN=dsn, MIGRATION_LAB_API_VERSION=api)
        with process(
            ["uvicorn", "migration_lab.api:app", "--fd", str(listener.fileno()), "--log-level",
             "warning", "--no-access-log"],
            env, pass_fds=(listener.fileno(),), stdout=subprocess.DEVNULL,
        ) as child, httpx.Client(
            base_url=f"http://127.0.0.1:{port}", trust_env=False, follow_redirects=False,
            timeout=httpx.Timeout(0.75), limits=httpx.Limits(max_connections=8),
        ) as client:
            # Drop the parent's listener, otherwise a crashed child could look live.
            listener.close()
            until = time.monotonic() + 8
            while time.monotonic() < until:
                if child.poll() is not None:
                    raise RuntimeError("local API process exited before readiness")
                try:
                    if client.get("/health").status_code == 200:
                        own_route = client.get(f"/{api}/accounts/1")
                        other = "v2" if api == "v1" else "v1"
                        if (own_route.status_code == 200
                            and client.get(f"/{other}/accounts/1").status_code == 404):
                            break
                except httpx.TransportError:
                    pass
                time.sleep(0.04)
            else:
                raise TimeoutError("local API readiness deadline exceeded")
            yield client


@contextmanager
def servers(dsn: str):
    with server(dsn, "v1") as v1, server(dsn, "v2") as v2:
        yield {"v1": v1, "v2": v2}


@dataclass(frozen=True)
class Observation:
    index: int
    status: str
    service_ms: float
    offered_to_done_ms: float
    queue_ms: float
    started_at: float
    done_at: float
    receipt: Receipt | None = None
    readback: tuple[int, int, int] | None = None


def valid_int(value: object) -> int:
    if type(value) is not int:
        raise ValueError("expected exactly a JSON integer")
    return value


def attempt(client: httpx.Client, job: Request, due: float) -> Observation:
    started = time.monotonic()
    path = f"/{job.api}/accounts/{job.account_id}"
    reply = None
    receipt = None
    readback = None
    try:
        if job.method == "PUT":
            assert job.cents is not None and job.mutation_id
            money = (
                {"amount_eur": f"{Decimal(job.cents) / 100:.2f}"}
                if job.api == "v1" else {"amount_cents": job.cents}
            )
            reply = client.put(path, json={"mutation_id": job.mutation_id, **money})
        else:
            reply = client.get(path)
        # Measure actual request/response transport, not JSON reconciliation.
        finished = time.monotonic()
        status = f"http_{reply.status_code}"
        if reply.status_code == 200:
            body = reply.json()
            if job.method == "PUT":
                if not isinstance(body["mutation_id"], str):
                    raise ValueError("expected a mutation ID")
                receipt = Receipt(body["mutation_id"], valid_int(body["account_id"]),
                                  valid_int(body["amount_cents"]), valid_int(body["version"]))
            else:
                readback = (valid_int(body["account_id"]), valid_int(body["version"]),
                            valid_int(body["amount_cents"]))
                if readback[0] != job.account_id or (
                    Decimal(body["amount_eur"]) != Decimal(readback[2]) / 100
                ):
                    raise ValueError("read identity or EUR/cents conversion differs")
            status = "success"
    except (ValueError, KeyError, TypeError, ArithmeticError):
        status, receipt, readback = "invalid_success_payload", None, None
        finished = time.monotonic()
    except httpx.TimeoutException:
        status = "timeout"
        finished = time.monotonic()
    except httpx.TransportError:
        status = "transport_error"
        finished = time.monotonic()
    return Observation(job.index, status, (finished - started) * 1000, (finished - due) * 1000,
                       (started - due) * 1000, started, finished, receipt, readback)


class Traffic:
    """The driver dispatches the same absolute schedule regardless of slow requests."""

    def __init__(self, clients: dict[str, httpx.Client], jobs: list[Request],
                 interval: float, workers: int):
        self.clients, self.jobs, self.interval, self.workers = clients, jobs, interval, workers
        self.started_at = time.monotonic() + 0.05
        self.futures: list[Future[Observation]] = []
        self.failure: BaseException | None = None
        self.thread = threading.Thread(target=self._drive, daemon=True)

    def _drive(self) -> None:
        try:
            with ThreadPoolExecutor(max_workers=self.workers) as pool:
                for job in self.jobs:
                    due = self.started_at + job.index * self.interval
                    time.sleep(max(0, due - time.monotonic()))
                    self.futures.append(pool.submit(attempt, self.clients[job.api], job, due))
        except BaseException as exc:
            self.failure = exc

    def start(self) -> None:
        self.thread.start()

    def at_slot(self, index: int) -> None:
        time.sleep(max(0, self.started_at + index * self.interval - time.monotonic()))

    def wait_for_traffic_after(self, moment: float, timeout: float = 3) -> None:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            served = {self.jobs[item.index].api for f in list(self.futures)
                      if f.done() and (item := f.result()).status == "success"
                      and item.started_at >= moment}
            if served == {"v1", "v2"}:
                return
            if not self.thread.is_alive():
                break
            time.sleep(0.01)
        raise RuntimeError("both HTTP versions did not serve traffic during the required phase")

    def finish(self) -> list[Observation]:
        deadline = len(self.jobs) * self.interval + len(self.jobs) / self.workers * 1.5 + 2
        self.thread.join(deadline)
        if self.thread.is_alive():
            raise TimeoutError("bounded traffic driver did not terminate")
        if self.failure:
            raise self.failure
        return [f.result() for f in self.futures]


def batch_all(dsn: str, batch_size: int) -> dict[str, int | float]:
    total = batches = 0
    start = time.monotonic()
    while time.monotonic() < start + 30:
        updated = db.backfill_batch(dsn, batch_size)
        if not updated:
            validation = db.validate(dsn)
            if validation["mismatched"]:
                raise RuntimeError("migration parity failed; not attempting cutover")
            if not validation["missing"]:
                return {"rows_updated": total, "transactions_with_progress": batches,
                        "duration_ms": round((time.monotonic() - start) * 1000, 3)}
            # SKIP LOCKED can return no rows even though legacy rows remain.
            time.sleep(0.01)
        else:
            total += updated
            batches += 1
    raise TimeoutError("bounded backfill did not reach independent parity")


def view(dsn: str) -> tuple[list[Receipt], list[Account]]:
    # These direct SQL reads do not call production mutation or validation code.
    with psycopg.connect(dsn, connect_timeout=3) as connection:
        receipts = [Receipt(str(mid), aid, cents, version) for mid, aid, cents, version in
                    connection.execute("SELECT mutation_id, account_id, amount_cents, version "
                                       "FROM mutation_receipts")]
        accounts = [Account(*row) for row in connection.execute(
            "SELECT id, amount_eur, amount_cents, version FROM accounts ORDER BY id")]
    return receipts, accounts


def assessment(dsn: str, rows: int, jobs: list[Request], obs: list[Observation], start: float) -> dict:
    if [x.index for x in obs] != [x.index for x in jobs]:
        raise RuntimeError("traffic driver did not reconcile every offered request index")
    receipts, accounts = view(dsn)
    acks = [Acknowledgement(x.index, x.receipt) for x in obs if x.receipt is not None]
    accurate = reconcile(jobs, acks, receipts, accounts, rows)
    # An observed read can occur between concurrent commits, so compare against
    # its own version rather than requiring it to equal the final account.
    accepted = {(x.account_id, x.version): x.cents for x in receipts}
    for item in obs:
        if item.status == "invalid_success_payload":
            accurate["issues"].append(f"malformed HTTP success at attempt {item.index}")
        if item.readback is not None:
            account_id, version, cents = item.readback
            if (account_id if version == 0 else accepted.get((account_id, version))) != cents:
                accurate["issues"].append(f"HTTP read differs from receipt replay at {item.index}")
    if not obs:
        raise RuntimeError("no HTTP workload was observed")
    elapsed = max(x.done_at for x in obs) - start
    counts = dict(Counter(x.status for x in obs))
    return {
        "http": {
            "offered_requests": len(jobs),
            "completed_attempts": len(obs),
            "outcomes": counts,
            "elapsed_seconds": round(elapsed, 6),
            "attempts_per_second": round(len(obs) / elapsed, 3),
            "successful_responses_per_second": round(counts.get("success", 0) / elapsed, 3),
            "p95_transport_ms": quantile((o.service_ms for o in obs), .95),
            "p99_transport_ms": quantile((o.service_ms for o in obs), .99),
            "p95_offered_to_done_ms": quantile((o.offered_to_done_ms for o in obs), .95),
            "p99_offered_to_done_ms": quantile((o.offered_to_done_ms for o in obs), .99),
            "p99_queue_ms": quantile((o.queue_ms for o in obs), .99),
        },
        "reconciliation": accurate,
    }


@contextmanager
def observe_locks(dsn: str):
    """Sample actual lock waiters in the disposable DB, without claiming exact totals."""
    ready, stop = threading.Event(), threading.Event()
    samples: list[int] = []
    errors: list[str] = []
    versions: list[str] = []

    def sample() -> None:
        try:
            with psycopg.connect(dsn, connect_timeout=3, autocommit=True) as connection:
                versions.append(connection.execute("SHOW server_version").fetchone()[0])
                ready.set()
                while not stop.is_set():
                    count = connection.execute(
                        "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() "
                        "AND pid<>pg_backend_pid() AND wait_event_type='Lock'"
                    ).fetchone()[0]
                    samples.append(count)
                    stop.wait(.005)
        except psycopg.Error as error:
            errors.append(type(error).__name__)
            ready.set()

    observer = threading.Thread(target=sample, daemon=True)
    observer.start()
    try:
        if not ready.wait(4) or errors:
            raise RuntimeError("local lock observer could not connect")
        yield samples, versions
    finally:
        stop.set()
        observer.join(3)
        if observer.is_alive() or errors:
            raise RuntimeError("local lock observer failed")


def run_strategy(
    dsn: str, strategy: str, jobs: list[Request], rows: int, batch_size: int,
    interval: float, workers: int,
) -> dict:
    fresh(dsn, rows)
    with servers(dsn) as clients:
        load = Traffic(clients, jobs, interval, workers)
        load.start()
        try:
            load.at_slot(max(1, len(jobs) // 10))
            with observe_locks(dsn) as (lock_samples, versions):
                started = time.monotonic()
                if strategy == "naive":
                    ready = db.migrate_in_one_transaction(dsn, lock_timeout_ms=250)
                    updates = None
                else:
                    db.expand(dsn, lock_timeout_ms=250)
                    updates = batch_all(dsn, batch_size)
                    ready = db.cutover(dsn, lock_timeout_ms=250)
                finished = time.monotonic()
            read_path = source(clients["v2"], "cents")
        finally:
            observations = load.finish()
    overlapping = [item for item in observations
                   if item.started_at <= finished and item.done_at >= started]
    return {
        "migration_ms": round((finished - started) * 1000, 3),
        "postgres_version": versions[0],
        "parity_at_cutover": ready,
        "read_source_after_cutover": read_path,
        "lock_observer": {
            "method": "pg_stat_activity same database; wait_event_type=Lock",
            "sleep_between_samples_ms": 5,
            "samples": len(lock_samples),
            "samples_with_lock_waiters": sum(count > 0 for count in lock_samples),
            "peak_observed_waiters": max(lock_samples, default=0),
            "migration_lock_timeout_ms": 250,
        },
        "overlapping_attempts": len(overlapping),
        "p95_overlapping_transport_ms": quantile((item.service_ms for item in overlapping), .95),
        "p99_overlapping_transport_ms": quantile((item.service_ms for item in overlapping), .99),
        "requests_completing_during_migration": sum(
            started <= item.done_at <= finished for item in observations
        ),
        "batched_updates": updates,
        **assessment(dsn, rows, jobs, observations, load.started_at),
    }


def one_then_park(dsn: str, batch_size: int) -> None:
    count = db.backfill_batch(dsn, batch_size)
    # Only print once the database method returns after commit.
    print(json.dumps({"committed_rows": count}), flush=True)
    time.sleep(60)


def checkpoint(dsn: str, size: int) -> dict[str, int]:
    with process(
        ["demo.run", "_checkpoint", str(size)],
        dict(clean_pg_env(), MIGRATION_LAB_DSN=dsn), stdout=subprocess.PIPE,
    ) as worker:
        assert worker.stdout is not None
        if not select.select([worker.stdout], [], [], 5)[0]:
            raise TimeoutError("no committed-batch checkpoint received from worker")
        count = valid_int(json.loads(worker.stdout.readline(4096))["committed_rows"])
        if not 0 < count <= size:
            raise RuntimeError("checkpoint did not commit a bounded batch before interruption")
        worker.kill()
        rc = worker.wait(timeout=3)
        if rc != -9:
            raise RuntimeError("worker did not exit via a genuine SIGKILL")
        return {"committed_rows_before_kill": count, "worker_exit_code": rc}


def source(client: httpx.Client, expected: str, api: str = "v2") -> str:
    observed = client.get(f"/{api}/accounts/1").raise_for_status().json()["source"]
    if observed != expected:
        raise RuntimeError("V2 read path did not switch to the intended representation")
    return observed


def independent_parity(dsn: str) -> dict[str, int]:
    with psycopg.connect(dsn, connect_timeout=3) as connection:
        total, missing, mismatched = connection.execute(
            "SELECT count(*), count(*) FILTER (WHERE amount_cents IS NULL), "
            "count(*) FILTER (WHERE amount_cents IS NOT NULL AND "
            "amount_eur <> amount_cents::numeric / 100) FROM accounts"
        ).fetchone()
    return {"total": total, "missing": missing, "mismatched": mismatched}


def run_rollout(
    dsn: str, jobs: list[Request], rows: int, batch_size: int, interval: float, workers: int,
) -> dict:
    fresh(dsn, rows)
    with servers(dsn) as clients:
        load = Traffic(clients, jobs, interval, workers)
        load.start()
        marks = {}
        try:
            load.at_slot(6)
            db.expand(dsn, lock_timeout_ms=250)
            marks["legacy_before_cutover"] = source(clients["v2"], "legacy")
            checkpoint_evidence = checkpoint(dsn, batch_size)
            killed_at = time.monotonic()
            # Prove the API continues to serve requests while backfill is paused.
            load.wait_for_traffic_after(killed_at)
            paused = independent_parity(dsn)
            if not paused["missing"] or paused["mismatched"]:
                raise RuntimeError("expected interrupted but internally consistent partial backfill")
            resumed = batch_all(dsn, batch_size)
            before_switch = independent_parity(dsn)
            if before_switch["missing"] or before_switch["mismatched"]:
                raise RuntimeError("refusing cutover without complete shadow-column parity")
            db.cutover(dsn)
            cut_at = time.monotonic()
            marks["v2_after_validated_cutover"] = source(clients["v2"], "cents")
            load.wait_for_traffic_after(cut_at)
            db.rollback(dsn)
            rolled_at = time.monotonic()
            marks["v2_fallback_after_rollback"] = source(clients["v2"], "legacy")
            marks["v1_after_rollback"] = source(clients["v1"], "legacy", api="v1")
            after_rollback = independent_parity(dsn)
            if after_rollback != {"total": rows, "missing": 0, "mismatched": 0}:
                raise RuntimeError("rollback changed schema or shadow-column parity")
            load.wait_for_traffic_after(rolled_at)
        finally:
            observations = load.finish()
    return {
        "interruption": checkpoint_evidence,
        "parity_during_pause": paused,
        "parity_before_cutover": before_switch,
        "resumed": resumed,
        "read_routing": marks,
        "parity_after_rollback": after_rollback,
        "rollback_preserves_schema": True,
        "both_http_versions_served_after_each_transition": True,
        **assessment(dsn, rows, jobs, observations, load.started_at),
    }


def main() -> int:
    if len(sys.argv) == 3 and sys.argv[1] == "_checkpoint":
        one_then_park(checked_dsn(os.environ["MIGRATION_LAB_DSN"], "demo"), int(sys.argv[2]))
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=12000)
    parser.add_argument("--requests", type=int, default=360)
    parser.add_argument("--interval-ms", type=float, default=8)
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--batch-size", type=int, default=200)
    parser.add_argument("--seed", type=int, default=8255)
    parser.add_argument("--first", choices=["naive", "phased"], default="naive")
    args = parser.parse_args()
    if not (
        1500 <= args.rows <= 60000 and 100 <= args.requests <= 1000 and
        4 <= args.interval_ms <= 50 and 1 <= args.workers <= 8 and
        10 <= args.batch_size <= min(2000, args.rows // 2)
    ):
        parser.error("parameters exceed the bounded synthetic workload")
    # Refuse libpq environment routing overrides even if the DSN is loopback.
    if any(key.startswith("PG") for key in os.environ):
        parser.error("clear inherited PG* environment variables before using dedicated lab DSNs")
    dsns = {
        x: checked_dsn(os.environ[f"MIGRATION_LAB_{x.upper()}_DSN"], x)
        for x in ("naive", "phased", "demo")
    }
    if len({urlsplit(dsn).port for dsn in dsns.values()}) != 1:
        parser.error("comparison requires three disposable databases on one loopback cluster")
    jobs = schedule(count=args.requests, accounts=min(args.rows, 50), seed=args.seed)
    rollout = schedule(count=max(600, args.requests), accounts=min(args.rows, 50), seed=args.seed)
    def schedule_fingerprint(data: list[Request]) -> str:
        return hashlib.sha256(
            json.dumps([asdict(item) for item in data], sort_keys=True).encode()
        ).hexdigest()
    measured: dict = {
        "settings": vars(args),
        "runtime": {"os": platform.system(), "arch": platform.machine(),
                    "python": platform.python_version()},
        "distinct_http_processes_per_arm": 2,
        "paired_traffic_sha256": schedule_fingerprint(jobs),
        "rollout_traffic_sha256": schedule_fingerprint(rollout),
        "measurement_note": "One bounded synthetic run per arm; not a production or downtime SLA.",
    }
    for strategy in (args.first, "phased" if args.first == "naive" else "naive"):
        measured[strategy] = run_strategy(
            dsns[strategy], strategy, jobs, args.rows, args.batch_size,
            args.interval_ms / 1000, args.workers,
        )
    measured["rollout"] = run_rollout(
        dsns["demo"], rollout, args.rows, args.batch_size,
        max(.008, args.interval_ms / 1000), args.workers,
    )
    print(json.dumps(measured, indent=2, allow_nan=False))
    return int(any(measured[s]["reconciliation"]["issues"] for s in ("naive", "phased", "rollout")))


if __name__ == "__main__":
    raise SystemExit(main())
