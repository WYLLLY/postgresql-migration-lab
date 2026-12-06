"""Independent, database-free traffic schedule, statistics and receipt oracle."""

from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal
from math import ceil
from random import Random
from uuid import NAMESPACE_URL, uuid5


@dataclass(frozen=True)
class Request:
    index: int
    api: str
    method: str
    account_id: int
    mutation_id: str | None = None
    cents: int | None = None


@dataclass(frozen=True)
class Receipt:
    mutation_id: str
    account_id: int
    cents: int
    version: int


@dataclass(frozen=True)
class Acknowledgement:
    index: int
    receipt: Receipt


@dataclass(frozen=True)
class Account:
    account_id: int
    eur: Decimal
    cents: int | None
    version: int


def schedule(*, count: int, accounts: int, seed: int) -> list[Request]:
    if count < 1 or accounts < 1:
        raise ValueError("the schedule requires a positive size and account count")
    rng = Random(seed)
    requests: list[Request] = []
    writes: list[Request] = []
    for index in range(count):
        api = "v1" if index % 2 == 0 else "v2"
        if index % 5 in (3, 4):
            request = Request(index, api, "GET", rng.randint(1, accounts))
        elif index % 11 == 0 and writes:
            prior = writes[rng.randrange(len(writes))]
            request = Request(index, api, "PUT", prior.account_id, prior.mutation_id, prior.cents)
        else:
            mutation_id = str(uuid5(NAMESPACE_URL, f"migration-lab/{seed}/{index}"))
            request = Request(index, api, "PUT", rng.randint(1, accounts), mutation_id,
                              rng.randrange(100_000_000))
            writes.append(request)
        requests.append(request)
    return requests


def quantile(values: Iterable[float], rank: float) -> float | None:
    if not 0 < rank <= 1:
        raise ValueError("quantile rank must be within (0, 1]")
    ordered = sorted(values)
    return ordered[ceil(len(ordered) * rank) - 1] if ordered else None


def reconcile(
    offered: list[Request],
    acknowledgements: list[Acknowledgement],
    receipts: list[Receipt],
    final: list[Account],
    seeded_rows: int,
) -> dict[str, int | list[str]]:
    """Replay only committed receipts ordered by the per-account version.

    The oracle doesn't call migration code or compare HTTP against its own
    read API. Confirmed responses must match the independent database view.
    """
    issues: list[str] = []
    offered_by_id: dict[str, Request] = {}
    offered_by_index: dict[int, Request] = {}
    for job in offered:
        if job.index in offered_by_index:
            issues.append(f"duplicate offered attempt index {job.index}")
        offered_by_index[job.index] = job
        if not job.mutation_id:
            continue
        prior = offered_by_id.setdefault(job.mutation_id, job)
        if (job.account_id, job.cents) != (prior.account_id, prior.cents):
            issues.append(f"offered mutation has conflicting input {job.mutation_id}")

    by_id: dict[str, Receipt] = {}
    per_account: dict[int, list[Receipt]] = defaultdict(list)
    for receipt in receipts:
        if receipt.mutation_id in by_id:
            issues.append(f"duplicate receipt {receipt.mutation_id}")
        by_id[receipt.mutation_id] = receipt
        job = offered_by_id.get(receipt.mutation_id)
        if job is None:
            issues.append(f"receipt never offered {receipt.mutation_id}")
        elif (job.account_id, job.cents) != (receipt.account_id, receipt.cents):
            issues.append(f"receipt input differs from offered mutation {receipt.mutation_id}")
        if not 1 <= receipt.account_id <= seeded_rows:
            issues.append(f"receipt references an unseeded account {receipt.account_id}")
        per_account[receipt.account_id].append(receipt)

    acked_ids: set[str] = set()
    for ack in acknowledgements:
        receipt = ack.receipt
        acked_ids.add(receipt.mutation_id)
        job = offered_by_index.get(ack.index)
        if not job or job.method != "PUT" or (
            job.mutation_id, job.account_id, job.cents
        ) != (receipt.mutation_id, receipt.account_id, receipt.cents):
            issues.append(f"acknowledgement differs from offered attempt {ack.index}")
        if by_id.get(receipt.mutation_id) != receipt:
            issues.append(f"acknowledged mutation has no matching receipt {receipt.mutation_id}")
    for index, n in Counter(x.index for x in acknowledgements).items():
        if n != 1:
            issues.append(f"attempt has {n} acknowledgements: {index}")

    final_by_id = {row.account_id: row for row in final}
    if len(final_by_id) != len(final):
        issues.append("duplicate final account rows")
    for account_id in sorted(final_by_id.keys() - set(range(1, seeded_rows + 1))):
        issues.append(f"unexpected final account {account_id}")
    for account_id in range(1, seeded_rows + 1):
        committed = sorted(per_account[account_id], key=lambda receipt: receipt.version)
        versions = [receipt.version for receipt in committed]
        if versions != list(range(1, len(committed) + 1)):
            issues.append(f"nonconsecutive versions for account {account_id}")
        expected_cents = committed[-1].cents if committed else account_id
        expected_eur = Decimal(expected_cents) / 100
        actual = final_by_id.get(account_id)
        if actual is None:
            issues.append(f"missing final account {account_id}")
        elif (actual.eur, actual.cents, actual.version) != (
            expected_eur, expected_cents, len(committed)
        ):
            issues.append(f"final account differs from receipt replay for account {account_id}")
    return {
        "offered_attempts": sum(r.method == "PUT" for r in offered),
        "unique_offered_mutations": len(offered_by_id),
        "acknowledged_attempts": len(acknowledgements),
        "unique_acknowledged_mutations": len(acked_ids),
        "unique_committed_receipts": len(by_id),
        "committed_without_ack": len(by_id.keys() - acked_ids),
        "offered_without_commit": len(offered_by_id.keys() - by_id.keys()),
        "final_accounts_checked": len(final_by_id),
        "issues": issues,
    }
