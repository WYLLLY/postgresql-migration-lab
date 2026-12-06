from decimal import Decimal
from uuid import UUID

from demo.model import Account, Acknowledgement, Receipt, quantile, reconcile, schedule


def test_paired_schedule_is_deterministic_and_contains_retries_and_reads():
    left = schedule(count=80, accounts=25, seed=8255)
    assert left == schedule(count=80, accounts=25, seed=8255)
    assert left != schedule(count=80, accounts=25, seed=8256)
    assert len(left) == 80
    assert {x.method for x in left} == {"GET", "PUT"}
    assert {x.api for x in left} == {"v1", "v2"}
    writes = [x for x in left if x.mutation_id is not None]
    assert len({x.mutation_id for x in writes}) < len(writes)
    for x in writes:
        assert x.mutation_id == str(UUID(x.mutation_id))
        assert x.cents is not None
    for mutation_id in {x.mutation_id for x in writes}:
        assert len({(x.account_id, x.cents) for x in writes if x.mutation_id == mutation_id}) == 1


def test_oracle_reconciles_every_acknowledgement_against_receipts_and_final_state():
    jobs = schedule(count=16, accounts=2, seed=55)
    request = next(x for x in jobs if x.mutation_id)
    assert request.cents is not None and request.mutation_id is not None
    accepted = Receipt(request.mutation_id, request.account_id, request.cents, 1)
    final = [
        Account(i, Decimal(request.cents if i == request.account_id else i) / 100,
                request.cents if i == request.account_id else i, int(i == request.account_id))
        for i in [1, 2]
    ]
    clean = reconcile(jobs, [Acknowledgement(request.index, accepted)], [accepted], final, 2)
    assert clean["issues"] == []
    assert clean["committed_without_ack"] == 0
    assert clean["offered_without_commit"] > 0
    assert clean["final_accounts_checked"] == 2

    ambiguous = reconcile(jobs, [], [accepted], final, 2)
    assert ambiguous["committed_without_ack"] == 1
    assert ambiguous["issues"] == []

    lost = reconcile(jobs, [Acknowledgement(request.index, accepted)], [], final, 2)
    assert any("no matching receipt" in x for x in lost["issues"])
    assert any("final account" in x for x in lost["issues"])

    wrong_version = Receipt(request.mutation_id, request.account_id, request.cents, 2)
    gaps = reconcile(jobs, [], [wrong_version], final, 2)
    assert any("nonconsecutive versions" in x for x in gaps["issues"])


def test_oracle_flags_decimal_cent_drift_unoffered_receipt_and_missing_row():
    unknown = Receipt("not-offered", 1, 9, 1)
    result = reconcile([], [], [unknown], [Account(1, Decimal("0.09"), 8, 1)], 2)
    assert any("never offered" in x for x in result["issues"])
    assert any("final account" in x for x in result["issues"])
    assert any("missing final account" in x for x in result["issues"])


def test_quantiles_use_nearest_rank_and_preserve_missing_sample():
    assert quantile([], 0.95) is None
    assert quantile(range(1, 101), 0.95) == 95
    assert quantile(range(1, 101), 0.99) == 99
    assert quantile([9], 0.99) == 9
