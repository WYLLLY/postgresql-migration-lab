from decimal import Decimal
import time

import httpx
import pytest

from demo.model import Receipt, Request
from demo.run import attempt, checked_dsn


def test_demo_allows_only_a_named_loopback_database():
    assert checked_dsn("postgresql://pg:fake@127.0.0.1:1234/migration_lab_demo_test", "demo")
    for dsn in (
        "postgresql://pg@127.0.0.1:1234/real_data",
        "postgresql://pg@example.test:1234/migration_lab_demo",
        "postgresql://pg@127.0.0.1:1234/migration_lab_naive",
        "postgresql://pg@127.0.0.1/migration_lab_demo",
        "postgresql://pg@127.0.0.1:1234/migration_lab_demo?host=db",
    ):
        with pytest.raises(ValueError):
            checked_dsn(dsn, "demo")


@pytest.mark.parametrize("version", ["v1", "v2"])
def test_http_observation_records_payload_exactly_and_checks_ack(version):
    def respond(request):
        assert request.url.path == f"/{version}/accounts/1"
        import json
        body = json.loads(request.content)
        assert body["mutation_id"] == "synthetic-1"
        if version == "v1":
            assert Decimal(body["amount_eur"]) == Decimal("27.19")
        else:
            assert body["amount_cents"] == 2719
        return httpx.Response(200, json={
            "mutation_id": "synthetic-1", "account_id": 1, "amount_cents": 2719, "version": 1,
        })

    with httpx.Client(base_url="http://127.0.0.1", transport=httpx.MockTransport(respond)) as http:
        observed = attempt(http, Request(0, version, "PUT", 1, "synthetic-1", 2719), time.monotonic())
    assert observed.status == "success"
    assert observed.receipt == Receipt("synthetic-1", 1, 2719, 1)


def test_http_malformed_success_counts_as_failed_attempt():
    with httpx.Client(base_url="http://127.0.0.1", transport=httpx.MockTransport(
        lambda _: httpx.Response(200, json={
            "account_id": 1, "amount_cents": True, "amount_eur": "0.01", "version": 0,
        })
    )) as http:
        observed = attempt(http, Request(0, "v2", "GET", 1), time.monotonic())
    assert observed.status == "invalid_success_payload"
    assert observed.readback is None
