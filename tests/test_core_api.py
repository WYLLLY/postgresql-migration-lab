import asyncio

from httpx import ASGITransport, AsyncClient

from migration_lab.api import build_app
from test_core_db import dsn  # noqa: F401 - reuse the isolated integration fixture


def test_http_strict_legacy_v1_and_v2_canonical_payload(dsn, monkeypatch):  # noqa: F811
    from migration_lab import db

    db.bootstrap(dsn, 2)
    monkeypatch.setenv("MIGRATION_LAB_DSN", dsn)
    async def verify():
        async with (
            AsyncClient(transport=ASGITransport(app=build_app("v1")), base_url="http://local") as v1,
            AsyncClient(transport=ASGITransport(app=build_app("v2")), base_url="http://local") as v2,
        ):
            assert (await v1.get("/health")).json() == {"status": "ok"}
            assert (await v1.get("/v2/accounts/1")).status_code == 404
            assert (await v2.get("/v1/accounts/1")).status_code == 404
            url1, url2 = "/v1/accounts/1", "/v2/accounts/1"
            for value in (1.25, 1, True, "1.234", "1e2", "1,23"):
                assert (await v1.put(url1, json={"mutation_id": "id", "amount_eur": value})).status_code == 422
            for value in ("125", 125.0, False):
                assert (await v2.put(url2, json={"mutation_id": "id", "amount_cents": value})).status_code == 422
            created = await v1.put(url1, json={"mutation_id": "id", "amount_eur": "1.25"})
            assert created.status_code == 200
            assert created.json() == {"mutation_id": "id", "account_id": 1, "amount_cents": 125, "version": 1}
            assert (await v2.put(url2, json={"mutation_id": "id", "amount_cents": 125})).json() == created.json()
            assert (await v2.put(url2, json={"mutation_id": "id", "amount_cents": 999})).status_code == 409
            assert (await v2.get(url2)).json()["amount_eur"] == "1.25"
            assert (await v2.get(url2)).json()["source"] == "legacy"
            assert (await v1.get("/v1/accounts/8")).status_code == 404

    asyncio.run(verify())


def test_locked_mutation_returns_retryable_response_without_a_receipt(dsn, monkeypatch):  # noqa: F811
    from concurrent.futures import ThreadPoolExecutor

    from migration_lab import db

    db.bootstrap(dsn, 2)
    monkeypatch.setenv("MIGRATION_LAB_DSN", dsn)

    async def put():
        async with AsyncClient(transport=ASGITransport(app=build_app()), base_url="http://local") as client:
            return await client.put(
                "/v2/accounts/1", json={"mutation_id": "retry-lock", "amount_cents": 125},
            )

    with ThreadPoolExecutor() as pool, db.connect(dsn) as blocker:
        blocker.execute("SELECT id FROM accounts WHERE id=1 FOR UPDATE")
        result = pool.submit(asyncio.run, put()).result(timeout=2)
        assert result.status_code == 503
        assert result.headers["retry-after"] == "1"
        assert not blocker.execute("SELECT 1 FROM mutation_receipts").fetchone()
    retry = asyncio.run(put())
    assert retry.status_code == 200 and retry.json()["version"] == 1
    assert asyncio.run(put()).json() == retry.json()
    with db.connect(dsn) as connection:
        assert connection.execute("SELECT count(*) AS n FROM mutation_receipts").fetchone()["n"] == 1
