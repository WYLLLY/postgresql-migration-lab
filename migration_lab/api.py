"""Small loopback-only-demo HTTP surface to keep both application contracts live."""
from os import environ
from typing import Annotated

from fastapi import FastAPI, HTTPException, Path
from psycopg import OperationalError
from psycopg.errors import LockNotAvailable, QueryCanceled
from pydantic import BaseModel, ConfigDict, Field

from . import db

AccountID = Annotated[int, Path(ge=1, le=db.MAX_ID)]


class Mutation(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    mutation_id: str = Field(min_length=1, max_length=128)


class EuroMutation(Mutation):
    amount_eur: str = Field(max_length=20)


class CentMutation(Mutation):
    amount_cents: int = Field(ge=-db.MAX_CENTS, le=db.MAX_CENTS)


def _dsn() -> str:
    if not (dsn := environ.get("MIGRATION_LAB_DSN")):
        raise HTTPException(503, "MIGRATION_LAB_DSN is not configured")
    return dsn


def _read(account_id: int, *, v2: bool = False) -> dict:
    try:
        return db.read(_dsn(), account_id, use_cents=v2)
    except db.UnknownAccount as exc:
        raise HTTPException(404, "account not found") from exc
    except (db.MigrationNotReady, OperationalError) as exc:
        raise HTTPException(503, "database unavailable") from exc


def _mutate(account_id: int, mutation_id: str, amount_cents: int) -> dict:
    try:
        return db.mutate(_dsn(), mutation_id, account_id, amount_cents)
    except db.UnknownAccount as exc:
        raise HTTPException(404, "account not found") from exc
    except db.IdempotencyConflict as exc:
        raise HTTPException(409, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    except (LockNotAvailable, QueryCanceled) as exc:
        raise HTTPException(503, "database busy", headers={"Retry-After": "1"}) from exc
    except OperationalError as exc:
        raise HTTPException(503, "database unavailable") from exc


def build_app(api_version: str = "both") -> FastAPI:
    if api_version not in {"v1", "v2", "both"}:
        raise ValueError("MIGRATION_LAB_API_VERSION must be v1, v2 or both")
    app = FastAPI(title="PostgreSQL Migration Lab", version="1.0")

    @app.get("/health")
    def health() -> dict:
        try:
            with db.connect(_dsn()) as c:
                c.execute("SELECT 1")
        except (OperationalError, ValueError) as exc:
            raise HTTPException(503, "database unavailable") from exc
        return {"status": "ok"}

    if api_version in {"v1", "both"}:
        @app.get("/v1/accounts/{account_id}")
        def read_v1(account_id: AccountID) -> dict:
            return _read(account_id)

        @app.put("/v1/accounts/{account_id}")
        def write_v1(account_id: AccountID, body: EuroMutation) -> dict:
            try:
                amount = db.parse_eur(body.amount_eur)
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from exc
            return _mutate(account_id, body.mutation_id, amount)

    if api_version in {"v2", "both"}:
        @app.get("/v2/accounts/{account_id}")
        def read_v2(account_id: AccountID) -> dict:
            return _read(account_id, v2=True)

        @app.put("/v2/accounts/{account_id}")
        def write_v2(account_id: AccountID, body: CentMutation) -> dict:
            return _mutate(account_id, body.mutation_id, body.amount_cents)

    return app


app = build_app(environ.get("MIGRATION_LAB_API_VERSION", "both"))
