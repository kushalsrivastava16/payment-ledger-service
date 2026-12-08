"""HTTP API. Routes stay thin: validate input, open a transaction, call ledger functions.

Open http://localhost:8000/docs for interactive Swagger UI.
"""
from contextlib import asynccontextmanager
from typing import Annotated, Callable
from uuid import UUID

from fastapi import Depends, FastAPI, Header, Query, Request
from fastapi.responses import JSONResponse

from app import ledger, webhooks
from app.auth import check_keys_configured, require_admin_key, require_client_key
from app.config import EXTERNAL_ACCOUNT_ID
from app.db import close_pool, open_pool, transaction
from app.errors import LedgerError
from app.idempotency import hash_request, run_idempotent
from app.reconcile import run_reconciliation
from app.schemas import (
    CreateAccountRequest,
    DepositRequest,
    TransferRequest,
    WebhookEndpointRequest,
    WithdrawalRequest,
)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    check_keys_configured()
    open_pool()
    yield
    close_pool()


app = FastAPI(
    title="Payment & Ledger Service",
    description="Double-entry ledger with idempotent payments, transactional outbox and signed webhooks.",
    version="1.0.0",
    lifespan=lifespan,
)

IdempotencyKey = Annotated[
    str,
    Header(
        alias="Idempotency-Key",
        min_length=1,
        max_length=255,
        description="Unique per payment attempt (e.g. a UUID). Reuse it when retrying.",
    ),
]

# Every route except /health needs a key (see app/auth.py).
CLIENT = [Depends(require_client_key)]
ADMIN = [Depends(require_admin_key)]


@app.exception_handler(LedgerError)
async def ledger_error_handler(_request: Request, error: LedgerError) -> JSONResponse:
    return JSONResponse(status_code=error.status_code, content=error.to_dict())


def idempotent_response(key: str, path: str, payload: dict, action: Callable) -> JSONResponse:
    status, body, replayed = run_idempotent(key, hash_request(path, payload), action)
    headers = {"Idempotent-Replayed": "true"} if replayed else {}
    return JSONResponse(status_code=status, content=body, headers=headers)


@app.get("/health")
def health():
    with transaction() as conn:
        conn.execute("SELECT 1")
    return {"status": "ok"}


# ---------- Accounts ----------

@app.post("/accounts", status_code=201, dependencies=CLIENT)
def create_account(request: CreateAccountRequest):
    with transaction() as conn:
        return ledger.create_account(conn, request.owner_name)


@app.get("/accounts/{account_id}", dependencies=CLIENT)
def get_account(account_id: UUID):
    with transaction() as conn:
        return ledger.get_account(conn, account_id)


@app.get("/accounts/{account_id}/entries", dependencies=CLIENT)
def list_entries(
    account_id: UUID,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    before_id: Annotated[int | None, Query(description="Cursor from next_before_id")] = None,
):
    with transaction() as conn:
        return ledger.list_entries(conn, account_id, limit, before_id)


# ---------- Money movement (all idempotent) ----------

@app.post("/deposits", status_code=201, dependencies=CLIENT)
def deposit(request: DepositRequest, idempotency_key: IdempotencyKey):
    return idempotent_response(
        idempotency_key,
        "/deposits",
        request.model_dump(mode="json"),
        lambda conn: ledger.move_money(conn, "DEPOSIT", EXTERNAL_ACCOUNT_ID, request.account_id, request.amount),
    )


@app.post("/withdrawals", status_code=201, dependencies=CLIENT)
def withdraw(request: WithdrawalRequest, idempotency_key: IdempotencyKey):
    return idempotent_response(
        idempotency_key,
        "/withdrawals",
        request.model_dump(mode="json"),
        lambda conn: ledger.move_money(conn, "WITHDRAWAL", request.account_id, EXTERNAL_ACCOUNT_ID, request.amount),
    )


@app.post("/transfers", status_code=201, dependencies=CLIENT)
def transfer(request: TransferRequest, idempotency_key: IdempotencyKey):
    return idempotent_response(
        idempotency_key,
        "/transfers",
        request.model_dump(mode="json"),
        lambda conn: ledger.move_money(
            conn, "TRANSFER", request.from_account_id, request.to_account_id, request.amount
        ),
    )


@app.get("/transactions/{transaction_id}", dependencies=CLIENT)
def get_transaction(transaction_id: UUID):
    with transaction() as conn:
        return ledger.get_transaction(conn, transaction_id)


# ---------- Webhooks & admin ----------

@app.post("/webhook-endpoints", status_code=201, dependencies=ADMIN)
def create_webhook_endpoint(request: WebhookEndpointRequest):
    with transaction() as conn:
        return webhooks.create_endpoint(conn, request.url, request.secret)


@app.post("/admin/reconcile", dependencies=ADMIN)
def reconcile():
    return run_reconciliation()
