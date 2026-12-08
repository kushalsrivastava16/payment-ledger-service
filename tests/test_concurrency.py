"""The interesting tests: many threads hitting the same accounts at the same time.

These call the service layer directly from a thread pool. Each thread gets its own
database connection, so this exercises real Postgres row locking.
"""
import uuid
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest

from app import ledger
from app.config import EXTERNAL_ACCOUNT_ID
from app.db import transaction
from app.idempotency import hash_request, run_idempotent


def make_account(initial_balance: int = 0) -> uuid.UUID:
    with transaction() as conn:
        account_id = uuid.UUID(ledger.create_account(conn, "concurrency-test")["id"])
    if initial_balance:
        with transaction() as conn:
            ledger.move_money(conn, "DEPOSIT", EXTERNAL_ACCOUNT_ID, account_id, initial_balance)
    return account_id


def transfer(source: uuid.UUID, target: uuid.UUID, amount: int, key: str | None = None) -> int:
    key = key or str(uuid.uuid4())
    payload = {"from_account_id": str(source), "to_account_id": str(target), "amount": amount}
    status, _body, _replayed = run_idempotent(
        key,
        hash_request("/transfers", payload),
        lambda conn: ledger.move_money(conn, "TRANSFER", source, target, amount),
    )
    return status


def balance_of(account_id: uuid.UUID) -> int:
    with transaction() as conn:
        return conn.execute("SELECT balance FROM accounts WHERE id = %s", (account_id,)).fetchone()["balance"]


def entry_count(account_id: uuid.UUID) -> int:
    with transaction() as conn:
        return conn.execute(
            "SELECT COUNT(*) AS n FROM ledger_entries WHERE account_id = %s", (account_id,)
        ).fetchone()["n"]


def test_concurrent_transfers_never_overdraw():
    """30 simultaneous transfers of 100 from an account holding 1,000: exactly 10 may succeed."""
    source, target = make_account(1_000), make_account()

    with ThreadPoolExecutor(max_workers=30) as executor:
        statuses = list(executor.map(lambda _: transfer(source, target, 100), range(30)))

    assert statuses.count(201) == 10
    assert statuses.count(422) == 20
    assert balance_of(source) == 0
    assert balance_of(target) == 1_000


def test_opposite_direction_transfers_do_not_deadlock():
    """A->B and B->A at the same time is the classic deadlock. Ordered locking prevents it."""
    a, b = make_account(10_000), make_account(10_000)
    jobs = [(a, b) if i % 2 == 0 else (b, a) for i in range(40)]

    with ThreadPoolExecutor(max_workers=20) as executor:
        statuses = list(executor.map(lambda pair: transfer(pair[0], pair[1], 10), jobs))

    assert all(status == 201 for status in statuses)
    assert balance_of(a) == balance_of(b) == 10_000  # 20 transfers each way cancel out


def test_concurrent_retries_with_same_key_execute_once():
    """10 simultaneous copies of the same request (same key) must move money exactly once."""
    source, target = make_account(1_000), make_account()
    key = str(uuid.uuid4())

    with ThreadPoolExecutor(max_workers=10) as executor:
        statuses = list(executor.map(lambda _: transfer(source, target, 100, key=key), range(10)))

    assert all(status == 201 for status in statuses)
    assert balance_of(source) == 900
    assert entry_count(target) == 1


def test_database_constraint_blocks_negative_user_balance():
    """Even a buggy direct UPDATE can't push a user account below zero."""
    account = make_account()
    with pytest.raises(psycopg.errors.CheckViolation):
        with transaction() as conn:
            conn.execute("UPDATE accounts SET balance = -1 WHERE id = %s", (account,))
