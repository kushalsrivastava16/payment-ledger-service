"""Core money-movement logic.

Every function takes an open connection, so the CALLER decides the transaction boundary.
That is what lets idempotency, the ledger write and the outbox event commit together.
"""
from uuid import UUID

from app import outbox
from app.errors import LedgerError
from app.serialization import to_json

ACCOUNT_COLUMNS = "id, owner_name, account_type, balance, created_at"


def create_account(conn, owner_name: str) -> dict:
    row = conn.execute(
        f"INSERT INTO accounts (owner_name) VALUES (%s) RETURNING {ACCOUNT_COLUMNS}",
        (owner_name,),
    ).fetchone()
    return to_json(row)


def get_account(conn, account_id: UUID) -> dict:
    row = conn.execute(
        f"SELECT {ACCOUNT_COLUMNS} FROM accounts WHERE id = %s", (account_id,)
    ).fetchone()
    if row is None:
        raise LedgerError(404, "account_not_found", f"Account {account_id} does not exist.")
    return to_json(row)


def move_money(conn, kind: str, debit_account_id: UUID, credit_account_id: UUID, amount: int) -> dict:
    """Move `amount` paise from the debit account to the credit account.

    Steps, all inside the caller's transaction:
      1. Lock both account rows (SELECT ... FOR UPDATE) in a FIXED order to avoid deadlocks.
      2. Validate business rules (account types, sufficient funds).
      3. Write the transaction, update both cached balances, write two ledger entries.
      4. Write an outbox event so webhooks fire after commit.
    Validation happens before any write, so a LedgerError never leaves partial data.
    """
    if debit_account_id == credit_account_id:
        raise LedgerError(400, "same_account", "Debit and credit accounts must be different.")

    # Why sorted? If request 1 locks A then B while request 2 locks B then A, each waits
    # for the other forever (deadlock). Locking in one global order makes that impossible.
    locked = {}
    for account_id in sorted((debit_account_id, credit_account_id)):
        row = conn.execute(
            "SELECT id, account_type, balance FROM accounts WHERE id = %s FOR UPDATE",
            (account_id,),
        ).fetchone()
        if row is None:
            raise LedgerError(404, "account_not_found", f"Account {account_id} does not exist.")
        locked[account_id] = row

    debit = locked[debit_account_id]
    credit = locked[credit_account_id]

    if kind == "TRANSFER" and "SYSTEM" in (debit["account_type"], credit["account_type"]):
        raise LedgerError(400, "invalid_account", "Transfers are only allowed between user accounts.")

    # Safe to check here: we hold the row lock, so nobody can change this balance until we commit.
    if debit["account_type"] == "USER" and debit["balance"] < amount:
        raise LedgerError(
            422,
            "insufficient_funds",
            f"Account {debit_account_id} has {debit['balance']} paise, needs {amount}.",
        )

    txn = conn.execute(
        "INSERT INTO transactions (kind, amount) VALUES (%s, %s) "
        "RETURNING id, kind, amount, status, created_at",
        (kind, amount),
    ).fetchone()

    conn.execute(
        "UPDATE accounts SET balance = balance - %s WHERE id = %s", (amount, debit_account_id)
    )
    conn.execute(
        "UPDATE accounts SET balance = balance + %s WHERE id = %s", (amount, credit_account_id)
    )
    conn.execute(
        "INSERT INTO ledger_entries (transaction_id, account_id, direction, amount) "
        "VALUES (%s, %s, 'DEBIT', %s), (%s, %s, 'CREDIT', %s)",
        (txn["id"], debit_account_id, amount, txn["id"], credit_account_id, amount),
    )

    result = {
        "transaction_id": str(txn["id"]),
        "kind": txn["kind"],
        "amount": txn["amount"],
        "status": txn["status"],
        "debit_account_id": str(debit_account_id),
        "credit_account_id": str(credit_account_id),
        "created_at": txn["created_at"].isoformat(),
    }
    outbox.add_event(conn, "transaction.completed", txn["id"], result)
    return result


def get_transaction(conn, transaction_id: UUID) -> dict:
    txn = conn.execute(
        "SELECT id, kind, amount, status, created_at FROM transactions WHERE id = %s",
        (transaction_id,),
    ).fetchone()
    if txn is None:
        raise LedgerError(404, "transaction_not_found", f"Transaction {transaction_id} does not exist.")
    entries = conn.execute(
        "SELECT id, account_id, direction, amount, created_at FROM ledger_entries "
        "WHERE transaction_id = %s ORDER BY id",
        (transaction_id,),
    ).fetchall()
    return to_json({**txn, "entries": entries})


def list_entries(conn, account_id: UUID, limit: int, before_id: int | None) -> dict:
    """Newest-first ledger history, paginated with a cursor (before_id) instead of OFFSET."""
    get_account(conn, account_id)  # 404 if the account doesn't exist
    rows = conn.execute(
        "SELECT e.id, e.transaction_id, t.kind, e.direction, e.amount, e.created_at "
        "FROM ledger_entries e JOIN transactions t ON t.id = e.transaction_id "
        "WHERE e.account_id = %s AND (%s::bigint IS NULL OR e.id < %s::bigint) "
        "ORDER BY e.id DESC LIMIT %s",
        (account_id, before_id, before_id, limit),
    ).fetchall()
    next_cursor = rows[-1]["id"] if len(rows) == limit else None
    return {"entries": to_json(rows), "next_before_id": next_cursor}
