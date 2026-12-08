"""Idempotency keys: a retried request returns the original response instead of moving money twice.

The key row is inserted in the SAME database transaction as the money movement, so either both
commit or neither does. There is no window where money moved but the key wasn't saved.

What happens when two requests arrive with the same key at the same time?
  - Request 1 inserts the key row (uncommitted) and starts moving money.
  - Request 2's INSERT hits the unique primary key and Postgres makes it WAIT for request 1.
  - If request 1 commits, request 2's insert becomes a no-op and it reads the saved response.
  - If request 1 rolls back, request 2's insert succeeds and it does the work itself.
"""
import hashlib
import json
from typing import Callable

from psycopg.types.json import Jsonb

from app.db import transaction
from app.errors import LedgerError


def hash_request(path: str, payload: dict) -> str:
    """Fingerprint of the request, so the same key can't be reused for a different payment."""
    canonical = json.dumps({"path": path, "body": payload}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def run_idempotent(key: str, request_hash: str, action: Callable) -> tuple[int, dict, bool]:
    """Run `action(conn)` at most once per key. Returns (status_code, body, was_replayed)."""
    with transaction() as conn:
        inserted = conn.execute(
            "INSERT INTO idempotency_keys (key, request_hash) VALUES (%s, %s) "
            "ON CONFLICT (key) DO NOTHING RETURNING key",
            (key, request_hash),
        ).fetchone()

        if inserted is None:  # key already used: replay the stored response
            saved = conn.execute(
                "SELECT request_hash, response_code, response_body FROM idempotency_keys WHERE key = %s",
                (key,),
            ).fetchone()
            if saved["request_hash"] != request_hash:
                return 422, {
                    "error": "idempotency_key_reused",
                    "message": "This Idempotency-Key was already used with a different request.",
                }, False
            if saved["response_code"] is None:  # defensive; shouldn't happen since we save in the same txn
                return 409, {"error": "request_in_progress", "message": "Retry shortly."}, False
            return saved["response_code"], saved["response_body"], True

        try:
            # Nested transaction = SAVEPOINT. A business failure undoes only the action's writes;
            # the key row survives so the failure response is saved and replayed too.
            with conn.transaction():
                body = action(conn)
            status = 201
        except LedgerError as error:
            status, body = error.status_code, error.to_dict()

        conn.execute(
            "UPDATE idempotency_keys SET response_code = %s, response_body = %s WHERE key = %s",
            (status, Jsonb(body), key),
        )
        return status, body, False
