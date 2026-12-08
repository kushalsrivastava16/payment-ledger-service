"""Webhook endpoint registration (the dispatcher that sends them lives in webhook_dispatcher.py)."""
import secrets

from app.serialization import to_json


def create_endpoint(conn, url: str, secret: str | None) -> dict:
    secret = secret or secrets.token_hex(16)
    row = conn.execute(
        "INSERT INTO webhook_endpoints (url, secret) VALUES (%s, %s) RETURNING id, url, secret, created_at",
        (url, secret),
    ).fetchone()
    return to_json(row)


def list_endpoints(conn) -> list[dict]:
    rows = conn.execute("SELECT id, url, secret FROM webhook_endpoints ORDER BY created_at").fetchall()
    return to_json(rows)
