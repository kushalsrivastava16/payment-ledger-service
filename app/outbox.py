"""Transactional outbox: write the event in the SAME transaction as the money movement."""
from uuid import UUID

from psycopg.types.json import Jsonb


def add_event(conn, event_type: str, aggregate_id: UUID, payload: dict) -> None:
    conn.execute(
        "INSERT INTO outbox_events (event_type, aggregate_id, payload) VALUES (%s, %s, %s)",
        (event_type, aggregate_id, Jsonb(payload)),
    )
