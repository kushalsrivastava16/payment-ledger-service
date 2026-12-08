"""Outbox relay: moves committed events from Postgres to Kafka.

Loop: lock a batch of unpublished rows -> send to Kafka -> wait for Kafka's ack -> mark published.

Guarantee: AT-LEAST-ONCE. If we crash after Kafka acks but before marking rows published,
the same events are sent again on restart. Consumers must therefore de-duplicate by event_id
(the webhook dispatcher does).

FOR UPDATE SKIP LOCKED lets you run several relay instances: each grabs different rows.

Run:  python -m app.outbox_relay
"""
import json
import logging
import signal
import threading

from app.config import EVENTS_TOPIC, OUTBOX_BATCH_SIZE, OUTBOX_POLL_INTERVAL_SECONDS
from app.db import open_pool, transaction
from app.kafka_utils import ensure_topics, make_producer

log = logging.getLogger("outbox_relay")
stop = threading.Event()


def publish_batch(producer) -> int:
    with transaction() as conn:
        rows = conn.execute(
            "SELECT id, event_id, event_type, aggregate_id, payload, created_at "
            "FROM outbox_events WHERE published_at IS NULL "
            "ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED",
            (OUTBOX_BATCH_SIZE,),
        ).fetchall()
        if not rows:
            return 0

        delivery_errors = []

        def on_delivery(error, _message):
            if error is not None:
                delivery_errors.append(error)

        for row in rows:
            message = {
                "event_id": str(row["event_id"]),
                "event_type": row["event_type"],
                "occurred_at": row["created_at"].isoformat(),
                "data": row["payload"],
            }
            producer.produce(
                EVENTS_TOPIC,
                key=str(row["aggregate_id"]),  # same key -> same partition -> ordered per transaction
                value=json.dumps(message).encode(),
                on_delivery=on_delivery,
            )

        not_sent = producer.flush(10)
        if not_sent or delivery_errors:
            # Raising rolls back: rows stay unpublished and are retried on the next loop.
            raise RuntimeError(f"Kafka publish failed: unsent={not_sent}, errors={delivery_errors[:3]}")

        conn.execute(
            "UPDATE outbox_events SET published_at = now() WHERE id = ANY(%s)",
            ([row["id"] for row in rows],),
        )
        return len(rows)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())

    open_pool()
    ensure_topics()
    producer = make_producer()
    log.info("Outbox relay started")

    while not stop.is_set():
        try:
            published = publish_batch(producer)
            if published:
                log.info("Published %d events", published)
        except Exception:
            log.exception("Publish failed; retrying shortly")
            published = 0
            stop.wait(2)
        if published == 0:
            stop.wait(OUTBOX_POLL_INTERVAL_SECONDS)

    log.info("Outbox relay stopped")


if __name__ == "__main__":
    main()
