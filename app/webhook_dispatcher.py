"""Webhook dispatcher: consumes payment events from Kafka and POSTs them to merchant endpoints.

Per event, per endpoint:
  1. Skip if already DELIVERED (de-duplication, because the outbox relay is at-least-once).
  2. Sign the body with HMAC-SHA256 so the merchant can verify it really came from us.
  3. Retry failures with exponential backoff + jitter (1s, 2s, 4s, 8s ...).
  4. After the last attempt, record FAILED and publish the event to a dead-letter topic.
The Kafka offset is committed only AFTER the event is handled, so a crash means a re-delivery,
never a lost event.

Run:  python -m app.webhook_dispatcher
"""
import hashlib
import hmac
import json
import logging
import random
import signal
import threading
import time

import httpx
from confluent_kafka import Consumer, TopicPartition

from app.config import (
    DLQ_TOPIC,
    EVENTS_TOPIC,
    KAFKA_BOOTSTRAP,
    WEBHOOK_BASE_DELAY_SECONDS,
    WEBHOOK_MAX_ATTEMPTS,
    WEBHOOK_TIMEOUT_SECONDS,
)
from app.db import open_pool, transaction
from app.kafka_utils import ensure_topics, make_producer
from app.webhooks import list_endpoints

log = logging.getLogger("webhook_dispatcher")
stop = threading.Event()


def sign(secret: str, timestamp: str, body: bytes) -> str:
    # Including the timestamp lets merchants reject old, replayed requests.
    digest = hmac.new(secret.encode(), f"{timestamp}.".encode() + body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def already_delivered(event_id: str, endpoint_id: str) -> bool:
    with transaction() as conn:
        row = conn.execute(
            "SELECT 1 FROM webhook_deliveries WHERE event_id = %s AND endpoint_id = %s AND status = 'DELIVERED'",
            (event_id, endpoint_id),
        ).fetchone()
    return row is not None


def record_delivery(event_id: str, endpoint_id: str, delivered: bool, attempts: int, last_error: str | None) -> None:
    with transaction() as conn:
        conn.execute(
            "INSERT INTO webhook_deliveries (event_id, endpoint_id, status, attempts, last_error) "
            "VALUES (%s, %s, %s, %s, %s) "
            "ON CONFLICT (event_id, endpoint_id) DO UPDATE SET "
            "status = EXCLUDED.status, attempts = webhook_deliveries.attempts + EXCLUDED.attempts, "
            "last_error = EXCLUDED.last_error, updated_at = now()",
            (event_id, endpoint_id, "DELIVERED" if delivered else "FAILED", attempts, last_error),
        )


def deliver_with_retries(http: httpx.Client, endpoint: dict, event: dict) -> tuple[bool, int, str | None]:
    body = json.dumps(event, separators=(",", ":")).encode()
    last_error = None
    for attempt in range(1, WEBHOOK_MAX_ATTEMPTS + 1):
        timestamp = str(int(time.time()))
        headers = {
            "Content-Type": "application/json",
            "X-Webhook-Id": event["event_id"],
            "X-Webhook-Timestamp": timestamp,
            "X-Webhook-Signature": sign(endpoint["secret"], timestamp, body),
        }
        try:
            response = http.post(endpoint["url"], content=body, headers=headers)
            if 200 <= response.status_code < 300:
                return True, attempt, None
            last_error = f"HTTP {response.status_code}"
        except httpx.HTTPError as error:
            last_error = f"{type(error).__name__}: {error}"

        log.warning("Attempt %d/%d to %s failed: %s", attempt, WEBHOOK_MAX_ATTEMPTS, endpoint["url"], last_error)
        if attempt < WEBHOOK_MAX_ATTEMPTS:
            # Exponential backoff with jitter: spreads retries out so a recovering
            # merchant isn't hit by every retry at the same instant.
            delay = WEBHOOK_BASE_DELAY_SECONDS * 2 ** (attempt - 1) + random.uniform(0, WEBHOOK_BASE_DELAY_SECONDS)
            if stop.wait(delay):
                # Shutting down: abort without recording a failure, so the offset isn't
                # committed and the event is retried after restart (not sent to the DLQ).
                raise InterruptedError("Shutdown during webhook retries")
    return False, WEBHOOK_MAX_ATTEMPTS, last_error


def handle_event(event: dict, http: httpx.Client, dlq_producer) -> None:
    with transaction() as conn:
        endpoints = list_endpoints(conn)

    for endpoint in endpoints:
        if already_delivered(event["event_id"], endpoint["id"]):
            log.info("Skipping duplicate event %s for endpoint %s", event["event_id"], endpoint["id"])
            continue

        delivered, attempts, last_error = deliver_with_retries(http, endpoint, event)
        record_delivery(event["event_id"], endpoint["id"], delivered, attempts, last_error)

        if delivered:
            log.info("Delivered %s to %s (attempts=%d)", event["event_id"], endpoint["url"], attempts)
        else:
            log.error("Giving up on %s for %s; sending to DLQ", event["event_id"], endpoint["url"])
            dead_letter = {"event": event, "endpoint_id": endpoint["id"], "error": last_error}
            dlq_producer.produce(DLQ_TOPIC, key=event["event_id"], value=json.dumps(dead_letter).encode())
            dlq_producer.flush(10)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())

    open_pool()
    ensure_topics()
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "webhook-dispatcher",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,  # we commit manually, after the work is done
    })
    consumer.subscribe([EVENTS_TOPIC])
    dlq_producer = make_producer()
    http = httpx.Client(timeout=WEBHOOK_TIMEOUT_SECONDS)
    log.info("Webhook dispatcher started")

    try:
        while not stop.is_set():
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                log.error("Kafka error: %s", message.error())
                continue
            try:
                handle_event(json.loads(message.value()), http, dlq_producer)
            except Exception:
                # Don't commit, and rewind to this message. Otherwise committing a LATER
                # message would silently mark this one as done too.
                log.exception("Failed to handle event; will retry it")
                consumer.seek(TopicPartition(message.topic(), message.partition(), message.offset()))
                stop.wait(2)
                continue
            consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()
        http.close()
        log.info("Webhook dispatcher stopped")


if __name__ == "__main__":
    main()
