"""Shared Kafka helpers (Redpanda speaks the Kafka protocol, so the same client works)."""
import logging

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from app.config import DLQ_TOPIC, EVENTS_TOPIC, KAFKA_BOOTSTRAP

log = logging.getLogger(__name__)


def make_producer() -> Producer:
    # enable.idempotence: the broker drops duplicate sends caused by producer-side retries.
    return Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "enable.idempotence": True})


def ensure_topics() -> None:
    """Create our topics if they don't exist yet (safe to call from several processes)."""
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    existing = admin.list_topics(timeout=10).topics
    missing = [
        NewTopic(topic, num_partitions=3, replication_factor=1)
        for topic in (EVENTS_TOPIC, DLQ_TOPIC)
        if topic not in existing
    ]
    if not missing:
        return
    for topic, future in admin.create_topics(missing).items():
        try:
            future.result()
            log.info("Created topic %s", topic)
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
