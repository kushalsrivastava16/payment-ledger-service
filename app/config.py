"""All settings come from environment variables so the same code runs locally, in Docker and in CI."""
import os
from uuid import UUID

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://ledger:ledger@localhost:5433/ledger")
DB_POOL_MAX_SIZE = int(os.getenv("DB_POOL_MAX_SIZE", "20"))

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
EVENTS_TOPIC = os.getenv("EVENTS_TOPIC", "payments.events")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "payments.events.dlq")

OUTBOX_BATCH_SIZE = int(os.getenv("OUTBOX_BATCH_SIZE", "100"))
OUTBOX_POLL_INTERVAL_SECONDS = float(os.getenv("OUTBOX_POLL_INTERVAL_SECONDS", "0.5"))

WEBHOOK_MAX_ATTEMPTS = int(os.getenv("WEBHOOK_MAX_ATTEMPTS", "5"))
WEBHOOK_BASE_DELAY_SECONDS = float(os.getenv("WEBHOOK_BASE_DELAY_SECONDS", "1"))
WEBHOOK_TIMEOUT_SECONDS = float(os.getenv("WEBHOOK_TIMEOUT_SECONDS", "5"))

# API keys, sent in the X-API-Key header. There are deliberately no defaults here:
# the API refuses to start without them (see app/auth.py), so a deploy can't go live open.
API_KEY = os.getenv("API_KEY", "")              # client routes: accounts, money movement
ADMIN_API_KEY = os.getenv("ADMIN_API_KEY", "")  # admin routes: webhook endpoints, reconcile

# Seeded in db/schema.sql. Represents money outside our system.
EXTERNAL_ACCOUNT_ID = UUID("00000000-0000-0000-0000-000000000001")
