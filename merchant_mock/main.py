"""A fake merchant that receives our webhooks, for local demos.

- Verifies the HMAC signature (rejects forged requests with 401).
- Rejects requests older than 5 minutes (replay protection).
- Randomly fails FAIL_RATE of requests with 503 so you can watch the dispatcher retry.
- Ignores duplicate event ids (merchants must be idempotent too).
"""
import hashlib
import hmac
import json
import logging
import os
import random
import time

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

SECRET = os.getenv("WEBHOOK_SECRET", "dev-secret-123")
FAIL_RATE = float(os.getenv("FAIL_RATE", "0.3"))
MAX_AGE_SECONDS = 300

logging.basicConfig(level=logging.INFO, format="%(asctime)s merchant %(levelname)s %(message)s")
log = logging.getLogger("merchant")
app = FastAPI(title="Mock Merchant")
seen_event_ids: set[str] = set()


@app.post("/webhooks")
async def receive(request: Request):
    body = await request.body()
    timestamp = request.headers.get("X-Webhook-Timestamp", "0")
    signature = request.headers.get("X-Webhook-Signature", "")
    event_id = request.headers.get("X-Webhook-Id", "")

    expected = "sha256=" + hmac.new(SECRET.encode(), f"{timestamp}.".encode() + body, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, signature):  # constant-time compare
        log.warning("Rejected %s: bad signature", event_id)
        return JSONResponse(status_code=401, content={"error": "bad signature"})
    if not timestamp.isdigit() or abs(time.time() - int(timestamp)) > MAX_AGE_SECONDS:
        log.warning("Rejected %s: stale timestamp", event_id)
        return JSONResponse(status_code=401, content={"error": "stale timestamp"})

    if random.random() < FAIL_RATE:
        log.info("Simulating outage for %s (503)", event_id)
        return JSONResponse(status_code=503, content={"error": "simulated outage"})

    if event_id in seen_event_ids:
        log.info("Duplicate %s ignored", event_id)
        return {"status": "duplicate"}
    seen_event_ids.add(event_id)

    event = json.loads(body)
    data = event["data"]
    log.info("Received %s: %s of %s paise (txn %s)", event["event_type"], data["kind"], data["amount"], data["transaction_id"])
    return {"status": "ok"}
