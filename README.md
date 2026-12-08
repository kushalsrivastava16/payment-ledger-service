# Payment & Ledger Service

A wallet and payments backend built the way real payment systems are built: a **double-entry ledger**, **idempotent APIs**, **row-level locking** for concurrency safety, a **transactional outbox** feeding **Kafka**, **signed webhooks** with retries and a dead-letter queue, and a **reconciliation job** that proves the books balance.

Stack: Python 3.12 · FastAPI · PostgreSQL 16 · Redpanda (Kafka API) · Docker Compose · pytest · Locust · GitHub Actions

```mermaid
flowchart LR
    Client -->|"POST /transfers + Idempotency-Key"| API[FastAPI API]
    API -->|"one DB transaction: idempotency key, ledger entries, balances, outbox event"| PG[(PostgreSQL)]
    Relay[Outbox Relay] -->|"poll unpublished events"| PG
    Relay -->|publish| K[[Kafka topic: payments.events]]
    K --> Disp[Webhook Dispatcher]
    Disp -->|"HMAC-signed POST, retries with backoff"| M[Merchant endpoint]
    Disp -->|"after max retries"| DLQ[[payments.events.dlq]]
    Recon[Reconciliation job] -->|"verify invariants"| PG
```

## What it guarantees

| Guarantee | How |
|---|---|
| Money is never created or destroyed | Double-entry ledger: every transaction writes equal DEBIT and CREDIT entries; the sum of all balances is always 0 |
| A retried request never pays twice | `Idempotency-Key` stored in the **same DB transaction** as the payment |
| Concurrent payments never overdraw | `SELECT ... FOR UPDATE` row locks + a Postgres `CHECK` constraint as a second line of defence |
| No deadlocks on A→B and B→A at once | Accounts are always locked in a fixed (sorted) order |
| Events are never lost | Transactional outbox: the event is committed with the payment, then relayed to Kafka |
| Webhooks are authentic and reliable | HMAC-SHA256 signatures, exponential backoff with jitter, dead-letter topic, de-duplication |
| The books can be proven correct | Reconciliation compares cached balances with the ledger on one consistent snapshot |

## Quick start

You need **Docker Desktop** (on Windows, with the WSL 2 backend) and about 4 GB of free RAM.

```bash
docker compose up --build
```

First start takes a few minutes while images download. When it settles:

| What | URL |
|---|---|
| API + interactive Swagger docs | http://localhost:8000/docs |
| Kafka topics browser (Redpanda Console) | http://localhost:8080 |
| Mock merchant (receives webhooks) | http://localhost:9000 |
| Postgres (for any SQL client) | `localhost:5433`, user/password/db: `ledger` |

## Try it

Every route except `/health` needs an API key in the `X-API-Key` header:

| Key | Default locally | Used for |
|---|---|---|
| `API_KEY` | `dev-api-key` | Accounts, deposits, withdrawals, transfers |
| `ADMIN_API_KEY` | `dev-admin-key` | `POST /webhook-endpoints`, `POST /admin/reconcile` (also works on client routes) |

Those defaults apply only when there is no `.env` file. To use your own values, copy `.env.example` to `.env` and edit it.

The easiest way, especially on Windows, is the Swagger UI at http://localhost:8000/docs: click **Authorize**, paste a key, then use each endpoint's **Try it out** button (it has a field for the `Idempotency-Key` header).

The same flow with `curl` (Git Bash, WSL, macOS or Linux):

```bash
KEY="X-API-Key: dev-api-key"
ADMIN="X-API-Key: dev-admin-key"

# 1. Register the mock merchant to receive webhooks (admin key; secret must match MERCHANT_WEBHOOK_SECRET)
curl -s -X POST localhost:8000/webhook-endpoints -H "$ADMIN" -H "Content-Type: application/json" \
  -d '{"url": "http://merchant-mock:9000/webhooks", "secret": "dev-secret-123"}'

# 2. Create two accounts (copy the "id" values from the responses)
curl -s -X POST localhost:8000/accounts -H "$KEY" -H "Content-Type: application/json" -d '{"owner_name": "Asha"}'
curl -s -X POST localhost:8000/accounts -H "$KEY" -H "Content-Type: application/json" -d '{"owner_name": "Ravi"}'

ASHA=<asha-id>
RAVI=<ravi-id>

# 3. Deposit 500 INR (= 50000 paise) into Asha's account
curl -s -X POST localhost:8000/deposits -H "$KEY" -H "Content-Type: application/json" \
  -H "Idempotency-Key: dep-001" -d "{\"account_id\": \"$ASHA\", \"amount\": 50000}"

# 4. Transfer 120 INR to Ravi
curl -s -X POST localhost:8000/transfers -H "$KEY" -H "Content-Type: application/json" \
  -H "Idempotency-Key: tr-001" \
  -d "{\"from_account_id\": \"$ASHA\", \"to_account_id\": \"$RAVI\", \"amount\": 12000}"

# 5. Send the exact same request again: same response, header Idempotent-Replayed: true, no second transfer
curl -si -X POST localhost:8000/transfers -H "$KEY" -H "Content-Type: application/json" \
  -H "Idempotency-Key: tr-001" \
  -d "{\"from_account_id\": \"$ASHA\", \"to_account_id\": \"$RAVI\", \"amount\": 12000}"

# 6. Check balances and the ledger
curl -s -H "$KEY" localhost:8000/accounts/$ASHA
curl -s -H "$KEY" localhost:8000/accounts/$ASHA/entries

# 7. Prove the books balance (admin key)
curl -s -X POST -H "$ADMIN" localhost:8000/admin/reconcile
```

**Watch webhooks being delivered and retried** (the mock merchant fails 30% of requests on purpose):

```bash
docker compose logs -f webhook-dispatcher merchant-mock
```

Then open http://localhost:8080 to see the events in the `payments.events` topic.

## Run the tests

Tests run against the real Postgres in Docker, with no mocks, because locking and constraints only exist in a real database.

```bash
docker compose up -d postgres
docker compose run --rm api pytest -v
```

The concurrency tests are the important ones. They prove that 30 simultaneous transfers can't overdraw an account, that opposite-direction transfers don't deadlock, and that 10 simultaneous copies of one request move money exactly once.

## Load test

```bash
docker compose up -d
docker compose --profile loadtest up locust
```

Open http://localhost:8089, start with something like 50 users and a spawn rate of 10, and let it run for a few minutes. Then check that nothing broke under load:

```bash
docker compose exec api python -m app.reconcile
```

Note your requests/sec and p95 latency from Locust. Those are your real numbers for the resume.

## Deploy to a server

This setup is for a **public demo**, not for real money. The API key identifies the calling app, not a person, so anyone holding `API_KEY` can move money between any accounts.

You need a Linux server with about 4 GB RAM and 2 vCPUs, plus a domain whose DNS A record points at it. On the server:

```bash
curl -fsSL https://get.docker.com | sh
git clone <your-repo-url> payment-ledger-service && cd payment-ledger-service
cp .env.example .env && nano .env          # real random values for every line, and your DOMAIN
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
```

What [`docker-compose.prod.yml`](docker-compose.prod.yml) changes:

- Compose **refuses to start** if any secret is missing from `.env`, so the dev defaults never reach a server. The API also refuses to start without both keys.
- **Only [Caddy](deploy/Caddyfile) is public** (ports 80/443). It gets an HTTPS certificate for `DOMAIN` automatically and forwards to the API. Postgres, Kafka, the console and the mock merchant have no public port.
- Every long-running service has `restart: unless-stopped`.

Then, on the server's firewall, allow only ports 22, 80 and 443. Register the mock merchant with the admin key and your `MERCHANT_WEBHOOK_SECRET`, as in step 1 of **Try it**.

## Reset everything

```bash
docker compose down -v
```

## Project layout

```
app/
  main.py                 HTTP routes (thin)
  auth.py                 X-API-Key checks (client key and admin key)
  ledger.py               Core money movement: locking, double-entry, validation
  idempotency.py          Idempotency-Key handling
  outbox.py               Writes events in the payment's transaction
  outbox_relay.py         Worker: Postgres outbox -> Kafka
  webhook_dispatcher.py   Worker: Kafka -> signed HTTP webhooks, retries, DLQ
  reconcile.py            Proves the books balance (API endpoint + CLI)
  db.py, config.py, ...   Plumbing
db/schema.sql             Tables, constraints, indexes (read the comments)
merchant_mock/            Fake merchant that verifies signatures and fails randomly
tests/                    API tests + concurrency tests
loadtest/locustfile.py    Load test with shared accounts for real contention
docker-compose.prod.yml   Production overrides: required secrets, no public ports except Caddy
deploy/Caddyfile          HTTPS reverse proxy config
.env.example              Template for secrets (copy to .env, never commit .env)
docs/DESIGN.md            Design decisions, trade-offs, interview Q&A, exercises
```

Read [`docs/DESIGN.md`](docs/DESIGN.md) next. It explains every design decision and the trade-offs behind it.
