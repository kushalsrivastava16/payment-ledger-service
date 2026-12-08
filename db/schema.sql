-- Payment & Ledger Service schema (PostgreSQL 16)
-- All money is stored as BIGINT in paise (1 INR = 100 paise). Never use floats for money.

-- Accounts hold a cached balance for fast reads and locking.
-- The ledger_entries table is the source of truth; reconciliation proves they agree.
CREATE TABLE accounts (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_name    TEXT NOT NULL,
    account_type  TEXT NOT NULL DEFAULT 'USER' CHECK (account_type IN ('USER', 'SYSTEM')),
    balance       BIGINT NOT NULL DEFAULT 0,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Defense in depth: even if application code has a bug, Postgres refuses
    -- to let a user account go negative. SYSTEM accounts may go negative.
    CONSTRAINT user_balance_non_negative CHECK (account_type = 'SYSTEM' OR balance >= 0)
);

-- One row per business operation (deposit, withdrawal, transfer).
CREATE TABLE transactions (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    kind        TEXT NOT NULL CHECK (kind IN ('DEPOSIT', 'WITHDRAWAL', 'TRANSFER')),
    amount      BIGINT NOT NULL CHECK (amount > 0),
    status      TEXT NOT NULL DEFAULT 'COMPLETED',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Double-entry ledger: every transaction writes one DEBIT and one CREDIT of equal amount.
-- Convention (wallet perspective): CREDIT increases an account's balance, DEBIT decreases it.
-- Rows are append-only: never UPDATE or DELETE them. Corrections are new transactions.
CREATE TABLE ledger_entries (
    id              BIGSERIAL PRIMARY KEY,
    transaction_id  UUID NOT NULL REFERENCES transactions(id),
    account_id      UUID NOT NULL REFERENCES accounts(id),
    direction       TEXT NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
    amount          BIGINT NOT NULL CHECK (amount > 0),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_ledger_entries_account ON ledger_entries (account_id, id);
CREATE INDEX idx_ledger_entries_transaction ON ledger_entries (transaction_id);

-- Stores the first response for each Idempotency-Key so retries get the same answer
-- instead of moving money twice. Written in the SAME DB transaction as the money movement.
CREATE TABLE idempotency_keys (
    key            TEXT PRIMARY KEY,
    request_hash   TEXT NOT NULL,
    response_code  INT,
    response_body  JSONB,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Transactional outbox: events are written in the same DB transaction as the money movement,
-- then a separate relay process publishes them to Kafka. No event is lost if the API crashes.
CREATE TABLE outbox_events (
    id            BIGSERIAL PRIMARY KEY,
    event_id      UUID NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    event_type    TEXT NOT NULL,
    aggregate_id  UUID NOT NULL,
    payload       JSONB NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ
);
-- Partial index: the relay only ever scans unpublished events, so keep that lookup tiny.
CREATE INDEX idx_outbox_unpublished ON outbox_events (id) WHERE published_at IS NULL;

-- Merchants register URLs that receive signed event notifications.
CREATE TABLE webhook_endpoints (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    url         TEXT NOT NULL,
    secret      TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per (event, endpoint). The primary key lets the dispatcher skip events it already
-- delivered, because Kafka delivery from the outbox relay is at-least-once.
CREATE TABLE webhook_deliveries (
    event_id     UUID NOT NULL,
    endpoint_id  UUID NOT NULL REFERENCES webhook_endpoints(id),
    status       TEXT NOT NULL CHECK (status IN ('DELIVERED', 'FAILED')),
    attempts     INT NOT NULL,
    last_error   TEXT,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, endpoint_id)
);

-- History of reconciliation checks.
CREATE TABLE reconciliation_runs (
    id                       BIGSERIAL PRIMARY KEY,
    run_at                   TIMESTAMPTZ NOT NULL DEFAULT now(),
    accounts_checked         INT NOT NULL,
    mismatched_accounts      INT NOT NULL,
    unbalanced_transactions  INT NOT NULL,
    total_balance            BIGINT NOT NULL,
    passed                   BOOLEAN NOT NULL
);

-- The outside world. Deposits come FROM this account and withdrawals go TO it,
-- so its balance goes negative as real money enters the system.
-- The sum of ALL account balances must therefore always be exactly 0.
INSERT INTO accounts (id, owner_name, account_type)
VALUES ('00000000-0000-0000-0000-000000000001', 'EXTERNAL_FUNDING', 'SYSTEM');
