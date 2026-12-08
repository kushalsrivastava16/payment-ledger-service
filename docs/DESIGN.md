# Design Notes

This document is for learning and for interviews. Every decision below is something an interviewer can ask "why?" about, so each one comes with the reasoning and the trade-off.

## How to study this repo

Read the files in this order. Each one builds on the previous.

1. `db/schema.sql`: the data model. The comments explain every constraint.
2. `app/ledger.py` → `move_money()`: the heart of the system. Trace one transfer line by line.
3. `app/idempotency.py`: how retries are made safe.
4. `tests/test_concurrency.py`: the proof that the locking works. Try breaking it (see Exercises).
5. `app/outbox.py` and `app/outbox_relay.py`: how events leave the database safely.
6. `app/webhook_dispatcher.py` and `merchant_mock/main.py`: both sides of a webhook.
7. `app/reconcile.py`: how you prove the books are correct.

## The transfer flow, step by step

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant P as PostgreSQL
    participant R as Outbox Relay
    participant K as Kafka
    participant D as Dispatcher
    participant M as Merchant

    C->>A: POST /transfers (Idempotency-Key: k1)
    A->>P: BEGIN
    A->>P: INSERT idempotency key k1 (waits here if a duplicate is in flight)
    A->>P: SELECT ... FOR UPDATE both accounts, in sorted order
    A->>P: check balance, INSERT transaction, UPDATE 2 balances, INSERT 2 ledger entries
    A->>P: INSERT outbox event
    A->>P: UPDATE idempotency key with the response
    A->>P: COMMIT (all of the above, or none of it)
    A-->>C: 201 Created
    R->>P: SELECT unpublished events FOR UPDATE SKIP LOCKED
    R->>K: produce, wait for ack
    R->>P: mark published
    K->>D: consume event
    D->>M: POST signed webhook (retry with backoff on failure)
    D->>K: commit offset
```

## Key decisions

### 1. Money is an integer number of paise
Floats can't represent most decimal fractions exactly (`0.1 + 0.2 != 0.3`). Rounding errors in money are bugs, so amounts are `BIGINT` paise everywhere. Formatting as rupees is a display concern.

### 2. Double-entry ledger + a cached balance
Every transaction writes a DEBIT on one account and a CREDIT of the same amount on another. The ledger is **append-only**: mistakes are corrected by new transactions (reversals), never by editing history, which gives you a complete audit trail.

Recomputing a balance by summing all entries is slow for busy accounts, so `accounts.balance` caches it. That creates two copies of the truth, and the **reconciliation job** exists to prove they agree.

Deposits and withdrawals move money against the `EXTERNAL_FUNDING` system account. That keeps every transaction balanced and gives a powerful invariant: **the sum of all balances is always 0**.

Simplification to mention in interviews: real accounting treats wallet balances as liabilities, so "debit" and "credit" signs depend on account type. This project uses a simpler wallet-perspective rule (CREDIT increases, DEBIT decreases).

### 3. Pessimistic locking with a fixed lock order
`SELECT ... FOR UPDATE` locks the two account rows until commit, so the balance check and the update can't be interleaved with another transfer. Without the lock, two transfers could both read "balance = 100", both pass the check, and overdraw the account (a race condition called a *lost update*).

Locks are always taken in sorted-id order. If request 1 locked A then B while request 2 locked B then A, each would wait for the other forever. One global order makes that cycle impossible.

**Alternative: optimistic locking.** Add a `version` column, do `UPDATE ... WHERE id = ? AND version = ?`, and retry if zero rows changed. It avoids holding locks, but under heavy contention on the same account most attempts fail and retry. For money movement on hot accounts, pessimistic locking is the common choice.

**Defence in depth:** the `CHECK (account_type = 'SYSTEM' OR balance >= 0)` constraint means even a bug in Python can't make a user balance negative.

### 4. Idempotency keys live in Postgres, in the same transaction
Networks fail after the server has done the work but before the client sees the response. The client must retry, and a retry must not pay twice.

The key row is inserted in the same transaction as the payment, so they commit or roll back together. Storing keys in Redis instead would be faster, but then "payment committed" and "key saved" are two separate writes, and a crash between them breaks the guarantee.

Concurrent duplicates are handled by Postgres itself: the second `INSERT` on the same primary key waits for the first transaction to finish, then sees the stored response.

The request is hashed, so reusing a key with a **different** body is rejected (422). Business failures like insufficient funds are stored and replayed too, so a retry always gets the same answer.

Not implemented: expiring old keys (real systems keep them about 24 hours to 30 days). That's an exercise below.

### 5. Transactional outbox
The naive approach is "commit the payment, then publish to Kafka". If the process crashes between those two steps, the payment happened but nobody is ever notified. Publishing first is worse: the event announces a payment that might then roll back.

The outbox solves this. The event is written to a table **in the payment's transaction**, and a separate relay publishes committed events. This is how you get reliable messaging without distributed transactions (two-phase commit).

Delivery is **at-least-once**: if the relay crashes after Kafka acknowledges but before marking rows as published, those events are sent again. So every consumer must de-duplicate by `event_id`.

`FOR UPDATE SKIP LOCKED` lets several relay instances run in parallel without double-processing the same rows.

### 6. Webhooks: signed, retried, de-duplicated
- **HMAC-SHA256 signature** over `timestamp.body` with a per-merchant secret. The merchant recomputes it to prove the request came from us and wasn't modified.
- The **timestamp** lets merchants reject replayed old requests.
- **Exponential backoff with jitter** (1s, 2s, 4s, 8s plus randomness) avoids hammering a struggling merchant, and stops all retries landing at the same moment.
- After max attempts, the event goes to a **dead-letter topic** so it can be inspected and replayed later instead of being lost.
- The Kafka offset is committed **only after** handling, so a crash causes a re-delivery, never a lost event.

### 7. Reconciliation on one snapshot
It checks three invariants: each cached balance equals its ledger sum, each transaction's debits equal its credits, and all balances sum to 0. It runs at `REPEATABLE READ` so all queries see one consistent snapshot while transfers keep running; otherwise a transfer committing between two queries could look like a mismatch.

## Known limitations and how to scale

Being able to name these is what makes the project credible in an interview.

| Limitation | Why it matters | How you would fix it |
|---|---|---|
| **Hot system account**: every deposit and withdrawal locks `EXTERNAL_FUNDING` | All deposits are serialized on one row, which caps throughput | Split it into N sub-accounts and pick one at random, or stop caching its balance and derive it from the ledger |
| Relay holds a DB transaction open while waiting for Kafka | Long transactions hold locks and delay vacuum | Mark rows as "in-flight" with a short claim timeout, publish outside the transaction, then mark published |
| Dispatcher sleeps between retries | One slow merchant blocks the consumer for every other event | Retry topics with delays (e.g. `retry-5s`, `retry-1m`) or a scheduled-retry table |
| Single currency | Real wallets are multi-currency | Add a currency column; only allow same-currency transfers; FX becomes a transfer through an FX account |
| Only app-level authentication (one shared `API_KEY` plus an `ADMIN_API_KEY`) | Whoever holds the client key can move anyone's money | Per-user login (OAuth2/JWT), a check that the caller owns `from_account_id`, and per-client keys stored hashed so they can be rotated and revoked |
| Webhook secrets stored in plain text | A DB leak exposes them | Encrypt at rest with a key from a secrets manager |
| Idempotency keys never expire | The table grows forever | Add an expiry and a cleanup job |
| One Postgres instance | Single point of failure and a write ceiling | Replicas for reads; at very large scale, shard by account id (cross-shard transfers then need sagas) |

## Interview questions you should be able to answer

**Why not just check the balance, then update it?**
Two requests can both read the old balance before either writes. The check and the write must happen under a lock (or as one atomic conditional update).

**What is an idempotency key and where do you store it?**
A client-generated unique id per logical operation. Store it atomically with the operation (here, the same Postgres transaction) and return the saved response on retries.

**How do you publish an event reliably after a DB write?**
Transactional outbox plus a relay. Accept at-least-once delivery and make consumers idempotent.

**Exactly-once delivery: is it possible?**
Not end-to-end across a network. You get at-least-once delivery plus idempotent processing, which together give *effectively once* processing.

**How would you prevent deadlocks?**
Always acquire locks in a consistent global order, keep transactions short, and have a retry on deadlock errors as a safety net.

**How would you scale this to 10,000 transfers per second?**
Remove hot rows (shard the system account), partition data by account id, use read replicas for balance reads, batch the outbox relay, and run multiple relay and dispatcher instances (Kafka partitions give parallelism with per-key ordering).

**How do you know the system is correct in production?**
Database constraints, concurrency tests, and continuous reconciliation with alerts when it fails.

## Exercises (try these yourself before looking anything up)

1. **Break the lock ordering.** In `move_money`, remove `sorted(...)` and run `tests/test_concurrency.py`. What error do you see, and why?
   *Hint: look for `DeadlockDetected` in the output.*
2. **Break the locking entirely.** Remove `FOR UPDATE` and run the overdraw test. Which assertion fails? Then check which safety net still catches it.
   *Hint: the schema has one.*
3. **Add refunds.** `POST /transactions/{id}/refund` creates a new reversing transaction. It must be idempotent and must not refund more than the original amount.
   *Hint: you need to track how much of a transaction has been refunded already, and lock something while checking it.*
4. **Expire idempotency keys** after 24 hours with a cleanup job.
5. **Fix the hot system account** using one of the approaches in the table above, then compare deposit throughput with Locust before and after.
6. **Add multi-currency** accounts and reject cross-currency transfers.
7. **Enforce balanced transactions in the database** with a deferred constraint trigger, so an unbalanced transaction can't even commit.
   *Hint: `CREATE CONSTRAINT TRIGGER ... DEFERRABLE INITIALLY DEFERRED`.*
