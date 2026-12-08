"""Behaviour of the HTTP API: money movement, validation and idempotency."""
import uuid


def new_key() -> str:
    return str(uuid.uuid4())


def create_account(client, name="test-user") -> str:
    response = client.post("/accounts", json={"owner_name": name})
    assert response.status_code == 201
    return response.json()["id"]


def deposit(client, account_id, amount, key=None):
    return client.post(
        "/deposits",
        json={"account_id": account_id, "amount": amount},
        headers={"Idempotency-Key": key or new_key()},
    )


def transfer(client, source, target, amount, key=None):
    return client.post(
        "/transfers",
        json={"from_account_id": source, "to_account_id": target, "amount": amount},
        headers={"Idempotency-Key": key or new_key()},
    )


def balance(client, account_id) -> int:
    return client.get(f"/accounts/{account_id}").json()["balance"]


def test_deposit_and_transfer_move_money(client):
    alice, bob = create_account(client, "alice"), create_account(client, "bob")
    assert deposit(client, alice, 10_000).status_code == 201

    response = transfer(client, alice, bob, 2_500)

    assert response.status_code == 201
    assert balance(client, alice) == 7_500
    assert balance(client, bob) == 2_500


def test_every_transaction_is_balanced_double_entry(client):
    alice, bob = create_account(client), create_account(client)
    deposit(client, alice, 5_000)
    txn_id = transfer(client, alice, bob, 1_234).json()["transaction_id"]

    entries = client.get(f"/transactions/{txn_id}").json()["entries"]

    debits = sum(e["amount"] for e in entries if e["direction"] == "DEBIT")
    credits = sum(e["amount"] for e in entries if e["direction"] == "CREDIT")
    assert len(entries) == 2
    assert debits == credits == 1_234


def test_withdrawal_reduces_balance(client):
    alice = create_account(client)
    deposit(client, alice, 1_000)

    response = client.post(
        "/withdrawals", json={"account_id": alice, "amount": 400}, headers={"Idempotency-Key": new_key()}
    )

    assert response.status_code == 201
    assert balance(client, alice) == 600


def test_insufficient_funds_is_rejected_and_moves_nothing(client):
    alice, bob = create_account(client), create_account(client)
    deposit(client, alice, 100)

    response = transfer(client, alice, bob, 101)

    assert response.status_code == 422
    assert response.json()["error"] == "insufficient_funds"
    assert balance(client, alice) == 100
    assert balance(client, bob) == 0


def test_retry_with_same_key_is_replayed_not_executed_twice(client):
    alice = create_account(client)
    key = new_key()

    first = deposit(client, alice, 5_000, key=key)
    retry = deposit(client, alice, 5_000, key=key)

    assert first.status_code == retry.status_code == 201
    assert retry.json() == first.json()  # same transaction_id
    assert retry.headers["Idempotent-Replayed"] == "true"
    assert balance(client, alice) == 5_000  # not 10_000


def test_failed_request_is_also_replayed(client):
    alice, bob = create_account(client), create_account(client)
    key = new_key()

    first = transfer(client, alice, bob, 500, key=key)  # alice has 0
    deposit(client, alice, 1_000)
    retry = transfer(client, alice, bob, 500, key=key)  # same key -> same stored answer

    assert first.status_code == retry.status_code == 422
    assert balance(client, bob) == 0


def test_same_key_with_different_body_is_rejected(client):
    alice = create_account(client)
    key = new_key()
    deposit(client, alice, 5_000, key=key)

    response = deposit(client, alice, 9_999, key=key)

    assert response.status_code == 422
    assert response.json()["error"] == "idempotency_key_reused"
    assert balance(client, alice) == 5_000


def test_missing_idempotency_key_is_rejected(client):
    alice = create_account(client)
    response = client.post("/deposits", json={"account_id": alice, "amount": 100})
    assert response.status_code == 422


def test_invalid_amounts_are_rejected(client):
    alice = create_account(client)
    assert deposit(client, alice, 0).status_code == 422
    assert deposit(client, alice, -50).status_code == 422


def test_transfer_to_same_account_is_rejected(client):
    alice = create_account(client)
    deposit(client, alice, 1_000)
    assert transfer(client, alice, alice, 100).status_code == 400


def test_unknown_account_returns_404(client):
    alice = create_account(client)
    response = transfer(client, str(uuid.uuid4()), alice, 100)
    assert response.status_code == 404


def test_entries_are_paginated_newest_first(client):
    alice = create_account(client)
    for amount in (100, 200, 300):
        deposit(client, alice, amount)

    page1 = client.get(f"/accounts/{alice}/entries", params={"limit": 2}).json()
    page2 = client.get(
        f"/accounts/{alice}/entries", params={"limit": 2, "before_id": page1["next_before_id"]}
    ).json()

    assert [e["amount"] for e in page1["entries"]] == [300, 200]
    assert [e["amount"] for e in page2["entries"]] == [100]


def test_reconciliation_passes(admin_client):
    response = admin_client.post("/admin/reconcile")
    assert response.status_code == 200
    assert response.json()["passed"] is True
