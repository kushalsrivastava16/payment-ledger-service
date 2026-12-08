"""Load test: many simulated users transferring between a SHARED pool of accounts.

Sharing accounts across users creates real lock contention, including A->B and B->A at the
same time, which is exactly what the service must survive without deadlocks or bad balances.

After a run, check the books:  docker compose exec api python -m app.reconcile
"""
import os
import random
import uuid

from locust import HttpUser, between, task

API_KEY = os.getenv("API_KEY", "dev-api-key")

SHARED_ACCOUNTS: list[str] = []
STARTING_BALANCE = 1_000_000  # paise = 10,000 INR


class PaymentUser(HttpUser):
    wait_time = between(0.01, 0.1)

    def on_start(self):
        self.client.headers["X-API-Key"] = API_KEY
        response = self.client.post("/accounts", json={"owner_name": "load-user"})
        account_id = response.json()["id"]
        self.client.post(
            "/deposits",
            json={"account_id": account_id, "amount": STARTING_BALANCE},
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        SHARED_ACCOUNTS.append(account_id)

    def _transfer(self, key: str, name: str, expect_replay: bool = False):
        if len(SHARED_ACCOUNTS) < 2:
            return
        source, target = random.sample(SHARED_ACCOUNTS, 2)
        payload = {"from_account_id": source, "to_account_id": target, "amount": random.randint(1, 5_000)}
        for attempt in range(2 if expect_replay else 1):
            with self.client.post(
                "/transfers", json=payload, headers={"Idempotency-Key": key}, name=name, catch_response=True
            ) as response:
                # 422 insufficient_funds is a correct business answer, not a failure.
                if response.status_code not in (201, 422):
                    response.failure(f"Unexpected status {response.status_code}")
                elif expect_replay and attempt == 1 and response.headers.get("Idempotent-Replayed") != "true":
                    response.failure("Retry was not replayed")
                else:
                    response.success()

    @task(10)
    def transfer(self):
        self._transfer(str(uuid.uuid4()), "/transfers")

    @task(2)
    def transfer_with_retry(self):
        """Simulates a client that times out and retries with the same key."""
        self._transfer(str(uuid.uuid4()), "/transfers (retry)", expect_replay=True)

    @task(3)
    def read_balance(self):
        if SHARED_ACCOUNTS:
            self.client.get(f"/accounts/{random.choice(SHARED_ACCOUNTS)}", name="/accounts/[id]")
