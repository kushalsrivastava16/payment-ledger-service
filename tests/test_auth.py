"""API key checks: no key or a wrong key gets 401, the client key can't reach admin routes."""
import uuid

import pytest

from app import auth, config


def test_health_needs_no_key(anonymous_client):
    assert anonymous_client.get("/health").status_code == 200


@pytest.mark.parametrize(
    "method, path",
    [
        ("post", "/accounts"),
        ("get", f"/accounts/{uuid.uuid4()}"),
        ("post", "/deposits"),
        ("post", "/transfers"),
        ("post", "/admin/reconcile"),
        ("post", "/webhook-endpoints"),
    ],
)
def test_missing_key_is_rejected(anonymous_client, method, path):
    response = anonymous_client.request(method.upper(), path)
    assert response.status_code == 401
    assert response.json()["error"] == "unauthorized"


def test_wrong_key_is_rejected(client_with_key):
    response = client_with_key("not-the-key").post("/accounts", json={"owner_name": "x"})
    assert response.status_code == 401


def test_unauthenticated_request_moves_no_money(client, anonymous_client):
    account_id = client.post("/accounts", json={"owner_name": "victim"}).json()["id"]

    response = anonymous_client.post(
        "/deposits",
        json={"account_id": account_id, "amount": 100},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )

    assert response.status_code == 401
    assert client.get(f"/accounts/{account_id}").json()["balance"] == 0


def test_client_key_cannot_use_admin_routes(client):
    response = client.post("/admin/reconcile")
    assert response.status_code == 403
    assert response.json()["error"] == "forbidden"


def test_admin_key_can_use_client_routes(admin_client):
    assert admin_client.post("/accounts", json={"owner_name": "ops"}).status_code == 201


def test_startup_refuses_to_run_without_keys(monkeypatch):
    monkeypatch.setattr(config, "API_KEY", "")
    with pytest.raises(RuntimeError, match="API_KEY"):
        auth.check_keys_configured()


def test_startup_refuses_identical_keys(monkeypatch):
    monkeypatch.setattr(config, "ADMIN_API_KEY", config.API_KEY)
    with pytest.raises(RuntimeError, match="must be different"):
        auth.check_keys_configured()
