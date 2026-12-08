"""Tests run against a REAL Postgres (no mocks), because the guarantees we care about
(locking, constraints, idempotency under concurrency) only exist in the real database."""
import os

# Must be set before anything imports app.config, which reads them once at import time.
os.environ.setdefault("API_KEY", "test-api-key")
os.environ.setdefault("ADMIN_API_KEY", "test-admin-key")

import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from app.config import ADMIN_API_KEY, API_KEY  # noqa: E402
from app.db import close_pool, open_pool  # noqa: E402


@pytest.fixture(scope="session", autouse=True)
def db_pool():
    open_pool()
    yield
    close_pool()


def make_client(api_key: str | None) -> TestClient:
    from app.main import app

    headers = {"X-API-Key": api_key} if api_key else {}
    # Not used as a context manager, so the app's lifespan doesn't open/close the pool again.
    return TestClient(app, headers=headers)


@pytest.fixture
def client():
    """Authenticated with the client key, like a normal app calling the API."""
    return make_client(API_KEY)


@pytest.fixture
def admin_client():
    return make_client(ADMIN_API_KEY)


@pytest.fixture
def anonymous_client():
    return make_client(None)


@pytest.fixture
def client_with_key():
    """Build a client that sends any key you like, e.g. a wrong one."""
    return make_client
