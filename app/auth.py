"""API key authentication.

Two keys, sent in the X-API-Key header:
  - API_KEY        for client routes (accounts, deposits, withdrawals, transfers).
  - ADMIN_API_KEY  for admin routes (registering webhook endpoints, reconciliation).

Keys are compared with hmac.compare_digest (constant time), so an attacker can't guess a key
one character at a time by measuring how long a wrong answer takes.

Limitation: this identifies the calling APPLICATION, not an end user. Anyone with API_KEY can
move money between any accounts. A real wallet also needs per-user login (e.g. OAuth2/JWT)
and a check that the caller owns from_account_id.
"""
import hmac

from fastapi import Security
from fastapi.security import APIKeyHeader

from app import config
from app.errors import LedgerError

# auto_error=False so a missing key goes through our own error format, not FastAPI's default.
api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False, description="API key")


def check_keys_configured() -> None:
    """Called at startup: refuse to run without keys instead of silently running unprotected."""
    missing = [name for name in ("API_KEY", "ADMIN_API_KEY") if not getattr(config, name)]
    if missing:
        raise RuntimeError(f"Missing required environment variables: {', '.join(missing)}")
    if config.API_KEY == config.ADMIN_API_KEY:
        raise RuntimeError("API_KEY and ADMIN_API_KEY must be different.")


def _matches(given: str | None, expected: str) -> bool:
    return given is not None and hmac.compare_digest(given.encode(), expected.encode())


def require_client_key(key: str | None = Security(api_key_header)) -> None:
    # The admin key is accepted too, so an operator can use every route with one key.
    if not (_matches(key, config.API_KEY) or _matches(key, config.ADMIN_API_KEY)):
        raise LedgerError(401, "unauthorized", "Missing or invalid X-API-Key header.")


def require_admin_key(key: str | None = Security(api_key_header)) -> None:
    if _matches(key, config.API_KEY):
        raise LedgerError(403, "forbidden", "This route needs the admin API key.")
    if not _matches(key, config.ADMIN_API_KEY):
        raise LedgerError(401, "unauthorized", "Missing or invalid X-API-Key header.")
