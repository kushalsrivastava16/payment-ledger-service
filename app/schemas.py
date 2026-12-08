"""Request bodies. Pydantic validates them before our code runs (bad input -> HTTP 422)."""
from uuid import UUID

from pydantic import BaseModel, Field

MAX_AMOUNT = 10**12  # paise; guards against absurd values and integer overflow

Amount = Field(gt=0, le=MAX_AMOUNT, description="Amount in paise (1 INR = 100 paise)")


class CreateAccountRequest(BaseModel):
    owner_name: str = Field(min_length=1, max_length=200)


class DepositRequest(BaseModel):
    account_id: UUID
    amount: int = Amount


class WithdrawalRequest(BaseModel):
    account_id: UUID
    amount: int = Amount


class TransferRequest(BaseModel):
    from_account_id: UUID
    to_account_id: UUID
    amount: int = Amount


class WebhookEndpointRequest(BaseModel):
    url: str = Field(pattern=r"^https?://", max_length=500)
    secret: str | None = Field(default=None, min_length=8, max_length=200)
