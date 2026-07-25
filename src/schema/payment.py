from datetime import datetime
from decimal import Decimal
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, field_validator


class PaymentSchema(BaseModel):
    """
    Pydantic schema for the ``raw.payments`` table.

    Enforces:
    - payment_status CHECK IN ('Paid', 'Pending', 'Failed', 'Refunded')
    - amount must be non-negative (DECIMAL(10,2))
    - String length limits per VARCHAR definitions
    """

    model_config = ConfigDict(from_attributes=True)

    payment_id: Optional[int] = None
    order_id: int
    payment_date: datetime
    payment_method: str
    payment_status: Literal["Paid", "Pending", "Failed", "Refunded"]
    transaction_id: str
    amount: Decimal

    @field_validator("amount")
    @classmethod
    def validate_amount(cls, v: Decimal) -> Decimal:
        if v < 0:
            raise ValueError("Amount must be non-negative.")
        return v

    @field_validator("payment_method")
    @classmethod
    def validate_payment_method_length(cls, v: str) -> str:
        if len(v) > 50:
            raise ValueError("Must not exceed 50 characters.")
        return v

    @field_validator("transaction_id")
    @classmethod
    def validate_transaction_id_length(cls, v: str) -> str:
        if len(v) > 100:
            raise ValueError("Must not exceed 100 characters.")
        return v
