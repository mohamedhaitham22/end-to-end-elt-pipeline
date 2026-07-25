from datetime import date, datetime
from decimal import Decimal
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, field_validator


class OrderSchema(BaseModel):
    """
    Pydantic schema for the ``raw.orders`` table.

    Enforces:
    - order_status CHECK IN ('Pending', 'Shipped', 'Delivered', 'Cancelled')
    - shipping_cost and discount_amount must be non-negative (DECIMAL(10,2))
    - String length limits per VARCHAR definitions
    """

    model_config = ConfigDict(from_attributes=True)

    order_id: Optional[int] = None
    customer_id: int
    order_date: datetime
    shipping_date: Optional[date] = None
    order_status: Literal["Pending", "Shipped", "Delivered", "Cancelled"]
    shipping_address: str
    city: Optional[str] = None
    country: Optional[str] = None
    shipping_cost: Decimal = Decimal("0")
    discount_amount: Decimal = Decimal("0")

    @field_validator("shipping_cost", "discount_amount")
    @classmethod
    def validate_non_negative(cls, v: Decimal) -> Decimal:
        if v < 0:
            raise ValueError("Amount must be non-negative.")
        return v

    @field_validator("shipping_address")
    @classmethod
    def validate_address_length(cls, v: str) -> str:
        if len(v) > 255:
            raise ValueError("Must not exceed 255 characters.")
        return v

    @field_validator("city", "country")
    @classmethod
    def validate_location_length(cls, v: Optional[str]) -> Optional[str]:
        if v is not None and len(v) > 100:
            raise ValueError("Must not exceed 100 characters.")
        return v
