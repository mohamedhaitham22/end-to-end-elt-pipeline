from decimal import Decimal
from typing import Optional

from pydantic import BaseModel, ConfigDict, field_validator


class OrderItemSchema(BaseModel):
    """
    Pydantic schema for the ``raw.order_items`` table.

    Enforces:
    - quantity CHECK (quantity > 0)
    - discount_percentage CHECK (0 <= discount_percentage <= 100)
    - unit_price and subtotal must be non-negative (DECIMAL(10,2))
    """

    model_config = ConfigDict(from_attributes=True)

    order_item_id: Optional[int] = None
    order_id: int
    product_id: int
    quantity: int
    unit_price: Decimal
    discount_percentage: Decimal = Decimal("0")
    subtotal: Decimal

    @field_validator("quantity")
    @classmethod
    def validate_quantity(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("Quantity must be greater than 0.")
        return v

    @field_validator("discount_percentage")
    @classmethod
    def validate_discount(cls, v: Decimal) -> Decimal:
        if v < 0 or v > 100:
            raise ValueError("Discount percentage must be between 0 and 100.")
        return v

    @field_validator("unit_price", "subtotal")
    @classmethod
    def validate_non_negative(cls, v: Decimal) -> Decimal:
        if v < 0:
            raise ValueError("Amount must be non-negative.")
        return v
