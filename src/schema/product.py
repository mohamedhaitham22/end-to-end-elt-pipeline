from datetime import datetime
from decimal import Decimal
from typing import Optional

from pydantic import BaseModel, ConfigDict, field_validator


class ProductSchema(BaseModel):
    """
    Pydantic schema for the ``raw.products`` table.

    Enforces:
    - unit_price and cost_price must be non-negative (DECIMAL(10,2))
    - stock_quantity must be non-negative (INTEGER DEFAULT 0)
    - String length limits per VARCHAR definitions
    """

    model_config = ConfigDict(from_attributes=True)

    product_id: Optional[int] = None
    product_name: str
    category: str
    brand: Optional[str] = None
    supplier: Optional[str] = None
    unit_price: Decimal
    cost_price: Decimal
    stock_quantity: int = 0
    created_at: datetime
    is_active: bool = True

    @field_validator("unit_price", "cost_price")
    @classmethod
    def validate_price(cls, v: Decimal) -> Decimal:
        if v < 0:
            raise ValueError("Price must be non-negative.")
        return v

    @field_validator("stock_quantity")
    @classmethod
    def validate_stock(cls, v: int) -> int:
        if v < 0:
            raise ValueError("Stock quantity must be non-negative.")
        return v

    @field_validator("product_name")
    @classmethod
    def validate_product_name_length(cls, v: str) -> str:
        if len(v) > 255:
            raise ValueError("Must not exceed 255 characters.")
        return v

    @field_validator("category", "brand", "supplier")
    @classmethod
    def validate_field_length(cls, v: Optional[str]) -> Optional[str]:
        if v is not None and len(v) > 100:
            raise ValueError("Must not exceed 100 characters.")
        return v
