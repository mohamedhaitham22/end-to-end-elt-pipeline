from datetime import date
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, field_validator


class CustomerSchema(BaseModel):
    """
    Pydantic schema for the ``raw.customers`` table.

    Mirrors column constraints defined in ``sql/create.sql``:
    - gender CHECK IN ('Male', 'Female')
    - loyalty_level CHECK IN ('Bronze', 'Silver', 'Gold')
    - String length limits per VARCHAR definitions
    """

    model_config = ConfigDict(from_attributes=True)

    customer_id: Optional[int] = None
    first_name: str
    last_name: str
    email: str
    phone: Optional[str] = None
    gender: Literal["Male", "Female"]
    birth_date: Optional[date] = None
    city: Optional[str] = None
    country: Optional[str] = None
    registration_date: date
    loyalty_level: Optional[Literal["Bronze", "Silver", "Gold"]] = None
    is_active: bool = True

    @field_validator("first_name", "last_name")
    @classmethod
    def validate_name_length(cls, v: str) -> str:
        if len(v) > 100:
            raise ValueError("Must not exceed 100 characters.")
        return v

    @field_validator("email")
    @classmethod
    def validate_email_length(cls, v: str) -> str:
        if len(v) > 255:
            raise ValueError("Must not exceed 255 characters.")
        return v

    @field_validator("phone")
    @classmethod
    def validate_phone_length(cls, v: Optional[str]) -> Optional[str]:
        if v is not None and len(v) > 30:
            raise ValueError("Must not exceed 30 characters.")
        return v

    @field_validator("city", "country")
    @classmethod
    def validate_location_length(cls, v: Optional[str]) -> Optional[str]:
        if v is not None and len(v) > 100:
            raise ValueError("Must not exceed 100 characters.")
        return v
