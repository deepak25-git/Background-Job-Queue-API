import math
import uuid
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, Field, field_validator
from pydantic.functional_validators import BeforeValidator

from app.models import JobStatus


def _parse_money_decimal(value: Any) -> Decimal:
    """Parse an incoming JSON number or string into a finite Decimal without float drift."""
    if isinstance(value, bool):
        raise ValueError("Amount must be a valid decimal number, not a boolean.")

    if isinstance(value, Decimal):
        parsed = value
    elif isinstance(value, int):
        parsed = Decimal(value)
    elif isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("Amount must be a finite number.")
        # Convert via str() so 19.99 does not become 19.9899999999999984...
        parsed = Decimal(str(value))
    elif isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            raise ValueError("Amount must not be blank.")
        try:
            parsed = Decimal(stripped)
        except InvalidOperation as exc:
            raise ValueError("Amount must be a valid decimal number.") from exc
    else:
        raise ValueError("Amount must be a valid decimal number.")

    if not parsed.is_finite():
        raise ValueError("Amount must be a finite number.")

    if parsed <= Decimal("0"):
        raise ValueError("Amount must be greater than zero.")

    return parsed


MoneyDecimal = Annotated[Decimal, BeforeValidator(_parse_money_decimal)]


class SalesRow(BaseModel):
    """A single sales entry submitted inside a job payload."""

    category: str = Field(..., max_length=100, examples=["electronics"])
    amount: MoneyDecimal = Field(..., examples=["49.99"])

    @field_validator("category", mode="before")
    @classmethod
    def validate_category(cls, value: Any) -> str:
        if not isinstance(value, str):
            raise ValueError("Category must be a string.")
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Category must not be blank.")
        return cleaned


class JobCreateRequest(BaseModel):
    """Request body for POST /jobs."""

    rows: list[SalesRow] = Field(
        ...,
        min_length=1,
        description="Non-empty list of sales rows to process.",
    )


class JobCreateResponse(BaseModel):
    """Response body for POST /jobs (HTTP 202)."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    status: JobStatus


class JobDetailResponse(BaseModel):
    """Response body for GET /jobs/{id} and items in GET /jobs."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    status: JobStatus
    attempts: int
    result: dict[str, Any] | None = None
    error: str | None = None
    created_at: datetime
    updated_at: datetime


class JobListResponse(BaseModel):
    """Paginated response body for GET /jobs."""

    items: list[JobDetailResponse]
    total: int
    limit: int
    offset: int
