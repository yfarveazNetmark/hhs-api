"""Medicaid claims Parquet schema: column definitions and response models."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


# Canonical column order and types (matches medicaid.parquet)
COLUMNS = [
    {"name": "BILLING_PROVIDER_NPI_NUM", "type": "VARCHAR"},
    {"name": "SERVICING_PROVIDER_NPI_NUM", "type": "VARCHAR"},
    {"name": "HCPCS_CODE", "type": "VARCHAR"},
    {"name": "CLAIM_FROM_MONTH", "type": "VARCHAR"},
    {"name": "TOTAL_UNIQUE_BENEFICIARIES", "type": "BIGINT"},
    {"name": "TOTAL_CLAIMS", "type": "BIGINT"},
    {"name": "TOTAL_PAID", "type": "DOUBLE"},
]

COLUMN_NAMES = [c["name"] for c in COLUMNS]


def validate_columns(columns: list[str] | None) -> list[str] | None:
    """Return normalized column list if all names are allowed; else raise ValueError."""
    if not columns:
        return None
    allowed = set(COLUMN_NAMES)
    invalid = [c for c in columns if c not in allowed]
    if invalid:
        raise ValueError(f"Invalid column(s): {invalid}. Allowed: {COLUMN_NAMES}")
    return columns


class ClaimRow(BaseModel):
    """One row of Medicaid claims data (all columns optional for partial select)."""

    BILLING_PROVIDER_NPI_NUM: str | None = None
    SERVICING_PROVIDER_NPI_NUM: str | None = None
    HCPCS_CODE: str | None = None
    CLAIM_FROM_MONTH: str | None = None
    TOTAL_UNIQUE_BENEFICIARIES: int | None = None
    TOTAL_CLAIMS: int | None = None
    TOTAL_PAID: float | None = None

    model_config = {"extra": "allow"}  # allow subset of keys when only some columns requested


class SchemaResponse(BaseModel):
    """Response shape for GET /schema."""

    path: str
    total_rows: int
    columns: list[dict[str, Any]] = Field(description="Column name and type (e.g. VARCHAR, BIGINT, DOUBLE)")


class DataMeta(BaseModel):
    """Pagination metadata for GET /data."""

    limit: int
    offset: int
    total: int
    returned: int


class DataResponse(BaseModel):
    """Response shape for GET /data."""

    data: list[dict[str, Any]]
    meta: DataMeta
