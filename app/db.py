"""DuckDB connection and query helpers for Medicaid claims Parquet."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import duckdb

from app.schema import COLUMN_NAMES


# Default path: medicaid.parquet in project root
PARQUET_PATH = os.environ.get(
    "PARQUET_PATH",
    str(Path(__file__).resolve().parent.parent / "medicaid.parquet"),
)


def get_connection(read_only: bool = True) -> duckdb.DuckDBPyConnection:
    """Return a DuckDB connection that reads from the Parquet file."""
    path = Path(PARQUET_PATH)
    if not path.exists():
        raise FileNotFoundError(f"Parquet file not found: {path}")
    con = duckdb.connect(":memory:")
    # Register the parquet file as a view for easy querying
    con.execute(f"CREATE VIEW data AS SELECT * FROM read_parquet('{path.as_posix()}')")
    return con


def get_schema(con: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    """Return list of {name, type} for the data view."""
    rows = con.execute("DESCRIBE SELECT * FROM data LIMIT 0").fetchall()
    return [{"name": row[0], "type": row[1]} for row in rows]


def get_total_rows(con: duckdb.DuckDBPyConnection) -> int:
    """Return total row count of the data view."""
    return con.execute("SELECT COUNT(*) FROM data").fetchone()[0]


def get_provider_summary(
    con: duckdb.DuckDBPyConnection, npi: str
) -> dict[str, Any]:
    """
    Return aggregated summary for a billing provider NPI.
    Uses parameterized query for NPI to avoid injection.
    """
    # Totals (DuckDB positional param ?)
    row = con.execute(
        """
        SELECT
            COUNT(*) AS record_count,
            COALESCE(SUM("TOTAL_CLAIMS"), 0) AS total_claims,
            COALESCE(SUM("TOTAL_PAID"), 0) AS total_paid,
            COALESCE(SUM("TOTAL_UNIQUE_BENEFICIARIES"), 0) AS total_unique_beneficiaries
        FROM data
        WHERE "BILLING_PROVIDER_NPI_NUM" = ?
        """,
        [npi.strip()],
    ).fetchone()
    if not row or row[0] == 0:
        return {
            "npi": npi.strip(),
            "record_count": 0,
            "total_claims": 0,
            "total_paid": 0.0,
            "total_unique_beneficiaries": 0,
            "by_hcpcs": [],
            "by_month": [],
        }
    record_count, total_claims, total_paid, total_unique_beneficiaries = row

    # Top 10 by HCPCS (claim volume)
    by_hcpcs = con.execute(
        """
        SELECT "HCPCS_CODE" AS hcpcs_code,
               SUM("TOTAL_CLAIMS") AS claim_count,
               SUM("TOTAL_PAID") AS total_paid
        FROM data
        WHERE "BILLING_PROVIDER_NPI_NUM" = ?
        GROUP BY "HCPCS_CODE"
        ORDER BY claim_count DESC
        LIMIT 10
        """,
        [npi.strip()],
    ).fetchall()

    # By claim month (last 12 months by activity)
    by_month = con.execute(
        """
        SELECT "CLAIM_FROM_MONTH" AS claim_from_month,
               SUM("TOTAL_CLAIMS") AS claim_count,
               SUM("TOTAL_PAID") AS total_paid
        FROM data
        WHERE "BILLING_PROVIDER_NPI_NUM" = ?
        GROUP BY "CLAIM_FROM_MONTH"
        ORDER BY "CLAIM_FROM_MONTH" DESC
        LIMIT 12
        """,
        [npi.strip()],
    ).fetchall()

    return {
        "npi": npi.strip(),
        "record_count": record_count,
        "total_claims": total_claims,
        "total_paid": round(float(total_paid), 2),
        "total_unique_beneficiaries": total_unique_beneficiaries,
        "by_hcpcs": [
            {"hcpcs_code": r[0], "claim_count": r[1], "total_paid": round(float(r[2]), 2)}
            for r in by_hcpcs
        ],
        "by_month": [
            {
                "claim_from_month": r[0],
                "claim_count": r[1],
                "total_paid": round(float(r[2]), 2),
            }
            for r in by_month
        ],
    }


def query(
    con: duckdb.DuckDBPyConnection,
    *,
    columns: list[str] | None = None,
    limit: int = 100,
    offset: int = 0,
    where: str | None = None,
    order_by: str | None = None,
) -> tuple[list[dict[str, Any]], int]:
    """
    Run a parameterized query on the data view.
    Returns (rows as list of dicts, total count before limit/offset).
    """
    if columns:
        invalid = [c for c in columns if c not in COLUMN_NAMES]
        if invalid:
            raise ValueError(f"Invalid column(s): {invalid}. Allowed: {list(COLUMN_NAMES)}")
    cols = ", ".join(f'"{c}"' for c in columns) if columns else "*"
    base_sql = f"SELECT {cols} FROM data"
    if where:
        base_sql += " WHERE " + where

    count_sql = "SELECT COUNT(*) FROM data" + (" WHERE " + where if where else "")
    total = con.execute(count_sql).fetchone()[0]

    base_sql += f" ORDER BY {order_by}" if order_by else " ORDER BY 1"
    base_sql += " LIMIT ? OFFSET ?"

    rel = con.execute(base_sql, [limit, offset])
    rows = rel.fetchall()
    if rel.description:
        col_names = [d[0] for d in rel.description]
    elif columns:
        col_names = columns
    else:
        col_names = COLUMN_NAMES
    result = [dict(zip(col_names, row)) for row in rows]
    return result, total
