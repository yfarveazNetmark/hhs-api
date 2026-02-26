#!/usr/bin/env python3
"""
Build yearly and monthly service average summary Parquet files from the Medicaid
claims Parquet, restricted to SERVICE_CODEs in services_filtered.

Output (next to PARQUET_PATH):
  - yearly_service_averages.parquet  (SERVICE_CODE, SERVICE_SHORT_DESC, year, averages)
  - monthly_service_averages.parquet (SERVICE_CODE, SERVICE_SHORT_DESC, claim_from_month, averages)

Usage:
  GC_TRACKER_DATABASE_URL=... PARQUET_PATH=... python scripts/build_service_summaries.py
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from urllib.parse import urlparse, unquote

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import duckdb

PARQUET_PATH = os.environ.get("PARQUET_PATH", str("medicaid.parquet"))
GC_TRACKER_DATABASE_URL = os.environ.get(
    "GC_TRACKER_DATABASE_URL",
    "mysql://root:root@localhost/hss_gc_tracker",
)


def get_services_filtered_sqlite(db_path: str) -> list[tuple[str, str]]:
    path = db_path.replace("sqlite:///", "").strip("/")
    if not Path(path).exists():
        raise FileNotFoundError(f"Database not found: {path}")
    import sqlite3
    conn = sqlite3.connect(path)
    rows = conn.execute(
        "SELECT SERVICE_CODE, COALESCE(SERVICE_SHORT_DESC, '') FROM services_filtered"
    ).fetchall()
    conn.close()
    return [(str(r[0]).strip(), str(r[1] or "").strip()) for r in rows]


def _parse_mysql_url(url: str) -> dict:
    parsed = urlparse(url)
    port = parsed.port if parsed.port else 3306
    return {
        "host": parsed.hostname or "localhost",
        "port": port,
        "user": unquote(parsed.username) if parsed.username else "root",
        "password": unquote(parsed.password) if parsed.password else "",
        "database": (parsed.path or "/").lstrip("/") or "hss_gc_tracker",
    }


def get_services_filtered_mysql(url: str) -> list[tuple[str, str]]:
    try:
        import pymysql
    except ImportError:
        raise ImportError("pymysql required for MySQL. pip install pymysql") from None
    kwargs = _parse_mysql_url(url)
    conn = pymysql.connect(**kwargs)
    cur = conn.cursor()
    cur.execute(
        "SELECT SERVICE_CODE, COALESCE(SERVICE_SHORT_DESC, '') FROM services_filtered"
    )
    rows = cur.fetchall()
    conn.close()
    return [(str(r[0]).strip(), str(r[1] or "").strip()) for r in rows]


def get_services_filtered_postgres(url: str) -> list[tuple[str, str]]:
    try:
        import psycopg2
    except ImportError:
        raise ImportError(
            "psycopg2 required for PostgreSQL. pip install psycopg2-binary"
        ) from None
    conn = psycopg2.connect(url)
    cur = conn.cursor()
    cur.execute(
        "SELECT SERVICE_CODE, COALESCE(SERVICE_SHORT_DESC, '') FROM services_filtered"
    )
    rows = cur.fetchall()
    conn.close()
    return [(str(r[0]).strip(), str(r[1] or "").strip()) for r in rows]


def get_services_filtered(db_url: str) -> list[tuple[str, str]]:
    url_lower = db_url.strip().lower()
    if url_lower.startswith("mysql"):
        return get_services_filtered_mysql(db_url)
    if url_lower.startswith("postgresql"):
        return get_services_filtered_postgres(db_url)
    return get_services_filtered_sqlite(db_url)


def build_summaries(parquet_path: str, db_url: str, out_dir: Path) -> None:
    services = get_services_filtered(db_url)
    if not services:
        print("No rows in services_filtered. Exiting.")
        sys.exit(1)
    code_to_desc = {code: desc for code, desc in services}
    codes = list(code_to_desc.keys())
    print(f"Loaded {len(codes)} service codes from services_filtered.")

    con = duckdb.connect(":memory:")
    con.execute(f"CREATE VIEW data AS SELECT * FROM read_parquet('{Path(parquet_path).as_posix()}')")

    # Temp table of allowed service codes (batch insert to avoid huge statement)
    con.execute("CREATE TEMP TABLE _codes (code VARCHAR)")
    batch_size = 1000
    for i in range(0, len(codes), batch_size):
        batch = codes[i : i + batch_size]
        con.executemany("INSERT INTO _codes VALUES (?)", [(c,) for c in batch])

    # Yearly: SERVICE_CODE, year, average_*, then we add SERVICE_SHORT_DESC when writing
    yearly_sql = """
    SELECT
        d."HCPCS_CODE" AS service_code,
        CAST(SUBSTR(d."CLAIM_FROM_MONTH", 1, 4) AS INT) AS year,
        AVG(d."TOTAL_UNIQUE_BENEFICIARIES") AS average_unique_beneficiaries,
        AVG(d."TOTAL_CLAIMS") AS average_claims,
        AVG(d."TOTAL_PAID") AS average_paid
    FROM data d
    INNER JOIN _codes c ON d."HCPCS_CODE" = c.code
    GROUP BY d."HCPCS_CODE", year
    ORDER BY year, average_paid DESC
    """
    yearly_rows = con.execute(yearly_sql).fetchall()

    # Monthly: SERVICE_CODE, claim_from_month, average_*
    monthly_sql = """
    SELECT
        d."HCPCS_CODE" AS service_code,
        d."CLAIM_FROM_MONTH" AS claim_from_month,
        AVG(d."TOTAL_UNIQUE_BENEFICIARIES") AS average_unique_beneficiaries,
        AVG(d."TOTAL_CLAIMS") AS average_claims,
        AVG(d."TOTAL_PAID") AS average_paid
    FROM data d
    INNER JOIN _codes c ON d."HCPCS_CODE" = c.code
    GROUP BY d."HCPCS_CODE", d."CLAIM_FROM_MONTH"
    ORDER BY claim_from_month, average_paid DESC
    """
    monthly_rows = con.execute(monthly_sql).fetchall()

    con.close()

    # Build yearly Parquet with SERVICE_SHORT_DESC
    yearly_data = [
        {
            "SERVICE_CODE": r[0],
            "SERVICE_SHORT_DESC": code_to_desc.get(r[0], ""),
            "year": int(r[1]),
            "average_unique_beneficiaries": float(r[2]) if r[2] is not None else None,
            "average_claims": float(r[3]) if r[3] is not None else None,
            "average_paid": float(r[4]) if r[4] is not None else None,
        }
        for r in yearly_rows
    ]
    yearly_path = out_dir / "yearly_service_averages.parquet"
    con2 = duckdb.connect(":memory:")
    con2.execute(
        """
        CREATE TABLE yearly (
            SERVICE_CODE VARCHAR,
            SERVICE_SHORT_DESC VARCHAR,
            year INTEGER,
            average_unique_beneficiaries DOUBLE,
            average_claims DOUBLE,
            average_paid DOUBLE
        )
        """
    )
    con2.executemany(
        "INSERT INTO yearly VALUES (?, ?, ?, ?, ?, ?)",
        [
            (
                row["SERVICE_CODE"],
                row["SERVICE_SHORT_DESC"],
                row["year"],
                row["average_unique_beneficiaries"],
                row["average_claims"],
                row["average_paid"],
            )
            for row in yearly_data
        ],
    )
    con2.execute(f"COPY yearly TO '{yearly_path.as_posix()}' (FORMAT PARQUET)")
    con2.close()
    print(f"Wrote {yearly_path} ({len(yearly_data)} rows).")

    # Monthly Parquet
    monthly_data = [
        {
            "SERVICE_CODE": r[0],
            "SERVICE_SHORT_DESC": code_to_desc.get(r[0], ""),
            "claim_from_month": str(r[1]),
            "average_unique_beneficiaries": float(r[2]) if r[2] is not None else None,
            "average_claims": float(r[3]) if r[3] is not None else None,
            "average_paid": float(r[4]) if r[4] is not None else None,
        }
        for r in monthly_rows
    ]
    monthly_path = out_dir / "monthly_service_averages.parquet"
    con3 = duckdb.connect(":memory:")
    con3.execute(
        """
        CREATE TABLE monthly (
            SERVICE_CODE VARCHAR,
            SERVICE_SHORT_DESC VARCHAR,
            claim_from_month VARCHAR,
            average_unique_beneficiaries DOUBLE,
            average_claims DOUBLE,
            average_paid DOUBLE
        )
        """
    )
    con3.executemany(
        "INSERT INTO monthly VALUES (?, ?, ?, ?, ?, ?)",
        [
            (
                row["SERVICE_CODE"],
                row["SERVICE_SHORT_DESC"],
                row["claim_from_month"],
                row["average_unique_beneficiaries"],
                row["average_claims"],
                row["average_paid"],
            )
            for row in monthly_data
        ],
    )
    con3.execute(f"COPY monthly TO '{monthly_path.as_posix()}' (FORMAT PARQUET)")
    con3.close()
    print(f"Wrote {monthly_path} ({len(monthly_data)} rows).")


def main() -> None:
    if not Path(PARQUET_PATH).exists():
        print(f"Parquet not found: {PARQUET_PATH}", file=sys.stderr)
        sys.exit(1)
    out_dir = Path(PARQUET_PATH).resolve().parent
    build_summaries(PARQUET_PATH, GC_TRACKER_DATABASE_URL, out_dir)
    print("Done.")


if __name__ == "__main__":
    main()
