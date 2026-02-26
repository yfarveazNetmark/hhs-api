#!/usr/bin/env python3
"""
Create suppliers_filtered and services_filtered in the hss_gc_tracker database.
Only records whose SUPPLIER_NPI (suppliers) or SERVICE_CODE (services) appear
in the Medicaid claims Parquet file are included.

Usage:
  Set PARQUET_PATH and GC_TRACKER_DATABASE_URL (or use defaults), then:
    python scripts/create_filtered_tables.py

  MySQL (default: root/root on localhost):
    pip install pymysql
    GC_TRACKER_DATABASE_URL=mysql://root:root@localhost/hss_gc_tracker python scripts/create_filtered_tables.py

  SQLite:
    GC_TRACKER_DATABASE_URL=sqlite:///path/to/hss_gc_tracker.db python scripts/create_filtered_tables.py
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from urllib.parse import urlparse, unquote

# Project root
ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import duckdb

# Parquet path (same as app)
PARQUET_PATH = os.environ.get(
    "PARQUET_PATH",
    str(ROOT / "medicaid.parquet"),
)


def get_parquet_npis(parquet_path: str) -> set[str]:
    """Return set of distinct NPI values from BILLING and SERVICING provider columns."""
    con = duckdb.connect(":memory:")
    con.execute(f"CREATE VIEW data AS SELECT * FROM read_parquet('{parquet_path}')")
    rows = con.execute(
        """
        SELECT "BILLING_PROVIDER_NPI_NUM" AS npi FROM data
        UNION
        SELECT "SERVICING_PROVIDER_NPI_NUM" FROM data
        """
    ).fetchall()
    con.close()
    return {str(r[0]).strip() for r in rows if r[0] is not None and str(r[0]).strip()}


def get_parquet_service_codes(parquet_path: str) -> set[str]:
    """Return set of distinct HCPCS_CODE values from the Parquet file."""
    con = duckdb.connect(":memory:")
    con.execute(f"CREATE VIEW data AS SELECT * FROM read_parquet('{parquet_path}')")
    rows = con.execute('SELECT DISTINCT "HCPCS_CODE" FROM data').fetchall()
    con.close()
    return {str(r[0]).strip() for r in rows if r[0] is not None and str(r[0]).strip()}


def run_sqlite(db_path: str, parquet_path: str) -> None:
    import sqlite3

    path = db_path.replace("sqlite:///", "").strip("/")
    if not Path(path).exists():
        raise FileNotFoundError(f"Database file not found: {path}")

    conn = sqlite3.connect(path)
    npis = get_parquet_npis(parquet_path)
    codes = get_parquet_service_codes(parquet_path)

    print(f"Parquet: {len(npis)} distinct NPIs, {len(codes)} distinct HCPCS codes.")

    # Use temp tables to avoid SQLite's 999-parameter limit on IN (...)
    conn.execute("DROP TABLE IF EXISTS _parquet_npis")
    conn.execute("CREATE TEMP TABLE _parquet_npis (npi TEXT)")
    conn.execute("CREATE INDEX idx_parquet_npis_npi ON _parquet_npis(npi)")
    conn.executemany("INSERT INTO _parquet_npis (npi) VALUES (?)", [(n,) for n in npis])

    conn.execute("DROP TABLE IF EXISTS suppliers_filtered")
    conn.execute(
        """
        CREATE TABLE suppliers_filtered AS
        SELECT s.SUPPLIER_NPI, s.SUPPLIER_NAME
        FROM suppliers s
        INNER JOIN _parquet_npis p ON s.SUPPLIER_NPI = p.npi
        """
    )
    count_s = conn.execute("SELECT COUNT(*) FROM suppliers_filtered").fetchone()[0]
    print(f"Created suppliers_filtered: {count_s} rows.")

    conn.execute("DROP TABLE IF EXISTS _parquet_codes")
    conn.execute("CREATE TEMP TABLE _parquet_codes (code TEXT)")
    conn.execute("CREATE INDEX idx_parquet_codes_code ON _parquet_codes(code)")
    conn.executemany("INSERT INTO _parquet_codes (code) VALUES (?)", [(c,) for c in codes])

    conn.execute("DROP TABLE IF EXISTS services_filtered")
    conn.execute(
        """
        CREATE TABLE services_filtered AS
        SELECT s.SERVICE_CODE, s.SERVICE_SHORT_DESC
        FROM services s
        INNER JOIN _parquet_codes p ON s.SERVICE_CODE = p.code
        """
    )
    count_r = conn.execute("SELECT COUNT(*) FROM services_filtered").fetchone()[0]
    print(f"Created services_filtered: {count_r} rows.")

    conn.commit()
    conn.close()


def _parse_mysql_url(url: str) -> dict:
    """Parse mysql://user:password@host:port/database into connection kwargs."""
    parsed = urlparse(url)
    if parsed.port:
        port = parsed.port
    else:
        port = 3306
    return {
        "host": parsed.hostname or "localhost",
        "port": port,
        "user": unquote(parsed.username) if parsed.username else "root",
        "password": unquote(parsed.password) if parsed.password else "",
        "database": (parsed.path or "/").lstrip("/") or "hss_gc_tracker",
    }


def run_mysql(url: str, parquet_path: str) -> None:
    try:
        import pymysql
    except ImportError:
        raise ImportError(
            "MySQL support requires pymysql. Install with: pip install pymysql"
        ) from None

    npis = get_parquet_npis(parquet_path)
    codes = get_parquet_service_codes(parquet_path)
    print(f"Parquet: {len(npis)} distinct NPIs, {len(codes)} distinct HCPCS codes.")

    kwargs = _parse_mysql_url(url)
    conn = pymysql.connect(**kwargs)
    cur = conn.cursor()

    # Temp tables to avoid huge IN (...) list
    cur.execute("DROP TEMPORARY TABLE IF EXISTS _parquet_npis")
    cur.execute("CREATE TEMPORARY TABLE _parquet_npis (npi VARCHAR(20))")
    cur.executemany("INSERT INTO _parquet_npis (npi) VALUES (%s)", [(n,) for n in npis])

    cur.execute("DROP TABLE IF EXISTS suppliers_filtered")
    cur.execute(
        """
        CREATE TABLE suppliers_filtered AS
        SELECT s.SUPPLIER_NPI, s.SUPPLIER_NAME
        FROM suppliers s
        INNER JOIN _parquet_npis p ON s.SUPPLIER_NPI = p.npi
        """
    )
    cur.execute("SELECT COUNT(*) FROM suppliers_filtered")
    count_s = cur.fetchone()[0]
    print(f"Created suppliers_filtered: {count_s} rows.")

    cur.execute("DROP TEMPORARY TABLE IF EXISTS _parquet_codes")
    cur.execute("CREATE TEMPORARY TABLE _parquet_codes (code VARCHAR(20))")
    cur.executemany("INSERT INTO _parquet_codes (code) VALUES (%s)", [(c,) for c in codes])

    cur.execute("DROP TABLE IF EXISTS services_filtered")
    cur.execute(
        """
        CREATE TABLE services_filtered AS
        SELECT s.SERVICE_CODE, s.SERVICE_SHORT_DESC
        FROM services s
        INNER JOIN _parquet_codes p ON s.SERVICE_CODE = p.code
        """
    )
    cur.execute("SELECT COUNT(*) FROM services_filtered")
    count_r = cur.fetchone()[0]
    print(f"Created services_filtered: {count_r} rows.")

    conn.commit()
    cur.close()
    conn.close()


def run_postgres(url: str, parquet_path: str) -> None:
    try:
        import psycopg2
    except ImportError:
        raise ImportError(
            "PostgreSQL support requires psycopg2. Install with: pip install psycopg2-binary"
        ) from None

    npis = get_parquet_npis(parquet_path)
    codes = get_parquet_service_codes(parquet_path)
    print(f"Parquet: {len(npis)} distinct NPIs, {len(codes)} distinct HCPCS codes.")

    conn = psycopg2.connect(url)
    cur = conn.cursor()

    cur.execute("DROP TABLE IF EXISTS suppliers_filtered")
    cur.execute(
        """
        CREATE TABLE suppliers_filtered (
            SUPPLIER_NPI TEXT,
            SUPPLIER_NAME TEXT
        )
        """
    )
    if npis:
        cur.execute(
            """
            INSERT INTO suppliers_filtered (SUPPLIER_NPI, SUPPLIER_NAME)
            SELECT SUPPLIER_NPI, SUPPLIER_NAME FROM suppliers WHERE SUPPLIER_NPI = ANY(%s)
            """,
            (list(npis),),
        )
    cur.execute("SELECT COUNT(*) FROM suppliers_filtered")
    count_s = cur.fetchone()[0]
    print(f"Created suppliers_filtered: {count_s} rows.")

    cur.execute("DROP TABLE IF EXISTS services_filtered")
    cur.execute(
        """
        CREATE TABLE services_filtered (
            SERVICE_CODE TEXT,
            SERVICE_SHORT_DESC TEXT
        )
        """
    )
    if codes:
        cur.execute(
            """
            INSERT INTO services_filtered (SERVICE_CODE, SERVICE_SHORT_DESC)
            SELECT SERVICE_CODE, SERVICE_SHORT_DESC FROM services WHERE SERVICE_CODE = ANY(%s)
            """,
            (list(codes),),
        )
    cur.execute("SELECT COUNT(*) FROM services_filtered")
    count_r = cur.fetchone()[0]
    print(f"Created services_filtered: {count_r} rows.")

    conn.commit()
    cur.close()
    conn.close()


def main() -> None:
    db_url = os.environ.get(
        "GC_TRACKER_DATABASE_URL",
        "mysql://root:root@localhost/hss_gc_tracker",
    )
    parquet_path = PARQUET_PATH

    if not Path(parquet_path).exists():
        print(f"Parquet file not found: {parquet_path}", file=sys.stderr)
        print("Set PARQUET_PATH if the file is elsewhere.", file=sys.stderr)
        sys.exit(1)

    url_lower = db_url.strip().lower()
    if url_lower.startswith("mysql"):
        run_mysql(db_url, parquet_path)
    elif url_lower.startswith("postgresql"):
        run_postgres(db_url, parquet_path)
    else:
        run_sqlite(db_url, parquet_path)

    print("Done.")


if __name__ == "__main__":
    main()
