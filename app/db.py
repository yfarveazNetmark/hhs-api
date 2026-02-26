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

# Summary Parquet files (built by scripts/build_service_summaries.py)
_PARQUET_DIR = Path(PARQUET_PATH).resolve().parent
SUMMARY_YEARLY_PATH = str(_PARQUET_DIR / "yearly_service_averages.parquet")
SUMMARY_MONTHLY_PATH = str(_PARQUET_DIR / "monthly_service_averages.parquet")

# Supplier details Parquet (project root)
SUPPLIER_DETAILS_PATH = str(Path(__file__).resolve().parent.parent / "Supplier_Details.parquet")

# Dashboard period (2024-07 to 2024-12)
DASHBOARD_MONTHS = ("2024-07", "2024-08", "2024-09", "2024-10", "2024-11", "2024-12")

# Logical roles for Supplier_Details.parquet; map to actual column names via discovery.
SUPPLIER_DETAILS_COLUMN_CANDIDATES: dict[str, list[str]] = {
    "npi": ["SUPPLIER_NPI", "BILLING_PROVIDER_NPI_NUM", "NPI"],
    "name": ["SUPPLIER_NAME", "PROVIDER_NAME", "NAME"],
    "service_code": ["SERVICE_CODE", "HCPCS_CODE", "HCPCS"],
    "month": ["PAID_MONTH", "CLAIM_FROM_MONTH", "MONTH", "CLAIM_MONTH"],
    "claims": ["CLAIM_COUNT", "TOTAL_CLAIMS", "CLAIMS"],
    "payout": ["TOTAL_PAID_AMOUNT", "TOTAL_PAID", "PAID", "PAYOUT"],
}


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


def execute_sql(con: duckdb.DuckDBPyConnection, sql: str) -> list[dict[str, Any]]:
    """
    Execute a SQL query against the data view and return rows as list of dicts.
    Only SELECT is allowed. Returns JSON-serializable values.
    """
    sql_stripped = sql.strip().upper()
    if not sql_stripped.startswith("SELECT"):
        raise ValueError("Only SELECT queries are allowed")
    rel = con.execute(sql)
    rows = rel.fetchall()
    if rel.description:
        col_names = [d[0] for d in rel.description]
    else:
        col_names = []
    result = []
    for row in rows:
        out = {}
        for i, val in enumerate(row):
            if i < len(col_names):
                # Make JSON-serializable (e.g. numpy types from DuckDB)
                if hasattr(val, "item"):
                    val = val.item()
                out[col_names[i]] = val
        result.append(out)
    return result


def get_summary_connection() -> duckdb.DuckDBPyConnection:
    """Return a DuckDB connection with yearly and monthly summary views. Raises FileNotFoundError if missing."""
    ypath = Path(SUMMARY_YEARLY_PATH)
    mpath = Path(SUMMARY_MONTHLY_PATH)
    if not ypath.exists():
        raise FileNotFoundError(
            f"Summary not found: {SUMMARY_YEARLY_PATH}. Run scripts/build_service_summaries.py first."
        )
    if not mpath.exists():
        raise FileNotFoundError(
            f"Summary not found: {SUMMARY_MONTHLY_PATH}. Run scripts/build_service_summaries.py first."
        )
    con = duckdb.connect(":memory:")
    con.execute(f"CREATE VIEW yearly AS SELECT * FROM read_parquet('{ypath.as_posix()}')")
    con.execute(f"CREATE VIEW monthly AS SELECT * FROM read_parquet('{mpath.as_posix()}')")
    return con


def get_chart_top_services_by_year(
    con: duckdb.DuckDBPyConnection, top_n: int = 50
) -> dict[str, Any]:
    """
    Top N services by average_paid per year. Returns years list and by_year[year] = list of
    {service_code, service_short_desc, average_paid, average_paid_overall}.
    average_paid_overall is that service's average across all years (from the summary Parquet).
    """
    # Overall average per service (across all years in the summary)
    overall_rows = con.execute(
        """
        SELECT SERVICE_CODE, AVG(average_paid) AS avg_overall
        FROM yearly
        GROUP BY SERVICE_CODE
        """
    ).fetchall()
    overall_by_code = {str(r[0]): round(float(r[1]), 2) if r[1] is not None else 0 for r in overall_rows}

    years_rows = con.execute("SELECT DISTINCT year FROM yearly ORDER BY year").fetchall()
    years = [int(r[0]) for r in years_rows]
    by_year: dict[int, list[dict[str, Any]]] = {}
    for year in years:
        rows = con.execute(
            """
            SELECT SERVICE_CODE, SERVICE_SHORT_DESC, average_paid
            FROM yearly
            WHERE year = ?
            ORDER BY average_paid DESC
            LIMIT ?
            """,
            [year, top_n],
        ).fetchall()
        by_year[year] = [
            {
                "service_code": str(r[0]),
                "service_short_desc": str(r[1] or ""),
                "average_paid": round(float(r[2]), 2) if r[2] is not None else 0,
                "average_paid_overall": overall_by_code.get(str(r[0]), 0),
            }
            for r in rows
        ]
    return {"years": years, "by_year": by_year}


def get_chart_top_services_monthly_7years(
    con: duckdb.DuckDBPyConnection, top_n: int = 50
) -> dict[str, Any]:
    """
    Top N services by overall average_paid; then for each of the last 7 years, 12 months of total average_paid.
    Returns years (last 7), months (1-12), series = list of { year, values: [12 numbers] }.
    """
    # Identify top N service codes by total average_paid across all months (or by mean)
    top_codes_rows = con.execute(
        """
        SELECT SERVICE_CODE, SUM(average_paid) AS total
        FROM monthly
        GROUP BY SERVICE_CODE
        ORDER BY total DESC
        LIMIT ?
        """,
        [top_n],
    ).fetchall()
    top_codes = [str(r[0]) for r in top_codes_rows]
    if not top_codes:
        return {"years": [], "months": list(range(1, 13)), "series": []}

    # Last 7 distinct years from monthly (claim_from_month is YYYY-MM)
    year_rows = con.execute(
        """
        SELECT DISTINCT CAST(SUBSTR(claim_from_month, 1, 4) AS INT) AS y
        FROM monthly
        ORDER BY y DESC
        LIMIT 7
        """
    ).fetchall()
    chart_years = sorted([int(r[0]) for r in year_rows])

    # For each year, get 12 months: sum of average_paid for top_codes in that year-month
    # Build a temp table of top codes for the IN filter
    con.execute("CREATE TEMP TABLE _top (code VARCHAR)")
    for c in top_codes:
        con.execute("INSERT INTO _top VALUES (?)", [c])

    series = []
    for year in chart_years:
        values = []
        for month in range(1, 13):
            yyyy_mm = f"{year}-{month:02d}"
            row = con.execute(
                """
                SELECT COALESCE(SUM(monthly.average_paid), 0)
                FROM monthly
                INNER JOIN _top t ON monthly.SERVICE_CODE = t.code
                WHERE monthly.claim_from_month = ?
                """,
                [yyyy_mm],
            ).fetchone()
            values.append(round(float(row[0]), 2) if row else 0)
        series.append({"year": year, "values": values})

    con.execute("DROP TABLE _top")
    return {
        "years": chart_years,
        "months": list(range(1, 13)),
        "series": series,
    }


def get_supplier_details_connection() -> duckdb.DuckDBPyConnection:
    """Return a DuckDB connection with supplier_details view. Raises FileNotFoundError if missing."""
    path = Path(SUPPLIER_DETAILS_PATH)
    if not path.exists():
        raise FileNotFoundError(f"Supplier details Parquet not found: {path}")
    con = duckdb.connect(":memory:")
    con.execute(f"CREATE VIEW supplier_details AS SELECT * FROM read_parquet('{path.as_posix()}')")
    return con


def get_supplier_details_schema(con: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    """Return list of {name, type} for the supplier_details view."""
    rows = con.execute("DESCRIBE SELECT * FROM supplier_details LIMIT 0").fetchall()
    return [{"name": row[0], "type": row[1]} for row in rows]


def get_supplier_details(
    con: duckdb.DuckDBPyConnection,
    limit: int = 100,
    offset: int = 0,
) -> tuple[list[dict[str, Any]], int]:
    """Return paginated rows from supplier_details view as list of dicts, and total count."""
    total = con.execute("SELECT COUNT(*) FROM supplier_details").fetchone()[0]
    rel = con.execute(
        "SELECT * FROM supplier_details ORDER BY 1 LIMIT ? OFFSET ?",
        [limit, offset],
    )
    rows = rel.fetchall()
    col_names = [d[0] for d in rel.description] if rel.description else []
    result = []
    for row in rows:
        out = {}
        for i, val in enumerate(row):
            if i < len(col_names):
                if hasattr(val, "item"):
                    val = val.item()
                out[col_names[i]] = val
        result.append(out)
    return result, total


def _resolve_supplier_columns(schema_names: list[str]) -> dict[str, str]:
    """Map logical roles to actual column names from Supplier_Details schema."""
    schema_set = {s.upper() for s in schema_names}
    mapping: dict[str, str] = {}
    for role, candidates in SUPPLIER_DETAILS_COLUMN_CANDIDATES.items():
        for c in candidates:
            if c.upper() in schema_set:
                mapping[role] = next(n for n in schema_names if n.upper() == c.upper())
                break
    required = {"npi", "service_code", "claims", "payout"}
    missing = required - set(mapping)
    if missing:
        raise ValueError(
            f"Supplier_Details.parquet missing required columns for: {missing}. "
            f"Schema has: {schema_names}. Expected one of per role: {SUPPLIER_DETAILS_COLUMN_CANDIDATES}"
        )
    return mapping


def get_dashboard_connection() -> duckdb.DuckDBPyConnection:
    """Return a DuckDB connection with global_data (medicaid 2024-07–2024-12) and supplier_data."""
    med_path = Path(PARQUET_PATH)
    sup_path = Path(SUPPLIER_DETAILS_PATH)
    if not med_path.exists():
        raise FileNotFoundError(f"Parquet file not found: {med_path}")
    if not sup_path.exists():
        raise FileNotFoundError(f"Supplier details Parquet not found: {sup_path}")

    con = duckdb.connect(":memory:")
    med_posix = med_path.as_posix()
    months_list = ", ".join(f"'{m}'" for m in DASHBOARD_MONTHS)
    con.execute(
        f"""
        CREATE VIEW global_data AS
        SELECT * FROM read_parquet('{med_posix}')
        WHERE "CLAIM_FROM_MONTH" IN ({months_list})
        """
    )

    con.execute(f"CREATE VIEW _supplier_raw AS SELECT * FROM read_parquet('{sup_path.as_posix()}')")
    schema_rows = con.execute("DESCRIBE SELECT * FROM _supplier_raw LIMIT 0").fetchall()
    schema_names = [r[0] for r in schema_rows]
    col_map = _resolve_supplier_columns(schema_names)

    npi_col = f'"{col_map["npi"]}"'
    svc_col = f'"{col_map["service_code"]}"'
    claims_col = f'"{col_map["claims"]}"'
    payout_col = f'"{col_map["payout"]}"'
    name_col = f'"{col_map["name"]}"' if "name" in col_map else "NULL"
    month_col = col_map.get("month")
    claims_cast = f"TRY_CAST({claims_col} AS BIGINT)"
    payout_cast = f"TRY_CAST({payout_col} AS DOUBLE)"
    if month_col:
        month_quoted = f'"{month_col}"'
        con.execute(
            f"""
            CREATE VIEW supplier_data AS
            SELECT {npi_col} AS npi, {name_col} AS supplier_name, {svc_col} AS service_code,
                   {month_quoted} AS claim_from_month, {claims_cast} AS total_claims, {payout_cast} AS total_paid
            FROM _supplier_raw
            WHERE {month_quoted} IN ({months_list})
            """
        )
    else:
        con.execute(
            f"""
            CREATE VIEW supplier_data AS
            SELECT {npi_col} AS npi, {name_col} AS supplier_name, {svc_col} AS service_code,
                   NULL AS claim_from_month, {claims_cast} AS total_claims, {payout_cast} AS total_paid
            FROM _supplier_raw
            """
        )

    yearly_path = Path(SUMMARY_YEARLY_PATH)
    if yearly_path.exists():
        con.execute(
            f"""
            CREATE VIEW _service_names AS
            SELECT DISTINCT SERVICE_CODE, SERVICE_SHORT_DESC
            FROM read_parquet('{yearly_path.as_posix()}')
            WHERE SERVICE_CODE IS NOT NULL
            """
        )
    else:
        con.execute(
            "CREATE TABLE _service_names (SERVICE_CODE VARCHAR, SERVICE_SHORT_DESC VARCHAR)"
        )
    return con


def get_supplier_dashboard_stats(con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """For period 2024-07 to 2024-12: global/supplier claims, payouts, unique NPIs and service codes."""
    global_row = con.execute(
        """
        SELECT COALESCE(SUM("TOTAL_CLAIMS"), 0) AS claims, COALESCE(SUM("TOTAL_PAID"), 0) AS payout
        FROM global_data
        """
    ).fetchone()
    supplier_row = con.execute(
        """
        SELECT COALESCE(SUM(total_claims), 0) AS claims, COALESCE(SUM(total_paid), 0) AS payout,
               COUNT(DISTINCT npi) AS unique_npi, COUNT(DISTINCT service_code) AS unique_service_codes
        FROM supplier_data
        """
    ).fetchone()
    return {
        "period_start": DASHBOARD_MONTHS[0],
        "period_end": DASHBOARD_MONTHS[-1],
        "global_claims": int(global_row[0]) if global_row else 0,
        "global_payout": round(float(global_row[1]), 2) if global_row and global_row[1] is not None else 0.0,
        "supplier_claims": int(supplier_row[0]) if supplier_row else 0,
        "supplier_payout": round(float(supplier_row[1]), 2) if supplier_row and supplier_row[1] is not None else 0.0,
        "unique_supplier_npi": int(supplier_row[2]) if supplier_row and supplier_row[2] is not None else 0,
        "unique_service_codes": int(supplier_row[3]) if supplier_row and supplier_row[3] is not None else 0,
    }


def get_claims_by_month(con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """Return GC and global claims count per month for 2024-07 to 2024-12."""
    months = list(DASHBOARD_MONTHS)
    gc_claims: list[int] = []
    global_claims_list: list[int] = []
    for m in months:
        row_sup = con.execute(
            "SELECT COALESCE(SUM(total_claims), 0) FROM supplier_data WHERE claim_from_month = ?", [m]
        ).fetchone()
        row_glob = con.execute(
            'SELECT COALESCE(SUM("TOTAL_CLAIMS"), 0) FROM global_data WHERE "CLAIM_FROM_MONTH" = ?', [m]
        ).fetchone()
        gc_claims.append(int(row_sup[0]) if row_sup and row_sup[0] is not None else 0)
        global_claims_list.append(int(row_glob[0]) if row_glob and row_glob[0] is not None else 0)
    return {"months": months, "gc_claims": gc_claims, "global_claims": global_claims_list}


SUPPLIER_COMPARISON_SORT_COLUMNS = frozenset(
    {"supplier_claims", "global_claims", "supplier_avg_payout", "global_avg_payout"}
)


def get_supplier_comparison_table(
    con: duckdb.DuckDBPyConnection,
    limit: int = 100,
    offset: int = 0,
    service_code: str | None = None,
    supplier_name: str | None = None,
    month: str | None = None,
    sort_by: str = "supplier_claims",
    sort_order: str = "desc",
) -> tuple[list[dict[str, Any]], int]:
    """One row per (supplier NPI, name, service code): supplier vs global claims and average payout. Optional filters."""
    if sort_by not in SUPPLIER_COMPARISON_SORT_COLUMNS:
        sort_by = "supplier_claims"
    sort_order = sort_order.lower() if sort_order.lower() in ("asc", "desc") else "desc"

    supplier_where_parts: list[str] = []
    supplier_params: list[Any] = []
    if service_code and service_code.strip():
        supplier_where_parts.append("service_code = ?")
        supplier_params.append(service_code.strip())
    if supplier_name and supplier_name.strip():
        supplier_where_parts.append("(supplier_name ILIKE '%' || ? || '%' OR npi LIKE '%' || ? || '%')")
        supplier_params.append(supplier_name.strip())
        supplier_params.append(supplier_name.strip())
    if month and month.strip():
        supplier_where_parts.append("claim_from_month = ?")
        supplier_params.append(month.strip())
    supplier_where_sql = " WHERE " + " AND ".join(supplier_where_parts) if supplier_where_parts else ""

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE _supplier_agg AS
        SELECT npi, MAX(supplier_name) AS supplier_name, service_code,
               SUM(total_claims) AS supplier_claims, SUM(total_paid) AS supplier_payout
        FROM supplier_data {supplier_where_sql}
        GROUP BY npi, service_code
        """,
        supplier_params,
    )
    global_where_sql = ' WHERE "CLAIM_FROM_MONTH" = ?' if month and month.strip() else ""
    global_params: list[Any] = [month.strip()] if month and month.strip() else []
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE _global_agg AS
        SELECT "BILLING_PROVIDER_NPI_NUM" AS npi, "HCPCS_CODE" AS service_code,
               SUM("TOTAL_CLAIMS") AS global_claims, SUM("TOTAL_PAID") AS global_payout
        FROM global_data {global_where_sql}
        GROUP BY "BILLING_PROVIDER_NPI_NUM", "HCPCS_CODE"
        """,
        global_params,
    )
    total = con.execute(
        "SELECT COUNT(*) FROM _supplier_agg s INNER JOIN _global_agg g ON s.npi = g.npi AND s.service_code = g.service_code"
    ).fetchone()[0]

    order_sql = f"ORDER BY {sort_by} {sort_order}, s.npi, s.service_code"
    rel = con.execute(
        f"""
        SELECT s.npi AS supplier_npi, s.supplier_name, s.service_code, sn.SERVICE_SHORT_DESC AS service_name,
               s.supplier_claims, g.global_claims,
               CASE WHEN s.supplier_claims > 0 THEN s.supplier_payout / s.supplier_claims ELSE 0 END AS supplier_avg_payout,
               CASE WHEN g.global_claims > 0 THEN g.global_payout / g.global_claims ELSE 0 END AS global_avg_payout
        FROM _supplier_agg s
        INNER JOIN _global_agg g ON s.npi = g.npi AND s.service_code = g.service_code
        LEFT JOIN _service_names sn ON s.service_code = sn.SERVICE_CODE
        {order_sql}
        LIMIT ? OFFSET ?
        """,
        [limit, offset],
    )
    rows = rel.fetchall()
    col_names = [d[0] for d in rel.description] if rel.description else []
    result = []
    for row in rows:
        out = {}
        for i, val in enumerate(row):
            if i < len(col_names):
                if hasattr(val, "item"):
                    val = val.item()
                key = col_names[i]
                if key in ("supplier_avg_payout", "global_avg_payout") and val is not None:
                    val = round(float(val), 2)
                out[key] = val
        result.append(out)
    return result, total
