"""FastAPI application exposing Medicaid claims Parquet via DuckDB."""

from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from pydantic import BaseModel

from app.db import (
    PARQUET_PATH,
    get_connection,
    get_total_rows,
    get_provider_summary,
    query,
    execute_sql,
    get_summary_connection,
    get_chart_top_services_by_year,
    get_chart_top_services_monthly_7years,
    get_supplier_details_connection,
    get_supplier_details_schema,
    get_supplier_details,
    get_dashboard_connection,
    get_supplier_dashboard_stats,
    get_supplier_comparison_table,
    get_claims_by_month,
)
from app.schema import COLUMNS, SchemaResponse, DataResponse, validate_columns


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Ensure DuckDB connection works at startup; no persistent connection held."""
    con = get_connection()
    con.execute("SELECT 1 FROM data LIMIT 1").fetchone()
    con.close()
    yield
    # no cleanup needed


app = FastAPI(
    title="HSS Medicaid Claims API",
    description="Query Medicaid claims Parquet (250M+ rows) via DuckDB. Columns: BILLING_PROVIDER_NPI_NUM, SERVICING_PROVIDER_NPI_NUM, HCPCS_CODE, CLAIM_FROM_MONTH, TOTAL_UNIQUE_BENEFICIARIES, TOTAL_CLAIMS, TOTAL_PAID.",
    version="0.1.0",
    lifespan=lifespan,
)


def _get_conn():
    """Per-request connection (DuckDB is fast on Parquet, no connection pool needed)."""
    return get_connection()


@app.get("/")
async def root() -> dict[str, str]:
    return {
        "service": "HSS Medicaid Claims API",
        "docs": "/docs",
        "schema": "/schema",
        "data": "/data",
        "query": "POST /query",
        "app": "/app",
        "app_top_services_by_year": "/app/top-services-by-year",
        "app_top_services_monthly_7years": "/app/top-services-monthly-7years",
        "supplier_details": "/api/supplier-details",
        "dashboard": "/app/dashboard",
        "dashboard_comparison": "/app/dashboard/comparison",
    }


@app.get("/app")
async def app_page():
    """Serve the NPI lookup frontend."""
    path = Path(__file__).resolve().parent / "static" / "index.html"
    if not path.exists():
        raise HTTPException(status_code=404, detail="Frontend not found")
    return FileResponse(path)


@app.get("/app/top-services-by-year")
async def page_top_services_by_year():
    """Serve the top 50 avg_paid services bar chart (year-wise) page."""
    path = Path(__file__).resolve().parent / "static" / "top-services-by-year.html"
    if not path.exists():
        raise HTTPException(status_code=404, detail="Page not found")
    return FileResponse(path)


@app.get("/app/top-services-monthly-7years")
async def page_top_services_monthly_7years():
    """Serve the top 50 services across 12 months for 7 years page."""
    path = Path(__file__).resolve().parent / "static" / "top-services-monthly-7years.html"
    if not path.exists():
        raise HTTPException(status_code=404, detail="Page not found")
    return FileResponse(path)


@app.get("/app/dashboard")
async def page_dashboard():
    """Serve the supplier dashboard statistics page."""
    path = Path(__file__).resolve().parent / "static" / "dashboard.html"
    if not path.exists():
        raise HTTPException(status_code=404, detail="Page not found")
    return FileResponse(path)


@app.get("/app/dashboard/comparison")
async def page_dashboard_comparison():
    """Serve the supplier vs global comparison table page."""
    path = Path(__file__).resolve().parent / "static" / "dashboard-comparison.html"
    if not path.exists():
        raise HTTPException(status_code=404, detail="Page not found")
    return FileResponse(path)


@app.get("/api/supplier-details")
async def supplier_details(
    limit: int = Query(100, ge=1, le=10_000),
    offset: int = Query(0, ge=0),
) -> dict:
    """Paginated view of Supplier_Details.parquet. Returns schema, data rows, and meta."""
    try:
        con = get_supplier_details_connection()
        try:
            schema_cols = get_supplier_details_schema(con)
            rows, total = get_supplier_details(con, limit=limit, offset=offset)
            return {
                "schema": schema_cols,
                "data": rows,
                "meta": {"limit": limit, "offset": offset, "total": total, "returned": len(rows)},
            }
        finally:
            con.close()
    except FileNotFoundError as e:
        raise HTTPException(status_code=503, detail=str(e))


@app.get("/api/dashboard/supplier-stats")
async def api_dashboard_supplier_stats() -> dict:
    """Statistics for 2024-07–2024-12: global vs supplier claims, payouts, unique NPIs and service codes."""
    try:
        con = get_dashboard_connection()
        try:
            return get_supplier_dashboard_stats(con)
        finally:
            con.close()
    except FileNotFoundError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/api/dashboard/claims-by-month")
async def api_dashboard_claims_by_month() -> dict:
    """GC and global claims count per month (2024-07 to 2024-12) for the widgets."""
    try:
        con = get_dashboard_connection()
        try:
            return get_claims_by_month(con)
        finally:
            con.close()
    except FileNotFoundError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/api/dashboard/supplier-comparison")
async def api_dashboard_supplier_comparison(
    limit: int = Query(100, ge=1, le=2000),
    offset: int = Query(0, ge=0),
    service_code: str | None = Query(None, description="Filter by exact service code"),
    supplier_name: str | None = Query(None, description="Filter by supplier name or NPI (partial)"),
    month: str | None = Query(None, description="Filter by month (e.g. 2024-07)"),
    sort_by: str = Query(
        "supplier_claims",
        description="Sort by: supplier_claims, global_claims, supplier_avg_payout, global_avg_payout",
    ),
    sort_order: str = Query("desc", description="Sort order: asc or desc"),
) -> dict:
    """Paginated comparison table: supplier NPI, name, service code, claims and average payout vs global."""
    try:
        con = get_dashboard_connection()
        try:
            rows, total = get_supplier_comparison_table(
                con,
                limit=limit,
                offset=offset,
                service_code=service_code,
                supplier_name=supplier_name,
                month=month,
                sort_by=sort_by,
                sort_order=sort_order,
            )
            return {
                "data": rows,
                "meta": {"limit": limit, "offset": offset, "total": total, "returned": len(rows)},
            }
        finally:
            con.close()
    except FileNotFoundError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/api/charts/top-services-by-year")
async def api_chart_top_services_by_year(
    top_n: int = Query(50, ge=1, le=200),
) -> dict:
    """Top N services by average_paid per year for the bar chart."""
    try:
        con = get_summary_connection()
        try:
            return get_chart_top_services_by_year(con, top_n=top_n)
        finally:
            con.close()
    except FileNotFoundError as e:
        raise HTTPException(status_code=503, detail=str(e))


@app.get("/api/charts/top-services-monthly-7years")
async def api_chart_top_services_monthly_7years(
    top_n: int = Query(50, ge=1, le=200),
) -> dict:
    """Top N services: monthly average_paid across 12 months for the last 7 years."""
    try:
        con = get_summary_connection()
        try:
            return get_chart_top_services_monthly_7years(con, top_n=top_n)
        finally:
            con.close()
    except FileNotFoundError as e:
        raise HTTPException(status_code=503, detail=str(e))


@app.get("/schema", response_model=SchemaResponse)
async def schema() -> SchemaResponse:
    """Return column names/types and total row count for the Medicaid claims dataset."""
    try:
        con = _get_conn()
        try:
            total_rows = get_total_rows(con)
            return SchemaResponse(path=PARQUET_PATH, total_rows=total_rows, columns=COLUMNS)
        finally:
            con.close()
    except FileNotFoundError as e:
        raise HTTPException(status_code=503, detail=str(e))


@app.get("/data", response_model=DataResponse)
async def data(
    limit: int = Query(100, ge=1, le=10_000),
    offset: int = Query(0, ge=0),
    columns: str | None = Query(
        None,
        description="Comma-separated column names; omit for all. Allowed: BILLING_PROVIDER_NPI_NUM, SERVICING_PROVIDER_NPI_NUM, HCPCS_CODE, CLAIM_FROM_MONTH, TOTAL_UNIQUE_BENEFICIARIES, TOTAL_CLAIMS, TOTAL_PAID",
    ),
    where: str | None = Query(
        None,
        description="SQL WHERE clause (e.g. HCPCS_CODE = '99213', TOTAL_PAID > 1000)",
    ),
    order_by: str | None = Query(
        None,
        description="SQL ORDER BY (e.g. TOTAL_PAID DESC, CLAIM_FROM_MONTH)",
    ),
) -> DataResponse:
    """
    Paginated Medicaid claims rows. Validate column names against the known schema.
    """
    try:
        col_list = [c.strip() for c in columns.split(",")] if columns else None
        col_list = validate_columns(col_list)
        con = _get_conn()
        try:
            rows, total = query(
                con,
                columns=col_list,
                limit=limit,
                offset=offset,
                where=where or None,
                order_by=order_by,
            )
            return DataResponse(
                data=rows,
                meta={"limit": limit, "offset": offset, "total": total, "returned": len(rows)},
            )
        finally:
            con.close()
    except FileNotFoundError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/api/summary/{npi}")
async def provider_summary(npi: str) -> dict:
    """
    Summary for a billing provider NPI: totals and breakdowns by HCPCS and month.
    """
    if not npi or not npi.strip():
        raise HTTPException(status_code=400, detail="NPI is required")
    try:
        con = _get_conn()
        try:
            return get_provider_summary(con, npi)
        finally:
            con.close()
    except FileNotFoundError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


class SqlQueryBody(BaseModel):
    """Body for POST /query: raw SQL run against the Parquet-backed data view."""

    sql_query: str


@app.post("/query")
async def run_query(body: SqlQueryBody) -> dict:
    """
    Execute a SQL query on the Parquet data. Only SELECT is allowed.
    The table is exposed as view 'data'. Returns rows as JSON.
    """
    if not (body.sql_query and body.sql_query.strip()):
        raise HTTPException(status_code=400, detail="sql_query is required")
    try:
        con = _get_conn()
        try:
            rows = execute_sql(con, body.sql_query.strip())
            return {"data": rows, "count": len(rows)}
        finally:
            con.close()
    except FileNotFoundError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/health")
async def health() -> dict[str, str]:
    """Health check for load balancers / orchestration."""
    try:
        con = _get_conn()
        con.execute("SELECT 1 FROM data LIMIT 1").fetchone()
        con.close()
        return {"status": "ok"}
    except Exception as e:
        raise HTTPException(status_code=503, detail=str(e))
