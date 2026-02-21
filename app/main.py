"""FastAPI application exposing Medicaid claims Parquet via DuckDB."""

from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse

from app.db import get_connection, get_total_rows, get_provider_summary, query, PARQUET_PATH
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
        "app": "/app",
    }


@app.get("/app")
async def app_page():
    """Serve the NPI lookup frontend."""
    path = Path(__file__).resolve().parent / "static" / "index.html"
    if not path.exists():
        raise HTTPException(status_code=404, detail="Frontend not found")
    return FileResponse(path)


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
