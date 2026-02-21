# HSS Medicaid Claims API

FastAPI service that exposes the Medicaid claims Parquet dataset (`medicaid.parquet`, 250M+ records) via HTTP using DuckDB for fast, server-side querying.

## Dataset schema

| Column | Type | Description |
|--------|------|-------------|
| `BILLING_PROVIDER_NPI_NUM` | VARCHAR | Billing provider NPI |
| `SERVICING_PROVIDER_NPI_NUM` | VARCHAR | Servicing provider NPI |
| `HCPCS_CODE` | VARCHAR | HCPCS procedure code |
| `CLAIM_FROM_MONTH` | VARCHAR | Claim month |
| `TOTAL_UNIQUE_BENEFICIARIES` | BIGINT | Unique beneficiaries |
| `TOTAL_CLAIMS` | BIGINT | Claim count |
| `TOTAL_PAID` | DOUBLE | Total paid amount |

## Setup

```bash
cd /home/yfarveaz/projects/hss-python
python3 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

## Run

```bash
uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
```

- API: http://localhost:8000  
- Interactive docs: http://localhost:8000/docs  

## Configuration

| Variable        | Default              | Description                    |
|----------------|----------------------|--------------------------------|
| `PARQUET_PATH` | `./medicaid.parquet` | Absolute or relative path to the Parquet file |

Example:

```bash
PARQUET_PATH=/data/medicaid.parquet uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## Endpoints

| Method | Path     | Description |
|--------|----------|-------------|
| GET    | `/`      | Service info and links |
| GET    | `/schema`| Column names and types |
| GET    | `/data`  | Paginated rows (query params: `limit`, `offset`, `columns`, `where`, `order_by`) |
| GET    | `/health`| Health check |

### Querying `/data`

- **limit** (default 100, max 10000): page size  
- **offset** (default 0): skip N rows  
- **columns**: comma-separated column names; omit for all. Must be from the schema above.  
- **where**: SQL `WHERE` expression (e.g. `HCPCS_CODE = '99213'`, `TOTAL_PAID > 1000`)  
- **order_by**: SQL `ORDER BY` expression (e.g. `TOTAL_PAID DESC`, `CLAIM_FROM_MONTH`)  

Examples:

```bash
# First 10 rows, all columns
curl "http://localhost:8000/data?limit=10"

# Specific columns only
curl "http://localhost:8000/data?limit=100&columns=HCPCS_CODE,CLAIM_FROM_MONTH,TOTAL_PAID"

# Filter by HCPCS code and sort by total paid descending
curl "http://localhost:8000/data?limit=50&where=HCPCS_CODE%20%3D%20%2799213%27&order_by=TOTAL_PAID%20DESC"

# Filter by claim month and minimum paid amount
curl "http://localhost:8000/data?limit=100&where=CLAIM_FROM_MONTH%20%3D%20%272024-01%27%20AND%20TOTAL_PAID%20%3E%201000"
```

## Integration

Other applications can call this API over HTTP. Use the same query parameters as above. Responses are JSON:

```json
{
  "data": [
    {
      "BILLING_PROVIDER_NPI_NUM": "1234567890",
      "SERVICING_PROVIDER_NPI_NUM": "1234567890",
      "HCPCS_CODE": "99213",
      "CLAIM_FROM_MONTH": "2024-01",
      "TOTAL_UNIQUE_BENEFICIARIES": 150,
      "TOTAL_CLAIMS": 1200,
      "TOTAL_PAID": 45000.0
    }
  ],
  "meta": { "limit": 100, "offset": 0, "total": 250000000, "returned": 1 }
}
```

Invalid column names in the `columns` parameter return `400` with a list of allowed columns.
