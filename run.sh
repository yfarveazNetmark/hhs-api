#!/usr/bin/env bash
# Run the Parquet API (uses .venv if present; else ensure uvicorn is on PATH)
cd "$(dirname "$0")"
if [[ -x .venv/bin/python ]]; then
  exec .venv/bin/python -m uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
else
  exec uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
fi
