#!/usr/bin/env bash
# Local (no-Docker) dev runner: uvicorn + SQLite under data/app.db
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data
export DATABASE_URL="${DATABASE_URL:-sqlite:///./data/app.db}"
export SAMPLE_BASE_URL="${SAMPLE_BASE_URL:-http://127.0.0.1:8000}"
exec .venv/bin/python -I -m uvicorn app.main:app --host 0.0.0.0 --port 8000
