#!/usr/bin/env bash
# 00_setup.sh - environment setup for Linux, macOS and Git Bash
# Usage: bash 00_setup.sh
set -euo pipefail

CONTAINER="pncp_postgres"
DB="pncp_controladoria"
USER="postgres"

echo "[1/7] checking docker and python3"
command -v docker >/dev/null 2>&1 || { echo "docker not found"; exit 1; }
command -v python3 >/dev/null 2>&1 || { echo "python3 not found"; exit 1; }

echo "[2/7] starting the database"
docker compose up -d
for _ in $(seq 1 30); do
  if docker exec "$CONTAINER" pg_isready -U "$USER" -d "$DB" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

echo "[3/7] creating .env when absent"
if [ ! -f .env ]; then
  cp .env.example .env
  echo "fill POSTGRES_PASSWORD in .env and run again"
  exit 0
fi

echo "[4/7] creating the virtual environment"
[ -d .venv ] || python3 -m venv .venv
# shellcheck disable=SC1091
source .venv/bin/activate
python -m pip install --upgrade pip --quiet
python -m pip install -r requirements.txt --quiet

echo "[5/7] running the pipeline"
if [ ! -d data/raw ] || [ -z "$(ls -A data/raw 2>/dev/null)" ]; then
  echo "data/raw is empty: place compras.csv, itens.csv and resultados.csv there"
  exit 1
fi
python ./02_etl_pncp.py --raw ./data/raw --output ./output

echo "[6/7] applying the evidence views"
docker cp ./03_views_evidencia.sql "$CONTAINER":/tmp/03_views_evidencia.sql
docker exec -i "$CONTAINER" psql -U "$USER" -d "$DB" -v ON_ERROR_STOP=1 -f /tmp/03_views_evidencia.sql

echo "[7/7] running the tests"
python -m pytest tests/ -v

echo "setup finished"