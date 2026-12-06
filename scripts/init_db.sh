#!/usr/bin/env bash
# Start Postgres (waits for healthcheck) and apply the repeatable schema.
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] || { echo "missing .env (cp .env.example .env)"; exit 1; }
docker compose up -d --wait postgres
docker compose exec -T postgres sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < sql/postgres_init.sql
echo "schema initialised"
