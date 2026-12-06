#!/usr/bin/env bash
# Convenience: scripts/psql.sh -c "select ..."
cd "$(dirname "$0")/.."
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" "$@"' _ "$@"
