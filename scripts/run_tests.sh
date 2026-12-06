#!/usr/bin/env bash
# Unit + data tests (Spark ETL, producer, replay data) inside the Spark image, then API integration tests if the stack is up.
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose --profile jobs run --rm -e PYTHONPATH=/app:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip batch \
  python3 -m pytest -v -p no:cacheprovider tests/test_etl.py tests/test_producer.py tests/test_fixture_and_replay.py
if curl -fs localhost:8000/health >/dev/null 2>&1 || curl -s -o /dev/null -w '%{http_code}' localhost:8000/health | grep -q 503; then
  docker compose run --rm --no-deps -e API_URL=http://api:8000 --entrypoint python api -m pytest -v -p no:cacheprovider tests/test_api_integration.py
else
  echo "API not running: skipping integration tests (docker compose up -d api)"
fi
