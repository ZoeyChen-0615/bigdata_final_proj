#!/usr/bin/env bash
# Usage: scripts/start_producer.sh [producer args]   e.g.  --rate 5 --limit 500 --inject-anomalies --run-id demo1
# Default (no args): 5 events/s, anomaly injection on, loop forever (Ctrl-C to stop).
set -euo pipefail
cd "$(dirname "$0")/.."
if [ $# -eq 0 ]; then set -- --rate 5 --inject-anomalies --loop; fi
docker compose --profile producer run --rm producer "$@"
