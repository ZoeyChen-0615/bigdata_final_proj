#!/usr/bin/env bash
# API (uvicorn) + dashboard (Streamlit) on the master node, bound to 127.0.0.1 on high ports (no one else's ports are used).
# Reach them from your laptop with an ssh tunnel:  ssh -L 18761:localhost:18761 -L 18762:localhost:18762 hadoop@<master>
set -euo pipefail
. "$(dirname "$0")/env.sh"
cd "$ECOM_HOME"
API_PORT=${API_PORT:-18761}; UI_PORT=${UI_PORT:-18762}
for p in api ui; do [ -f $p.pid ] && kill "$(cat $p.pid)" 2>/dev/null || true; done; sleep 1
nohup $ECOM_HOME/venv/bin/python -m uvicorn api:app --app-dir cluster --host 127.0.0.1 --port $API_PORT > api.log 2>&1 & echo $! > api.pid
API_URL=http://127.0.0.1:$API_PORT nohup $ECOM_HOME/venv/bin/python -m streamlit run dashboard/app.py --server.address 127.0.0.1 \
  --server.port $UI_PORT --server.headless true --browser.gatherUsageStats false > ui.log 2>&1 & echo $! > ui.pid
echo "api :$API_PORT (pid $(cat api.pid)), dashboard :$UI_PORT (pid $(cat ui.pid))"
