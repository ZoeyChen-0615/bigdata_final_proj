"""HBase serving store (via the HBase Thrift server + happybase). Shared by the batch job, the streaming job and the API.

Every table name carries the TABLE_PREFIX (default 'zoeychen_') so this project only ever touches its own tables on the
shared course cluster.

Row-key design (the reason HBase fits the serving layer):
  * time-ordered "recent N" tables use an INVERTED timestamp prefix  (10^13 - epoch_ms, zero-padded)  so a plain scan
    returns the NEWEST rows first, and a bounded range scan answers "last N minutes" without reading the whole table.
  * the key is built only from event data (event time + event_id), never from processing time, so a replayed or
    restarted micro-batch overwrites the SAME cell => writes are idempotent (effectively-once results).
Tables (column family `d` everywhere):
  batch_kpis(metric_key) | batch_daily(sale_date) | batch_category(category) | thresholds(name)
  events(inv_ts|event_id) | alerts(inv_ts|event_id|detector) | windows(window_start|window_end)
  windows_src(window_start|source)   <- 1-minute per-source aggregates, so the API never scans raw events for totals
  rejects(md5(raw)) | status(component)
"""
import hashlib
import json
import os
from datetime import datetime, timezone

import happybase

HOST = os.getenv("HBASE_THRIFT_HOST", "localhost")
PORT = int(os.getenv("HBASE_THRIFT_PORT", "9090"))
PREFIX = os.getenv("TABLE_PREFIX", "zoeychen_")
CF = "d"
TABLES = ["batch_kpis", "batch_daily", "batch_category", "thresholds", "events", "alerts", "windows", "windows_src", "rejects", "status"]
LIVE_TABLES = ["events", "alerts", "windows", "windows_src", "rejects", "status"]
_INV = 10 ** 13


def connect(timeout=10000):
    return happybase.Connection(HOST, PORT, timeout=timeout, autoconnect=True)


def tname(short):
    return f"{PREFIX}{short}"


def ensure_tables(conn=None, which=TABLES):
    c = conn or connect()
    have = {t.decode() for t in c.tables()}
    for t in which:
        if tname(t) not in have:
            c.create_table(tname(t), {CF: dict(max_versions=1)})


def drop_tables(conn=None, which=LIVE_TABLES):
    """Only ever drops tables carrying our own prefix."""
    c = conn or connect()
    have = {t.decode() for t in c.tables()}
    for t in which:
        n = tname(t)
        assert n.startswith(PREFIX) and PREFIX, "refusing to touch a table outside our prefix"
        if n in have:
            c.disable_table(n)
            c.delete_table(n)


# ------------------------------------------------------------------ helpers
def parse_iso(s):
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)


def to_ms(iso_s):
    return int(parse_iso(iso_s).timestamp() * 1000)


def inv(ms):
    return f"{_INV - int(ms):013d}"


def inv_from_iso(iso_s):
    return inv(to_ms(iso_s))


def b(v):
    return b"" if v is None else str(v).encode()


def put_rows(table_short, rows, conn=None, batch_size=500):
    """rows: iterable of (row_key:str, {col: value}). Cells are written as d:<col>."""
    rows = list(rows)
    if not rows:
        return
    c = conn or connect()
    own = conn is None
    try:
        t = c.table(tname(table_short))
        with t.batch(batch_size=batch_size) as bt:
            for key, cols in rows:
                bt.put(key.encode(), {f"{CF}:{k}".encode(): b(v) for k, v in cols.items()})
    finally:
        if own:
            c.close()


def decode_row(key, data):
    out = {"_key": key.decode()}
    for k, v in data.items():
        out[k.decode().split(":", 1)[1]] = v.decode()
    return out


def scan(table_short, conn, limit=None, row_start=None, row_stop=None, columns=None, batch_size=1000):
    t = conn.table(tname(table_short))
    kw = {"limit": limit, "batch_size": batch_size}
    if row_start is not None:
        kw["row_start"] = row_start.encode() if isinstance(row_start, str) else row_start
    if row_stop is not None:
        kw["row_stop"] = row_stop.encode() if isinstance(row_stop, str) else row_stop
    if columns:
        kw["columns"] = [f"{CF}:{c}".encode() for c in columns]
    for k, d in t.scan(**kw):
        yield decode_row(k, d)


def get_row(table_short, key, conn):
    d = conn.table(tname(table_short)).row(key.encode())
    return decode_row(key.encode(), d) if d else None


def md5(s):
    return hashlib.md5((s or "").encode()).hexdigest()


def set_status(component, status, details, conn=None):
    put_rows("status", [(component, {"status": status, "last_seen_at": datetime.now(timezone.utc).isoformat(),
                                      "details": json.dumps(details, default=str)})], conn=conn)


def load_thresholds(conn=None):
    c = conn or connect()
    try:
        return {r["_key"]: float(r["value"]) for r in scan("thresholds", c)}
    finally:
        if conn is None:
            c.close()
