"""Print row counts of the live HBase tables as key=value (used by smoke_test.sh)."""
import sys
import hbase_store as hs
c = hs.connect(timeout=60000)
n = lambda t, **k: sum(1 for _ in hs.scan(t, c, batch_size=5000, **k))
win = list(hs.scan("windows", c))
minute_sum = sum(int(w["orders"]) for w in win if w["window_start"][17:19] == "00" and hs.to_ms(w["window_end"]) - hs.to_ms(w["window_start"]) == 60000)
src = {}
for r in hs.scan("events", c, columns=["source"], batch_size=5000):
    src[r["source"]] = src.get(r["source"], 0) + 1
al = {}
for r in hs.scan("alerts", c, columns=["detector", "source"], batch_size=5000):
    k = f'{r["detector"]}:{r["source"]}'; al[k] = al.get(k, 0) + 1
out = {"events": n("events", columns=["event_id"]), "alerts": n("alerts", columns=["event_id"]), "windows": len(win),
       "minute_sum": minute_sum, "rejects": n("rejects", columns=["reason"]), "synthetic": src.get("synthetic_injection", 0)}
for k, v in out.items():
    print(f"{k}={v}")
for k, v in sorted(al.items()):
    print(f"alert[{k}]={v}")
