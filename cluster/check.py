"""Quick counts of the live HBase tables (own zoeychen_* tables only)."""
from collections import Counter
import hbase_store as hs
c = hs.connect()
for t in ("events", "alerts", "windows", "rejects", "status"):
    print(f"{hs.tname(t)}: {sum(1 for _ in hs.scan(t, c, columns=['event_id'] if t == 'events' else None))} rows")
print("alerts by detector/source:", dict(Counter(r["detector"] + "/" + r["source"] for r in hs.scan("alerts", c))))
print("events by source:", dict(Counter(r["source"] for r in hs.scan("events", c, columns=["source"]))))
