"""Streamlit dashboard. Reads ONLY from the FastAPI service (which reads the serving store: HBase on the cluster, PostgreSQL in the Docker version). Nothing is hard-coded or simulated here."""
import os
from datetime import datetime, timezone

import pandas as pd
import requests
import streamlit as st

API = os.getenv("API_URL", "http://localhost:8000")
st.set_page_config(page_title="E-commerce Ops (BRL)", layout="wide")

SOURCE_BADGE = {"olist_replay": "🔁 replayed historical", "synthetic_injection": "🧪 SYNTHETIC injected"}


def brl(x):
    try:
        return f"R$ {float(x):,.2f}"
    except (TypeError, ValueError):
        return "–"


def get(path, **params):
    try:
        r = requests.get(f"{API}{path}", params=params, timeout=5)
        if r.status_code >= 400 and r.status_code != 503:
            return None, f"{r.status_code}: {r.json().get('detail', r.text)[:200]}"
        return r.json(), (None if r.status_code < 400 else "service degraded")
    except Exception as e:  # noqa: BLE001
        return None, f"API unreachable ({e.__class__.__name__}) at {API}"


with st.sidebar:
    st.header("Settings")
    refresh = st.select_slider("Auto-refresh (seconds)", options=[5, 7, 10], value=5)
    minutes = st.select_slider("Live window (minutes)", options=[5, 15, 30, 60, 120], value=30)
    st.caption("Currency: BRL (R$). Alerts are anomaly indicators, **not** confirmed fraud.")

st.title("Real-time E-commerce Analytics & Order Anomaly Detection")


# ---------------------------------------------------------------- historical (static, cached)
@st.cache_data(ttl=60)
def load_hist():
    return get("/metrics/historical"), get("/sales/categories", limit=10)


st.header("📚 Historical (batch layer)")
(hist, herr), (cats, cerr) = load_hist()
if herr or not hist:
    st.error(f"Historical metrics unavailable: {herr}. Run `scripts/run_batch.sh`.")
else:
    k = hist["kpis"]
    if hist["is_real_olist_data"]:
        st.success("Source: Olist Brazilian E-Commerce dataset (real historical data, 2016–2018).")
    else:
        st.warning("⚠️ Source: **SYNTHETIC FIXTURE** (generated, Olist-shaped) — NOT real Olist data. "
                   "Put the Olist CSVs in data/raw and re-run the batch to use real data.")
    c = st.columns(4)
    c[0].metric("Revenue (item price, excl. freight)", brl(k["revenue_brl"]))
    c[1].metric("Orders (revenue-eligible)", f"{int(k['eligible_orders']):,}")
    c[2].metric("Avg order value", brl(k["avg_order_value_brl"]))
    c[3].metric("Distinct customers", f"{int(k['distinct_customers']):,}")
    st.caption(f"Definition: {k['revenue_definition']}. Excluded canceled/unavailable orders: {k['excluded_orders']}. "
               f"Data period {k['first_purchase'][:10]} → {k['last_purchase'][:10]}.")
    left, right = st.columns(2)
    d = pd.DataFrame(hist["daily_sales"])
    if not d.empty:
        d["sale_date"] = pd.to_datetime(d["sale_date"])
        m = d.set_index("sale_date").resample("MS")["revenue_brl"].sum().astype(float)
        left.subheader("Monthly revenue (R$)")
        left.line_chart(m)
    right.subheader("Top categories by revenue (R$)")
    if cats and cats["categories"]:
        cd = pd.DataFrame(cats["categories"])
        cd["revenue_brl"] = cd["revenue_brl"].astype(float)
        right.bar_chart(cd.set_index("category")["revenue_brl"])
    else:
        right.info(f"No category data. {cerr or ''}")

st.divider()
st.header("🔁 Live replay (speed layer — SIMULATED live input)")
st.info("Live numbers come from replayed historical orders (plus clearly marked synthetic injected anomalies). "
        "They are **not additive** with the historical totals above.")


# ---------------------------------------------------------------- live (auto-refreshing fragment)
@st.fragment(run_every=refresh)
def live_section():
    st.caption(f"Last refresh: {datetime.now(timezone.utc).strftime('%H:%M:%S')} UTC · every {refresh}s")
    status, serr = get("/pipeline/status")
    if serr and not status:
        st.error(f"Pipeline status unavailable: {serr}")
    else:
        s = status
        sp = s["spark_streaming"]
        c = st.columns(5)
        c[0].metric("Kafka", "reachable" if s["kafka"].get("reachable") else "DOWN")
        c[1].metric("Spark streaming", sp.get("status", "unknown"))
        c[2].metric("Ingest activity", s["ingest_activity"].replace("_", " "),
                    None if s["seconds_since_last_event"] is None else f"last event {s['seconds_since_last_event']:.0f}s ago",
                    delta_color="off")
        c[3].metric("Processed events", f"{s['processed_events']:,}", f"{s['rejected_malformed_events']} rejected", delta_color="off")
        c[4].metric("Event-time watermark", (s.get("event_time_watermark") or "–")[11:19] or "–")
        with st.expander("Provenance & thresholds"):
            st.write(s["provenance"])
            st.write("Event counts by source:", {r["source"]: r["n"] for r in s["events_by_source"]})
            st.dataframe(pd.DataFrame(s["thresholds"]), use_container_width=True, hide_index=True)

    live, lerr = get("/metrics/live", minutes=minutes)
    if lerr and not live:
        st.error(f"Live metrics unavailable: {lerr}")
    elif live:
        lw = live["latest_window"]
        c = st.columns(4)
        c[0].metric("Orders in latest 1-min window", f"{lw['orders']:,}" if lw else "–")
        c[1].metric("Revenue in latest 1-min window", brl(lw["revenue_brl"]) if lw else "–")
        c[2].metric("Live events since reset", f"{live['totals_since_reset']['events']:,}")
        c[3].metric("Live avg order value", brl(live["totals_since_reset"]["avg_order_value_brl"]))
        by = {r["source"]: r for r in live["by_source"]}
        comp = (f"Composition of the last {minutes} min: " + " · ".join(
            f"{SOURCE_BADGE.get(k, k)}: {v['orders']} orders / {brl(v['revenue_brl'])}" for k, v in by.items())
            if by else "No events in the selected window.")
        st.caption(comp.replace("$", "\\$"))  # escape $ so Streamlit does not render R$...R$ as LaTeX
        pm = pd.DataFrame(live["per_minute"])
        l, r = st.columns(2)
        if pm.empty:
            st.info("No live windows yet (start the producer: scripts/start_producer.sh).")
        else:
            pm["window_start"] = pd.to_datetime(pm["window_start"])
            pm = pm.set_index("window_start")
            l.subheader("Orders per minute (event time)")
            l.bar_chart(pm["orders"])
            r.subheader("Revenue per minute (R$)")
            r.line_chart(pm["revenue_brl"].astype(float))
        roll = pd.DataFrame(live["rolling_1m_every_10s"])
        if not roll.empty:
            roll["window_end"] = pd.to_datetime(roll["window_end"])
            st.subheader("Rolling 1-minute revenue (updated every 10 s, R$)")
            st.line_chart(roll.set_index("window_end")["revenue_brl"].astype(float))

    a, aerr = get("/alerts/recent", limit=50)
    st.subheader("🚨 Anomaly alerts (explainable rules + separate ML indicator)")
    if aerr and not a:
        st.error(f"Alerts unavailable: {aerr}")
    elif not a["alerts"]:
        st.info("No alerts yet.")
    else:
        ad = pd.DataFrame(a["alerts"])
        ad["kind"] = ad["detector"].map(lambda x: "ML (KMeans, unsupervised)" if x == "kmeans_distance" else "Rule")
        ad["source"] = ad["source"].map(lambda x: SOURCE_BADGE.get(x, x))
        st.dataframe(ad[["event_time", "kind", "detector", "reason", "score", "threshold", "source", "customer_unique_id"]],
                     use_container_width=True, hide_index=True)
        st.caption(a["note"])

    o, oerr = get("/orders/recent", limit=25)
    st.subheader("Recent order stream")
    if oerr and not o:
        st.error(f"Orders unavailable: {oerr}")
    elif not o["orders"]:
        st.info("No orders received yet.")
    else:
        od = pd.DataFrame(o["orders"])
        od["amount"] = od["amount_brl"].map(brl)
        od["source"] = od["source"].map(lambda x: SOURCE_BADGE.get(x, x))
        od["flagged"] = od["flagged"].map(lambda f: "🚨" if f else "")
        st.dataframe(od[["event_time", "customer_unique_id", "amount", "item_count", "category", "source", "flagged"]],
                     use_container_width=True, hide_index=True)


live_section()
