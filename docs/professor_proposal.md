# Proposal for approval (not yet approved)

**Subject:** MPCS 53014 Final Project Proposal — Real-Time E-Commerce Analytics

Dear Professor,

I would like to build a Real-Time E-Commerce Analytics and Order Anomaly Detection system using the public Olist dataset (~100k orders, 2016–2018). Spark and Hive provide batch analytics over partitioned Parquet fact/dimension tables; Kafka and Spark Structured Streaming replay historical orders as a *simulated* live stream (event-time windows, watermarks, checkpoints); PostgreSQL, FastAPI and a Streamlit dashboard serve continuously refreshed metrics and explainable anomaly alerts (thresholds learned from history). I also plan unsupervised Spark ML (KMeans) outlier scoring.

Because Olist has no verified fraud labels, alerts will be presented as anomalies, and detector quality will be evaluated only against clearly marked synthetic injections. Olist is moderate volume (not internet scale), which I will state explicitly.

Current status: a working end-to-end implementation exists and was tested on a synthetic Olist-shaped fixture (real Olist data to be loaded once downloaded). Could you confirm that (1) the dataset, (2) historical replay as the streaming source, (3) the Spark ML scope and (4) the deliverables (code, README/architecture/data-model docs, evaluation, 3–5 minute demo) are appropriate, and whether you want anything prioritized?

Best regards,
[Your Name]
