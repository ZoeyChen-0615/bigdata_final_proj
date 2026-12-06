# Lightweight image for API, dashboard and the Kafka producer.
FROM python:3.12-slim
COPY requirements-app.txt /tmp/requirements-app.txt
RUN pip install --no-cache-dir -r /tmp/requirements-app.txt
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
WORKDIR /app
