"""Shared PostgreSQL helper (used by batch, streaming, API, tests)."""
import os

import psycopg2


def pg_connect(timeout=5):
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        user=os.getenv("POSTGRES_USER", "ecom"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
        dbname=os.getenv("POSTGRES_DB", "ecom"),
        connect_timeout=timeout,
    )
