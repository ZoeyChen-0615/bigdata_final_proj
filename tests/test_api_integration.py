"""Integration tests against the running stack (skipped when the API is not up)."""
import os

import pytest
import requests

API = os.getenv("API_URL", "http://localhost:8000")


def up():
    try:
        return requests.get(f"{API}/health", timeout=3).status_code in (200, 503)
    except Exception:
        return False


pytestmark = pytest.mark.skipif(not up(), reason="API not running")


def test_health_reports_real_dependencies():
    j = requests.get(f"{API}/health", timeout=10).json()
    assert set(j) >= {"postgres", "kafka", "status"}


@pytest.mark.parametrize("path", ["/metrics/historical", "/metrics/live?minutes=30", "/sales/categories",
                                  "/orders/recent?limit=5", "/alerts/recent?limit=5", "/pipeline/status"])
def test_endpoints_ok(path):
    assert requests.get(f"{API}{path}", timeout=10).status_code == 200


def test_validation():
    assert requests.get(f"{API}/orders/recent?limit=0", timeout=5).status_code == 422
    assert requests.get(f"{API}/metrics/live?minutes=99999", timeout=5).status_code == 422


def test_historical_labels_provenance_and_alerts_have_reasons():
    h = requests.get(f"{API}/metrics/historical", timeout=10).json()
    assert h["currency"] == "BRL" and "provenance" in h
    for a in requests.get(f"{API}/alerts/recent?limit=50", timeout=10).json()["alerts"]:
        assert a["reason"] and a["detector"] and a["source"] and a["threshold"] is not None
