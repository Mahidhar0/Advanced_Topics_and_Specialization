import os
import pytest
import time
from fastapi.testclient import TestClient

# Patch database URL before importing app to isolate test DB
test_db_path = "./test_analytics.db"
test_db_url = f"sqlite+aiosqlite:///{test_db_path}"
os.environ["APP_DATABASE_URL"] = test_db_url

from src.api.main import app
from src.database.db import db_manager

@pytest.fixture(scope="module", autouse=True)
def setup_test_db():
    # Remove test DB file if it exists from previous run
    for suffix in ["", "-wal", "-shm"]:
        if os.path.exists(test_db_path + suffix):
            try:
                os.remove(test_db_path + suffix)
            except OSError:
                pass
                
    yield
    
    # Cleanup DB files after test module finishes
    for suffix in ["", "-wal", "-shm"]:
        if os.path.exists(test_db_path + suffix):
            try:
                os.remove(test_db_path + suffix)
            except OSError:
                pass

def test_health_endpoint():
    with TestClient(app) as client:
        response = client.get("/api/v1/health")
        assert response.status_code == 200
        assert response.json()["status"] == "healthy"

def test_event_ingestion_and_analytics():
    with TestClient(app) as client:
        # Ingest Click Event
        click_payload = {
            "event_type": "click",
            "session_id": "sess_integration_123",
            "user_id": "user_test",
            "target_url": "https://company.org/pricing",
            "element_id": "checkout-button",
            "page_load_time_ms": 350.2
        }
        res_click = client.post("/api/v1/events", json=click_payload)
        assert res_click.status_code == 202
        assert "event_id" in res_click.json()
        assert res_click.json()["status"] == "accepted"

        # Ingest Purchase Event
        purchase_payload = {
            "event_type": "purchase",
            "session_id": "sess_integration_123",
            "user_id": "user_test",
            "item_id": "license-pro",
            "amount": 999.00,
            "quantity": 1,
            "currency": "USD"
        }
        res_pur = client.post("/api/v1/events", json=purchase_payload)
        assert res_pur.status_code == 202

        # Wait for background queue workers to write to DB (since it runs batches every 0.1s)
        time.sleep(0.3)

        # Query analytics summary
        res_summary = client.get("/api/v1/analytics/summary")
        assert res_summary.status_code == 200
        summary = res_summary.json()
        assert summary["total_events"] >= 2
        assert summary["breakdown"]["click"] >= 1
        assert summary["breakdown"]["purchase"] >= 1
        assert summary["purchases"]["total_revenue"] >= 999.00

def test_change_strategy():
    with TestClient(app) as client:
        # Change to thorough strategy
        res_strat = client.post("/api/v1/config/strategy?strategy_name=thorough")
        assert res_strat.status_code == 200
        assert res_strat.json()["active_strategy"] == "thorough"

        # Change to invalid strategy -> should fail
        res_bad = client.post("/api/v1/config/strategy?strategy_name=invalid")
        assert res_bad.status_code == 400

def test_metrics_endpoint():
    with TestClient(app) as client:
        # Check system metrics endpoint structure
        res_metrics = client.get("/api/v1/metrics")
        assert res_metrics.status_code == 200
        data = res_metrics.json()
        
        assert "api_metrics" in data
        assert "pipeline_metrics" in data
        assert "cache_metrics" in data
        assert "database_metrics" in data
        assert "system_resources" in data
        assert data["system_resources"]["memory_rss_mb"] > 0
