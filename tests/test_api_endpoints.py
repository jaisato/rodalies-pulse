"""Tests for FastAPI endpoints, OpenTelemetry/Prometheus metrics, and Evidence portal."""

from __future__ import annotations

import os

from fastapi.testclient import TestClient

from rodalies_pulse.api.main import create_app
from rodalies_pulse.config import Settings


def test_api_status_weather_incidents_and_iceberg_timetravel(
    initialized_settings: Settings,
) -> None:
    app = create_app(initialized_settings)
    client = TestClient(app)

    r_health = client.get("/health")
    assert r_health.status_code == 200
    assert r_health.json()["status"] == "ok"

    r_lines = client.get("/api/v1/lines/status")
    assert r_lines.status_code == 200
    body = r_lines.json()
    assert body["count"] == 9
    assert any(item["line_id"] == "R1" for item in body["lines"])

    r_r1 = client.get("/api/v1/lines/R1/punctuality")
    assert r_r1.status_code == 200
    assert len(r_r1.json()["hours"]) > 0

    r_404 = client.get("/api/v1/lines/R999/punctuality")
    assert r_404.status_code == 404

    r_wx = client.get("/api/v1/weather-attribution")
    assert r_wx.status_code == 200
    assert len(r_wx.json()["attribution"]) == 9

    r_inc = client.get("/api/v1/incidents")
    assert r_inc.status_code == 200
    assert r_inc.json()["count"] >= 5

    r_snaps = client.get("/api/v1/lakehouse/snapshots")
    assert r_snaps.status_code == 200
    first_snap_id = r_snaps.json()["snapshots"][0]["snapshot_id"]

    r_tt = client.get(f"/api/v1/lakehouse/snapshots?snapshot_id={first_snap_id}")
    assert r_tt.status_code == 200
    assert r_tt.json()["row_count"] == 320

    r_prom = client.get("/metrics")
    assert r_prom.status_code == 200
    assert "rodalies_pulse_line_punctuality_pct" in r_prom.text


def test_evidence_portal_renders_gold_kpis(initialized_settings: Settings) -> None:
    os.environ["DUCKDB_PATH"] = str(initialized_settings.resolved_duckdb_path)
    from dashboard.serve_portal import render_portal_html

    rendered = render_portal_html()
    assert "Rodalies Pulse" in rendered
    assert "Barcelona" in rendered or "Maçanet-Massanes" in rendered
