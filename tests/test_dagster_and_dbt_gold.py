"""Tests for Dagster orchestration, Soda-style SLA gates, and dbt Gold marts."""

from __future__ import annotations

import duckdb
from dagster import materialize

from rodalies_pulse.config import Settings
from rodalies_pulse.orchestration.defs import (
    dbt_gold_marts,
    gtfs_static_catalog,
    iceberg_silver_lakehouse,
    lakehouse_sla_quality_gate,
)
from rodalies_pulse.quality.soda_checks import run_soda_style_scan


def test_soda_style_quality_scan_passes_all_slas(initialized_settings: Settings) -> None:
    scan = run_soda_style_scan(initialized_settings.resolved_duckdb_path)
    assert scan["passed"] is True
    assert scan["passed_checks"] == scan["total_checks"] == 6


def test_gold_weather_delay_attribution_detects_maresme_storm(
    initialized_settings: Settings,
) -> None:
    with duckdb.connect(str(initialized_settings.resolved_duckdb_path), read_only=True) as con:
        r1_row = con.execute(
            """
            SELECT weather_attributed_delay_minutes, weather_explained_share_pct, peak_precip_mm
            FROM gold.fct_weather_delay_attribution
            WHERE line_id = 'R1'
            """
        ).fetchone()
    assert r1_row is not None
    assert float(r1_row[0]) > 25.0
    assert float(r1_row[1]) > 15.0
    assert float(r1_row[2]) >= 24.0


def test_dagster_full_lineage_materialization() -> None:
    result = materialize(
        assets=[
            gtfs_static_catalog,
            iceberg_silver_lakehouse,
            dbt_gold_marts,
            lakehouse_sla_quality_gate,
        ],
    )
    assert result.success


def test_dbt_gold_handles_live_regional_lines_and_early_trains(tmp_path: object) -> None:
    import os
    import subprocess
    import sys
    from datetime import UTC, datetime
    from pathlib import Path

    from rodalies_pulse.config import get_settings
    from rodalies_pulse.lakehouse.processor import run_lakehouse_pipeline

    base = get_settings()
    tdir = Path(str(tmp_path))
    live_settings = Settings(
        repo_root=base.repo_root,
        local_warehouse_dir=str(tdir),
        ingestion_mode="live",
        use_rest_catalog=False,
        duckdb_path=str(tdir / "live_gold.duckdb"),
    )
    now_iso = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    live_updates = [
        {
            "event_id": "tu-live-r15",
            "entity_id": "TU_5116V1R15",
            "trip_id": "5116V1R15",
            "route_id": "R15",
            "stop_id": "71705",
            "arrival_delay_seconds": -120,
            "departure_delay_seconds": -90,
            "schedule_relationship": "SCHEDULED",
            "feed_timestamp": now_iso,
            "ingested_at": now_iso,
            "source_mode": "live",
        },
        {
            "event_id": "tu-live-rl4",
            "entity_id": "TU_5115J2RL4",
            "trip_id": "5115J2RL4",
            "route_id": "RL4",
            "stop_id": "78400",
            "arrival_delay_seconds": 420,
            "departure_delay_seconds": 420,
            "schedule_relationship": "SCHEDULED",
            "feed_timestamp": now_iso,
            "ingested_at": now_iso,
            "source_mode": "live",
        },
    ]
    live_alerts = [
        {
            "alert_id": "RENFE_LIVE_ALERT_51",
            "provider": "renfe_gtfsrt",
            "route_id": "RL4",
            "stop_id": None,
            "cause": "TECHNICAL_PROBLEM",
            "severity": "WARNING",
            "description_text": "Demores de 15 minuts a la linia RL4 per incidencia tecnica.",
            "active_period_start": "2026-11-13T18:00:00Z",
            "feed_timestamp": "2026-11-13T18:05:00Z",
            "ingested_at": now_iso,
        },
        {
            "alert_id": "RENFE_LIVE_ALERT_51",
            "provider": "renfe_gtfsrt",
            "route_id": "R15",
            "stop_id": None,
            "cause": "TECHNICAL_PROBLEM",
            "severity": "WARNING",
            "description_text": "Demores de 15 minuts a la linia RL4 per incidencia tecnica.",
            "active_period_start": "2026-11-13T18:00:00Z",
            "feed_timestamp": "2026-11-13T18:06:00Z",
            "ingested_at": now_iso,
        },
    ]
    run_lakehouse_pipeline(
        live_settings,
        raw_trip_updates=live_updates,
        raw_alerts=live_alerts,
        raw_weather=[],
    )
    dbt_bin = os.path.join(os.path.dirname(sys.executable), "dbt")
    proc = subprocess.run(
        [dbt_bin, "build", "--profiles-dir", "."],
        cwd=str(base.repo_root / "dbt"),
        env={**os.environ, "DUCKDB_PATH": str(live_settings.resolved_duckdb_path)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + "\n" + proc.stderr
