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
