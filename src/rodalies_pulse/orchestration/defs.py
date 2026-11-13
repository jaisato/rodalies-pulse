"""Dagster Software-Defined Assets, AssetChecks, and Schedules for Rodalies Pulse."""

import os
import subprocess
import sys
from typing import Any

from dagster import (
    AssetCheckResult,
    AssetExecutionContext,
    AssetSelection,
    Definitions,
    MaterializeResult,
    MetadataValue,
    ScheduleDefinition,
    asset,
    asset_check,
    define_asset_job,
)

from rodalies_pulse.config import get_settings
from rodalies_pulse.gtfs_static import load_gtfs_csv, load_static_gtfs_bundle
from rodalies_pulse.lakehouse.processor import consume_kafka_and_sync, run_lakehouse_pipeline
from rodalies_pulse.quality.soda_checks import run_soda_style_scan


@asset(
    group_name="ingestion_batch",
    description="Loads static Renfe Rodalies GTFS files and transcodes CP1252/ISO-8859-1 Catalan names to UTF-8.",
    compute_kind="python",
)
def gtfs_static_catalog(context: AssetExecutionContext) -> MaterializeResult:
    settings = get_settings()
    gtfs_dir = settings.repo_root / "data" / "gtfs_rodalies"
    _, detected_enc = load_gtfs_csv(gtfs_dir / "stops_latin1_raw.csv")
    bundle = load_static_gtfs_bundle(gtfs_dir, prefer_latin1_stops=True)
    context.log.info(
        f"Loaded {len(bundle['routes'])} Rodalies routes and {len(bundle['stops'])} stations (encoding={detected_enc})"
    )
    return MaterializeResult(
        metadata={
            "routes_count": MetadataValue.int(len(bundle["routes"])),
            "stations_count": MetadataValue.int(len(bundle["stops"])),
            "trips_count": MetadataValue.int(len(bundle["trips"])),
            "source_stops_encoding": MetadataValue.text(detected_enc),
        }
    )


@asset(
    deps=[gtfs_static_catalog],
    group_name="lakehouse_iceberg",
    description="Commits Bronze/Silver Apache Iceberg v2 tables, runs small-file compaction, and syncs DuckDB.",
    compute_kind="iceberg",
)
def iceberg_silver_lakehouse(context: AssetExecutionContext) -> MaterializeResult:
    settings = get_settings()
    use_kafka = os.getenv("DAGSTER_CONSUME_KAFKA", "false").lower() == "true"
    stats: dict[str, Any] = (
        consume_kafka_and_sync(settings) if use_kafka else run_lakehouse_pipeline(settings)
    )
    compaction = stats.get("compaction", {})
    context.log.info(f"Iceberg Silver materialized: {stats}")
    return MaterializeResult(
        metadata={
            "bronze_valid_rows": MetadataValue.int(int(stats["bronze_valid_trip_updates"])),
            "bronze_dlq_quarantined": MetadataValue.int(int(stats["bronze_dlq_quarantined"])),
            "duplicates_dropped": MetadataValue.int(int(stats["duplicates_dropped"])),
            "silver_stop_arrivals": MetadataValue.int(int(stats["silver_stop_arrivals"])),
            "iceberg_snapshots": MetadataValue.int(int(stats["silver_snapshots_count"])),
            "compacted_files_after": MetadataValue.int(int(compaction.get("after_data_files", 1))),
        }
    )


@asset(
    deps=[iceberg_silver_lakehouse],
    group_name="analytics_gold",
    description="Executes dbt-duckdb Gold marts and 57 schema, relationship, singular, and unit tests.",
    compute_kind="dbt",
)
def dbt_gold_marts(context: AssetExecutionContext) -> MaterializeResult:
    settings = get_settings()
    dbt_dir = settings.repo_root / "dbt"
    dbt_bin = os.path.join(os.path.dirname(sys.executable), "dbt")
    env = {
        **os.environ,
        "DUCKDB_PATH": str(settings.resolved_duckdb_path),
    }
    proc = subprocess.run(
        [dbt_bin, "build", "--profiles-dir", "."],
        cwd=str(dbt_dir),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        context.log.error(proc.stdout + "\n" + proc.stderr)
        raise RuntimeError(f"dbt build failed with exit code {proc.returncode}")

    return MaterializeResult(
        metadata={
            "duckdb_warehouse": MetadataValue.path(str(settings.resolved_duckdb_path)),
            "dbt_tail_log": MetadataValue.md(
                "```text\n" + "\n".join(proc.stdout.splitlines()[-8:]) + "\n```"
            ),
        }
    )


@asset_check(
    asset=dbt_gold_marts,
    description="Soda-style SLA verification: 0 Silver duplicates, freshness <120s, p95 latency <60s, UTF-8 clean.",
)
def lakehouse_sla_quality_gate() -> AssetCheckResult:
    settings = get_settings()
    scan = run_soda_style_scan(settings.resolved_duckdb_path)
    return AssetCheckResult(
        passed=bool(scan["passed"]),
        metadata={
            "passed_checks": MetadataValue.int(int(scan["passed_checks"])),
            "total_checks": MetadataValue.int(int(scan["total_checks"])),
            "scan_details": MetadataValue.json(scan["checks"]),
        },
    )


lakehouse_refresh_job = define_asset_job(
    name="rodalies_lakehouse_refresh_job",
    selection=AssetSelection.all(),
)

lakehouse_refresh_schedule = ScheduleDefinition(
    job=lakehouse_refresh_job,
    cron_schedule="*/5 * * * *",
    name="rodalies_every_5m_schedule",
)

defs = Definitions(
    assets=[gtfs_static_catalog, iceberg_silver_lakehouse, dbt_gold_marts],
    asset_checks=[lakehouse_sla_quality_gate],
    jobs=[lakehouse_refresh_job],
    schedules=[lakehouse_refresh_schedule],
)
