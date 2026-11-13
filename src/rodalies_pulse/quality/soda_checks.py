"""Declarative SodaCL-style Lakehouse Quality & SLA Scan Engine."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb


@dataclass(frozen=True)
class QualityCheckResult:
    check_id: str
    dataset: str
    metric_value: float
    threshold: str
    passed: bool
    detail: str


def run_soda_style_scan(
    duckdb_path: Path,
    reference_now: datetime | None = None,
) -> dict[str, Any]:
    """Execute declarative data quality checks over Silver & Gold tables."""
    now = (reference_now or datetime.now(UTC)).astimezone(UTC)
    checks: list[QualityCheckResult] = []

    with duckdb.connect(str(duckdb_path), read_only=True) as con:
        # 1. Silver Zero-Duplicates SLA
        dup_row = con.execute(
            """
            SELECT COUNT(*) - COUNT(DISTINCT trip_id || '|' || stop_id || '|' || feed_timestamp)
            FROM raw_silver.stop_arrivals
            """
        ).fetchone()
        dup_count = int(dup_row[0]) if dup_row else 0
        checks.append(
            QualityCheckResult(
                check_id="silver.stop_arrivals.zero_duplicates",
                dataset="silver.stop_arrivals",
                metric_value=float(dup_count),
                threshold="== 0",
                passed=dup_count == 0,
                detail=f"{dup_count} duplicate primary keys in Silver stop_arrivals",
            )
        )

        # 2. Pipeline Freshness SLA (< 120 seconds)
        max_ing_row = con.execute(
            "SELECT MAX(ingested_at) FROM raw_silver.stop_arrivals"
        ).fetchone()
        latest_ts_str = str(max_ing_row[0]) if max_ing_row and max_ing_row[0] else ""
        if latest_ts_str:
            latest_dt = datetime.fromisoformat(latest_ts_str.replace("Z", "+00:00")).astimezone(UTC)
            freshness_sec = max(0.0, round((now - latest_dt).total_seconds(), 2))
        else:
            freshness_sec = 999999.0
        checks.append(
            QualityCheckResult(
                check_id="silver.stop_arrivals.freshness_seconds",
                dataset="silver.stop_arrivals",
                metric_value=freshness_sec,
                threshold="< 120s",
                passed=freshness_sec < 120.0,
                detail=f"Latest event ingested {freshness_sec:.1f}s ago ({latest_ts_str})",
            )
        )

        # 3. Ingestion-to-Silver p95 Latency SLA (< 60 seconds)
        p95_row = con.execute(
            "SELECT quantile_cont(ingest_latency_seconds, 0.95) FROM raw_silver.stop_arrivals"
        ).fetchone()
        p95_lat = round(float(p95_row[0]), 2) if p95_row and p95_row[0] is not None else 999.0
        checks.append(
            QualityCheckResult(
                check_id="silver.stop_arrivals.p95_latency_seconds",
                dataset="silver.stop_arrivals",
                metric_value=p95_lat,
                threshold="< 60s",
                passed=p95_lat < 60.0,
                detail=f"p95 event-to-Silver commit latency = {p95_lat:.2f}s",
            )
        )

        # 4. Volume Anomaly Bounds (row_count >= 500)
        vol_row = con.execute("SELECT COUNT(*) FROM raw_silver.stop_arrivals").fetchone()
        vol_count = int(vol_row[0]) if vol_row else 0
        checks.append(
            QualityCheckResult(
                check_id="silver.stop_arrivals.volume_bounds",
                dataset="silver.stop_arrivals",
                metric_value=float(vol_count),
                threshold="between 500 and 500000",
                passed=500 <= vol_count <= 500_000,
                detail=f"Silver row volume = {vol_count}",
            )
        )

        # 5. Catalan Station UTF-8 Integrity (0 replacement chars / mojibake)
        moji_row = con.execute(
            """
            SELECT COUNT(*) FROM raw_silver.gtfs_stops
            WHERE stop_name LIKE '%\ufffd%' OR stop_name LIKE '%Ã%'
            """
        ).fetchone()
        moji_count = int(moji_row[0]) if moji_row else 0
        checks.append(
            QualityCheckResult(
                check_id="silver.gtfs_stops.utf8_encoding_clean",
                dataset="silver.gtfs_stops",
                metric_value=float(moji_count),
                threshold="== 0",
                passed=moji_count == 0,
                detail=f"{moji_count} stations with encoding corruption",
            )
        )

        # 6. DLQ Quarantine Active Verification
        dlq_row = con.execute("SELECT COUNT(*) FROM raw_silver.dlq_events").fetchone()
        dlq_count = int(dlq_row[0]) if dlq_row else 0
        checks.append(
            QualityCheckResult(
                check_id="bronze.dlq_events.quarantine_active",
                dataset="bronze.dlq_events",
                metric_value=float(dlq_count),
                threshold="> 0",
                passed=dlq_count > 0,
                detail=f"{dlq_count} out-of-contract records safely isolated in DLQ",
            )
        )

    passed_all = all(c.passed for c in checks)
    return {
        "scan_timestamp": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "passed": passed_all,
        "total_checks": len(checks),
        "passed_checks": sum(1 for c in checks if c.passed),
        "checks": [asdict(c) for c in checks],
    }
