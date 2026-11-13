"""Streaming & micro-batch lakehouse processor (Raw -> Iceberg Bronze & Silver -> DuckDB)."""

from __future__ import annotations

import argparse
import contextlib
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa

from rodalies_pulse.config import Settings, get_settings
from rodalies_pulse.gtfs_static import load_static_gtfs_bundle
from rodalies_pulse.lakehouse.catalog import (
    ARROW_SCHEMAS,
    ensure_lakehouse_tables,
    open_iceberg_catalog,
)
from rodalies_pulse.lakehouse.maintenance import compact_iceberg_table, list_snapshots
from rodalies_pulse.quality.contracts import load_data_contract


def _parse_iso(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(UTC)


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            stripped = line.strip()
            if stripped:
                rows.append(json.loads(stripped))
    return rows


def run_lakehouse_pipeline(
    settings: Settings,
    raw_trip_updates: list[dict[str, Any]] | None = None,
    raw_alerts: list[dict[str, Any]] | None = None,
    raw_weather: list[dict[str, Any]] | None = None,
    reset_tables: bool = True,
) -> dict[str, Any]:
    """Execute governed Raw -> Bronze -> Silver Iceberg commits + compaction + DuckDB sync."""
    replay_dir = settings.repo_root / "data" / "replay"
    contracts_dir = settings.repo_root / "contracts"
    gtfs_dir = settings.repo_root / "data" / "gtfs_rodalies"

    if raw_trip_updates is None:
        # Regenerate fresh replay timestamps so pipeline freshness SLA (< 120s) reflects real run time
        from rodalies_pulse.replay_generator import generate_all

        generate_all(settings.repo_root)
        raw_trip_updates = _read_jsonl(replay_dir / "trip_updates.jsonl")
    if raw_alerts is None:
        raw_alerts = _read_jsonl(replay_dir / "service_alerts.jsonl")
    if raw_weather is None:
        raw_weather = _read_jsonl(replay_dir / "aemet_weather.jsonl")

    tu_contract = load_data_contract(contracts_dir / "trip_updates.yaml")
    al_contract = load_data_contract(contracts_dir / "service_alerts.yaml")
    wx_contract = load_data_contract(contracts_dir / "weather_observations.yaml")

    gtfs_bundle = load_static_gtfs_bundle(gtfs_dir, prefer_latin1_stops=True)
    stops_by_id = {s["stop_id"]: s for s in gtfs_bundle["stops"]}

    valid_tu: list[dict[str, Any]] = []
    dlq_events: list[dict[str, Any]] = []
    now_iso = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

    # 1. Contract Governance & Wire Trimming
    for idx, raw in enumerate(raw_trip_updates):
        candidate = dict(raw)
        if isinstance(candidate.get("trip_id"), str):
            candidate["trip_id"] = candidate["trip_id"].strip()
        violations = tu_contract.validate_record(candidate)
        if not violations:
            valid_tu.append(candidate)
        else:
            dlq_events.append(
                {
                    "dlq_event_id": f"dlq-tu-{idx:04d}",
                    "contract_id": tu_contract.contract_id,
                    "source_topic": tu_contract.kafka_topic,
                    "primary_violation": violations[0],
                    "raw_payload_json": json.dumps(raw, ensure_ascii=False),
                    "quarantined_at": now_iso,
                }
            )

    # 2. Stateful Watermark Deduplication on (trip_id, stop_id, feed_timestamp)
    dedup_map: dict[tuple[str, str, str], dict[str, Any]] = {}
    duplicates_dropped = 0
    for rec in valid_tu:
        pk = (str(rec["trip_id"]), str(rec["stop_id"]), str(rec["feed_timestamp"]))
        if pk in dedup_map:
            duplicates_dropped += 1
            continue
        dedup_map[pk] = rec

    silver_arrivals: list[dict[str, Any]] = []
    for rec in dedup_map.values():
        stop_meta = stops_by_id.get(str(rec["stop_id"]), {})
        feed_dt = _parse_iso(str(rec["feed_timestamp"]))
        ing_dt = _parse_iso(str(rec["ingested_at"]))
        latency_sec = max(0.5, (ing_dt - feed_dt).total_seconds() + 1.8)
        arr_delay = int(rec["arrival_delay_seconds"])
        sched = str(rec["schedule_relationship"])
        silver_arrivals.append(
            {
                "event_id": str(rec["event_id"]),
                "trip_id": str(rec["trip_id"]),
                "route_id": str(rec["route_id"]),
                "stop_id": str(rec["stop_id"]),
                "stop_name": stop_meta.get("stop_name", "Estació Desconeguda"),
                "comarca": stop_meta.get("comarca", "Catalunya"),
                "weather_station_id": stop_meta.get("weather_station_id", "0200E"),
                "arrival_delay_seconds": arr_delay,
                "departure_delay_seconds": int(rec["departure_delay_seconds"]),
                "schedule_relationship": sched,
                "is_on_time": sched == "SCHEDULED" and arr_delay <= 180,
                "is_severe_incident": sched == "CANCELED" or arr_delay >= 900,
                "ingest_latency_seconds": round(latency_sec, 2),
                "feed_timestamp": str(rec["feed_timestamp"]),
                "ingested_at": str(rec["ingested_at"]),
                "silver_committed_at": now_iso,
            }
        )

    silver_incidents: list[dict[str, Any]] = []
    seen_alerts: set[tuple[str, str]] = set()
    for al in raw_alerts:
        if al_contract.validate_record(al):
            continue
        apk = (str(al["alert_id"]), str(al["feed_timestamp"]))
        if apk in seen_alerts:
            continue
        seen_alerts.add(apk)
        det_lat = max(
            1.0,
            (
                _parse_iso(str(al["feed_timestamp"])) - _parse_iso(str(al["active_period_start"]))
            ).total_seconds(),
        )
        silver_incidents.append(
            {
                "alert_id": str(al["alert_id"]),
                "provider": str(al["provider"]),
                "route_id": str(al["route_id"]),
                "stop_id": str(al["stop_id"]) if al.get("stop_id") else None,
                "cause": str(al["cause"]),
                "severity": str(al["severity"]),
                "description_text": str(al["description_text"]),
                "active_period_start": str(al["active_period_start"]),
                "feed_timestamp": str(al["feed_timestamp"]),
                "detection_latency_seconds": round(det_lat, 1),
            }
        )

    silver_weather: list[dict[str, Any]] = []
    seen_wx: set[tuple[str, str]] = set()
    for wx in raw_weather:
        if wx_contract.validate_record(wx):
            continue
        wpk = (str(wx["station_id"]), str(wx["observed_at"]))
        if wpk in seen_wx:
            continue
        seen_wx.add(wpk)
        precip = float(wx["precip_mm"])
        gust = float(wx["wind_gust_kmh"])
        silver_weather.append(
            {
                "observation_id": str(wx["observation_id"]),
                "station_id": str(wx["station_id"]),
                "station_name": str(wx["station_name"]),
                "precip_mm": precip,
                "wind_gust_kmh": gust,
                "temp_c": float(wx["temp_c"]),
                "is_adverse_weather": precip >= 10.0 or gust >= 45.0,
                "observed_at": str(wx["observed_at"]),
            }
        )

    # 3. Commit ACID Apache Iceberg v2 Bronze & Silver Tables
    catalog = open_iceberg_catalog(settings)
    if reset_tables:
        for ident in ARROW_SCHEMAS:
            with contextlib.suppress(Exception):
                catalog.drop_table(ident)
    tables = ensure_lakehouse_tables(catalog)

    tables["bronze.raw_trip_updates"].overwrite(
        pa.Table.from_pylist(valid_tu, schema=ARROW_SCHEMAS["bronze.raw_trip_updates"])
    )
    tables["bronze.dlq_events"].overwrite(
        pa.Table.from_pylist(dlq_events, schema=ARROW_SCHEMAS["bronze.dlq_events"])
    )

    # Commit silver.stop_arrivals in 3 streaming micro-batches to create real multi-snapshot history,
    # then run small-file compaction so both Time-Travel and Compaction are exercised!
    chunk_size = max(1, len(silver_arrivals) // 3)
    chunks = [
        silver_arrivals[:chunk_size],
        silver_arrivals[chunk_size : chunk_size * 2],
        silver_arrivals[chunk_size * 2 :],
    ]
    for c in chunks:
        if c:
            tables["silver.stop_arrivals"].append(
                pa.Table.from_pylist(c, schema=ARROW_SCHEMAS["silver.stop_arrivals"])
            )

    compaction_stats = compact_iceberg_table(
        catalog,
        "silver.stop_arrivals",
        sort_columns=[("route_id", "ascending"), ("feed_timestamp", "ascending")],
    )

    tables["silver.line_incidents"].overwrite(
        pa.Table.from_pylist(silver_incidents, schema=ARROW_SCHEMAS["silver.line_incidents"])
    )
    tables["silver.weather_hourly"].overwrite(
        pa.Table.from_pylist(silver_weather, schema=ARROW_SCHEMAS["silver.weather_hourly"])
    )

    snapshots = list_snapshots(catalog, "silver.stop_arrivals")

    # 4. Sync Iceberg Silver + Static GTFS into DuckDB Serving Warehouse for dbt Gold models
    sync_silver_to_duckdb(settings, catalog, gtfs_bundle)

    return {
        "bronze_valid_trip_updates": len(valid_tu),
        "bronze_dlq_quarantined": len(dlq_events),
        "duplicates_dropped": duplicates_dropped,
        "silver_stop_arrivals": len(silver_arrivals),
        "silver_line_incidents": len(silver_incidents),
        "silver_weather_hourly": len(silver_weather),
        "silver_snapshots_count": len(snapshots),
        "compaction": compaction_stats,
    }


def sync_silver_to_duckdb(
    settings: Settings,
    catalog: Any,
    gtfs_bundle: dict[str, list[dict[str, str]]],
) -> None:
    db_path = settings.resolved_duckdb_path
    arrivals_arrow = catalog.load_table("silver.stop_arrivals").scan().to_arrow()
    incidents_arrow = catalog.load_table("silver.line_incidents").scan().to_arrow()
    weather_arrow = catalog.load_table("silver.weather_hourly").scan().to_arrow()
    dlq_arrow = catalog.load_table("bronze.dlq_events").scan().to_arrow()
    routes_arrow = pa.Table.from_pylist(gtfs_bundle["routes"])
    stops_arrow = pa.Table.from_pylist(gtfs_bundle["stops"])

    with duckdb.connect(str(db_path)) as con:
        con.execute("CREATE SCHEMA IF NOT EXISTS raw_silver;")
        con.register("v_arrivals", arrivals_arrow)
        con.register("v_incidents", incidents_arrow)
        con.register("v_weather", weather_arrow)
        con.register("v_dlq", dlq_arrow)
        con.register("v_routes", routes_arrow)
        con.register("v_stops", stops_arrow)

        con.execute("CREATE OR REPLACE TABLE raw_silver.stop_arrivals AS SELECT * FROM v_arrivals;")
        con.execute(
            "CREATE OR REPLACE TABLE raw_silver.line_incidents AS SELECT * FROM v_incidents;"
        )
        con.execute("CREATE OR REPLACE TABLE raw_silver.weather_hourly AS SELECT * FROM v_weather;")
        con.execute("CREATE OR REPLACE TABLE raw_silver.dlq_events AS SELECT * FROM v_dlq;")
        con.execute("CREATE OR REPLACE TABLE raw_silver.gtfs_routes AS SELECT * FROM v_routes;")
        con.execute("CREATE OR REPLACE TABLE raw_silver.gtfs_stops AS SELECT * FROM v_stops;")


def consume_kafka_and_sync(
    settings: Settings, max_messages: int = 1200, timeout_sec: float = 12.0
) -> dict[str, Any]:
    """Consume live Kafka KRaft topics produced by Go service and commit into Iceberg + DuckDB."""
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": f"rodalies-iceberg-sync-{int(datetime.now(UTC).timestamp())}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    topics = [
        settings.kafka_topic_trip_updates,
        settings.kafka_topic_alerts,
        settings.kafka_topic_weather,
        settings.kafka_topic_dlq,
    ]
    consumer.subscribe(topics)

    tu_rows: list[dict[str, Any]] = []
    al_rows: list[dict[str, Any]] = []
    wx_rows: list[dict[str, Any]] = []
    dlq_seen = 0

    deadline = datetime.now(UTC).timestamp() + timeout_sec
    try:
        while len(tu_rows) < max_messages and datetime.now(UTC).timestamp() < deadline:
            msg = consumer.poll(0.5)
            if msg is None or msg.error():
                continue
            raw_val = msg.value()
            if raw_val is None:
                continue
            payload = json.loads(raw_val.decode("utf-8"))
            t = msg.topic()
            if t == settings.kafka_topic_trip_updates:
                tu_rows.append(payload)
            elif t == settings.kafka_topic_alerts:
                al_rows.append(payload)
            elif t == settings.kafka_topic_weather:
                wx_rows.append(payload)
            elif t == settings.kafka_topic_dlq:
                dlq_seen += 1
                # Include raw payload so Bronze DLQ table captures quarantined events from Kafka too
                if isinstance(payload.get("raw_payload"), dict):
                    tu_rows.append(payload["raw_payload"])
    finally:
        consumer.close()

    if not tu_rows:
        return run_lakehouse_pipeline(settings)
    result = run_lakehouse_pipeline(
        settings,
        raw_trip_updates=tu_rows,
        raw_alerts=al_rows or None,
        raw_weather=wx_rows or None,
    )
    result["kafka_dlq_messages_observed"] = dlq_seen
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Rodalies Pulse Lakehouse Processor")
    parser.add_argument(
        "--bootstrap-warehouse", action="store_true", help="Bootstrap Iceberg & DuckDB from replay"
    )
    parser.add_argument(
        "--consume-kafka", action="store_true", help="Consume Kafka topics into Iceberg & DuckDB"
    )
    args = parser.parse_args()

    settings = get_settings()
    if args.consume_kafka:
        summary = consume_kafka_and_sync(settings)
    else:
        summary = run_lakehouse_pipeline(settings)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
