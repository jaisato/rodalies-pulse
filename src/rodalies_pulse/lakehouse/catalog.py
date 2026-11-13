"""Open Apache Iceberg v2 Catalog factory & Bronze/Silver table definitions."""

from __future__ import annotations

import contextlib

import pyarrow as pa
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    NestedField,
    StringType,
)

from rodalies_pulse.config import Settings

BRONZE_TRIP_UPDATES_SCHEMA = Schema(
    NestedField(1, "event_id", StringType(), required=False),
    NestedField(2, "entity_id", StringType(), required=False),
    NestedField(3, "trip_id", StringType(), required=False),
    NestedField(4, "route_id", StringType(), required=False),
    NestedField(5, "stop_id", StringType(), required=False),
    NestedField(6, "arrival_delay_seconds", IntegerType(), required=False),
    NestedField(7, "departure_delay_seconds", IntegerType(), required=False),
    NestedField(8, "schedule_relationship", StringType(), required=False),
    NestedField(9, "feed_timestamp", StringType(), required=False),
    NestedField(10, "ingested_at", StringType(), required=False),
    NestedField(11, "source_mode", StringType(), required=False),
)

BRONZE_DLQ_SCHEMA = Schema(
    NestedField(1, "dlq_event_id", StringType(), required=False),
    NestedField(2, "contract_id", StringType(), required=False),
    NestedField(3, "source_topic", StringType(), required=False),
    NestedField(4, "primary_violation", StringType(), required=False),
    NestedField(5, "raw_payload_json", StringType(), required=False),
    NestedField(6, "quarantined_at", StringType(), required=False),
)

SILVER_STOP_ARRIVALS_SCHEMA = Schema(
    NestedField(1, "event_id", StringType(), required=False),
    NestedField(2, "trip_id", StringType(), required=False),
    NestedField(3, "route_id", StringType(), required=False),
    NestedField(4, "stop_id", StringType(), required=False),
    NestedField(5, "stop_name", StringType(), required=False),
    NestedField(6, "comarca", StringType(), required=False),
    NestedField(7, "weather_station_id", StringType(), required=False),
    NestedField(8, "arrival_delay_seconds", IntegerType(), required=False),
    NestedField(9, "departure_delay_seconds", IntegerType(), required=False),
    NestedField(10, "schedule_relationship", StringType(), required=False),
    NestedField(11, "is_on_time", BooleanType(), required=False),
    NestedField(12, "is_severe_incident", BooleanType(), required=False),
    NestedField(13, "ingest_latency_seconds", DoubleType(), required=False),
    NestedField(14, "feed_timestamp", StringType(), required=False),
    NestedField(15, "ingested_at", StringType(), required=False),
    NestedField(16, "silver_committed_at", StringType(), required=False),
)

SILVER_INCIDENTS_SCHEMA = Schema(
    NestedField(1, "alert_id", StringType(), required=False),
    NestedField(2, "provider", StringType(), required=False),
    NestedField(3, "route_id", StringType(), required=False),
    NestedField(4, "stop_id", StringType(), required=False),
    NestedField(5, "cause", StringType(), required=False),
    NestedField(6, "severity", StringType(), required=False),
    NestedField(7, "description_text", StringType(), required=False),
    NestedField(8, "active_period_start", StringType(), required=False),
    NestedField(9, "feed_timestamp", StringType(), required=False),
    NestedField(10, "detection_latency_seconds", DoubleType(), required=False),
)

SILVER_WEATHER_SCHEMA = Schema(
    NestedField(1, "observation_id", StringType(), required=False),
    NestedField(2, "station_id", StringType(), required=False),
    NestedField(3, "station_name", StringType(), required=False),
    NestedField(4, "precip_mm", DoubleType(), required=False),
    NestedField(5, "wind_gust_kmh", DoubleType(), required=False),
    NestedField(6, "temp_c", DoubleType(), required=False),
    NestedField(7, "is_adverse_weather", BooleanType(), required=False),
    NestedField(8, "observed_at", StringType(), required=False),
)

ARROW_SCHEMAS: dict[str, pa.Schema] = {
    "bronze.raw_trip_updates": pa.schema(
        [
            ("event_id", pa.string()),
            ("entity_id", pa.string()),
            ("trip_id", pa.string()),
            ("route_id", pa.string()),
            ("stop_id", pa.string()),
            ("arrival_delay_seconds", pa.int32()),
            ("departure_delay_seconds", pa.int32()),
            ("schedule_relationship", pa.string()),
            ("feed_timestamp", pa.string()),
            ("ingested_at", pa.string()),
            ("source_mode", pa.string()),
        ]
    ),
    "bronze.dlq_events": pa.schema(
        [
            ("dlq_event_id", pa.string()),
            ("contract_id", pa.string()),
            ("source_topic", pa.string()),
            ("primary_violation", pa.string()),
            ("raw_payload_json", pa.string()),
            ("quarantined_at", pa.string()),
        ]
    ),
    "silver.stop_arrivals": pa.schema(
        [
            ("event_id", pa.string()),
            ("trip_id", pa.string()),
            ("route_id", pa.string()),
            ("stop_id", pa.string()),
            ("stop_name", pa.string()),
            ("comarca", pa.string()),
            ("weather_station_id", pa.string()),
            ("arrival_delay_seconds", pa.int32()),
            ("departure_delay_seconds", pa.int32()),
            ("schedule_relationship", pa.string()),
            ("is_on_time", pa.bool_()),
            ("is_severe_incident", pa.bool_()),
            ("ingest_latency_seconds", pa.float64()),
            ("feed_timestamp", pa.string()),
            ("ingested_at", pa.string()),
            ("silver_committed_at", pa.string()),
        ]
    ),
    "silver.line_incidents": pa.schema(
        [
            ("alert_id", pa.string()),
            ("provider", pa.string()),
            ("route_id", pa.string()),
            ("stop_id", pa.string()),
            ("cause", pa.string()),
            ("severity", pa.string()),
            ("description_text", pa.string()),
            ("active_period_start", pa.string()),
            ("feed_timestamp", pa.string()),
            ("detection_latency_seconds", pa.float64()),
        ]
    ),
    "silver.weather_hourly": pa.schema(
        [
            ("observation_id", pa.string()),
            ("station_id", pa.string()),
            ("station_name", pa.string()),
            ("precip_mm", pa.float64()),
            ("wind_gust_kmh", pa.float64()),
            ("temp_c", pa.float64()),
            ("is_adverse_weather", pa.bool_()),
            ("observed_at", pa.string()),
        ]
    ),
}

ICEBERG_SCHEMAS: dict[str, Schema] = {
    "bronze.raw_trip_updates": BRONZE_TRIP_UPDATES_SCHEMA,
    "bronze.dlq_events": BRONZE_DLQ_SCHEMA,
    "silver.stop_arrivals": SILVER_STOP_ARRIVALS_SCHEMA,
    "silver.line_incidents": SILVER_INCIDENTS_SCHEMA,
    "silver.weather_hourly": SILVER_WEATHER_SCHEMA,
}


def open_iceberg_catalog(settings: Settings) -> Catalog:
    if settings.use_rest_catalog:
        return load_catalog(
            "rodalies",
            **{
                "type": "rest",
                "uri": settings.iceberg_rest_uri,
                "warehouse": settings.resolved_iceberg_warehouse,
                "s3.endpoint": settings.s3_endpoint,
                "s3.access-key-id": settings.aws_access_key_id,
                "s3.secret-access-key": settings.aws_secret_access_key,
                "s3.region": settings.s3_region,
                "s3.path-style-access": "true",
            },
        )
    sqlite_db = settings.warehouse_dir / "iceberg_catalog.sqlite"
    return load_catalog(
        "rodalies",
        **{
            "type": "sql",
            "uri": f"sqlite:///{sqlite_db}",
            "warehouse": settings.resolved_iceberg_warehouse,
        },
    )


def ensure_lakehouse_tables(catalog: Catalog) -> dict[str, Table]:
    for ns in ("bronze", "silver"):
        with contextlib.suppress(NamespaceAlreadyExistsError):
            catalog.create_namespace(ns)

    tables: dict[str, Table] = {}
    for identifier, schema in ICEBERG_SCHEMAS.items():
        tables[identifier] = catalog.create_table_if_not_exists(
            identifier=identifier,
            schema=schema,
            properties={
                "format-version": "2",
                "write.parquet.compression-codec": "zstd",
            },
        )
    return tables
