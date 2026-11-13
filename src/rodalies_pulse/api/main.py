"""Rodalies Pulse Read-Only Status, Weather Attribution & Iceberg Time-Travel API."""

from __future__ import annotations

from typing import Any

import duckdb
import pyarrow.compute as pc
from fastapi import FastAPI, HTTPException, Query, Response
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest

from rodalies_pulse.config import Settings, get_settings
from rodalies_pulse.lakehouse.catalog import open_iceberg_catalog
from rodalies_pulse.lakehouse.maintenance import list_snapshots, query_snapshot_timetravel

API_REQUESTS = Counter(
    "rodalies_pulse_http_requests_total",
    "Total HTTP requests served by Rodalies Pulse API",
    ["endpoint"],
)
LINE_PUNCTUALITY_GAUGE = Gauge(
    "rodalies_pulse_line_punctuality_pct",
    "Rolling punctuality percentage per Catalan Rodalies line",
    ["line_id", "status"],
)


def _configure_otel(service_name: str, otlp_endpoint: str = "") -> trace.Tracer:
    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
    if otlp_endpoint.strip():
        exporter = OTLPSpanExporter(endpoint=otlp_endpoint.strip())
        provider.add_span_processor(BatchSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    return trace.get_tracer(service_name)


def _query_gold(
    settings: Settings, sql: str, params: list[Any] | None = None
) -> list[dict[str, Any]]:
    db_file = settings.resolved_duckdb_path
    if not db_file.exists():
        raise HTTPException(status_code=503, detail="Gold DuckDB warehouse not initialized yet")
    with duckdb.connect(str(db_file), read_only=True) as con:
        cur = con.execute(sql, params or [])
        cols = [desc[0] for desc in cur.description]
        rows = cur.fetchall()
    return [dict(zip(cols, r, strict=False)) for r in rows]


def create_app(custom_settings: Settings | None = None) -> FastAPI:
    settings = custom_settings or get_settings()
    tracer = _configure_otel(settings.otel_service_name, settings.otel_exporter_otlp_endpoint)

    app = FastAPI(
        title="Rodalies Pulse API",
        version="0.1.0",
        description=(
            "Read-only analytical & live mobility status API backed by Apache Iceberg v2 "
            "and dbt-duckdb Gold marts."
        ),
    )
    FastAPIInstrumentor.instrument_app(app)

    @app.get("/health")
    def health() -> dict[str, Any]:
        API_REQUESTS.labels(endpoint="/health").inc()
        exists = settings.resolved_duckdb_path.exists()
        return {
            "status": "ok" if exists else "degraded",
            "service": settings.otel_service_name,
            "warehouse_ready": exists,
            "ingestion_mode": settings.ingestion_mode,
        }

    @app.get("/metrics")
    def metrics() -> Response:
        API_REQUESTS.labels(endpoint="/metrics").inc()
        if settings.resolved_duckdb_path.exists():
            rows = _query_gold(
                settings,
                "SELECT line_id, operational_status, punctuality_pct FROM gold.mart_realtime_line_status",
            )
            for row in rows:
                LINE_PUNCTUALITY_GAUGE.labels(
                    line_id=str(row["line_id"]),
                    status=str(row["operational_status"]),
                ).set(float(row["punctuality_pct"]))
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.get("/api/v1/lines/status")
    def get_all_lines_status() -> dict[str, Any]:
        API_REQUESTS.labels(endpoint="/api/v1/lines/status").inc()
        with tracer.start_as_current_span("query_mart_realtime_line_status"):
            rows = _query_gold(
                settings,
                """
                SELECT
                    line_id,
                    line_name,
                    route_color_hex,
                    corridor_type,
                    operational_status,
                    punctuality_pct,
                    avg_delay_minutes,
                    p95_delay_seconds,
                    severe_incidents,
                    weather_explained_share_pct,
                    active_alert_text,
                    CAST(last_update_ts AS VARCHAR) AS last_update_ts
                FROM gold.mart_realtime_line_status
                ORDER BY line_id
                """,
            )
        return {"count": len(rows), "lines": rows}

    @app.get("/api/v1/lines/{line_id}/punctuality")
    def get_line_punctuality(line_id: str) -> dict[str, Any]:
        API_REQUESTS.labels(endpoint="/api/v1/lines/{line_id}/punctuality").inc()
        normalized = line_id.strip().upper()
        with tracer.start_as_current_span("query_line_hourly_punctuality"):
            rows = _query_gold(
                settings,
                """
                SELECT
                    line_id,
                    CAST(observation_hour AS VARCHAR) AS observation_hour,
                    time_band,
                    stop_events_count,
                    punctuality_pct,
                    avg_delay_minutes,
                    p50_delay_seconds,
                    p95_delay_seconds,
                    severe_incident_count
                FROM gold.fct_line_hourly_punctuality
                WHERE line_id = ?
                ORDER BY observation_hour DESC
                """,
                [normalized],
            )
        if not rows:
            raise HTTPException(status_code=404, detail=f"Unknown Rodalies line '{normalized}'")
        return {"line_id": normalized, "hours": rows}

    @app.get("/api/v1/weather-attribution")
    def get_weather_attribution() -> dict[str, Any]:
        API_REQUESTS.labels(endpoint="/api/v1/weather-attribution").inc()
        rows = _query_gold(
            settings,
            """
            SELECT
                line_id,
                corridor_type,
                total_observations,
                adverse_weather_obs,
                calm_avg_delay_minutes,
                adverse_avg_delay_minutes,
                peak_precip_mm,
                peak_wind_gust_kmh,
                weather_attributed_delay_minutes,
                total_delay_minutes,
                weather_explained_share_pct
            FROM gold.fct_weather_delay_attribution
            ORDER BY weather_explained_share_pct DESC
            """,
        )
        return {"attribution": rows}

    @app.get("/api/v1/incidents")
    def get_incidents() -> dict[str, Any]:
        API_REQUESTS.labels(endpoint="/api/v1/incidents").inc()
        rows = _query_gold(
            settings,
            """
            SELECT
                alert_id,
                provider,
                line_id,
                stop_id,
                cause,
                severity,
                description_text,
                detection_latency_seconds,
                within_5min_detection_sla,
                CAST(active_start_ts AS VARCHAR) AS active_start_ts
            FROM gold.fct_incident_detection_sla
            ORDER BY active_start_ts DESC
            """,
        )
        return {"count": len(rows), "incidents": rows}

    @app.get("/api/v1/lakehouse/snapshots")
    def get_lakehouse_snapshots(
        snapshot_id: int | None = Query(
            default=None, description="Optional snapshot_id for Iceberg time-travel query"
        ),
    ) -> dict[str, Any]:
        API_REQUESTS.labels(endpoint="/api/v1/lakehouse/snapshots").inc()
        with tracer.start_as_current_span("iceberg_snapshot_timetravel"):
            catalog = open_iceberg_catalog(settings)
            snaps = list_snapshots(catalog, "silver.stop_arrivals")
            if snapshot_id is None:
                return {
                    "table": "silver.stop_arrivals",
                    "snapshot_count": len(snaps),
                    "snapshots": snaps,
                }
            known_ids = {int(s["snapshot_id"]) for s in snaps}
            if snapshot_id not in known_ids:
                raise HTTPException(status_code=404, detail=f"Snapshot {snapshot_id} not found")
            arrow_tbl = query_snapshot_timetravel(catalog, "silver.stop_arrivals", snapshot_id)
            by_route = arrow_tbl.group_by("route_id").aggregate([("event_id", "count")])
            breakdown = [
                {"route_id": r["route_id"], "rows": r["event_id_count"]}
                for r in by_route.to_pylist()
            ]
            avg_delay = 0.0
            if arrow_tbl.num_rows > 0:
                mean_scalar = pc.mean(arrow_tbl["arrival_delay_seconds"]).as_py()
                avg_delay = round(float(mean_scalar or 0.0), 2)
            return {
                "table": "silver.stop_arrivals",
                "snapshot_id": snapshot_id,
                "row_count": arrow_tbl.num_rows,
                "avg_arrival_delay_seconds": avg_delay,
                "route_breakdown": sorted(breakdown, key=lambda x: str(x["route_id"])),
            }

    return app


app = create_app()
