# ADR 0003: DuckDB (`dbt-duckdb`) over Trino and ClickHouse for Gold Serving

- **Status:** Accepted
- **Date:** 2026-11-13
- **Deciders:** Data Platform Architecture

## Context

`Rodalies Pulse` transforms Silver Iceberg datasets (~millions of stop-arrival updates per month across 13 Rodalies lines and 4 AEMET weather stations) into Gold analytical marts (`fct_line_hourly_punctuality`, `fct_weather_delay_attribution`, `mart_realtime_line_status`) queried by FastAPI and Evidence.dev. The entire production stack runs on a single `Hetzner CPX31` (`8 GB` RAM, `<= 35 EUR/month`).

## Decision

Use **DuckDB** (`dbt-duckdb` + vectorized Parquet/Iceberg reader) as the embedded analytical OLAP engine for Gold layer materialization and read-only serving.

## Alternatives Considered

| Engine | Pros | Why Rejected / Chosen |
| :--- | :--- | :--- |
| **DuckDB (Chosen)** | Zero daemon memory when idle, vectorized columnar execution (`< 15 ms` on Gold marts), first-class `dbt-duckdb` & `Evidence.dev` native connector | **Chosen:** Ideal fit for `< 100 GB` hot analytical working sets on single-node lakehouses. |
| **Trino** | Distributed federated SQL over massive Iceberg catalogs | **Rejected:** Coordinator + Worker JVM baseline consumes `3–4 GB` RAM before running a single query, blowing our `8 GB` budget for single-node scale. |
| **ClickHouse** | Sub-10ms real-time OLAP at billion-row scale | **Rejected:** Introduces a second proprietary storage format duplicating Iceberg Silver and adds operational memory pressure alongside Kafka and Flink. |

## Consequences

- **Positive:** Zero separate OLAP cluster to operate; `dbt build` executes all Gold models and 25+ data tests in `< 5 seconds` in CI and local developer laptops.
- **Negative / Trade-off:** DuckDB follows a single-writer / multi-reader concurrency model per database file; we isolate writes inside Dagster/dbt atomic swaps (`read_only=True` connections in FastAPI and Evidence.dev).
