# ADR 0004: Dagster Asset-Centric Orchestration over Apache Airflow

- **Status:** Accepted
- **Date:** 2026-11-13
- **Deciders:** Data Platform Architecture

## Context

Beyond continuous GTFS-RT streaming, `Rodalies Pulse` requires scheduled and event-driven batch workflows:
1. Refreshing static Renfe GTFS catalogs (`routes`, `stops`, `trips`, `stop_times`) and transcoding legacy `ISO-8859-1`/`CP1252` Catalan station names.
2. Consolidating AEMET hourly meteorological series.
3. Executing Iceberg Silver small-file compaction and snapshot expiration.
4. Running `dbt-duckdb` Gold models + Soda-style data quality checks with explicit **freshness SLAs** and **column/table lineage**.

## Decision

Adopt **Dagster 1.x** (`Software-Defined Assets`, `AssetChecks`, `FreshnessPolicy`, and `dagster-dbt`) for batch and lakehouse maintenance orchestration.

## Alternatives Considered

- **Apache Airflow 3.x:** Industry standard task-centric orchestrator, but requires Scheduler + Webserver + Triggerer + Postgres metadata DB (`> 1.5 GB` RAM) and models tasks rather than data assets natively. Already demonstrated in `streamhouse`.
- **Prefect:** Pythonic workflow runner, but weaker declarative `dbt` model-to-asset lineage compared to `dagster-dbt`.
- **Cron scripts:** Zero observability, retry lineage, or freshness SLA tracking.

## Consequences

- **Positive:** Native end-to-end asset lineage graph spanning `gtfs_static_catalog -> iceberg_silver_tables -> dbt_gold_marts -> lakehouse_quality_gate`, first-class Python unit testability (`materialize_to_memory` / ephemeral `DagsterInstance`), and lightweight footprint.
- **Negative / Trade-off:** Smaller legacy plugin ecosystem than Airflow, though all required integrations (`dbt`, `DuckDB`, `PyIceberg`, `S3`) are first-party or pure Python.
