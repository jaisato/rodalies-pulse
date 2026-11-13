# ADR 0002: Apache Iceberg v2 (REST Catalog) over Delta Lake and Apache Hudi

- **Status:** Accepted
- **Date:** 2026-11-13
- **Deciders:** Data Platform Architecture

## Context

The Bronze and Silver layers store raw and enriched Rodalies telemetry on S3-compatible object storage (SeaweedFS/S3 locally; Cloudflare R2 in production). Multiple heterogeneous engines must read and write the same tables without vendor lock-in:

- **Writers:** Apache Flink 2.0 (`iceberg-flink-runtime`) and Python `PyIceberg` ingestion/compaction jobs.
- **Readers:** `DuckDB` (`dbt-duckdb` Gold transformations), `PyIceberg` (snapshot time-travel API & maintenance), and `Evidence.dev`.

## Decision

Use **Apache Iceberg Format v2** governed by an **Open Iceberg REST Catalog** (`apache/iceberg-rest-fixture` locally; drop-in portable to Lakekeeper or Cloudflare R2 Data Catalog in production).

## Alternatives Considered

1. **Delta Lake:** Excellent Spark integration, but multi-writer Flink + Python + DuckDB interoperability relies on separate `delta-rs` / standalone JVM connectors, and Delta is already demonstrated in `streamhouse`.
2. **Apache Hudi:** Strong upsert/CDC primitives (`Merge-on-Read`), yet heavier operational metadata overhead and weaker native DuckDB read ergonomics compared to Iceberg v2.
3. **Raw Hive-Partitioned Parquet:** Zero ACID guarantees, reader race conditions during streaming writes, no schema evolution safety, and no snapshot time-travel.

## Consequences

- **Positive:**
  - Engine-agnostic REST Catalog contract decouples compute (`Flink`, `PyIceberg`, `DuckDB`) from S3/R2 storage.
  - Hidden partitioning (`day(event_timestamp)`, `line_id`) prevents query authors from making partition-filter mistakes.
  - Built-in **snapshot time-travel** (`snapshot_id` / `as_of_timestamp`) enables auditing exact historical line states during incidents and rolling back faulty upstream feeds.
- **Negative / Trade-off:** Requires running a lightweight stateless REST Catalog container (`~180 MB` RAM) alongside S3 storage.
