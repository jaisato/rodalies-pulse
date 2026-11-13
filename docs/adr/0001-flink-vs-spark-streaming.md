# ADR 0001: Apache Flink 2.0 over Spark Structured Streaming for GTFS-RT Processing

- **Status:** Accepted
- **Date:** 2026-11-13
- **Deciders:** Data Platform Architecture

## Context

`Rodalies Pulse` ingests Renfe Rodalies GTFS-RT `trip_updates.pb` and `alerts.pb` feeds every 15–30 seconds alongside TMB transit alerts and AEMET meteorological observations. Our target technical SLAs require:

1. End-to-end `p95` event-to-Iceberg table latency `< 60 s`.
2. Event-time watermark handling for out-of-order train telemetry (trains entering tunnels between `Barcelona-Sants`, `Plaça de Catalunya`, and `Arc de Triomf` frequently emit delayed updates).
3. Stateful per-trip/stop deduplication (`0` duplicates in Silver) within a tight `<= 8 GB` single-node memory envelope (`Hetzner CPX31`).
4. Zero technological redundancy with our sibling portfolio platform (`streamhouse`), which already demonstrates Spark Structured Streaming + Delta Lake.

## Decision

Adopt **Apache Flink 2.0** (Flink SQL + `iceberg-flink-runtime-2.0` + deterministic Python lakehouse micro-processor for lightweight CI/serverless verification) as the streaming compute engine.

## Alternatives Considered

| Criterion | Apache Flink 2.0 (Chosen) | Spark Structured Streaming | Kafka Streams |
| :--- | :--- | :--- | :--- |
| Execution model | True operator-level pipelined streaming with native event-time watermarks | Micro-batch (`Trigger.ProcessingTime`) or limited Continuous mode | JVM library embedded in apps |
| Iceberg sink maturity | First-class `iceberg-flink-runtime-2.0` with two-phase commit (`EXACTLY_ONCE`) | Mature, but heavier JVM driver + executor footprint | Requires Kafka Connect Iceberg Sink |
| Memory footprint on 8 GB node | JobManager (`768 MB`) + 1 TaskManager (`1280 MB`) runs comfortably | Driver + Executor + PySpark easily exceeds `3.5–4.5 GB` | Very low (`~512 MB`), but lacks declarative SQL lakehouse sinks |
| Portfolio differentiation | High — standard in EU mobility/fintech streaming | Already covered in `streamhouse` | Narrower SQL analytics ergonomics |

## Consequences

- **Positive:** Sub-second stateful event-time processing, native `MATCH_RECOGNIZE` / windowing for sudden delay-spike detection, and two-phase checkpoint commits into Apache Iceberg v2.
- **Negative / Trade-off:** Flink Iceberg commits every checkpoint interval (`30–60 s`) generate small Parquet files; mitigated by scheduling automated Iceberg compaction (`compact_table`) and snapshot expiration via Dagster.
