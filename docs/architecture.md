# Rodalies Pulse — System Architecture (C4 & Lakehouse Specification)

## 1. System Context (C4 Level 1)

`Rodalies Pulse` ingests official public mobility and meteorological telemetry across Catalonia, governs data quality via executable contracts, materializes a multi-hop **Apache Iceberg** open lakehouse (Bronze / Silver) with snapshot time-travel, and serves governed **Gold** analytical marts (`dbt-duckdb`) through a low-latency **FastAPI** status API and an **Evidence.dev** analytics-as-code portal.

```mermaid
flowchart LR
    Renfe["Renfe Open Data (GTFS Static + GTFS-RT .pb CC BY 4.0)"]
    TMB["TMB iTransit API (Barcelona Transit Alerts)"]
    AEMET["AEMET OpenData API (Catalan Weather Stations)"]
    Commuter["Commuter / Civic Analyst"]
    PlatformEng["Data & Platform Engineer"]

    subgraph RodaliesPulse["Rodalies Pulse Platform (<= 35 EUR/month)"]
        Core["Streaming + Batch Open Lakehouse"]
    end

    Renfe -->|"Protobuf + ISO-8859-1 CSV"| Core
    TMB -->|"REST JSON"| Core
    AEMET -->|"Two-Step REST JSON"| Core
    Core -->|"Public Dashboard & Read-Only REST API (Cloudflare Tunnel)"| Commuter
    Core -->|"OTel Traces, Dagster Lineage & SLA Reports"| PlatformEng
```

---

## 2. Container Architecture (C4 Level 2)

```mermaid
flowchart TD
    subgraph Sources["External Public Feeds (Live or Deterministic Replay)"]
        GTFSRT["Renfe GTFS-RT (trip_updates.pb & alerts.pb)"]
        GTFSStatic["Renfe GTFS Static (routes, stops, trips, stop_times)"]
        TMBFeed["TMB Transit Alerts"]
        AEMETFeed["AEMET Meteorological Stations (0076, 0200E, 0252D, 0367)"]
    end

    subgraph Ingestion["Streaming Ingestion & Governance"]
        GoProd["Go 1.24 Producers (Wire Sanitizer + Contract Validator)"]
        SR["Schema Registry (Avro Contracts)"]
        Kafka["Apache Kafka 4.x (KRaft Mode)"]
        DLQ["Kafka DLQ Topic (rodalies.dlq.events)"]
    end

    subgraph StreamLake["Streaming Lakehouse (Bronze & Silver)"]
        Flink["Apache Flink 2.0 + Lakehouse Processor (Watermarks, Dedup, Join)"]
        Catalog["Apache Iceberg REST Catalog"]
        ObjectStore["S3 Object Storage (SeaweedFS/S3Mock Local | Cloudflare R2 Prod)"]
    end

    subgraph BatchGold["Batch Orchestration & Gold Marts"]
        Dagster["Dagster 1.x (Assets, Freshness Policies, AssetChecks)"]
        DBT["dbt-core + dbt-duckdb (25+ Schema & Singular Tests)"]
        DuckDB["DuckDB Analytical Engine (Gold Marts + Iceberg Scan)"]
        Soda["Declarative Quality & SLA Runner (Soda-style Contracts)"]
    end

    subgraph Serving["Serving & Analytics-as-Code"]
        API["FastAPI Status & Iceberg Time-Travel Service (+ OTel/Prom)"]
        Portal["Evidence.dev Analytics-as-Code Dashboard"]
        Tunnel["Cloudflare Zero Trust Tunnel (Zero Open Inbound Ports)"]
    end

    GTFSRT --> GoProd
    TMBFeed --> GoProd
    AEMETFeed --> GoProd
    GoProd <-->|"Register & Verify Avro"| SR
    GoProd -->|"Valid Events"| Kafka
    GoProd -->|"Contract Violations"| DLQ
    Kafka --> Flink
    DLQ --> Flink
    Flink <-->|"Atomic v2 Commits"| Catalog
    Flink -->|"Parquet ZSTD"| ObjectStore
    GTFSStatic --> Dagster
    Dagster -->|"Orchestrates Compaction & Sync"| ObjectStore
    Dagster -->|"Builds & Verifies"| DBT
    ObjectStore -->|"Iceberg Silver Reads"| DuckDB
    DBT --> DuckDB
    Soda -->|"Freshness <120s & 0-Dup Gate"| DuckDB
    DuckDB --> API
    DuckDB --> Portal
    API --> Tunnel
    Portal --> Tunnel
```

---

## 3. Multi-Hop Lakehouse Data Model

| Layer | Storage / Engine | Tables / Models | Governance & SLA Guarantees |
| :--- | :--- | :--- | :--- |
| **Raw Bus** | Kafka 4.x KRaft + Schema Registry | `rodalies.raw.trip_updates`, `rodalies.raw.service_alerts`, `rodalies.raw.weather`, `rodalies.dlq.events` | YAML Data Contracts + Avro schemas; malformed/corrupt records quarantined to DLQ with violation reason. |
| **Bronze** | Apache Iceberg v2 on S3/R2 | `bronze.raw_trip_updates`, `bronze.raw_service_alerts`, `bronze.raw_weather_observations`, `bronze.dlq_events` | Append-only immutable audit log partitioned by `ingest_date`; snapshot retention & time-travel enabled. |
| **Silver** | Apache Iceberg v2 on S3/R2 | `silver.stop_arrivals`, `silver.line_incidents`, `silver.weather_hourly` | Trimmed `trip_id` (`51...`), UTF-8 normalized Catalan station names, stateful deduplication (`0` duplicate `(trip_id, stop_id, event_timestamp)`), anomaly flags, small-file compaction. |
| **Gold** | DuckDB + `dbt-core` (`dbt-duckdb`) | `dim_rodalies_lines`, `dim_rodalies_stations`, `fct_stop_punctuality`, `fct_line_hourly_punctuality`, `fct_weather_delay_attribution`, `fct_incident_detection_sla`, `mart_realtime_line_status` | 100% Gold model test coverage (>25 dbt generic, singular, and unit tests); powers FastAPI & Evidence.dev in `< 25 ms`. |

---

## 4. Port Map (Loopback-Bound `127.0.0.1` Only)

All local Docker Compose services bind exclusively to `127.0.0.1` on dedicated `1xxxx` ports to prevent exposure on LAN interfaces and avoid collisions with sibling local stacks:

| Service | Host Binding | Purpose |
| :--- | :--- | :--- |
| Kafka 4.4 KRaft | `127.0.0.1:19092` | External host bootstrap listener (`rodalies.*` topics) |
| Schema Registry | `127.0.0.1:18082` | Avro schema registration & compatibility enforcement |
| S3 Object Store | `127.0.0.1:19090` | Local S3 endpoint backing `s3://rodalies-lakehouse` |
| Iceberg REST Catalog | `127.0.0.1:18181` | Open REST catalog managing `bronze` & `silver` metadata |
| Flink 2.0 Web UI | `127.0.0.1:18083` | Streaming JobManager dashboard & SQL job monitor |
| Dagster Webserver | `127.0.0.1:13070` | Asset lineage graph, schedules & freshness checks |
| FastAPI Status API | `127.0.0.1:18085` | `/health`, `/metrics`, `/api/v1/lines/*`, `/api/v1/lakehouse/snapshots` |
| Evidence Analytics Portal | `127.0.0.1:13080` | Public-ready mobility & weather delay attribution dashboard |

---

## 5. Cloud FinOps Budget (`<= 35.00 EUR/month`)

| Resource | SKU / Tier | Monthly Cost (EUR) |
| :--- | :--- | ---: |
| Hetzner Cloud Compute (Falkenstein `fsn1`) | `CPX31` (4 AMD vCPU, 8 GB RAM, 160 GB NVMe) | `15.90` |
| Hetzner Primary IPv4 | Static IPv4 (SSH firewalled to admin CIDR) | `0.60` |
| Cloudflare R2 Object Storage (`WEUR`) | ~25 GB compacted Iceberg Parquet (0 EUR egress, 10 GB free) | `0.45` |
| Cloudflare Zero Trust Tunnel + DNS | `cloudflared` outbound-only ingress | `0.00` |
| **Total Monthly Production Footprint** | **Enforced in CI via `scripts/check_budget.py`** | **`16.95`** |
