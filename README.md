# Rodalies Pulse — Open Streaming & Batch Mobility Lakehouse

[![CI](https://img.shields.io/badge/CI-GitHub_Actions-2088FF?logo=github-actions&logoColor=white)](.github/workflows/ci.yml)
[![Stack](https://img.shields.io/badge/Stack-Go_1.24_%7C_Kafka_KRaft_%7C_Flink_2.0_%7C_Iceberg_v2_%7C_Dagster_%7C_dbt--duckdb-0A66C2)](#architecture)
[![FinOps](https://img.shields.io/badge/Cloud_Budget-16.95_€%2Fmo_(≤35_€_cap)-2EA44F)](scripts/check_budget.py)
[![License](https://img.shields.io/badge/Data-Renfe_CC_BY_4.0_%7C_AEMET_%7C_TMB-orange)](#data-sources--compliance)

**Rodalies Pulse** is an open, production-grade **streaming + batch lakehouse** that ingests Catalan commuter rail telemetry (**Renfe Rodalies GTFS & GTFS-RT**, **TMB transit alerts**) and **AEMET meteorological observations**, enforces executable data contracts with Dead-Letter Queue (DLQ) quarantine, maintains ACID **Apache Iceberg v2** Bronze/Silver tables with **snapshot time-travel** and **compaction**, and materializes governed **Gold** analytical marts (`dbt-duckdb`) served via **FastAPI** and **Evidence.dev**.

---

## Architecture

```mermaid
flowchart LR
    subgraph Feeds["Public Feeds (Live or Replay)"]
        R["Renfe GTFS-RT (.pb)"]
        T["TMB Alerts"]
        A["AEMET Weather"]
        G["GTFS Static (CP1252/UTF-8)"]
    end

    subgraph Bus["Contracted Event Bus"]
        Go["Go 1.24 Producers"]
        SR["Schema Registry"]
        K["Kafka 4.4 (KRaft)"]
        DLQ["Kafka DLQ"]
    end

    subgraph Lake["Open Lakehouse (S3 / Cloudflare R2)"]
        Flink["Apache Flink 2.0 + Processor"]
        Ice["Apache Iceberg v2 (REST Catalog)"]
    end

    subgraph Gold["Batch Governance & Serving"]
        Dag["Dagster 1.x"]
        dbt["dbt-core + DuckDB (25+ tests)"]
        API["FastAPI + OTel + Time-Travel"]
        Dash["Evidence.dev Portal"]
    end

    R & T & A --> Go
    Go <--> SR
    Go --> K
    Go -.->|"Invalid / Corrupt"| DLQ
    K & DLQ --> Flink --> Ice
    G --> Dag --> dbt
    Ice --> dbt --> API & Dash
```

Full C4 Level 1 & Level 2 specifications: [`docs/architecture.md`](docs/architecture.md).

### Architecture Decision Records (ADRs)

- [`ADR-0001`](docs/adr/0001-flink-vs-spark-streaming.md): **Apache Flink 2.0** over Spark Structured Streaming for low-RAM stateful GTFS-RT event-time processing.
- [`ADR-0002`](docs/adr/0002-iceberg-vs-delta-lake.md): **Apache Iceberg v2 (REST Catalog)** over Delta Lake and Hudi for multi-engine interoperability and snapshot time-travel.
- [`ADR-0003`](docs/adr/0003-duckdb-vs-trino-serving.md): **DuckDB (`dbt-duckdb`)** over Trino/ClickHouse for `< 25 ms` Gold queries inside an `8 GB` RAM node.
- [`ADR-0004`](docs/adr/0004-dagster-vs-airflow-orchestration.md): **Dagster Software-Defined Assets** over Airflow for asset lineage and freshness SLAs.

---

## Technical & Business SLAs

Verified automatically on every run via `make eval` (latest output in [`docs/eval-report.md`](docs/eval-report.md)):

| Metric | Target SLA | Layer / Mechanism |
| :--- | :--- | :--- |
| Ingestion-to-Lakehouse Latency (`p95`) | `< 60 s` | Go producer -> Kafka KRaft -> Flink / Iceberg Silver |
| Silver Layer Duplicate Rate | `0` duplicates | Stateful `(trip_id, stop_id, event_timestamp)` deduplication + dbt assertion |
| Pipeline Freshness | `< 120 s` | Dagster `FreshnessPolicy` + Soda-style declarative checks |
| Gold Model Test Coverage | `100 %` (`> 25` tests) | `dbt-duckdb` schema, relationship, range & singular tests |
| Corrupt / Out-of-Contract Capture | `100 %` quarantined | YAML Data Contracts (`contracts/*.yaml`) -> `rodalies.dlq.events` |
| Monthly Cloud Footprint | `<= 35.00 EUR/month` | `16.95 EUR/mo` (`Hetzner CPX31` + `Cloudflare R2` + `Zero Trust Tunnel`) |

---

## Real-World Renfe GTFS-RT Quirks Solved

Detailed deep dive in [`docs/blog/lo-que-aprendi-procesando-gtfs-rt-rodalies.md`](docs/blog/lo-que-aprendi-procesando-gtfs-rt-rodalies.md):

1. **Trailing whitespace in live `trip_id` (`"5115J28546R2 "`)**: Live `trip_updates.pb` pads `trip_id` with trailing `0x20`, silently breaking joins against static `trips.txt` unless canonicalized at ingestion.
2. **Raw `ISO-8859-1` / `CP1252` bytes inside Protobuf string fields**: Live `alerts.pb` embeds non-UTF-8 Spanish/Catalan accented bytes (`0xFA`, `0xF3`, `0xE1`, `0xE7`), crashing strict UTF-8 Protobuf decoders unless transcoded at the wire boundary (`ingestion-go/internal/gtfsrt/wire.go`).
3. **Nationwide feed isolation (`Núcleo 51`)**: Filtering Catalan Rodalies (`51...` trips & `51T...R1..R17` routes) cleanly out of nationwide Cercanías traffic while strictly avoiding undocumented/deprecated `flota.json` endpoints.

---

## Quickstart

### 1. Local Deterministic Verification (Zero External Keys Required)

```bash
cp .env.example .env
make install        # Create Python 3.12 virtualenv via uv
make ci             # Lint + Mypy + FinOps/Terraform validate + Go/Py/dbt tests + SLA eval
```

### 2. Full Multi-Container Stack (`docker compose`)

```bash
make up             # Starts Kafka KRaft, Schema Registry, S3, Iceberg REST, Flink 2.0, Go Producer, Dagster, FastAPI & Evidence Portal
make smoke          # Verifies end-to-end streaming -> Iceberg time-travel -> Gold API -> Dashboard
make down           # Clean teardown
```

Local loopback endpoints (`127.0.0.1` only):
- **Analytics Portal (Evidence.dev):** `http://127.0.0.1:13080`
- **FastAPI Status & Iceberg Time-Travel API:** `http://127.0.0.1:18085/docs`
- **Apache Flink 2.0 Web UI:** `http://127.0.0.1:18083`
- **Dagster Asset Lineage UI:** `http://127.0.0.1:13070`

### 3. Production Docker Deployment (`Hetzner CPX31 + Cloudflare R2 + Zero Trust Tunnel`)

Production runs the exact same Docker images with [`compose.prod.yaml`](compose.prod.yaml) overlaid on [`compose.yaml`](compose.yaml):
- Disables local `s3mock` and connects Apache Flink & Open Iceberg REST directly to **Cloudflare R2** (`0 EUR` egress).
- Switches Go ingestion to `INGESTION_MODE=live` and runs `cloudflared` inside the Docker network so zero inbound HTTP/HTTPS ports are opened on the host firewall.
- Enforces container `mem_limit`, `no-new-privileges:true`, and JSON log rotation inside a `<= 6.1 GB` budget on an `8 GB` Hetzner `CPX31` (`16.95 EUR/month`).

```bash
# 1. Validate merged production Docker Compose + Terraform + FinOps budget locally
make prod-check && make infra-check

# 2. Deploy over SSH to your Hetzner CPX31 node (or via GitHub Actions .github/workflows/deploy.yml)
DEPLOY_HOST=root@<hetzner_ipv4> make deploy
```

### 4. Switching to Live Public Feeds Locally (`INGESTION_MODE=live`)

Renfe GTFS-RT (`trip_updates.pb` and `alerts.pb`, CC BY 4.0) works **live with zero API keys**. To also enable live AEMET OpenData and TMB iTransit polling, add your keys to `.env` (never committed) and set `INGESTION_MODE=live`.

---

## Data Sources & Compliance

- **Renfe Operadora Open Data** (`gtfsrt.renfe.com/trip_updates.pb`, `alerts.pb`, static `fomento/es` GTFS) — **CC BY 4.0**. Undocumented `flota.json` endpoints are explicitly excluded.
- **AEMET OpenData API** — Public meteorological observations across Catalonia (`Barcelona-Aeroport 0076`, `Barcelona-Fabra 0200E`, `Mataró/Cabrils 0252D`, `Vic/Manlleu 0367`).
- **TMB Open Data (`iTransit`)** — Barcelona metropolitan transit alerts.

## License

Code: [MIT](LICENSE). The data sources keep their own licenses and terms (see [Data sources & compliance](#data-sources--compliance)).
