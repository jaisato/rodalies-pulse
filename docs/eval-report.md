# Rodalies Pulse — Reproducible Evaluation & SLA Report (`make eval`)

- **Overall Gate Status:** `PASS`
- **Generated (UTC):** `2026-11-13T19:05:24Z`

## 1. Technical & FinOps SLA Verification

| SLA Dimension | Target | Measured | Result |
| :--- | :--- | :--- | :--- |
| Ingestion-to-Silver Latency (`p95`) | `< 60.0 s` | `20.8 s` | PASS |
| Silver Layer Duplicates | `0` | `0` | PASS |
| Pipeline Freshness | `< 120.0 s` | `0.0 s` | PASS |
| Corrupt / Out-of-Contract Quarantined (DLQ) | `100%` isolated | `14 records` | PASS |
| Gold dbt Model & Data Test Execution | `100%` Gold coverage | `69/69 nodes green` | PASS |
| Apache Iceberg v2 Snapshot Time-Travel | Multi-snapshot ACID | `5 snapshots (320 -> 960 rows)` | PASS |
| Monthly Cloud Budget (`Hetzner CPX31 + R2`) | `<= 35.00 EUR/mo` | `16.95 EUR/mo` | PASS |

## 2. Business KPIs — Catalan Rodalies Punctuality & Weather Attribution

- **Total Network Delay Attributed to Adverse Weather:** `1051.1 min` out of `3005.8 min` (`34.97%` network-wide; highest on coastal Maresme `R1` & single-track `R3` during storm window).
- **Mean Incident Detection Latency:** `292.4 s` (`80.0%` within 5-minute SLA).

### Live Line Health & Weather Impact (`gold.mart_realtime_line_status`)

| Line | Status | Punctuality (<=3m) | Avg Delay | p95 Delay | Weather-Explained Delay Share |
| :--- | :--- | ---: | ---: | ---: | ---: |
| `R1` | **DEGRADED** | 63.64% | 4.17 min | 1107.8 s | 46.50% |
| `R11` | **DEGRADED** | 69.70% | 2.95 min | 540.8 s | 42.69% |
| `R2` | **DEGRADED** | 66.67% | 2.51 min | 405.6 s | 26.63% |
| `R2N` | **DEGRADED** | 81.82% | 2.13 min | 512.4 s | 37.55% |
| `R2S` | **DEGRADED** | 78.79% | 1.97 min | 260.0 s | 0.00% |
| `R3` | **DISRUPTED** | 54.55% | 4.42 min | 577.2 s | 21.02% |
| `R4` | **DISRUPTED** | 51.52% | 3.20 min | 386.8 s | 21.19% |
| `R7` | **DEGRADED** | 81.25% | 2.08 min | 376.5 s | 43.30% |
| `R8` | **DEGRADED** | 66.67% | 3.26 min | 462.0 s | 55.88% |

### Punctuality by Commuter Time Band

| Time Band | Stop Arrivals | Punctuality (<=3m) | Avg Delay |
| :--- | ---: | ---: | ---: |
| `EVENING_PEAK` | 238 | 64.29% | 3.32 min |
| `MIDDAY` | 556 | 64.75% | 3.41 min |
| `OFF_PEAK` | 65 | 80.00% | 1.91 min |
| `MORNING_PEAK` | 101 | 80.20% | 1.93 min |
