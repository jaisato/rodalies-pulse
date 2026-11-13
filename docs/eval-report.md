# Rodalies Pulse — Reproducible Evaluation & SLA Report (`make eval`)

- **Overall Gate Status:** `PASS`
- **Generated (UTC):** `2026-11-13T16:24:47Z`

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

- **Total Network Delay Attributed to Adverse Weather:** `1041.1 min` out of `3033.1 min` (`34.33%` network-wide; highest on coastal Maresme `R1` & single-track `R3` during storm window).
- **Mean Incident Detection Latency:** `292.4 s` (`80.0%` within 5-minute SLA).

### Live Line Health & Weather Impact (`gold.mart_realtime_line_status`)

| Line | Status | Punctuality (<=3m) | Avg Delay | p95 Delay | Weather-Explained Delay Share |
| :--- | :--- | ---: | ---: | ---: | ---: |
| `R1` | **DISRUPTED** | 54.55% | 3.77 min | 714.8 s | 47.62% |
| `R11` | **DEGRADED** | 75.76% | 2.69 min | 540.8 s | 42.43% |
| `R2` | **DEGRADED** | 75.76% | 1.91 min | 260.0 s | 24.26% |
| `R2N` | **DEGRADED** | 81.82% | 2.00 min | 335.2 s | 37.93% |
| `R2S` | **DEGRADED** | 81.82% | 1.90 min | 260.0 s | 0.00% |
| `R3` | **DEGRADED** | 60.61% | 4.07 min | 480.0 s | 20.79% |
| `R4` | **DISRUPTED** | 51.52% | 3.54 min | 386.8 s | 17.56% |
| `R7` | **DEGRADED** | 81.25% | 1.84 min | 299.6 s | 40.32% |
| `R8` | **DEGRADED** | 69.70% | 2.98 min | 440.8 s | 54.72% |

### Punctuality by Commuter Time Band

| Time Band | Stop Arrivals | Punctuality (<=3m) | Avg Delay |
| :--- | ---: | ---: | ---: |
| `MIDDAY` | 556 | 57.19% | 4.03 min |
| `MORNING_PEAK` | 238 | 78.99% | 2.00 min |
| `EVENING_PEAK` | 90 | 81.11% | 1.91 min |
| `OFF_PEAK` | 76 | 81.58% | 1.91 min |
