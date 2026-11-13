"""Tests for YAML Data Contracts and DLQ quarantine logic."""

from __future__ import annotations

from pathlib import Path

from rodalies_pulse.quality.contracts import load_data_contract


def test_trip_updates_contract_accepts_catalan_and_regional_rodalies_lines() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    contract = load_data_contract(repo_root / "contracts" / "trip_updates.yaml")

    for line_code in ("R1", "R2N", "R2S", "R3", "RL4", "RT2", "RG1"):
        rec = {
            "event_id": "tu-valid12345",
            "entity_id": f"TUUPDATE_5115J33529{line_code}",
            "trip_id": f"5115J33529{line_code}",
            "route_id": line_code,
            "stop_id": "71801",
            "arrival_delay_seconds": -45,
            "departure_delay_seconds": 0,
            "schedule_relationship": "SCHEDULED",
            "feed_timestamp": "2026-11-13T16:00:00Z",
            "ingested_at": "2026-11-13T16:00:05Z",
            "source_mode": "live",
        }
        assert contract.validate_record(rec) == []


def test_trip_updates_contract_quarantines_madrid_leak_and_corrupt_delays() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    contract = load_data_contract(repo_root / "contracts" / "trip_updates.yaml")
    corrupt = {
        "event_id": "tu-bad",
        "entity_id": "TUUPDATE_1015J23569C1",
        "trip_id": "1015J23569C1",
        "route_id": "C1",
        "stop_id": "",
        "arrival_delay_seconds": -86400,
        "departure_delay_seconds": 999999,
        "schedule_relationship": "CORRUPT",
        "feed_timestamp": "not-a-date",
        "ingested_at": "2026-11-13T16:00:05Z",
        "source_mode": "replay",
    }
    violations = contract.validate_record(corrupt)
    assert len(violations) >= 6
