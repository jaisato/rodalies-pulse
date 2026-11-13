"""Tests for static GTFS CP1252 / ISO-8859-1 Catalan transcoding."""

from __future__ import annotations

from pathlib import Path

from rodalies_pulse.gtfs_static import load_gtfs_csv, load_static_gtfs_bundle


def test_stops_latin1_file_transcodes_catalan_accents_cleanly() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    rows, enc = load_gtfs_csv(repo_root / "data" / "gtfs_rodalies" / "stops_latin1_raw.csv")
    assert enc == "cp1252"
    names = {r["stop_id"]: r["stop_name"] for r in rows}
    assert names["78805"] == "Barcelona-Plaça de Catalunya"
    assert names["79009"] == "Barcelona-El Clot-Aragó"
    assert names["79410"] == "Maçanet-Massanes"
    assert names["71708"] == "Vilanova i la Geltrú"


def test_static_gtfs_bundle_completeness() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    bundle = load_static_gtfs_bundle(repo_root / "data" / "gtfs_rodalies")
    assert len(bundle["routes"]) == 9
    assert len(bundle["stops"]) == 18
    assert len(bundle["trips"]) >= 100
    assert len(bundle["stop_times"]) >= 400
