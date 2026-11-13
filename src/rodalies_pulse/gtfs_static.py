"""Static GTFS catalog loader with automatic Renfe CP1252 / ISO-8859-1 transcoding."""

from __future__ import annotations

import csv
import io
from pathlib import Path


def decode_gtfs_bytes(raw: bytes) -> tuple[str, str]:
    """Decode GTFS CSV bytes, falling back from UTF-8 to CP1252/ISO-8859-1 cleanly.

    Renfe historical and regional GTFS exports frequently mix UTF-8 BOMs with
    raw Windows-1252 / ISO-8859-1 Catalan & Spanish accents (ç, à, è, é, í, ò, ó, ú).
    """
    try:
        return raw.decode("utf-8-sig"), "utf-8"
    except UnicodeDecodeError:
        return raw.decode("cp1252"), "cp1252"


def load_gtfs_csv(path: Path) -> tuple[list[dict[str, str]], str]:
    raw = path.read_bytes()
    text, detected_encoding = decode_gtfs_bytes(raw)
    reader = csv.DictReader(io.StringIO(text))
    rows: list[dict[str, str]] = []
    for row in reader:
        cleaned = {
            (k.strip() if k else ""): (v.strip() if isinstance(v, str) else "")
            for k, v in row.items()
            if k is not None
        }
        rows.append(cleaned)
    return rows, detected_encoding


def load_static_gtfs_bundle(
    gtfs_dir: Path, prefer_latin1_stops: bool = True
) -> dict[str, list[dict[str, str]]]:
    routes, _ = load_gtfs_csv(gtfs_dir / "routes.csv")
    stops_file = (
        gtfs_dir / "stops_latin1_raw.csv"
        if prefer_latin1_stops and (gtfs_dir / "stops_latin1_raw.csv").exists()
        else gtfs_dir / "stops.csv"
    )
    stops, _ = load_gtfs_csv(stops_file)
    trips, _ = load_gtfs_csv(gtfs_dir / "trips.csv")
    stop_times, _ = load_gtfs_csv(gtfs_dir / "stop_times.csv")
    return {
        "routes": routes,
        "stops": stops,
        "trips": trips,
        "stop_times": stop_times,
    }
