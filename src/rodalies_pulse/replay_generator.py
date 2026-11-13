#!/usr/bin/env python3
"""Deterministic generator for Rodalies static GTFS catalog & multi-hour replay streams.

Generates:
- data/gtfs_rodalies/{routes.csv, stops.csv, stops_latin1_raw.csv, trips.csv, stop_times.csv}
- data/replay/{trip_updates.jsonl, service_alerts.jsonl, aemet_weather.jsonl}

Includes realistic Catalan mobility patterns:
1. 9 Rodalies lines (R1, R2, R2N, R2S, R3, R4, R7, R8, R11) & 18 ADIF stations.
2. Genuine ISO-8859-1 / CP1252 encoded Renfe GTFS stops file to verify transcoding.
3. Maresme coastal storm at AEMET 0252D driving correlated R1/R3 delays.
4. 30 duplicate raw GTFS-RT frames to verify 0-duplicate Silver deduplication.
5. 14 out-of-contract / corrupt frames to verify 100% DLQ quarantine routing.
"""

from __future__ import annotations

import csv
import hashlib
import json
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path

ROUTES = [
    ("51T0001R1", "R1", "Molins de Rei - Maçanet-Massanes (per Mataró)", "7DBCEC", "coastal"),
    ("51T0013R2", "R2", "Castelldefels - Granollers Centre", "26A741", "trunk"),
    ("51T0003R2N", "R2N", "Aeroport - Maçanet-Massanes (per Granollers)", "A2D061", "trunk"),
    (
        "51T0007R2S",
        "R2S",
        "Barcelona-Estació de França - Vilanova i la Geltrú",
        "006F32",
        "south_coast",
    ),
    (
        "51T0015R3",
        "R3",
        "L'Hospitalet de Llobregat - Puigcerdà (per Vic)",
        "EB4128",
        "single_track",
    ),
    ("51T0020R4", "R4", "Sant Vicenç de Calders - Manresa (per Terrassa)", "F7A30D", "valles"),
    ("51T0030R7", "R7", "Barcelona-Sant Andreu - Cerdanyola Universitat", "B67BA8", "shuttle"),
    ("51T0035R8", "R8", "Martorell Central - Granollers Centre", "88016A", "orbital"),
    ("51T0050R11", "R11", "Barcelona-Sants - Portbou (per Girona)", "0065AD", "regional"),
]

STATIONS = [
    ("71801", "Barcelona-Sants", 41.3791, 2.1400, "0200E", "Barcelonès"),
    ("78805", "Barcelona-Plaça de Catalunya", 41.3870, 2.1700, "0200E", "Barcelonès"),
    ("78804", "Barcelona-Arc de Triomf", 41.3912, 2.1806, "0200E", "Barcelonès"),
    ("79009", "Barcelona-El Clot-Aragó", 41.4086, 2.1872, "0200E", "Barcelonès"),
    ("79400", "Barcelona-Estació de França", 41.3840, 2.1862, "0200E", "Barcelonès"),
    ("79004", "Badalona", 41.4469, 2.2512, "0252D", "Barcelonès"),
    ("79100", "Mataró", 41.5338, 2.4485, "0252D", "Maresme"),
    ("79106", "Arenys de Mar", 41.5786, 2.5519, "0252D", "Maresme"),
    ("79410", "Maçanet-Massanes", 41.7717, 2.6754, "0252D", "Selva"),
    ("71701", "Gavà", 41.3033, 2.0085, "0076", "Baix Llobregat"),
    ("71705", "Sitges", 41.2392, 1.8096, "0076", "Garraf"),
    ("71708", "Vilanova i la Geltrú", 41.2217, 1.7294, "0076", "Garraf"),
    ("72400", "El Prat Aeroport", 41.2925, 2.0731, "0076", "Baix Llobregat"),
    ("72209", "Sabadell Nord", 41.5624, 2.0961, "0367", "Vallès Occidental"),
    ("72211", "Terrassa Estació del Nord", 41.5681, 2.0169, "0367", "Vallès Occidental"),
    ("77105", "Vic", 41.9301, 2.2484, "0367", "Osona"),
    ("79104", "Granollers Centre", 41.5994, 2.2909, "0367", "Vallès Oriental"),
    ("79300", "Girona", 41.9793, 2.8172, "0367", "Gironès"),
]

LINE_STOPS: dict[str, list[str]] = {
    "R1": ["71801", "78805", "78804", "79009", "79004", "79100", "79106", "79410"],
    "R2": ["71701", "71801", "79009", "79104"],
    "R2N": ["72400", "71801", "79009", "79104", "79410"],
    "R2S": ["79400", "71801", "71701", "71705", "71708"],
    "R3": ["71801", "78805", "78804", "77105"],
    "R4": ["71708", "71801", "78805", "78804", "72209", "72211"],
    "R7": ["78804", "72209"],
    "R8": ["72211", "79104"],
    "R11": ["71801", "79009", "79104", "79410", "79300"],
}

AEMET_STATIONS = [
    ("0076", "Barcelona-Aeroport El Prat"),
    ("0200E", "Barcelona-Observatori Fabra"),
    ("0252D", "Cabrils / Mataró Costa"),
    ("0367", "Vic / Vallès Interior"),
]


def _iso(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def generate_all(repo_root: Path, anchor_time: datetime | None = None) -> dict[str, int]:
    rng = random.Random(20261113)
    now = (anchor_time or datetime.now(UTC)).replace(microsecond=0)
    gtfs_dir = repo_root / "data" / "gtfs_rodalies"
    replay_dir = repo_root / "data" / "replay"
    gtfs_dir.mkdir(parents=True, exist_ok=True)
    replay_dir.mkdir(parents=True, exist_ok=True)

    # 1. Static GTFS routes.csv
    with (gtfs_dir / "routes.csv").open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(
            ["gtfs_route_id", "route_id", "route_long_name", "route_color", "corridor_type"]
        )
        for row in ROUTES:
            writer.writerow(row)

    # 2. Static GTFS stops.csv (UTF-8) + stops_latin1_raw.csv (genuine ISO-8859-1)
    stop_headers = [
        "stop_id",
        "stop_name",
        "stop_lat",
        "stop_lon",
        "weather_station_id",
        "comarca",
    ]
    with (gtfs_dir / "stops.csv").open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(stop_headers)
        for st in STATIONS:
            writer.writerow(st)

    with (gtfs_dir / "stops_latin1_raw.csv").open("w", encoding="iso-8859-1", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(stop_headers)
        for st in STATIONS:
            writer.writerow(st)

    # 3. Static GTFS trips.csv & stop_times.csv
    trips_rows: list[tuple[str, str, str, str]] = []
    stop_times_rows: list[tuple[str, str, int, str]] = []
    for gtfs_route_id, line_id, long_name, _, _ in ROUTES:
        stops = LINE_STOPS[line_id]
        for seq_num in range(1, 16):
            trip_id = f"5115J{25000 + seq_num * 13 + len(trips_rows)}{line_id}"
            trips_rows.append((trip_id, line_id, gtfs_route_id, long_name.split(" - ")[-1]))
            for idx, st_id in enumerate(stops, start=1):
                sched_time = f"{6 + (seq_num % 16):02d}:{(idx * 7) % 60:02d}:00"
                stop_times_rows.append((trip_id, st_id, idx, sched_time))

    with (gtfs_dir / "trips.csv").open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(["trip_id", "route_id", "gtfs_route_id", "trip_headsign"])
        writer.writerows(trips_rows)

    with (gtfs_dir / "stop_times.csv").open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(["trip_id", "stop_id", "stop_sequence", "arrival_time"])
        writer.writerows(stop_times_rows)

    # 4. AEMET Weather Hourly Observations (last 12 hours including Maresme storm hours -6..-3)
    weather_events: list[dict[str, object]] = []
    storm_lookup: dict[tuple[str, int], tuple[float, float]] = {}
    base_hour = (now - timedelta(hours=11)).replace(minute=0, second=0)
    for h_offset in range(12):
        obs_dt = base_hour + timedelta(hours=h_offset)
        is_storm_peak = h_offset in {5, 6, 7, 8}
        for st_id, st_name in AEMET_STATIONS:
            if st_id == "0252D" and is_storm_peak:
                precip = round(rng.uniform(24.5, 41.8), 1)
                gust = round(rng.uniform(62.0, 79.4), 1)
                temp = round(rng.uniform(11.2, 13.5), 1)
            elif st_id == "0367" and is_storm_peak:
                precip = round(rng.uniform(14.0, 26.2), 1)
                gust = round(rng.uniform(48.0, 61.0), 1)
                temp = round(rng.uniform(8.4, 11.0), 1)
            else:
                precip = round(rng.choice([0.0, 0.0, 0.0, 0.4, 1.2]), 1)
                gust = round(rng.uniform(12.0, 28.5), 1)
                temp = round(rng.uniform(14.0, 19.5), 1)
            storm_lookup[(st_id, h_offset)] = (precip, gust)
            obs_ts = _iso(obs_dt)
            ingest_ts = _iso(obs_dt + timedelta(seconds=18))
            obs_id = f"AEMET-{st_id}-{obs_dt.strftime('%Y%m%d%H')}"
            weather_events.append(
                {
                    "observation_id": obs_id,
                    "station_id": st_id,
                    "station_name": st_name,
                    "precip_mm": precip,
                    "wind_gust_kmh": gust,
                    "temp_c": temp,
                    "observed_at": obs_ts,
                    "ingested_at": ingest_ts,
                }
            )

    # 5. GTFS-RT Trip Updates (960 unique valid + 30 exact duplicates + 14 DLQ violations)
    station_weather_map = {st[0]: st[4] for st in STATIONS}
    trips_by_line: dict[str, list[str]] = {}
    for trip_id, line_id, _, _ in trips_rows:
        trips_by_line.setdefault(line_id, []).append(trip_id)

    valid_updates: list[dict[str, object]] = []
    for i in range(960):
        # Spread across last 11.5 hours, with final batch within last 35 seconds for freshness SLA
        if i >= 900:
            feed_dt = now - timedelta(seconds=rng.randint(8, 35))
            h_idx = 11
        else:
            minutes_ago = int(((900 - i) / 900.0) * 680) + 2
            feed_dt = now - timedelta(minutes=minutes_ago)
            h_idx = max(0, min(11, int((feed_dt - base_hour).total_seconds() // 3600)))

        line_id = ROUTES[i % len(ROUTES)][1]
        trip_id = trips_by_line[line_id][i % len(trips_by_line[line_id])]
        stops = LINE_STOPS[line_id]
        stop_id = stops[(i // len(ROUTES)) % len(stops)]
        weather_st = station_weather_map[stop_id]
        precip, gust = storm_lookup.get((weather_st, h_idx), (0.0, 15.0))

        # Base delay by corridor + meteorological impact
        if precip >= 20.0 or gust >= 60.0:
            base_delay = (
                rng.randint(420, 1560) if line_id in {"R1", "R3"} else rng.randint(240, 720)
            )
        elif line_id == "R3":
            base_delay = rng.choice([60, 120, 150, 290, 480])
        elif line_id in {"R1", "R4"}:
            base_delay = rng.choice([0, 30, 75, 140, 220, 380])
        else:
            base_delay = rng.choice([-20, 0, 15, 45, 90, 135, 175, 260])

        ingest_lag_sec = rng.randint(2, 19)
        ingested_dt = feed_dt + timedelta(seconds=ingest_lag_sec)
        feed_ts = _iso(feed_dt)
        ingested_ts = _iso(ingested_dt)
        digest = hashlib.sha1(f"{trip_id}:{stop_id}:{feed_ts}".encode()).hexdigest()[:12]

        # Intentionally include trailing space on every 5th trip_id in raw feed to exercise sanitizer
        raw_trip_id = f"{trip_id} " if i % 5 == 0 else trip_id

        valid_updates.append(
            {
                "event_id": f"tu-{digest}",
                "entity_id": f"TUUPDATE_{trip_id}",
                "trip_id": raw_trip_id,
                "route_id": line_id,
                "stop_id": stop_id,
                "arrival_delay_seconds": base_delay,
                "departure_delay_seconds": base_delay + rng.randint(0, 35),
                "schedule_relationship": "CANCELED" if base_delay > 1450 else "SCHEDULED",
                "feed_timestamp": feed_ts,
                "ingested_at": ingested_ts,
                "source_mode": "replay",
            }
        )

    # Inject 30 exact duplicate deliveries (at-least-once upstream polling replay)
    duplicate_samples = [dict(valid_updates[idx]) for idx in range(15, 315, 10)]

    # Inject 14 deliberate contract violations for DLQ verification
    corrupt_updates: list[dict[str, object]] = []
    for c_idx in range(14):
        bad_dt = _iso(now - timedelta(seconds=20 + c_idx))
        if c_idx % 4 == 0:
            # Missing stop_id
            corrupt_updates.append(
                {
                    "event_id": f"bad-missing-stop-{c_idx:02d}",
                    "entity_id": "TUUPDATE_BAD_STOP",
                    "trip_id": "5115J99901R1",
                    "route_id": "R1",
                    "stop_id": "",
                    "arrival_delay_seconds": 120,
                    "departure_delay_seconds": 120,
                    "schedule_relationship": "SCHEDULED",
                    "feed_timestamp": bad_dt,
                    "ingested_at": bad_dt,
                    "source_mode": "replay",
                }
            )
        elif c_idx % 4 == 1:
            # Out-of-bounds impossible delay (-86400s)
            corrupt_updates.append(
                {
                    "event_id": f"bad-delay-range-{c_idx:02d}",
                    "entity_id": "TUUPDATE_BAD_DELAY",
                    "trip_id": "5115J99902R2",
                    "route_id": "R2",
                    "stop_id": "71801",
                    "arrival_delay_seconds": -86400,
                    "departure_delay_seconds": -86400,
                    "schedule_relationship": "SCHEDULED",
                    "feed_timestamp": bad_dt,
                    "ingested_at": bad_dt,
                    "source_mode": "replay",
                }
            )
        elif c_idx % 4 == 2:
            # Non-Catalonia Madrid Cercanías (Núcleo 10) leaked record
            corrupt_updates.append(
                {
                    "event_id": f"bad-nucleo-leak-{c_idx:02d}",
                    "entity_id": "TUUPDATE_1015J23569C1",
                    "trip_id": "1015J23569C1",
                    "route_id": "C1",
                    "stop_id": "17000",
                    "arrival_delay_seconds": 60,
                    "departure_delay_seconds": 60,
                    "schedule_relationship": "SCHEDULED",
                    "feed_timestamp": bad_dt,
                    "ingested_at": bad_dt,
                    "source_mode": "replay",
                }
            )
        else:
            # Invalid enum schedule_relationship
            corrupt_updates.append(
                {
                    "event_id": f"bad-enum-{c_idx:02d}",
                    "entity_id": "TUUPDATE_BAD_ENUM",
                    "trip_id": "5115J99904R4",
                    "route_id": "R4",
                    "stop_id": "78805",
                    "arrival_delay_seconds": 95,
                    "departure_delay_seconds": 100,
                    "schedule_relationship": "UNKNOWN_CORRUPT_STATE",
                    "feed_timestamp": bad_dt,
                    "ingested_at": bad_dt,
                    "source_mode": "replay",
                }
            )

    all_raw_trip_updates = valid_updates + duplicate_samples + corrupt_updates

    # 6. Service Alerts (Renfe Rodalies + TMB iTransit)
    service_alerts: list[dict[str, object]] = [
        {
            "alert_id": "AVISO_525901",
            "provider": "RENFE_RODALIES",
            "route_id": "R1",
            "stop_id": "79100",
            "cause": "WEATHER",
            "severity": "SEVERE",
            "description_text": "R1: Demores de fins a 25 minuts entre Badalona i Maçanet-Massanes per temporal marítim i ratxes fortes de vent al Maresme.",
            "active_period_start": _iso(base_hour + timedelta(hours=5, minutes=4)),
            "feed_timestamp": _iso(base_hour + timedelta(hours=5, minutes=6, seconds=12)),
            "ingested_at": _iso(base_hour + timedelta(hours=5, minutes=6, seconds=21)),
        },
        {
            "alert_id": "AVISO_525902",
            "provider": "RENFE_RODALIES",
            "route_id": "R3",
            "stop_id": "77105",
            "cause": "WEATHER",
            "severity": "WARNING",
            "description_text": "R3: Afectacions de 15 minuts al tram de via única entre Granollers-Canovelles i Vic per acumulació de pluja.",
            "active_period_start": _iso(base_hour + timedelta(hours=5, minutes=18)),
            "feed_timestamp": _iso(base_hour + timedelta(hours=5, minutes=20, seconds=5)),
            "ingested_at": _iso(base_hour + timedelta(hours=5, minutes=20, seconds=14)),
        },
        {
            "alert_id": "TMB_ITRANSIT_8812",
            "provider": "TMB_ITRANSIT",
            "route_id": "R1",
            "stop_id": "79004",
            "cause": "WEATHER",
            "severity": "INFO",
            "description_text": "TMB L2 Badalona Pompeu Fabra: reforç de freqüència activat per absorbir passatgers de Rodalies R1.",
            "active_period_start": _iso(base_hour + timedelta(hours=5, minutes=25)),
            "feed_timestamp": _iso(base_hour + timedelta(hours=5, minutes=26, seconds=10)),
            "ingested_at": _iso(base_hour + timedelta(hours=5, minutes=26, seconds=19)),
        },
        {
            "alert_id": "AVISO_525910",
            "provider": "RENFE_RODALIES",
            "route_id": "R4",
            "stop_id": "72209",
            "cause": "INFRASTRUCTURE",
            "severity": "WARNING",
            "description_text": "R4: Retards puntuals de 10 minuts a Sabadell Nord per incidència en senyalització.",
            "active_period_start": _iso(now - timedelta(minutes=45)),
            "feed_timestamp": _iso(now - timedelta(minutes=43, seconds=40)),
            "ingested_at": _iso(now - timedelta(minutes=43, seconds=28)),
        },
        {
            "alert_id": "TMB_ITRANSIT_8840",
            "provider": "TMB_ITRANSIT",
            "route_id": "R2S",
            "stop_id": "71801",
            "cause": "TECHNICAL_PROBLEM",
            "severity": "INFO",
            "description_text": "Enllaç Sants Estació L3/L5 operatiu amb normalitat per correspondència amb línies R2 i R2S.",
            "active_period_start": _iso(now - timedelta(minutes=18)),
            "feed_timestamp": _iso(now - timedelta(seconds=25)),
            "ingested_at": _iso(now - timedelta(seconds=16)),
        },
    ]

    with (replay_dir / "trip_updates.jsonl").open("w", encoding="utf-8") as fh:
        for rec in all_raw_trip_updates:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")

    with (replay_dir / "service_alerts.jsonl").open("w", encoding="utf-8") as fh:
        for rec in service_alerts:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")

    with (replay_dir / "aemet_weather.jsonl").open("w", encoding="utf-8") as fh:
        for rec in weather_events:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")

    return {
        "routes": len(ROUTES),
        "stations": len(STATIONS),
        "trips": len(trips_rows),
        "raw_trip_updates": len(all_raw_trip_updates),
        "valid_unique_trip_updates": len(valid_updates),
        "injected_duplicates": len(duplicate_samples),
        "injected_dlq_violations": len(corrupt_updates),
        "service_alerts": len(service_alerts),
        "weather_observations": len(weather_events),
    }


def main() -> None:
    from rodalies_pulse.config import get_settings

    repo_root = get_settings().repo_root
    summary = generate_all(repo_root)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
