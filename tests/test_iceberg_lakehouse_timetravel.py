"""Tests for Apache Iceberg v2 Bronze/Silver, Snapshot Time-Travel, and Compaction."""

from __future__ import annotations

from rodalies_pulse.config import Settings
from rodalies_pulse.lakehouse.catalog import open_iceberg_catalog
from rodalies_pulse.lakehouse.maintenance import (
    count_data_files,
    list_snapshots,
    query_snapshot_timetravel,
)


def test_iceberg_v2_snapshots_timetravel_and_compaction(initialized_settings: Settings) -> None:
    catalog = open_iceberg_catalog(initialized_settings)
    snapshots = list_snapshots(catalog, "silver.stop_arrivals")

    # 3 streaming micro-batch appends + compaction overwrite -> >= 4 snapshots
    assert len(snapshots) >= 4

    first_snap_id = int(snapshots[0]["snapshot_id"])
    second_snap_id = int(snapshots[1]["snapshot_id"])
    latest_snap_id = int(snapshots[-1]["snapshot_id"])

    first_arrow = query_snapshot_timetravel(catalog, "silver.stop_arrivals", first_snap_id)
    second_arrow = query_snapshot_timetravel(catalog, "silver.stop_arrivals", second_snap_id)
    latest_arrow = query_snapshot_timetravel(catalog, "silver.stop_arrivals", latest_snap_id)

    assert first_arrow.num_rows == 320
    assert second_arrow.num_rows == 640
    assert latest_arrow.num_rows == 960

    # Verify small-file compaction consolidated data files into 1 sorted ZSTD Parquet file
    assert count_data_files(catalog, "silver.stop_arrivals") == 1

    # Verify DLQ quarantined all 14 out-of-contract records in Bronze
    dlq_arrow = catalog.load_table("bronze.dlq_events").scan().to_arrow()
    assert dlq_arrow.num_rows == 14
