"""Apache Iceberg v2 snapshot time-travel queries & small-file compaction."""

from __future__ import annotations

from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog import Catalog


def list_snapshots(catalog: Catalog, table_identifier: str) -> list[dict[str, Any]]:
    table = catalog.load_table(table_identifier)
    out: list[dict[str, Any]] = []
    for snap in table.metadata.snapshots:
        summary_dict: dict[str, Any] = {}
        if snap.summary is not None:
            summary_dict = {
                "operation": str(snap.summary.operation),
                **dict(snap.summary.additional_properties),
            }
        out.append(
            {
                "snapshot_id": snap.snapshot_id,
                "parent_snapshot_id": snap.parent_snapshot_id,
                "timestamp_ms": snap.timestamp_ms,
                "summary": summary_dict,
            }
        )
    return out


def query_snapshot_timetravel(
    catalog: Catalog,
    table_identifier: str,
    snapshot_id: int,
) -> pa.Table:
    """Read an exact historical Apache Iceberg snapshot (Time-Travel)."""
    table = catalog.load_table(table_identifier)
    return table.scan(snapshot_id=snapshot_id).to_arrow()


def count_data_files(
    catalog: Catalog, table_identifier: str, snapshot_id: int | None = None
) -> int:
    table = catalog.load_table(table_identifier)
    scan = table.scan(snapshot_id=snapshot_id) if snapshot_id is not None else table.scan()
    return sum(1 for _ in scan.plan_files())


def compact_iceberg_table(
    catalog: Catalog,
    table_identifier: str,
    sort_columns: list[tuple[str, str]] | None = None,
) -> dict[str, Any]:
    """Consolidate small streaming Parquet files into sorted ZSTD Parquet while preserving time-travel."""
    table = catalog.load_table(table_identifier)
    before_files = count_data_files(catalog, table_identifier)
    current_arrow = table.scan().to_arrow()
    row_count = current_arrow.num_rows

    if before_files <= 1 or row_count == 0:
        return {
            "table": table_identifier,
            "compacted": False,
            "before_data_files": before_files,
            "after_data_files": before_files,
            "row_count": row_count,
        }

    if sort_columns:
        sort_indices = pc.sort_indices(current_arrow, sort_keys=sort_columns)
        current_arrow = current_arrow.take(sort_indices)

    # Atomic v2 overwrite commit: creates a new compacted snapshot while retaining prior snapshots!
    table.overwrite(current_arrow)
    after_files = count_data_files(catalog, table_identifier)
    after_rows = catalog.load_table(table_identifier).scan().to_arrow().num_rows
    if after_rows != row_count:
        raise RuntimeError(
            f"Compaction invariant violated on {table_identifier}: {after_rows} != {row_count}"
        )

    return {
        "table": table_identifier,
        "compacted": True,
        "before_data_files": before_files,
        "after_data_files": after_files,
        "row_count": after_rows,
    }
