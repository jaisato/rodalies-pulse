"""Shared pytest fixtures for Rodalies Pulse lakehouse, dbt Gold, and FastAPI tests."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from rodalies_pulse.config import Settings
from rodalies_pulse.lakehouse.processor import run_lakehouse_pipeline


@pytest.fixture(scope="session")
def initialized_settings(tmp_path_factory: pytest.TempPathFactory) -> Settings:
    repo_root = Path(__file__).resolve().parents[1]
    wh_dir = tmp_path_factory.mktemp("rodalies_wh")
    duckdb_file = wh_dir / "rodalies_test.duckdb"
    iceberg_dir = wh_dir / "iceberg"
    iceberg_dir.mkdir(parents=True, exist_ok=True)

    settings = Settings(
        repo_root=repo_root,
        local_warehouse_dir=str(wh_dir),
        duckdb_path=str(duckdb_file),
        use_rest_catalog=False,
    )
    # Redirect local SQLite catalog into temp dir by overriding warehouse_dir via monkey-safe env
    os.environ["DUCKDB_PATH"] = str(duckdb_file)
    run_lakehouse_pipeline(settings)

    dbt_bin = str(Path(sys.executable).parent / "dbt")
    proc = subprocess.run(
        [dbt_bin, "build", "--profiles-dir", "."],
        cwd=str(repo_root / "dbt"),
        env={**os.environ, "DUCKDB_PATH": str(duckdb_file)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"dbt build failed:\n{proc.stdout}\n{proc.stderr}"
    return settings
