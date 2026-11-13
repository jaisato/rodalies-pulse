"""Tests for local & production Docker Compose specifications."""

from __future__ import annotations

from pathlib import Path

import yaml


def _parse_mem_mb(val: str) -> int:
    s = val.strip().lower()
    if s.endswith("m"):
        return int(s[:-1])
    if s.endswith("g"):
        return int(float(s[:-1]) * 1024)
    raise ValueError(f"Unsupported mem_limit unit: {val}")


def test_local_compose_binds_exclusively_to_loopback() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    local_spec = yaml.safe_load((repo_root / "compose.yaml").read_text(encoding="utf-8"))
    for svc_name, svc in local_spec["services"].items():
        for port_mapping in svc.get("ports", []):
            assert str(port_mapping).startswith("127.0.0.1:"), (
                f"Service {svc_name} exposes non-loopback port: {port_mapping}"
            )


def test_prod_compose_memory_fits_cpx31_and_enables_cloudflared() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    prod_spec = yaml.safe_load((repo_root / "compose.prod.yaml").read_text(encoding="utf-8"))
    services = prod_spec["services"]

    assert "cloudflared" in services
    assert services["s3"].get("profiles") == ["local-only"]

    total_mb = 0
    for svc_name, svc in services.items():
        if svc_name == "s3":
            continue
        if "mem_limit" in svc:
            total_mb += _parse_mem_mb(str(svc["mem_limit"]))

    # Must leave >= 1.5 GB OS & kernel cache headroom inside 8192 MB CPX31 node
    assert 3000 <= total_mb <= 6500, f"Unexpected total prod container memory: {total_mb} MB"
