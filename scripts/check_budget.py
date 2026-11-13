#!/usr/bin/env python3
"""FinOps budget & security guardrail for Rodalies Pulse Terraform specs.

Verifies without cloud credentials that:
1. Provisioned Hetzner SKU + IPv4 + Cloudflare R2 + Tunnel stay <= 35.00 EUR/month.
2. Zero unrestricted SSH rules (0.0.0.0/0 on port 22) exist in Terraform HCL.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

HETZNER_MONTHLY_EUR: dict[str, float] = {
    "cx22": 4.35,
    "cx32": 8.15,
    "cpx21": 9.05,
    "cpx31": 15.90,
}
HETZNER_IPV4_EUR = 0.60
# Cloudflare R2 includes 10 GB-month storage + 1M Class A + 10M Class B ops free;
# estimate conservative 25 GB Iceberg Parquet compacted retention + Class A commits.
CLOUDFLARE_R2_ESTIMATED_EUR = 0.45
CLOUDFLARE_TUNNEL_EUR = 0.00
BUDGET_CAP_EUR = 35.00


def evaluate_budget(repo_root: Path) -> dict[str, object]:
    tf_dir = repo_root / "infra" / "terraform"
    variables_tf = (tf_dir / "variables.tf").read_text(encoding="utf-8")
    main_tf = (tf_dir / "main.tf").read_text(encoding="utf-8")

    sku_match = re.search(
        r'variable\s+"server_type".*?default\s*=\s*"([^"]+)"',
        variables_tf,
        re.DOTALL,
    )
    if not sku_match:
        raise ValueError("Could not determine default server_type in variables.tf")

    sku = sku_match.group(1)
    if sku not in HETZNER_MONTHLY_EUR:
        raise ValueError(f"Unsupported or over-budget Hetzner SKU '{sku}'")

    # Ensure SSH port 22 is never opened to 0.0.0.0/0
    ssh_blocks = re.findall(r"rule\s*\{[^}]*port\s*=\s*\"22\"[^}]*\}", main_tf, re.DOTALL)
    if not ssh_blocks:
        raise ValueError("Missing explicit SSH firewall rule in main.tf")
    for block in ssh_blocks:
        if "0.0.0.0/0" in block or "::/0" in block:
            raise ValueError("Security violation: SSH port 22 opened to 0.0.0.0/0")

    compute_eur = HETZNER_MONTHLY_EUR[sku]
    total_eur = round(
        compute_eur + HETZNER_IPV4_EUR + CLOUDFLARE_R2_ESTIMATED_EUR + CLOUDFLARE_TUNNEL_EUR,
        2,
    )
    within_budget = total_eur <= BUDGET_CAP_EUR

    return {
        "server_sku": sku,
        "hetzner_compute_eur": compute_eur,
        "hetzner_ipv4_eur": HETZNER_IPV4_EUR,
        "cloudflare_r2_eur": CLOUDFLARE_R2_ESTIMATED_EUR,
        "cloudflare_tunnel_eur": CLOUDFLARE_TUNNEL_EUR,
        "total_monthly_eur": total_eur,
        "budget_cap_eur": BUDGET_CAP_EUR,
        "headroom_eur": round(BUDGET_CAP_EUR - total_eur, 2),
        "within_budget": within_budget,
    }


def main() -> int:
    repo_root = Path(__file__).resolve().parents[1]
    report = evaluate_budget(repo_root)
    print(json.dumps(report, indent=2))
    if not report["within_budget"]:
        print(
            f"ERROR: Estimated cost {report['total_monthly_eur']} EUR exceeds cap {BUDGET_CAP_EUR} EUR",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
