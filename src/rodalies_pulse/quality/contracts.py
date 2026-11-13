"""Executable YAML Data Contract validator shared across streaming & batch layers."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True)
class FieldContract:
    name: str
    field_type: str
    required: bool = True
    min_length: int | None = None
    pattern: str | None = None
    min_val: float | None = None
    max_val: float | None = None
    allowed_values: tuple[str, ...] = ()
    compiled_re: re.Pattern[str] | None = None


@dataclass(frozen=True)
class DataContract:
    contract_id: str
    version: str
    kafka_topic: str
    dlq_topic: str
    primary_key: tuple[str, ...]
    sla: dict[str, Any]
    fields: tuple[FieldContract, ...] = field(default_factory=tuple)

    def validate_record(self, record: dict[str, Any]) -> list[str]:
        violations: list[str] = []
        for f in self.fields:
            val = record.get(f.name)
            if val is None:
                if f.required:
                    violations.append(f"missing required field '{f.name}'")
                continue

            if f.field_type == "string":
                if not isinstance(val, str):
                    violations.append(f"field '{f.name}' expected str, got {type(val).__name__}")
                    continue
                if f.required and val == "":
                    violations.append(f"field '{f.name}' cannot be empty")
                    continue
                if f.min_length is not None and len(val) < f.min_length:
                    violations.append(f"field '{f.name}' len {len(val)} < {f.min_length}")
                if f.compiled_re is not None and not f.compiled_re.match(val):
                    violations.append(
                        f"field '{f.name}' value '{val}' violates pattern {f.pattern}"
                    )
                if f.allowed_values and val not in f.allowed_values:
                    violations.append(f"field '{f.name}' value '{val}' not in {f.allowed_values}")

            elif f.field_type in {"integer", "float"}:
                if isinstance(val, bool) or not isinstance(val, (int, float)):
                    violations.append(
                        f"field '{f.name}' expected numeric, got {type(val).__name__}"
                    )
                    continue
                if f.field_type == "integer" and not isinstance(val, int):
                    violations.append(f"field '{f.name}' expected int, got float")
                    continue
                num = float(val)
                if f.min_val is not None and num < f.min_val:
                    violations.append(f"field '{f.name}' value {num} < min {f.min_val}")
                if f.max_val is not None and num > f.max_val:
                    violations.append(f"field '{f.name}' value {num} > max {f.max_val}")

            elif f.field_type == "timestamp_utc":
                if not isinstance(val, str):
                    violations.append(f"field '{f.name}' expected ISO timestamp str")
                    continue
                try:
                    datetime.fromisoformat(val.replace("Z", "+00:00"))
                except ValueError:
                    violations.append(f"field '{f.name}' invalid ISO-8601 timestamp '{val}'")

        return violations


def load_data_contract(path: Path) -> DataContract:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    parsed_fields: list[FieldContract] = []
    for item in raw.get("fields", []):
        pat = item.get("pattern")
        parsed_fields.append(
            FieldContract(
                name=str(item["name"]),
                field_type=str(item["type"]),
                required=bool(item.get("required", True)),
                min_length=int(item["min_length"]) if "min_length" in item else None,
                pattern=pat,
                min_val=float(item["min"]) if "min" in item else None,
                max_val=float(item["max"]) if "max" in item else None,
                allowed_values=tuple(str(v) for v in item.get("allowed_values", [])),
                compiled_re=re.compile(pat) if pat else None,
            )
        )
    return DataContract(
        contract_id=str(raw["contract_id"]),
        version=str(raw["version"]),
        kafka_topic=str(raw["kafka_topic"]),
        dlq_topic=str(raw["dlq_topic"]),
        primary_key=tuple(str(k) for k in raw.get("primary_key", [])),
        sla=dict(raw.get("sla", {})),
        fields=tuple(parsed_fields),
    )
