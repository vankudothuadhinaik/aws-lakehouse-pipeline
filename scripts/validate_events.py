"""Validate JSONL input shape before uploading it to the raw S3 prefix."""

from __future__ import annotations

import argparse
import json
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

REQUIRED = {
    "event_id",
    "order_id",
    "event_version",
    "event_type",
    "event_ts",
    "customer_id",
    "amount",
    "schema_version",
}
EVENT_TYPES = {"created", "updated", "cancelled"}


def validate_record(value: Any) -> str | None:
    if not isinstance(value, dict):
        return "record is not a JSON object"
    missing = REQUIRED - value.keys()
    if missing:
        return "missing required fields: " + ", ".join(sorted(missing))
    if any(not isinstance(value[field], str) or not value[field].strip() for field in ("event_id", "order_id", "customer_id")):
        return "event_id, order_id, and customer_id must be non-empty strings"
    if not isinstance(value["event_type"], str) or value["event_type"] not in EVENT_TYPES:
        return "event_type must be created, updated, or cancelled"
    try:
        version = int(value["event_version"])
        schema_version = int(value.get("schema_version", 1))
    except (TypeError, ValueError):
        return "event_version and schema_version must be integers"
    if version < 1 or schema_version not in (1, 2):
        return "event_version must be positive and schema_version must be 1 or 2"
    if not isinstance(value["event_ts"], str):
        return "event_ts must be an ISO-8601 timestamp"
    try:
        timestamp = value["event_ts"].replace("Z", "+00:00")
        if datetime.fromisoformat(timestamp).tzinfo is None:
            return "event_ts must include a timezone"
    except ValueError:
        return "event_ts must be an ISO-8601 timestamp"
    try:
        amount = Decimal(str(value["amount"]))
    except (InvalidOperation, ValueError):
        return "amount must be numeric"
    if not amount.is_finite() or amount < 0:
        return "amount must be finite and non-negative"
    return None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path, help="JSON Lines file to validate.")
    args = parser.parse_args()
    valid = invalid = 0
    with args.input.open(encoding="utf-8") as stream:
        for line_number, line in enumerate(stream, start=1):
            if not line.strip():
                continue
            try:
                record = json.loads(line)
                reason = validate_record(record)
            except json.JSONDecodeError:
                reason = "invalid JSON"
            if reason:
                invalid += 1
                print(f"line {line_number}: {reason}")
            else:
                valid += 1
    print(f"Validated {valid + invalid} records: {valid} valid, {invalid} invalid.")
    return 1 if invalid else 0


if __name__ == "__main__":
    raise SystemExit(main())
