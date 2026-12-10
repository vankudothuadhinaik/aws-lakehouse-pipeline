"""Pure-Python simulation of the Glue job's rules, for the browser playground and tests.

``scripts/glue_job.py`` is the source of truth and needs Spark. This module reproduces its
classification, deduplication and current-order logic on in-memory JSONL text so the rules can be
explored without Spark or AWS. ``scripts/check_sim_parity.py`` runs the real Spark transformation
on the same inputs and requires identical results.
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

FIELDS = (
    "event_id",
    "order_id",
    "event_version",
    "event_type",
    "event_ts",
    "customer_id",
    "amount",
    "schema_version",
    "region",
)
EVENT_TYPES = ("created", "updated", "cancelled")
AMOUNT_TEXT = re.compile(r"^\d{1,16}(\.\d{1,2}0*)?$")
TIMEZONE_SUFFIX = re.compile(r".*(Z|[+-]\d{2}:\d{2})$", re.DOTALL)


def _blank(value: Any) -> bool:
    return value is None or str(value).strip() == ""


def _text(value: Any) -> str | None:
    """How Spark reads a JSON scalar into a string column."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _timestamp(text: str | None) -> datetime | None:
    if text is None or not TIMEZONE_SUFFIX.match(text):
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None


def _amount(text: str | None) -> Decimal | None:
    if text is None or not AMOUNT_TEXT.match(text):
        return None
    try:
        return Decimal(text).quantize(Decimal("0.01"))
    except InvalidOperation:
        return None


def _integer(value: Any) -> int | None:
    return value if type(value) is int else None


def _classify(row: dict[str, Any]) -> str | None:
    """Return the first matching quarantine reason, in the same order as glue_job.py."""
    if _blank(row.get("event_id")):
        return "missing_event_id"
    if _blank(row.get("order_id")):
        return "missing_order_id"
    if _blank(row.get("customer_id")):
        return "missing_customer_id"
    if _timestamp(_text(row.get("event_ts"))) is None:
        return "invalid_event_timestamp"
    version = _integer(row.get("event_version"))
    if version is None or version < 1:
        return "invalid_event_version"
    if row.get("event_type") not in EVENT_TYPES:
        return "invalid_event_type"
    if _integer(row.get("schema_version")) not in (1, 2):
        return "unsupported_schema_version"
    if _amount(_text(row.get("amount"))) is None:
        return "invalid_amount"
    return None


def run(text: str) -> dict[str, Any]:
    """Process JSONL text and return event history, current orders, quarantine and a report."""
    parsed: list[tuple[int, dict[str, Any] | None, str]] = []
    for line_number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            value = json.loads(line, parse_float=Decimal, parse_int=int)
        except json.JSONDecodeError:
            parsed.append((line_number, None, line))
            continue
        parsed.append((line_number, value if isinstance(value, dict) else None, line))

    reasons: dict[int, str | None] = {}
    payloads: dict[int, tuple[Any, ...]] = {}
    variants: dict[str, set[tuple[Any, ...]]] = {}
    for line_number, row, _line in parsed:
        if row is None:
            reasons[line_number] = "invalid_json"
            continue
        reasons[line_number] = _classify(row)
        payload = tuple(_text(row.get(name)) for name in FIELDS)
        payloads[line_number] = payload
        if not _blank(row.get("event_id")):
            variants.setdefault(str(row["event_id"]), set()).add(payload)

    quarantine: list[dict[str, Any]] = []
    unique: dict[str, dict[str, Any]] = {}
    for line_number, row, line in parsed:
        reason = reasons[line_number]
        if row is not None and reason is None and len(variants[str(row["event_id"])]) > 1:
            reason = "conflicting_event_id"
        if reason is not None:
            quarantine.append({"line": line_number, "quarantine_reason": reason, "raw": line})
            continue
        assert row is not None
        event_id = str(row["event_id"])
        if event_id in unique:
            continue
        timestamp = _timestamp(_text(row["event_ts"]))
        assert timestamp is not None
        utc = timestamp.astimezone(UTC)
        unique[event_id] = {
            "event_id": event_id,
            "order_id": row["order_id"],
            "event_version": row["event_version"],
            "event_type": row["event_type"],
            "event_ts": utc.isoformat().replace("+00:00", "Z"),
            "customer_id": row["customer_id"],
            "amount": str(_amount(_text(row["amount"]))),
            "schema_version": row["schema_version"],
            "region": row.get("region"),
            "event_date": utc.date().isoformat(),
            "_sort": (utc, event_id),
        }

    events = sorted(unique.values(), key=lambda item: item["_sort"])
    latest: dict[Any, dict[str, Any]] = {}
    for event in events:
        current = latest.get(event["order_id"])
        rank = (event["event_version"], event["_sort"][0], event["event_id"])
        if current is None or rank > (
            current["event_version"],
            current["_sort"][0],
            current["event_id"],
        ):
            latest[event["order_id"]] = event
    current_orders = sorted(latest.values(), key=lambda item: item["order_id"])

    def public(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [{k: v for k, v in item.items() if k != "_sort"} for item in items]

    total = len(parsed)
    report = {
        "input_records": total,
        "unique_valid_events": len(events),
        "quarantined_records": len(quarantine),
        "duplicate_records": total - len(quarantine) - len(events),
    }
    by_day: dict[str, dict[str, Any]] = {}
    for order in current_orders:
        if order["event_type"] == "cancelled":
            continue
        day = by_day.setdefault(
            order["event_date"],
            {"event_date": order["event_date"], "orders": 0, "value": Decimal(0)},
        )
        day["orders"] += 1
        day["value"] += Decimal(order["amount"])
    orders_by_day = [{**day, "value": str(day["value"])} for _, day in sorted(by_day.items())]
    return {
        "order_events": public(events),
        "current_orders": public(current_orders),
        "quarantine": quarantine,
        "quality_report": report,
        "orders_by_day": orders_by_day,
    }
