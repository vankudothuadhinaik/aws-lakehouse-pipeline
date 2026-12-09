"""Generate deterministic order change events for the lakehouse demo."""

from __future__ import annotations

import argparse
import json
import random
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path


def build_events(count: int, seed: int) -> list[dict[str, object]]:
    """Return reproducible events with duplicates, late updates, and schema evolution."""
    rng = random.Random(seed)
    start = datetime(2026, 1, 1, tzinfo=UTC)
    events: list[dict[str, object]] = []
    for index in range(count):
        order_number = index // 3 + 1
        version = index % 3 + 1
        event_time = start + timedelta(minutes=(index * 7) % max(count * 5, 1))
        if version == 1:
            amount = Decimal(rng.randrange(500, 25_000)) / 100
            event_type = "created"
        else:
            amount = Decimal(rng.randrange(500, 30_000)) / 100
            event_type = "updated"

        event: dict[str, object] = {
            "event_id": f"evt-{index + 1:08d}",
            "order_id": f"ord-{order_number:07d}",
            "event_version": version,
            "event_type": event_type,
            "event_ts": event_time.isoformat().replace("+00:00", "Z"),
            "customer_id": f"cust-{order_number % 5000:05d}",
            "amount": float(amount),
            "schema_version": 1 if index < 10 else 2,
        }
        if int(event["schema_version"]) == 2:
            event["region"] = ("north", "south", "east", "west")[order_number % 4]
        events.append(event)

    # A repeated event ID exercises idempotent deduplication. The lower version is
    # deliberately appended after the newest event for one order to model late arrival.
    if events:
        events.extend((events[0].copy(), events[-1].copy()))
        if len(events) >= 4:
            stale = events[1].copy()
            stale["event_id"] = f"{stale['event_id']}-late-copy"
            stale["event_ts"] = "2025-12-31T23:59:00Z"
            events.append(stale)
    return events


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--count",
        type=int,
        default=1000,
        help="Base event count before repeat/late-arrival examples (1–1,000,000).",
    )
    parser.add_argument("--seed", type=int, default=42, help="Seed for reproducible amounts.")
    parser.add_argument("--output", type=Path, default=Path("data/generated/events.jsonl"))
    args = parser.parse_args()
    if not 1 <= args.count <= 1_000_000:
        parser.error("--count must be between 1 and 1,000,000")

    args.output.parent.mkdir(parents=True, exist_ok=True)
    events = build_events(args.count, args.seed)
    with args.output.open("w", encoding="utf-8", newline="\n") as stream:
        for event in events:
            stream.write(json.dumps(event, sort_keys=True, separators=(",", ":")) + "\n")
    print(f"Wrote {len(events)} events to {args.output} (seed={args.seed}).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
