"""Check scripts/lakehouse_sim.py against the real Glue Spark transformation.

Runs scripts/glue_job.py locally (Glue and Iceberg writes stubbed, as in validate_spark_job.py)
over the fixture and seeded, mutated synthetic inputs, and requires the simulation to produce the
same event history, current orders, quarantine reasons and quality report.
"""

from __future__ import annotations

import json
import random
import runpy
import sys
import types
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).parent))
import generate_events  # noqa: E402
import lakehouse_sim  # noqa: E402

CAPTURED: dict[str, list[Any]] = {}
CURRENT: dict[str, str] = {}
VIEWS = {
    "order_events": "pipeline_order_events",
    "current_orders": "pipeline_current_orders",
    "quality_report": "pipeline_quality_report",
}


def install_stubs() -> None:
    context_module = types.ModuleType("awsglue.context")
    job_module = types.ModuleType("awsglue.job")
    utils_module = types.ModuleType("awsglue.utils")

    class GlueContext:
        def __init__(self, _spark_context: SparkContext) -> None:
            self.spark_session = SparkSession.builder.getOrCreate()
            real_sql = self.spark_session.sql

            def local_sql(query: str, *args: Any, **kwargs: Any) -> Any:
                head = query.lstrip().upper()
                if head.startswith("CREATE TABLE IF NOT EXISTS"):
                    return None
                if head.startswith("INSERT OVERWRITE TABLE"):
                    name = query.split("glue_catalog.")[1].split(".")[1].split()[0]
                    CAPTURED[name] = self.spark_session.table(VIEWS[name]).collect()
                    return None
                return real_sql(query, *args, **kwargs)

            self.spark_session.sql = local_sql

    class Job:
        def __init__(self, _context: GlueContext) -> None:
            pass

        def init(self, _name: str, _args: dict[str, str]) -> None:
            pass

        def commit(self) -> None:
            pass

    def resolved(_argv: list[str], _options: list[str]) -> dict[str, str]:
        return {"JOB_NAME": "parity", "CATALOG_DATABASE": "parity", **CURRENT}

    awsglue = types.ModuleType("awsglue")
    awsglue.__path__ = []
    context_module.GlueContext = GlueContext
    job_module.Job = Job
    utils_module.getResolvedOptions = resolved
    sys.modules.update(
        {
            "awsglue": awsglue,
            "awsglue.context": context_module,
            "awsglue.job": job_module,
            "awsglue.utils": utils_module,
        }
    )


def spark_result(text: str, workdir: Path, name: str) -> dict[str, Any]:
    raw = workdir / f"{name}.jsonl"
    raw.write_text(text, encoding="utf-8")
    quarantine = workdir / f"{name}-invalid"
    CURRENT.update(RAW_S3_URI=str(raw), QUARANTINE_S3_URI=str(quarantine))
    CAPTURED.clear()
    sys.argv = ["glue_job.py"]
    stdout = sys.stdout
    sys.stdout = open("/dev/null", "w")  # noqa: SIM115 - silence the job's summary line
    try:
        runpy.run_path("scripts/glue_job.py", run_name="__main__")
    finally:
        sys.stdout.close()
        sys.stdout = stdout
    reasons: Counter[tuple[str, str | None]] = Counter()
    for part in quarantine.rglob("part-*.json"):
        reason = part.parent.name.removeprefix("quarantine_reason=")
        for line in part.read_text(encoding="utf-8").splitlines():
            if line.strip():
                reasons[(reason, json.loads(line).get("event_id"))] += 1
    return {
        "events": sorted(canonical_event(r.asDict()) for r in CAPTURED["order_events"]),
        "current": sorted(canonical_event(r.asDict()) for r in CAPTURED["current_orders"]),
        "report": CAPTURED["quality_report"][0].asDict(),
        "quarantine": reasons,
    }


def canonical_event(row: dict[str, Any]) -> tuple[Any, ...]:
    return (
        row["event_id"],
        row["order_id"],
        row["event_version"],
        row["event_type"],
        row["event_ts"].astimezone(UTC).isoformat(),
        row["customer_id"],
        str(row["amount"]),
        row["schema_version"],
        row["region"],
        row["event_date"].isoformat(),
    )


def sim_result(text: str) -> dict[str, Any]:
    out = lakehouse_sim.run(text)

    def canon(event: dict[str, Any]) -> tuple[Any, ...]:
        parsed = datetime.fromisoformat(event["event_ts"].replace("Z", "+00:00"))
        return (
            event["event_id"],
            event["order_id"],
            event["event_version"],
            event["event_type"],
            parsed.isoformat(),
            event["customer_id"],
            event["amount"],
            event["schema_version"],
            event["region"],
            event["event_date"],
        )

    reasons: Counter[tuple[str, str | None]] = Counter()
    for item in out["quarantine"]:
        try:
            event_id = json.loads(item["raw"]).get("event_id")
        except (json.JSONDecodeError, AttributeError):
            event_id = None
        reasons[(item["quarantine_reason"], event_id if isinstance(event_id, str) else None)] += 1
    return {
        "events": sorted(canon(e) for e in out["order_events"]),
        "current": sorted(canon(e) for e in out["current_orders"]),
        "report": out["quality_report"],
        "quarantine": reasons,
    }


MUTATIONS = (
    "drop_field",
    "bad_timestamp",
    "naive_timestamp",
    "offset_timestamp",
    "negative_amount",
    "excess_precision",
    "string_amount",
    "duplicate_line",
    "conflicting_duplicate",
    "invalid_json",
    "blank_id",
    "bad_type",
    "bad_schema_version",
    "zero_version",
    "extra_zeros",
    "blank_line",
)


def mutate(lines: list[str], rng: random.Random, count: int) -> list[str]:
    lines = list(lines)
    for _ in range(count):
        index = rng.randrange(len(lines))
        kind = rng.choice(MUTATIONS)
        if kind == "invalid_json":
            lines[index] = lines[index][:-5]
            continue
        if kind == "blank_line":
            lines.insert(index, "")
            continue
        if kind == "duplicate_line":
            lines.insert(rng.randrange(len(lines) + 1), lines[index])
            continue
        try:
            row = json.loads(lines[index])
        except json.JSONDecodeError:
            continue  # an earlier mutation already damaged this line
        if kind == "drop_field":
            row.pop(rng.choice(["event_id", "order_id", "customer_id", "amount", "event_ts"]), None)
        elif kind == "bad_timestamp":
            row["event_ts"] = "not-a-timestamp"
        elif kind == "naive_timestamp":
            row["event_ts"] = row["event_ts"].removesuffix("Z")
        elif kind == "offset_timestamp":
            row["event_ts"] = row["event_ts"].removesuffix("Z") + "+05:30"
        elif kind == "negative_amount":
            row["amount"] = -abs(row["amount"]) - 1
        elif kind == "excess_precision":
            row["amount"] = "12.345"
        elif kind == "string_amount":
            row["amount"] = "12.50"
        elif kind == "conflicting_duplicate":
            clone = dict(row)
            clone["amount"] = 1234.5
            lines.insert(rng.randrange(len(lines) + 1), json.dumps(clone))
        elif kind == "blank_id":
            row["event_id"] = "  "
        elif kind == "bad_type":
            row["event_type"] = "deleted"
        elif kind == "bad_schema_version":
            row["schema_version"] = 3
        elif kind == "zero_version":
            row["event_version"] = 0
        elif kind == "extra_zeros":
            row["amount"] = "7.50"
        lines[index] = json.dumps(row)
    return lines


def main() -> int:
    install_stubs()
    conf = (
        SparkConf()
        .setAppName("lakehouse-sim-parity")
        .setMaster("local[2]")
        .set("spark.ui.enabled", "false")
        .set("spark.sql.session.timeZone", "UTC")
    )
    spark_context = SparkContext.getOrCreate(conf)
    spark_context.setLogLevel("ERROR")
    cases: list[tuple[str, str]] = [("fixture", Path("data/events.jsonl").read_text("utf-8"))]
    for seed in range(1, 9):
        rng = random.Random(seed)
        base = [json.dumps(e) for e in generate_events.build_events(40, seed)]
        cases.append((f"fuzz-{seed}", "\n".join(mutate(base, rng, 12)) + "\n"))
    failures = 0
    try:
        with TemporaryDirectory(prefix="lakehouse-parity-") as directory:
            workdir = Path(directory)
            for name, text in cases:
                expected = spark_result(text, workdir, name)
                actual = sim_result(text)
                same = all(expected[key] == actual[key] for key in expected)
                print(f"{'ok  ' if same else 'FAIL'} {name}: {expected['report']}")
                if not same:
                    failures += 1
                    for key in expected:
                        if expected[key] != actual[key]:
                            print(f"  differs in {key}")
                            if key in ("events", "current"):
                                spark_only = set(expected[key]) - set(actual[key])
                                sim_only = set(actual[key]) - set(expected[key])
                                print("   only spark:", sorted(spark_only)[:3])
                                print("   only sim  :", sorted(sim_only)[:3])
                            elif key == "quarantine":
                                print("   spark - sim:", expected[key] - actual[key])
                                print("   sim - spark:", actual[key] - expected[key])
                            else:
                                print("   spark:", expected[key], "\n   sim  :", actual[key])
    finally:
        spark_context.stop()
    if failures:
        print(f"{failures} case(s) differ")
        return 1
    print("Simulation matches the Spark transformation on all cases.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
