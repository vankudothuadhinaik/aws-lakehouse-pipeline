"""Run the Glue transformation locally with Iceberg catalog writes stubbed."""

from __future__ import annotations

import argparse
import json
import re
import runpy
import sys
import types
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession


def install_glue_stubs(raw_path: Path, quarantine_path: Path) -> None:
    """Provide just enough Glue API surface to run the real Spark transformation."""
    context_module = types.ModuleType("awsglue.context")
    job_module = types.ModuleType("awsglue.job")
    utils_module = types.ModuleType("awsglue.utils")

    class GlueContext:
        def __init__(self, spark_context: SparkContext) -> None:
            self.spark_session = SparkSession.builder.getOrCreate()
            real_sql = self.spark_session.sql

            def local_sql(query: str, *args: Any, **kwargs: Any) -> Any:
                if query.lstrip().upper().startswith("CREATE TABLE IF NOT EXISTS"):
                    return None
                if query.lstrip().upper().startswith("INSERT OVERWRITE TABLE"):
                    target = re.search(
                        r"INSERT OVERWRITE TABLE glue_catalog\.[^.]+\.([a-z_]+)",
                        query,
                        re.IGNORECASE,
                    )
                    if target is None:
                        raise AssertionError(f"Unrecognized Iceberg insert: {query}")
                    table = target.group(1)
                    view = {
                        "order_events": "pipeline_order_events",
                        "current_orders": "pipeline_current_orders",
                        "quality_report": "pipeline_quality_report",
                    }[table]
                    frame = self.spark_session.table(view)
                    if table == "order_events":
                        assert frame.count() == 5
                    elif table == "current_orders":
                        rows = frame.collect()
                        assert len(rows) == 3
                        latest = next(row for row in rows if row.order_id == "ord-1001")
                        assert latest.event_version == 3
                        assert str(latest.amount) == "62.50"
                    else:
                        row = frame.first()
                        assert (
                            row.input_records,
                            row.unique_valid_events,
                            row.quarantined_records,
                            row.duplicate_records,
                        ) == (8, 5, 2, 1)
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

    def get_resolved_options(_argv: list[str], _options: list[str]) -> dict[str, str]:
        return {
            "JOB_NAME": "local-validation",
            "RAW_S3_URI": str(raw_path),
            "QUARANTINE_S3_URI": str(quarantine_path),
            "CATALOG_DATABASE": "local_validation",
        }

    awsglue = types.ModuleType("awsglue")
    awsglue.__path__ = []
    context_module.GlueContext = GlueContext
    job_module.Job = Job
    utils_module.getResolvedOptions = get_resolved_options
    sys.modules.update(
        {
            "awsglue": awsglue,
            "awsglue.context": context_module,
            "awsglue.job": job_module,
            "awsglue.utils": utils_module,
        }
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("data/events.jsonl"),
        help="Synthetic JSONL fixture to process.",
    )
    args = parser.parse_args()
    input_path = args.input.resolve()
    if not input_path.is_file():
        parser.error(f"input does not exist: {input_path}")

    with TemporaryDirectory(prefix="lakehouse-quarantine-") as temporary:
        quarantine_path = Path(temporary) / "invalid"
        install_glue_stubs(input_path, quarantine_path)
        conf = (
            SparkConf()
            .setAppName("lakehouse-local-runtime-validation")
            .setMaster("local[2]")
            .set("spark.ui.enabled", "false")
            .set("spark.sql.session.timeZone", "UTC")
        )
        spark_context = SparkContext.getOrCreate(conf)
        original_argv = sys.argv
        sys.argv = ["glue_job.py"]
        try:
            runpy.run_path("scripts/glue_job.py", run_name="__main__")
        finally:
            sys.argv = original_argv
            spark_context.stop()

        quarantined = []
        for output_file in quarantine_path.rglob("part-*.json"):
            with output_file.open(encoding="utf-8") as stream:
                for line in stream:
                    if line.strip():
                        row = json.loads(line)
                        row["quarantine_reason"] = output_file.parent.name.removeprefix(
                            "quarantine_reason="
                        )
                        quarantined.append(row)
        reasons = {row["quarantine_reason"] for row in quarantined}
        assert len(quarantined) == 2, quarantined
        assert reasons == {"invalid_amount", "invalid_event_timestamp"}, reasons

    print(
        "Local Spark validation passed: 5 unique valid events, 3 current orders, "
        "1 duplicate, and 2 quarantined records."
    )
    print("Iceberg catalog/table writes were stubbed; AWS behavior is not validated.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
