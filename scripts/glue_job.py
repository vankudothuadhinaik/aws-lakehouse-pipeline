"""Full-rebuild AWS Glue job: raw JSONL to Iceberg tables and quarantine."""

from __future__ import annotations

import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark import SparkContext
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
)


def main() -> None:
    args = getResolvedOptions(
        sys.argv,
        ["JOB_NAME", "RAW_S3_URI", "QUARANTINE_S3_URI", "CATALOG_DATABASE"],
    )
    glue_context = GlueContext(SparkContext.getOrCreate())
    spark = glue_context.spark_session
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    schema = StructType(
        [
            StructField("event_id", StringType(), True),
            StructField("order_id", StringType(), True),
            StructField("event_version", IntegerType(), True),
            StructField("event_type", StringType(), True),
            StructField("event_ts", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("amount", StringType(), True),
            StructField("schema_version", IntegerType(), True),
            StructField("region", StringType(), True),
            StructField("_corrupt_record", StringType(), True),
        ]
    )
    raw = (
        spark.read.schema(schema)
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(args["RAW_S3_URI"])
    )
    parsed = (
        raw.withColumn("_event_timestamp", F.try_to_timestamp("event_ts"))
        .withColumn("_amount", F.expr("try_cast(amount AS DECIMAL(18, 2))"))
        .withColumn(
            "_event_hash",
            F.sha2(F.to_json(F.struct(*[F.col(name) for name in schema.fieldNames()])), 256),
        )
    )

    reason = (
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("invalid_json"))
        .when(
            F.col("event_id").isNull() | (F.length(F.trim("event_id")) == 0),
            F.lit("missing_event_id"),
        )
        .when(
            F.col("order_id").isNull() | (F.length(F.trim("order_id")) == 0),
            F.lit("missing_order_id"),
        )
        .when(
            F.col("customer_id").isNull() | (F.length(F.trim("customer_id")) == 0),
            F.lit("missing_customer_id"),
        )
        .when(
            F.col("_event_timestamp").isNull()
            | ~F.col("event_ts").rlike(r".*(Z|[+-]\d{2}:\d{2})$"),
            F.lit("invalid_event_timestamp"),
        )
        .when(
            F.col("event_version").isNull() | (F.col("event_version") < 1),
            F.lit("invalid_event_version"),
        )
        .when(
            F.col("event_type").isNull()
            | ~F.col("event_type").isin("created", "updated", "cancelled"),
            F.lit("invalid_event_type"),
        )
        .when(
            F.col("schema_version").isNull() | ~F.col("schema_version").isin(1, 2),
            F.lit("unsupported_schema_version"),
        )
        .when(
            F.col("_amount").isNull()
            | (F.col("_amount") < 0)
            | ~F.col("amount").rlike(r"^\d{1,16}(\.\d{1,2}0*)?$"),
            F.lit("invalid_amount"),
        )
    )
    classified = parsed.withColumn("quarantine_reason", reason)

    event_id_hashes = (
        classified.where(
            F.col("event_id").isNotNull() & (F.length(F.trim("event_id")) > 0)
        )
        .groupBy("event_id")
        .agg(F.countDistinct("_event_hash").alias("payload_variants"))
    )
    classified = (
        classified.join(event_id_hashes, "event_id", "left")
        .withColumn(
            "quarantine_reason",
            F.when(
                F.col("payload_variants") > 1,
                F.coalesce(F.col("quarantine_reason"), F.lit("conflicting_event_id")),
            )
            .otherwise(F.col("quarantine_reason")),
        )
    )
    invalid = classified.where(F.col("quarantine_reason").isNotNull())
    valid = classified.where(F.col("quarantine_reason").isNull())

    duplicate_window = Window.partitionBy("event_id").orderBy(F.col("_event_hash").asc())
    unique_events = (
        valid.withColumn("_duplicate_rank", F.row_number().over(duplicate_window))
        .where(F.col("_duplicate_rank") == 1)
        .drop("_duplicate_rank", "payload_variants", "_event_hash", "_corrupt_record")
        .withColumn("event_ts", F.col("_event_timestamp"))
        .withColumn("amount", F.col("_amount"))
        .withColumn("event_date", F.to_date("_event_timestamp"))
        .drop("_event_timestamp", "_amount", "quarantine_reason")
    )

    latest_order_window = Window.partitionBy("order_id").orderBy(
        F.col("event_version").desc(), F.col("event_ts").desc(), F.col("event_id").desc()
    )
    latest_orders = (
        unique_events.withColumn("_order_rank", F.row_number().over(latest_order_window))
        .where(F.col("_order_rank") == 1)
        .drop("_order_rank")
    )

    total_count = classified.count()
    invalid_count = invalid.count()
    unique_count = unique_events.count()
    report = spark.createDataFrame(
        [
            (
                total_count,
                unique_count,
                invalid_count,
                total_count - invalid_count - unique_count,
            )
        ],
        ["input_records", "unique_valid_events", "quarantined_records", "duplicate_records"],
    )

    database = args["CATALOG_DATABASE"]
    unique_events.createOrReplaceTempView("pipeline_order_events")
    latest_orders.createOrReplaceTempView("pipeline_current_orders")
    report.createOrReplaceTempView("pipeline_quality_report")
    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS glue_catalog.{database}.order_events
        USING iceberg PARTITIONED BY (days(event_ts))
        TBLPROPERTIES ('format-version' = '2')
        AS SELECT * FROM pipeline_order_events WHERE 1 = 0"""
    )
    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS glue_catalog.{database}.current_orders
        USING iceberg TBLPROPERTIES ('format-version' = '2')
        AS SELECT * FROM pipeline_current_orders WHERE 1 = 0"""
    )
    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS glue_catalog.{database}.quality_report
        USING iceberg TBLPROPERTIES ('format-version' = '2')
        AS SELECT * FROM pipeline_quality_report WHERE 1 = 0"""
    )
    spark.sql(
        f"""INSERT OVERWRITE TABLE glue_catalog.{database}.order_events
        SELECT * FROM pipeline_order_events"""
    )
    spark.sql(
        f"""INSERT OVERWRITE TABLE glue_catalog.{database}.current_orders
        SELECT * FROM pipeline_current_orders"""
    )
    spark.sql(
        f"""INSERT OVERWRITE TABLE glue_catalog.{database}.quality_report
        SELECT * FROM pipeline_quality_report"""
    )
    (
        invalid.write.mode("overwrite")
        .partitionBy("quarantine_reason")
        .json(args["QUARANTINE_S3_URI"])
    )
    print(
        "Lakehouse rebuild complete: "
        f"input={total_count}, valid_unique={unique_count}, "
        f"quarantined={invalid_count}, duplicates={total_count - invalid_count - unique_count}"
    )
    job.commit()


if __name__ == "__main__":
    main()
