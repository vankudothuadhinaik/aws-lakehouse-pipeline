# AWS Lakehouse Pipeline

A reproducible cloud data engineering project: validate versioned order events, quarantine bad records, rebuild Apache Iceberg tables with AWS Glue, and query them through Athena.

![Raw events flow through AWS Glue into curated Iceberg tables, quarantine, the Glue Catalog, and Athena](docs/architecture.svg)

## Try it in your browser

**[Open the rules playground](https://vankudothuadhinaik.github.io/aws-lakehouse-pipeline/)**: paste order events and see which rows are quarantined and why, which duplicates are dropped, and which event is each order's current state. It is a **simulation** of the Glue job's rules running in the browser, not AWS; `scripts/check_sim_parity.py` (run in CI) replays the fixture and seeded, mutated inputs through the real Spark transformation and the simulation and requires identical results. Source: [`site/`](site/).

## Why this project

The portfolio already demonstrates APIs, PostgreSQL services, queue workers, and batch ETL. This project adds an AWS-native data path: S3 storage zones, a Spark-based Glue job, a Glue Data Catalog, Athena, and Terraform-managed infrastructure.

## Data flow

1. The generator creates deterministic JSONL events with schema versions, duplicate IDs, and a late event.
2. S3 stores the source JSONL files in a separate raw prefix.
3. AWS Glue validates records, sends invalid or conflicting IDs to a quarantine prefix, removes exact duplicates, and writes Iceberg v2 event-history and current-order tables plus a quality report.
4. Iceberg commits register table metadata directly in the Glue Data Catalog. A crawler can register the JSON quarantine output.
5. Athena queries the Iceberg tables using the sample SQL in `infra/queries/`.

The job performs a **full rebuild** from the raw prefix and atomically overwrites its Iceberg table snapshots. This keeps retries and replays deterministic for unchanged raw input. It is not an incremental CDC processor, and it does not claim exactly-once ingestion. The highest `event_version` wins for each order, so a late lower-version event cannot replace a newer order state.

## Data contract and failure handling

- Required fields: `event_id`, `order_id`, `event_version`, `event_type`, `event_ts`, `customer_id`, `amount`, and `schema_version`. Versions must be JSON integers; amounts must be non-negative and fit `DECIMAL(18,2)` without rounding.
- Supported event types: `created`, `updated`, and `cancelled`.
- Schema versions 1 and 2 are accepted; version 2 adds optional `region`.
- Timestamps must include an explicit timezone (`Z` or a numeric UTC offset). Invalid JSON, missing identifiers, invalid timestamps or non-integer versions, unsupported schema versions, unknown event types, and amounts outside `DECIMAL(18,2)` are quarantined with a reason. The Glue job checks the original timestamp and amount text before writing values, so timezone-free timestamps and excess amount precision are not silently accepted or rounded.
- Repeated `event_id` values with identical payloads are deduplicated. Reusing an ID with different payloads quarantines every row with that ID, including an otherwise valid row paired with an invalid payload; malformed rows retain their specific validation reason.
- All sample input is synthetic. Do not upload customer or payment data to this demo.

## Run the local data preparation

**Requirements:** Python 3.11 or newer. The generator and preflight validator use only the Python standard library.

```powershell
python scripts/generate_events.py --count 1000 --seed 42
python scripts/validate_events.py data/generated/events.jsonl
```

The checked-in `data/events.jsonl` is a small demonstration fixture. It contains duplicate events and deliberately invalid rows so the quarantine behavior is visible.

### Local proof

These are the actual outputs from the commands above with the default count and seed. The generator adds two exact repeats and one late-arriving event, so `--count 1000` produces 1003 input rows:

```text
Wrote 1003 events to data/generated/events.jsonl (seed=42).
Validated 1003 records: 1003 valid, 0 invalid.
```

This confirms deterministic event generation and local shape validation. The CI workflow also runs the actual Glue Spark transformation locally against the fixture, with AWS catalog writes stubbed; that validates Spark transformations and quarantine output, but it does not create Iceberg tables or validate an AWS deployment.

The local Spark runtime check runs the Glue transformation against the 8-row fixture and verifies the resulting event, current-order, quality-report, and quarantine results:

```text
Lakehouse rebuild complete: input=8, valid_unique=5, quarantined=2, duplicates=1
Local Spark validation passed: 5 unique valid events, 3 current orders, 1 duplicate, and 2 quarantined records.
Iceberg catalog/table writes were stubbed; AWS behavior is not validated.
```

The checked-in fixture intentionally includes two invalid rows. Running the same validator against it reports them and exits with status 1, which is expected for this quarantine demonstration:

```text
line 7: amount must fit DECIMAL(18,2) and be non-negative
line 8: event_ts must be an ISO-8601 timestamp
Validated 8 records: 6 valid, 2 invalid.
```

## Deploy the AWS demo

**Requirements:** AWS CLI v2, Terraform 1.6+, and credentials for an AWS account allowed to create S3, IAM, Glue, Iceberg Catalog tables, and Athena resources. Choose an AWS account and region you control. The job uses Glue 6.0 (Spark 4.1 / Python 3.13) and Iceberg format v2.

AWS charges depend on stored data, Glue job runtime, and Athena query usage; stored S3 objects can continue to incur costs after jobs stop. The project does not deploy automatically and no AWS account was used to validate a deployment. Review current service pricing and every planned resource in your own account before applying Terraform.

```powershell
Copy-Item infra/terraform.tfvars.example infra/terraform.tfvars
terraform -chdir=infra init
terraform -chdir=infra validate
terraform -chdir=infra plan
terraform -chdir=infra apply
```

Upload the fixture to the raw prefix and start the job:

```powershell
$rawBucket = terraform -chdir=infra output -raw raw_bucket
$jobName = terraform -chdir=infra output -raw glue_job_name
$env:AWS_DEFAULT_REGION = terraform -chdir=infra output -raw aws_region
aws s3 cp data/events.jsonl "s3://$rawBucket/raw/events/events.jsonl"
$runId = aws glue start-job-run --job-name $jobName --query JobRunId --output text
do {
    Start-Sleep -Seconds 10
    $state = aws glue get-job-run --job-name $jobName --run-id $runId --query JobRun.JobRunState --output text
    Write-Host "Glue job state: $state"
} while ($state -in @("STARTING", "WAITING", "RUNNING", "STOPPING"))
if ($state -ne "SUCCEEDED") {
    throw "Glue job ended in state $state. Check the AWS Glue run details and CloudWatch logs."
}
```

After the polling loop confirms `SUCCEEDED`, register the quarantine JSON for querying with the optional crawler:

```powershell
$quarantineCrawler = terraform -chdir=infra output -raw quarantine_crawler_name
aws glue start-crawler --name $quarantineCrawler
```

The Iceberg tables are registered by the job itself. The quarantine crawler is optional and registers the JSON quarantine output. Use the Terraform outputs to select the Glue database and Athena workgroup. Run `infra/queries/orders_by_day.sql` in Athena after the job finishes. It excludes orders whose latest event is `cancelled` and groups active orders by the date of their latest event, not by original order creation date. If you changed `project_name`, update the database identifier in the sample SQL to the `glue_database` output.

## Tear down

S3 objects are not deleted automatically by Terraform. Empty only the four buckets printed by this project’s Terraform outputs, then destroy its resources:

```powershell
$rawBucket = terraform -chdir=infra output -raw raw_bucket
$curatedBucket = terraform -chdir=infra output -raw curated_bucket
$quarantineBucket = terraform -chdir=infra output -raw quarantine_bucket
$queryBucket = terraform -chdir=infra output -raw query_results_bucket
$env:AWS_DEFAULT_REGION = terraform -chdir=infra output -raw aws_region
foreach ($bucket in @($rawBucket, $curatedBucket, $quarantineBucket, $queryBucket)) {
    aws s3 rm "s3://$bucket" --recursive
}
terraform -chdir=infra destroy
```

Review each bucket name before the removal loop. Do not point it at buckets containing data you need to keep.

## Repository layout

```text
data/                 Synthetic JSONL fixture
docs/                 Architecture diagram
infra/                S3, IAM, Glue, Catalog, crawler, and Athena resources
scripts/generate_events.py
scripts/validate_events.py
scripts/glue_job.py   AWS Glue Spark transformation
scripts/validate_spark_job.py  Local PySpark runtime harness for the Glue transformation
scripts/lakehouse_sim.py       Pure-Python model of the Glue rules (browser playground)
scripts/check_sim_parity.py    Checks the model against the real Spark transformation
site/                 Browser playground, deployed with GitHub Pages
```

## Limitations

- The Glue job reads the full raw prefix on each run. Large datasets need an incremental design with partition-aware processing and transactional table formats.
- The `current_orders` output is a full snapshot and is not partitioned; the event history is partitioned by event date.
- The tables use Iceberg format version 2 for compatibility with Athena's Iceberg support. This is a full-rebuild demonstration, not an incremental merge pipeline.
- This project has not been deployed to AWS. Resource policies and runtime behavior must be reviewed in a personal sandbox before relying on them.
- It is a learning and portfolio project, not a payment processor or production data platform.

## References

- [AWS Glue](https://docs.aws.amazon.com/glue/latest/dg/what-is-glue.html)
- [AWS Glue ETL jobs](https://docs.aws.amazon.com/glue/latest/dg/add-job.html)
- [Using Iceberg with AWS Glue](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-etl-format-iceberg.html)
- [Athena querying data in S3](https://docs.aws.amazon.com/athena/latest/ug/what-is.html)

## License

MIT. See [LICENSE](LICENSE).
