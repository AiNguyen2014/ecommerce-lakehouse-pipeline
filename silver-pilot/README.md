# ASUS Silver pilot — scoped starter

This is a **small executable prototype**, not the approved full Silver pipeline. It does not touch Ozone or Ubuntu. It keeps exactly 22 business columns, preserves unknown specs in `unmapped`, handles a few approved-for-demo category candidates, and tests Iceberg roundtrip. It does **not** yet implement full lineage, durable quarantine, incremental MERGE, publication receipts, cross-batch deduplication, or production mappings. Do not use it for the entire 59,991-row corpus or production.

## Prerequisites

- Existing ASUS Docker Spark 3.5.7 Master and Worker, with Iceberg 1.10.0 runtime JAR in the image.
- Spark Docker named volume shared between Worker and submit container at `/lakehouse`.
- Source directory mounted **read-only** at `/data/bronze` on the submit container.
- Docker Compose service `silver-submit` running `/opt/spark/bin/spark-submit` with `--deploy-mode client` and catalog `silver_local` (`type=hadoop`, `warehouse=file:///lakehouse/warehouse`).
- Mount this directory's `silver` to `/opt/silver:ro`; mount `pilot_input` to `/data/bronze:ro`.
- Warehouse must be writable for UID 185. The Spark submit container must reach `spark-master` on Docker network `lab`.

## Commands (run on ASUS from Compose project directory)

Before running a real-data pilot, do a **dry run** with the synthetic file. If `silver-submit` has a default `command`, override it in `docker compose run`:

```powershell
docker compose --profile silver-test run --rm silver-submit --master spark://spark-master:7077 --deploy-mode client --driver-memory 768m --executor-memory 1g --executor-cores 1 --total-executor-cores 2 --conf spark.sql.session.timeZone=UTC --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions --conf spark.sql.catalog.silver_local=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.silver_local.type=hadoop --conf spark.sql.catalog.silver_local.warehouse=file:///lakehouse/warehouse /opt/silver/jobs/silver_pilot.py --input /data/bronze/synthetic.jsonl
```

To write a **disposable** local test table, append `--write-iceberg` at the end. It creates/overwrites **only** `silver_local.silver_test.products_pilot`. Do not use a production catalog or rename it to `silver.products`.

For Hoàng Hà, first copy only the **validated** 279 pilot observations into one JSONL file under `pilot_input`, preserving the original files elsewhere. Use `--input /data/bronze/<filename>.jsonl`; do not point at mutable/live Bronze. The script requires timezone-aware UTC timestamps and accepts only conservative values. Fields that need manual review remain unparsed or unmapped.

## Current limitations

- Driver parses at most 500 physical lines (intentional guard). Full Spark ingestion is the next phase.
- Only ISO UTC timestamp strings (`Z`, `+00:00`) are accepted. Any other timestamp is quarantined until its source semantics are confirmed.
- The parser leaves all technical specifications under `unmapped`; approved specification rules must be developed separately.
- Mapping rules are *pilot candidates*, not approved production mapping. Unknown category remains NULL and is reported.
- Quarantine/issues are currently printed as a bounded sample, not persisted. No claim of 100% lineage/accounting yet.
- This pilot only tests overwrite/readback of a disposable table. It does not implement D6 incremental/publication.
