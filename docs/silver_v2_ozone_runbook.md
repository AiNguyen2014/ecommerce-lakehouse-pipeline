# Silver v2 Ozone runbook (Ozone Bronze → Spark → Iceberg on Ozone S3)

## Scope

The Silver v2 pipeline reads Bronze only from **committed Ozone S3G prefixes**
(`products.jsonl` + `transfer_manifest.json` + `_SUCCESS` written by
`lakehouse_transfer_batch` / `lakehouse_transfer_crawler`) and publishes the
Iceberg table to the **Ozone S3 bucket `s3v/lakehouse-silver`**. This document
covers the Ozone branch: the thin trigger DAG, the manual spark-submit path,
required environment, namespace rules, preflight gates and the identity-policy
note.

The Ozone Bronze reader is `silver-pilot/silver/v2/ozone_inputs.py`; the Spark
execution is `silver-pilot/silver/v2/spark_pipeline.py`; the Iceberg
publication is `silver-pilot/silver/v2/publication.py`.

## Two-machine layout (production)

| Machine | Role | Stack |
|---|---|---|
| Lenovo | Ozone + Airflow | Ozone `ozone-lakehouse` compose (`scm:9876`, `om:9874`, `s3g:9878`, datanode) + `airflow/compose.yaml` (postgres, api-server, scheduler, dag-processor) |
| ASUS | Spark + dbt | `asus-spark-iceberg` compose (`master:7077/8080`, `worker:8081`, Thrift Server port 10000 for dbt) |

- Ozone S3G endpoint reachable from ASUS over ZeroTier:
  **`http://192.168.194.138:9878`** (Lenovo's ZeroTier IP).
- Airflow triggers Spark over **SSH** (`airflow/dags/remote_spark.py`): the
  `remote_spark` Airflow connection carries host/user/key; the task runs the
  local `docker exec ... spark-submit` argv remotely where the user is in the
  `docker` group. No Docker socket is exposed.
- Ozone buckets under volume `s3v`: `lakehouse-bronze` (reads),
  `lakehouse-silver` (Silver Iceberg + S3 publication lock),
  `lakehouse-gold` (Gold Iceberg + lock).

## Containers (Docker)

| Container | Role |
|---|---|
| `ozone-s3g` (`ozone-lakehouse` compose, Lenovo) | Ozone S3G `http://localhost:9878` (host) / `http://192.168.194.138:9878` (from ASUS) |
| `asus-spark-iceberg-spark-master-1` / `-worker-1` (ASUS) | Spark 3.5.7 standalone + Iceberg 1.10.0 runtime; repo at `/lakehouse` |

## Catalog: Iceberg HadoopCatalog (`SparkCatalog` type=hadoop) + `S3FileIO` on Ozone S3G

Iceberg 1.10 has **no** dedicated S3 object-store catalog class — there is no
`org.apache.iceberg.aws.s3.S3Catalog`, and the AWS `S3TableCatalog` only
supports AWS S3 Tables (not Ozone). The documented pattern for an S3-compatible
object store without a cloud catalog is the Hadoop catalog (`type=hadoop`) with
`S3FileIO`:

- `spark.sql.catalog.<catalog>` = `org.apache.iceberg.spark.SparkCatalog`
- `type` = `hadoop`
- `warehouse` = `s3a://lakehouse-silver` (Silver) / `s3a://lakehouse-gold` (Gold)
- `io-impl` = `org.apache.iceberg.aws.s3.S3FileIO`
- `s3.endpoint` = Ozone S3G URL, `s3.path-style-access=true`
- credentials from `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` (the Ozone S3G
  key pair; S3G auth is open in this deployment, so the pair is accepted as-is)

The Hadoop-catalog commit is rename-based, and object stores have no atomic
rename — so two concurrent committers could lose an update. The pipelines
therefore serialize publishers with a conditional S3 lock object
(`silver-v2/…publication.lock` / `gold-v1/…publication.lock`): one writer at a
time, which keeps the rename commit safe on S3G.

Prerequisite: `S3FileIO` needs **AWS SDK v2**, which the runtime Iceberg jar
does not ship (0 `software/amazon/awssdk` classes in
`iceberg-spark-runtime-3.5_2.12-1.10.0.jar`). Add
`iceberg-aws-bundle-1.10.0.jar` (shades AWS SDK v2) to `/opt/spark/jars/`.

## Trigger DAG: `silver_v2_ozone`

Thin DAG in `airflow/dags/silver_v2_ozone.py` (helpers
`airflow/dags/silver_v2_ozone_job.py` + `airflow/dags/remote_spark.py`):

1. **resolve_batch** — exact `ingest_date` + `batch_id` params; replans the
   transfer units (reuse of `lakehouse_transfer.manifest_reader.load_batch`).
   Empty `units` = all successful categories of the batch.
2. **verify_ozone_committed** — per prefix: `_SUCCESS` marker present and
   `transfer_manifest.json` is schema version 2 and agrees with the prefix.
   Not committed → the run stops without starting Spark.
3. **run_silver_ozone_spark** — builds the `docker exec ... spark-submit` argv
   (Ozone credentials via `docker -e`, masked in logs) and runs it on the ASUS
   host over SSH via `remote_spark.run_remote_spark`.

Production run params (namespace is prod-shaped by default):

```json
{
  "ingest_date": "2026-11-13",
  "batch_id": "20261113T190000Z",
  "units": [],
  "namespace": "silver_v2_prod_20261113",
  "catalog": "silver_v2_local",
  "warehouse": "s3a://lakehouse-silver",
  "write_iceberg": true,
  "representative": false
}
```

## Manual spark-submit (no Airflow, on the ASUS host)

```powershell
docker exec `
  -e AWS_ACCESS_KEY_ID=<ozone-ak> -e AWS_SECRET_ACCESS_KEY=<ozone-sk> `
  -e OZONE_S3_ENDPOINT=http://192.168.194.138:9878 -e OZONE_S3_BUCKET=lakehouse-bronze `
  asus-spark-iceberg-spark-master-1 `
  /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client `
  --driver-memory 1g --executor-memory 1536m --executor-cores 2 --total-executor-cores 2 `
  --conf spark.ui.enabled=false --conf spark.driver.host=spark-master `
  --conf spark.driver.bindAddress=0.0.0.0 `
  --conf "spark.executorEnv.PYTHONPATH=/lakehouse/silver-pilot/silver" `
  /lakehouse/silver-pilot/silver/jobs/silver_v2.py `
  --spark --ozone --ozone-endpoint http://192.168.194.138:9878 --ozone-bucket lakehouse-bronze `
  --spark-master spark://spark-master:7077 --repo-root /lakehouse `
  --output /lakehouse/silver_v2_ozone_output/<ns>_<batch> `
  --warehouse s3a://lakehouse-silver --catalog silver_v2_local `
  --namespace silver_v2_prod_<run> --write-iceberg
```

The Iceberg table + S3 publication lock (`silver-v2/<catalog>.<namespace>.publication.lock`)
are created in `lakehouse-silver`. An uncertain commit keeps the lock for
reconciliation; it is never auto-released.

## Environment

| Variable | Default | Notes |
|---|---|---|
| `OZONE_S3_ENDPOINT` | `http://ozone-s3g:9878` | compose-network endpoint; **production: `http://192.168.194.138:9878`** (ZeroTier, Lenovo) |
| `OZONE_S3_REGION` | `us-east-1` | Ozone has no real regions; value only satisfies the S3 client |
| `OZONE_S3_BUCKET` | `lakehouse-bronze` | Bronze landing bucket; `warehouse` is prohibited |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | — | Ozone-issued S3G key pair; required, no fallback to host/IAM credentials |
| `SILVER_V2_MAX_EXECUTOR_CORES` | `2` | raise only by explicit environment decision; Spark preflight enforces it |
| `SILVER_V2_LOCK_WAIT_SECONDS` | `30` | S3 publication-lock wait |

## Namespace and warehouse

- `--namespace` must match `silver_v2_(test|prod)_[A-Za-z0-9_]+`
  (`publication.table_name` rejects everything else). Production runs use
  `silver_v2_prod_<date>`; `silver_v2_test_*` remains available for isolated
  verification.
- `--warehouse` is `s3a://lakehouse-silver` in production; `file:///...`
  remains supported for isolated local development (HadoopCatalog).

## Preflight gates (Spark side, fail-fast before any write)

- master must be `local[1]` / `local[2]` or the expected
  `spark://spark-master:7077`; Spark 3.5.7; Iceberg runtime present.
- executor core limit (`SILVER_V2_MAX_EXECUTOR_CORES`, default 2).
- S3 warehouse: Ozone S3G credentials present
  (`preflight:s3_warehouse_credentials_missing` otherwise).
- Ozone branch: at least one committed unit selected; staging re-verifies
  pinned bytes; `commit_guard` re-checks markers/manifests at the commit
  boundary; round-trip verification after any Iceberg publication.

## Unit classification (familiar vs stranger)

- **familiar**: the Ozone unit matches a `verified_local` snapshot descriptor
  (4-tuple + sha256) → carries `file_id`, guarded attribute mappings may fire.
- **stranger-known**: category is not in the profiled `units` allowlist but is
  present in the config's `crawler_categories` map (carrying the manifest's
  `crawler_controls` block) → processed with `file_id=None`, no guarded
  mapping fires. `crawler_categories` is empty by default; adding an entry is
  an explicit config versioning step (`v2/build_config.py` regenerates
  `v2/config/silver_v2.json`).
- **stranger-unknown**: in neither map → skipped (`unit_not_configured`),
  never ingested, never a gate failure.

## Identity-policy note

`identity_policies` is empty in the current config: `current_products` is
deliberately empty (VERIFIED_IDENTITY_ONLY). Crawler metadata is never an
ingestion gate and never authorizes identity promotion.

## Validation

1. Host tests: `python -m unittest airflow.tests.test_silver_v2_ozone_job`
   (commit guard + spark-submit shape + SSH trigger, fake S3, no Docker).
2. Silver host suites: `python -m unittest v2.tests.test_core
   v2.tests.test_inputs v2.tests.test_compatibility v2.tests.test_ozone_inputs`.
3. Ozone E2E: spark-submit above with a prod namespace and `--write-iceberg`,
   warehouse `s3a://lakehouse-silver`; verify objects under
   `s3v/lakehouse-silver/silver_v2_local/<namespace>/publication_v2/`; the
   second run of the same input must report `IDEMPOTENT_RECONCILED_NO_WRITE`.

## Ad-hoc queries against production data (O3FS, read-only)

Production tables live in Ozone and are best queried through the **O3FS
filesystem** from the O3FS Spark master
(`asus-spark-iceberg-spark-master-o3fs-1`), which carries the O3FS client
overlay on its classpath (`/opt/spark/ozone-client/*`). The S3A/`S3FileIO`
route needs `iceberg-aws-bundle` in `/opt/spark/jars/`; on the o3fs master
the native O3FS route is the proven one (no AWS SDK v2 dependency, and Ozone
2.2.1 O3FS URL form is `o3fs://<bucket>.s3v`).

Warehouse layout on O3FS, where the Hadoop Iceberg catalog addresses tables as
`<warehouse>/<namespace>/<table>`. Silver and Gold use **separate buckets**
(after the 2026-11-21 Gold migration):

| Layer | O3FS warehouse | Namespace | Tables |
|---|---|---|---|
| Silver (prod) | `o3fs://lakehouse-silver.s3v/silver_v2_prod/warehouse` | `silver_v2_prod` | `publication_v2`, `staging_v2` |
| Gold (prod) | `o3fs://lakehouse-gold.s3v/gold_v1_prod_20261118_r2/warehouse` | `gold_v1_prod_20261118_r2` | `publication_v1` |
| Silver (test) | `o3fs://lakehouse-silver.s3v/silver_v2_test_smoke_20261119` | — | staging probes |

Gold's O3FS publication lock lives in the **gold bucket** (`GOLD_O3FS_LOCK_BUCKET=lakehouse-gold`), mirroring how Silver's lock lives in the silver bucket.

Interactive SQL REPL (the script is bind-mounted into the container, so
edit it in the repo and re-run — no `docker cp` needed):

```powershell
docker exec -it asus-spark-iceberg-spark-master-o3fs-1 `
    /opt/spark/bin/spark-submit --master "spark://spark-master:7077" `
    --conf spark.ui.enabled=false `
    /lakehouse/silver-pilot/silver/query_prod_sql.py
```

At the `sql>` prompt: `.tables` lists the prod tables with row counts,
`.q <catalog>.<namespace>.<table> [n]` previews rows, and any other line is
run as `SELECT ...` (20 rows shown). `.quit` exits. Examples:

```
sql> .tables
sql> .q silver.silver_v2_prod.publication_v2 10
sql> SELECT record_type, count(*) AS n
     FROM silver.silver_v2_prod.publication_v2
     GROUP BY record_type
sql> SELECT dataset_name, count(*) AS n
     FROM gold.gold_v1_prod_20261118_r2.publication_v1
     GROUP BY dataset_name ORDER BY dataset_name
```

Underlying catalog configs (for a one-off script instead of the REPL):

```python
for catalog, root in [
    ("silver", "o3fs://lakehouse-silver.s3v/silver_v2_prod/warehouse"),
    ("gold",   "o3fs://lakehouse-gold.s3v/gold_v1_prod_20261118_r2/warehouse"),
]:
    for key, value in [
        ("spark.sql.catalog.%s"            % catalog, "org.apache.iceberg.spark.SparkCatalog"),
        ("spark.sql.catalog.%s.type"       % catalog, "hadoop"),
        ("spark.sql.catalog.%s.warehouse"  % catalog, root),
        ("spark.hadoop.fs.o3fs.impl", "org.apache.hadoop.fs.ozone.OzoneFileSystem"),
        ("spark.hadoop.ozone.om.address", "om"),
        ("spark.hadoop.ozone.replication", "1"),
    ]:
        b = b.config(key, value)
```

Raw object inspection (no Spark) — S3G list/read from the o3fs master, whose
environment already carries the Ozone S3G key pair:

```powershell
docker exec -it asus-spark-iceberg-spark-master-o3fs-1 python3
# boto3 S3 client: endpoint_url="http://ozone-s3g:9878", path-style,
# bucket "lakehouse-silver", keys under "silver_v2_prod/warehouse/..."
```

**Read-only discipline**: ad-hoc sessions must not commit to production
warehouses (publication locks belong to the pipelines). For writes, go
through the Airflow DAGs or the manual spark-submit path above.

## Ozone containers — raw object access

The Ozone S3G gateway container (`ozone-s3g`, `apache/ozone:2.2.1`) ships the
`ozone` and `aws` CLIs; it has no default credentials, so pass the Ozone key
pair explicitly (host-side env in `D:/ozone-lakehouse/.env`: access key
`lakehouse-dev`):

```powershell
# List buckets / objects through S3G
docker exec ozone-s3g env AWS_ACCESS_KEY_ID=lakehouse-dev AWS_SECRET_ACCESS_KEY=<sk> `
    aws s3 ls s3://lakehouse-silver/ --endpoint-url http://ozone-s3g:9878
# Ozone admin (volumes / buckets / users)
docker exec -it ozone-om ozone admin volume list
docker exec -it ozone-s3g ozone s3 listkey lakehouse-silver s3://lakehouse-silver/silver_v2_prod/
```

