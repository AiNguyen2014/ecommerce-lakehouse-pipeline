# Gold v1 runbook: Silver v2 Iceberg -> Gold -> dbt -> NeonDB

## Scope and readiness

Gold v1 reads **only** the approved Silver v2 production publication:

- catalog: `silver_v2_local`
- namespace: `silver_v2_prod_<approved-run>`
- table: `publication_v2`
- source read: pinned Iceberg `refs/main` snapshot
- Spark: 3.5.7, Iceberg runtime 1.10.0
- Spark master: `spark://spark-master:7077` (ASUS host)
- Spark container: `asus-spark-iceberg-spark-master-1`
- repository mount in the container: `/lakehouse`
- Iceberg catalog: `S3Catalog` + `S3FileIO` over Ozone S3G
  (`http://192.168.194.138:9878`, Lenovo ZeroTier); Silver warehouse
  `s3a://lakehouse-silver`, Gold warehouse `s3a://lakehouse-gold`

Gold output is a separate owned publication table in `gold_v1_prod` (fixed, no
date suffix, so the dbt `gold_prod` profile can pin it: `schema: gold_v1_prod`).
Gold keys are lowercase SHA-256 `TEXT(64)` values derived from stable business
keys. No key is generated from row position or a database identity sequence.

Gold is an as-of-Silver-snapshot dataset. It is not a live-inventory claim.
Silver currently uses `VERIFIED_IDENTITY_ONLY`; unknown/conflicted/unverified
observations do not become current Gold products. Ratings retain source values
but remain `rating_scale_status=UNVERIFIED` and `normalized_rating=NULL`.
Recommendation readiness is therefore intentionally not asserted.

## 1. Manual preflight (user)

```powershell
docker ps
docker inspect asus-spark-iceberg-spark-master-1
# Verify `/lakehouse` is mounted and workers are healthy.
```

Verify that the approved Silver production namespace and `refs/main` exist. Do
not infer the namespace from the newest filesystem timestamp.

The Gold S3 writer lock serializes publishers with a conditionally-created
object (`gold-v1/<catalog>.<namespace>.publication.lock`) in the Gold bucket,
mirroring the Silver publication lock. The Silver and Gold warehouses are
physically separate buckets and must stay that way.

## 2. Gold Spark publication

Run from the Lenovo host via the `gold_v1` DAG (SSH trigger, `remote_spark`)
or manually on the ASUS host with Docker stacks running. Use a fresh output
folder for a first run:

```powershell
docker exec `
  -e OZONE_S3_ENDPOINT=http://192.168.194.138:9878 `
  -e AWS_ACCESS_KEY_ID=<ozone-ak> -e AWS_SECRET_ACCESS_KEY=<ozone-sk> `
  asus-spark-iceberg-spark-master-1 `
  /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --deploy-mode client `
  --driver-memory 1g --executor-memory 1536m `
  --executor-cores 2 --total-executor-cores 2 `
  --conf spark.ui.enabled=false `
  --conf spark.driver.host=spark-master `
  --conf spark.driver.bindAddress=0.0.0.0 `
  --conf spark.executorEnv.PYTHONPATH=/lakehouse/gold-pilot `
  /lakehouse/gold-pilot/gold/jobs/gold_v1.py `
  --spark --write-iceberg `
  --silver-catalog silver_v2_local `
  --silver-namespace silver_v2_prod_<approved-run> `
  --silver-table publication_v2 `
  --silver-warehouse s3a://lakehouse-silver `
  --silver-config /lakehouse/silver-pilot/silver/v2/config/silver_v2.json `
  --gold-catalog gold_v1_local `
  --gold-namespace gold_v1_prod `
  --warehouse s3a://lakehouse-gold `
  --output /lakehouse/gold_v1_output/<run>
```

The job fails closed when `refs/main` is missing, the source policy is mixed,
observation IDs duplicate, invalid/quarantine rows enter the input, Spark/Iceberg
versions are unsupported, or the source snapshot changes before publication.
The report is `gold_execution_report.json`.

Repeat the exact command only when the output/report directory is handled
according to the run contract. The same Gold policy and row hashes must return
`IDEMPOTENT_RECONCILED_NO_WRITE`.

## 3. dbt production (manual infrastructure prerequisite)

The repository's existing `dbt/demo_docs` is DuckDB-only and is not production.
Do not point dbt at Spark master RPC port `7077`.

Provision the Spark Thrift Server on the ASUS host (HiveServer2, port `10000`),
with the Iceberg extensions and the `gold_v1_local` S3 catalog, and open port
`10000` in the ASUS firewall for the Lenovo ZeroTier IP:

```powershell
docker exec asus-spark-iceberg-spark-master-1 `
  /opt/spark/sbin/start-thriftserver.sh `
  --master spark://spark-master:7077 `
  --hiveconf hive.server2.thrift.port=10000 `
  --hiveconf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions `
  --hiveconf spark.sql.catalog.gold_v1_local=org.apache.iceberg.spark.SparkCatalog `
  --hiveconf spark.sql.catalog.gold_v1_local.type=hadoop `
  --hiveconf spark.sql.catalog.gold_v1_local.warehouse=s3a://lakehouse-gold `
  --hiveconf spark.sql.catalog.gold_v1_local.io-impl=org.apache.iceberg.aws.s3.S3FileIO `
  --hiveconf spark.sql.catalog.gold_v1_local.s3.endpoint=http://192.168.194.138:9878 `
  --hiveconf spark.sql.catalog.gold_v1_local.s3.path-style-access=true
```

Check the SQL endpoint from Lenovo before dbt:

```powershell
beeline -u 'jdbc:hive2://192.168.194.<asus>/10000/default'
# run: SELECT 1;
```

Then run dbt from the Lenovo host (`dbt/docker-compose.yml`, profile `prod`;
the `dbt-gold` service binds `host.docker.internal:host-gateway`, so point
`DBT_THRIFT_HOST` at the ASUS ZeroTier IP when running dbt from Lenovo):

```powershell
cd D:\lakehouse-pipelines\dbt
$env:DBT_THRIFT_HOST = '192.168.194.<asus-zerotier>'
$env:DBT_THRIFT_PORT = '10000'
docker compose --profile prod run --rm dbt-gold debug --target spark_iceberg
docker compose --profile prod run --rm dbt-gold build --target spark_iceberg
docker compose --profile prod run --rm dbt-gold test --target spark_iceberg
```

If Thrift is unavailable, dbt production is **BLOCKED**; do not claim that a
local DuckDB build or port 7077 is a Spark/Iceberg production run.

## 4. NeonDB sync and Gold read-model load

The serving database is NeonDB/PostgreSQL. The active path is the
transactional `sync_gold_to_neon` Airflow task, which reads the full Gold export
and writes the four Neon catalog tables in one transaction. The DSN is supplied
through the Fernet-protected Airflow Variable `gold_sync_neon_dsn` or the
`GOLD_SYNC_NEON_DSN` environment variable; it is never placed in argv or logs.

```text
Gold publication
  -> export_json_path
  -> sync_gold_to_neon
  -> gold_sync.sync --no-schema
  -> Neon catalog read model
```

The legacy `TLCN/load_gold_to_supabase.py` and `docs/supabase_*.sql` files are
historical artifacts and are not part of the active production path.

The loader allowlist is hard-coded to nine WebUI tables and uses `RESTRICT`,
never `CASCADE`. Verify after load:

```sql
SELECT COUNT(*) FROM public.product_embeddings;
SELECT COUNT(*) FROM public.recommendations;
SELECT COUNT(*) FROM public.webui_events;
-- all must remain 0 for this phase
SELECT COUNT(*) FROM public.product_catalog_current;
```

## 5. Airflow

`airflow/dags/gold_v1.py` is paused by default. It requires explicit
`silver_v2_prod*` and `gold_v1_prod*` namespaces and `write_iceberg=true`.
Enable it only after the manual Spark, Thrift, Gold test, dbt, and NeonDB
sync gates pass. Trigger it with an explicit approved namespace/snapshot; never infer
latest from timestamps.

The DAG triggers the ASUS Spark host over **SSH** (`remote_spark` Airflow
connection: host, login, extra `ssh_key_path` pointing at the mounted key
`/opt/airflow/secrets/ssh/lakehouse_spark`). Ozone S3G credentials come from
the `ozone_s3` connection and are passed to the Spark job via `docker -e`;
log lines mask every `-e` value.
