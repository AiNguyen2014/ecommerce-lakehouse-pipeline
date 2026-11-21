# Production deployment — manual command list (07/11/2026)

Ordered manual steps for the two-machine production rollout
(Lenovo = Ozone + Airflow + dbt; ASUS = Spark + Thrift).
Code changes are already in the repo (`main`); this file is the operator
checklist. Buckets `lakehouse-bronze` / `lakehouse-silver` / `lakehouse-gold`
already exist in Ozone volume `s3v` — do **not** recreate them.

## Phase 0 — Ozone S3 key ACL (Lenovo)

The S3G key used by the `ozone_s3` Airflow connection must be able to write to
`lakehouse-silver` and `lakehouse-gold` (it already reads `lakehouse-bronze`).

```powershell
# 0.1. Which S3 users/keys exist
docker exec ozone-om ozone sh s3 listusers
docker exec ozone-om ozone sh s3 listkeys <tenant>

# 0.2. Grant WRITE to the tenant/user owning the ozone_s3 key
docker exec ozone-om ozone sh s3 putpolicy --tenant <tenant> --policy WRITE
# (if tenant-level; otherwise set bucket ACLs:)
docker exec ozone-om ozone sh bucket setacl s3v/lakehouse-silver <user> -t WRITE
docker exec ozone-om ozone sh bucket setacl s3v/lakehouse-gold   <user> -t WRITE

# 0.3. Verify with the S3G key itself (use aws cli with a profile whose
#     credentials are the Ozone access/secret key):
aws s3api head-bucket --endpoint-url http://localhost:9878 --bucket lakehouse-silver --profile ozone
aws s3api head-bucket --endpoint-url http://localhost:9878 --bucket lakehouse-gold   --profile ozone
```

If 0.3 fails with AccessDenied, fix the tenant ACL before anything else.

## Phase 1 — Lenovo firewall (ZeroTier reachability)

```powershell
# Allow Ozone S3G from the ZeroTier subnet (ASUS reaches 192.168.194.138:9878).
New-NetFirewallRule -DisplayName "Ozone S3G ZeroTier" -Direction Inbound -Protocol TCP `
  -LocalPort 9878 -RemoteAddress 192.168.194.0/24 -Action Allow
```

From the ASUS machine, confirm:

```powershell
Test-NetConnection -ComputerName 192.168.194.138 -Port 9878
```

## Phase 2 — ASUS: add the Iceberg AWS bundle jar to the Spark image

The runtime jar ships `S3FileIO` classes but **no AWS SDK v2**; `S3FileIO`
(used by the `SparkCatalog`/Hadoop catalog, since Iceberg 1.10 has no generic
S3 catalog class) needs it. One jar, same version as the Iceberg runtime
(1.10.0):

```powershell
# 2.1. Download on the ASUS host and check the SHA256 against
# https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.10.0/
# (record the SHA in .worktrees/silver-rc/silver-pilot/deployment/runtime.lock.json,
#  field future_ozone_dependency.install_performed = true)
curl -L -o D:\silver_test\silver_test_config\vendor\iceberg-aws-bundle-1.10.0.jar `
  https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.10.0/iceberg-aws-bundle-1.10.0.jar
sha256sum D:\silver_test\silver_test_config\vendor\iceberg-aws-bundle-1.10.0.jar

# 2.2. Edit D:\silver_test\silver_test_config\Dockerfile — after the existing
# iceberg-spark-runtime ADD line, add:
#   ADD --checksum=sha256:<the-sha-from-2.1> `
#       vendor/iceberg-aws-bundle-1.10.0.jar /opt/spark/jars/
# (or the remote-URL form used by the existing line, pinned the same way)

# 2.3. Rebuild and restart the stack
cd D:\silver_test\silver_test_config
docker compose build
docker compose up -d

# 2.4. Verify the classpath now has both the catalog and the shaded AWS SDK
docker exec asus-spark-iceberg-spark-master-1 sh -c `
  "jar tf /opt/spark/jars/iceberg-aws-bundle-1.10.0.jar | grep -E 'S3Catalog.class|software/amazon/awssdk/s3/S3Client.class'"
```

## Phase 3 — ASUS: sync repo code + SSH access for Airflow

```powershell
# 3.1. Push the code changes from Lenovo, then pull into the /lakehouse volume
#      on the ASUS host (the repo lives in the asus-spark-iceberg_lakehouse volume):
git push origin main                                   # on Lenovo
docker exec asus-spark-iceberg-spark-master-1 git -C /lakehouse pull   # on ASUS
# (if /lakehouse is a bare snapshot without .git, use: docker cp <changed files> ...)

# 3.2. SSH daemon + user (the remote_spark DAG tasks shell into the ASUS *host*)
sudo apt install openssh-server
sudo ufw allow 22/tcp   # restrict to 192.168.194.0/24 if ufw is enabled
sudo useradd -m airflow-spark && sudo usermod -aG docker airflow-spark

# 3.3. Key pair: generate on Lenovo, authorize on ASUS
ssh-keygen -t ed25519 -f C:\Users\<you>\.ssh\lakehouse_spark -N ""
scp C:\Users\<you>\.ssh\lakehouse_spark.pub airflow-spark@192.168.194.<asus>:
ssh airflow-spark@192.168.194.<asus> "mkdir -p ~/.ssh && chmod 700 ~/.ssh && cat >> ~/.ssh/authorized_keys" < C:\Users\<you>\.ssh\lakehouse_spark.pub

# 3.4. Verify the exact command the Airflow task will run (must print Spark version):
ssh -i C:\Users\<you>\.ssh\lakehouse_spark airflow-spark@192.168.194.<asus> `
  "docker exec asus-spark-iceberg-spark-master-1 /opt/spark/bin/spark-submit --version | head -1"
```

## Phase 4 — Lenovo: Airflow SSH connection + secret mount

```powershell
# 4.1. Mount the private key into the Airflow stack (path = compose bind ./secrets/ssh)
mkdir D:\lakehouse-pipelines\airflow\secrets\ssh
copy C:\Users\<you>\.ssh\lakehouse_spark D:\lakehouse-pipelines\airflow\secrets\ssh\
icacls "D:\lakehouse-pipelines\airflow\secrets\ssh\lakehouse_spark" /inheritance:r

# 4.2. Rebuild the Airflow image (Dockerfile now installs openssh-client)
cd D:\lakehouse-pipelines\airflow
docker compose build
docker compose up -d

# 4.3. Create/update the remote_spark connection
docker exec airflow-api-server airflow connections delete remote_spark 2>$null
docker exec airflow-api-server airflow connections add remote_spark `
  --conn-type Generic `
  --conn-host 192.168.194.<asus> `
  --conn-login airflow-spark `
  --conn-port 22 `
  --extra '{\"ssh_key_path\": \"/opt/airflow/secrets/ssh/lakehouse_spark\"}'

# 4.4. Make sure the ozone_s3 connection endpoint_url is the ZeroTier endpoint
#      (used by both Silver and Gold DAGs for OZONE_S3_ENDPOINT):
docker exec airflow-api-server airflow connections get ozone_s3
# host (or extra.endpoint_url) must be: http://192.168.194.138:9878
```

## Phase 5 — Smoke test: Iceberg HadoopCatalog + S3FileIO write to Ozone (ASUS)

The single most important gate: proves jar + S3G + credentials + commit.

```powershell
# 5.1. Create a scratch smoke script on the ASUS host and copy it in:
@'
import os
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("ozone-s3-smoke")
    .config("spark.sql.extensions","org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.smoke","org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.smoke.type","hadoop")
    .config("spark.sql.catalog.smoke.warehouse", os.environ["WAREHOUSE"])
    .config("spark.sql.catalog.smoke.io-impl","org.apache.iceberg.aws.s3.S3FileIO")
    .config("spark.sql.catalog.smoke.s3.endpoint", os.environ["OZONE_S3_ENDPOINT"])
    .config("spark.sql.catalog.smoke.s3.path-style-access","true")
    .getOrCreate()
spark.sql("CREATE NAMESPACE IF NOT EXISTS smoke_ns")
spark.sql("DROP TABLE IF EXISTS smoke_ns.t")
spark.createDataFrame([(1,"a")],"id long, v string").writeTo("smoke_ns.t").using("iceberg").create()
print("SMOKE_OK", spark.table("smoke_ns.t").count())
spark.stop()
'@ | Set-Content -Encoding utf8 D:\silver_test\smoke.py
docker cp D:\silver_test\smoke.py asus-spark-iceberg-spark-master-1:/tmp/smoke.py

# 5.2. Run it (test namespace only — prod namespaces stay untouched):
docker exec `
  -e AWS_ACCESS_KEY_ID=<ozone-ak> -e AWS_SECRET_ACCESS_KEY=<ozone-sk> `
  -e OZONE_S3_ENDPOINT=http://192.168.194.138:9878 `
  -e WAREHOUSE=s3a://lakehouse-silver `
  -e PYTHONPATH=/lakehouse/silver-pilot/silver `
  asus-spark-iceberg-spark-master-1 `
  /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client /tmp/smoke.py

# 5.3. Confirm objects landed in Ozone
aws s3api list-objects-v2 --profile ozone --endpoint-url http://localhost:9878 --bucket lakehouse-silver | Select-String smoke_ns
# 5.4. Clean the smoke namespace:
docker exec ... (same as 5.2 with: spark.sql("DROP NAMESPACE smoke_ns CASCADE"))
```

## Phase 6 — Run the production pipeline (Lenovo Airflow)

```powershell
# 6.1. Silver: trigger with the committed Ozone batch (write_iceberg=true,
#      namespace silver_v2_prod_<date>)
airflow dags trigger silver_v2_ozone --params `
  '{\"ingest_date\":\"2026-11-13\",\"batch_id\":\"<batch>\",\"namespace\":\"silver_v2_prod_20261113\",\"write_iceberg\":true}'
# Expected terminal status: COMMITTED_AND_RECONCILED_SINGLE_TABLE.

# 6.2. Idempotency: trigger the SAME run again -> IDEMPOTENT_RECONCILED_NO_WRITE.

# 6.3. Gold (fixed gold namespace so dbt can pin it):
airflow dags trigger gold_v1 --params `
  '{\"silver_namespace\":\"silver_v2_prod_20261113\",\"gold_namespace\":\"gold_v1_prod\",\"write_iceberg\":true}'

# 6.4. Verify in Ozone
aws s3api list-objects-v2 --profile ozone --endpoint-url http://localhost:9878 --bucket lakehouse-silver | Select-String silver_v2_local
aws s3api list-objects-v2 --profile ozone --endpoint-url http://localhost:9878 --bucket lakehouse-gold   | Select-String gold_v1_local
```

## Phase 7 — dbt via Spark Thrift Server (ASUS + Lenovo)

```powershell
# 7.1. Start the Thrift server on the ASUS host with the Gold S3 catalog
#      (full command is in docs/gold_v1_runbook.md §3) and open port 10000
#      in the ASUS firewall for 192.168.194.0/24.

# 7.2. Sanity-check SQL connectivity from Lenovo
beeline -u "jdbc:hive2://192.168.194.<asus>/10000/default" --hiveconf hive.spark.client.mode=true
#   SELECT COUNT(*) FROM gold_v1_local.gold_v1_prod.publication_v1;

# 7.3. dbt (Lenovo)
cd D:\lakehouse-pipelines\dbt
$env:DBT_PROFILES_DIR = "D:\lakehouse-pipelines\dbt\gold_prod"
$env:DBT_THRIFT_HOST  = "192.168.194.<asus>"
$env:DBT_THRIFT_PORT  = "10000"
docker compose --profile prod run --rm dbt-gold debug --target spark_iceberg
docker compose --profile prod run --rm dbt-gold build --target spark_iceberg
docker compose --profile prod run --rm dbt-gold test  --target spark_iceberg
```

## Rollback note

No metadata migration exists from the local `file://` warehouse to Ozone S3
(see `JDBC_CATALOG_DECISION.md` §5): a new S3 warehouse starts fresh
namespaces. Previously published local snapshots stay valid on disk; point
consumers at the new `s3a://` namespace + pinned snapshot after the run in
§6.1. If §5 or §6 fails, the S3 publication lock object
(`*-v2/<catalog>.<namespace>.publication.lock`) is kept for inspection —
delete it manually in Ozone only after the state is understood.
