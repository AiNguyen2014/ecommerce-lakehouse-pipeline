# Spark + Iceberg cluster (`spark-o3fs`)

Spark 3.5.7 + Apache Iceberg 1.10.0 standalone cluster, plus an **O3FS
overlay** image so Spark can read/write Ozone native O3FS warehouses
(`o3fs://<bucket>.s3v`) without the AWS-SDK-v2 S3 route.

Imported from `D:\silver_test\silver_test_config`, made repo-relative
(portable — no `D:/...` absolute paths; env and repo mounts resolve relative
to this directory).

## Images (two)

| Image | Base | Adds |
|---|---|---|
| `asus-spark-iceberg:3.5.7-1.10.0` | `spark:3.5.7-scala2.12-java17-python3` | Iceberg Spark runtime 1.10.0, Hadoop S3A 3.3.4 + AWS SDK v1, Iceberg AWS bundle 1.10.0 (S3FileIO), boto3 |
| `asus-spark-iceberg-o3fs:3.4.3` | the above | Hadoop client 3.4.3 + Ozone O3FS 2.2.1 client on a separate `extraClassPath` (`o3fs.Dockerfile`), so one Ozone/Hadoop set is used and there is no classpath collision |

The O3FS overlay prunes `ozone_full/` down to the single fat
`ozone-filesystem-hadoop3-2.2.1.jar` (+ its transitive runtime jars) to avoid
protobuf/netty/guava version clashes with the Spark 3.5.7 / Hadoop 3.3.4 base.

## Build (from repo root)

```bash
cd spark-o3fs
# base image:
docker build -t asus-spark-iceberg:3.5.7-1.10.0 .
# O3FS overlay image:
docker build -t asus-spark-iceberg-o3fs:3.4.3 -f o3fs.Dockerfile .
```

> `ozone_full/` (~367 MB of Ozone 2.2.1 client jars) is stored in **Git LFS**
> and pulled automatically on `git clone`/`git pull`. If LFS is not
> installed, the build will fail on a pointer file — run `git lfs install`
> first.

## Services (`compose.yaml`)

| Service | Role |
|---|---|
| `spark-master` | standalone master (S3/S3A route), port `8080` UI |
| `spark-worker` | executor host, 2 cores / 8g, port `8081` UI |
| `spark-master-o3fs` | O3FS master — carries the Ozone O3FS client; submit Silver/Gold O3FS jobs from here, port `18080` UI |

Jobs are submitted **client mode** from a master (`--conf
spark.driver.host=<master>`); executors run on `spark-worker`. The O3FS
master additionally sets `OZONE_OM_ADDRESS`, `OZONE_REPLICATION=1`, and
`GOLD_O3FS_LOCK_BUCKET=lakehouse-gold` so Gold O3FS publication lands in its
own bucket.

## Prereqs

- `lakehouse-network` bridge exists (shared with `ozone-lakehouse/`).
- `../ozone-lakehouse/.env` is present (Ozone S3G credentials + endpoint).
- Bronze input mount `pilot_input/` (empty by default; bind your Bronze here).

```bash
docker network create lakehouse-network   # once
cp ../ozone-lakehouse/.env.example ../ozone-lakehouse/.env
docker compose up -d
```

## Where the source code is mounted

The cluster bind-mounts `../silver-pilot/silver` and `../gold-pilot` read-only
into `/lakehouse/...` in the containers, and writes Silver/Gold run reports
to `../gold-pilot/reports` (via the `/run-reports` mount on the O3FS master).
