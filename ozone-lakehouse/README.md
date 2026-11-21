# Ozone object store (`ozone-lakehouse`)

Apache Ozone 2.2.1 — the S3-compatible object store behind the pipeline.
Imported from `D:\ozone-lakehouse` (source of the running cluster) so the
repo is self-contained; made portable (no absolute paths).

## Layout

- `docker-compose.yml` — 4 containers (`ozone-scm`, `ozone-om`,
  `ozone-datanode`, `ozone-s3g`) on the shared `lakehouse-network` bridge.
  Single datanode, replication factor 1 (dev layout).
- `.env.example` — Ozone S3G credentials + endpoint settings (consumed by the
  compose `env_file` **and** by the Spark cluster in `spark-o3fs/`). Copy to
  `.env` (gitignored) and set the real keys.

## Endpoints (host)

| Service | URL |
|---|---|
| S3G gateway | `http://localhost:9878` |
| Ozone OM | `http://localhost:9874` |
| Ozone SCM | `http://localhost:9876` |

## Buckets (volume `s3v`, created on first run via `ozone sh`)

| Bucket | Purpose |
|---|---|
| `lakehouse-bronze` | crawler/transfer landing: `products.jsonl` + `transfer_manifest.json` + `_SUCCESS` per unit |
| `lakehouse-silver` | Silver v2 Iceberg warehouse: `o3fs://lakehouse-silver.s3v/silver_v2_prod/warehouse` (+ S3 publication locks) |
| `lakehouse-gold` | Gold v1 Iceberg warehouse: `o3fs://lakehouse-gold.s3v/<namespace>/warehouse` (+ Gold writer lock, `GOLD_O3FS_LOCK_BUCKET=lakehouse-gold`) |

## One-time bootstrap (fresh machine)

```bash
docker network create lakehouse-network
docker volume create ozone_scm_metadata
docker volume create ozone_om_metadata
docker volume create ozone_dn_metadata
docker volume create ozone_dn_hdds
cp .env.example .env        # edit credentials
docker compose up -d
# provision S3 tenants/users + buckets per docs/production_deployment_commands.md
```

The Ozone stack is the **source of truth** for Bronze/Silver/Gold and is kept
running on-demand; start it before any transfer or Spark O3FS work.
