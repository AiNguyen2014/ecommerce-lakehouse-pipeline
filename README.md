# Lakehouse Pipelines

Monorepo c?a pipeline lakehouse **d?u-cu?i** cho d? li?u s?n ph?m công ngh?
(6 marketplace: 6 Vi?t Nam):

```
Crawlers ? Bronze (local JSONL) ? Ozone S3G ? Silver v2 (Spark + Iceberg)
        ? Gold v1 (Iceberg, 9 datasets) ? NeonDB/PostgreSQL (WebUI + AI)
```

Toàn b? stack (crawler, Ozone, Spark/Iceberg, Airflow, loader) n?m trong
repo này; ch?y **on-demand** b?ng Docker Compose riêng cho t?ng t?ng.

## Ki?n trúc t?ng th?

```mermaid
flowchart TD
    subgraph CRAWL["1. CRAWL — crawlers/ + data/"]
        A1["Airflow: crawler_batch / crawler_orchestration"]
        C1["crawlers/{cellphones,fptshop,phongvu,<br/>hoanghamobile,phucanh,thuancomputer}<br/>(+ common/)<br/>runtime, queue, writer, guard"]
        C1 --> B1["data/processed: JSONL 22-tru?ng<br/>+ manifest v2 + SHA256 + _SUCCESS"]
    end
    subgraph OZONE["2. OBJECT STORE — ozone-lakehouse/"]
        O1["Apache Ozone 2.2.1 (S3G :9878)<br/>bucket s3v: bronze · silver · gold"]
    end
    subgraph TRANSFER["3. TRANSFER — airflow/dags/lakehouse_transfer/"]
        T1["DAG lakehouse_transfer*: planner ? publisher<br/>(committed units, manifest v2, _SUCCESS)"]
    end
    subgraph SPARK["4. SILVER & GOLD — spark-o3fs/ + pipelines"]
        S1["silver-pilot/silver/v2: normalize<br/>22-tru?ng, identity history,<br/>quarantine ? 1 b?ng Iceberg atomic"]
        G1["gold-pilot/gold/v2: pin Silver snapshot<br/>? 1 b?ng Iceberg, 9 datasets<br/>(5 fact + 4 dim)"]
    end
    subgraph SERVE["5. SERVING — NeonDB/PostgreSQL"]
        P1["WebUI catalog (9 b?ng) · AI:<br/>embeddings (pgvector), recommendations"]
    end
    A1 --> C1
    B1 --> T1 --> O1
    O1 --> S1 --> G1 --> P1
```

Nguyên t?c: m?i l?p **public dúng 1 b?ng Iceberg** kèm writer lock; ngu?i d?c
l?y toàn b? logical datasets t? **1 snapshot pin** (atomic, deterministic,
idempotent khi ch?y l?i). Chi ti?t: [docs/architecture_overview.md](docs/architecture_overview.md).

## Map thu m?c

| Thu m?c | T?ng | Vai trò |
|---|---|---|
| [crawlers/](crawlers/) | 1 | Crawler 6 ngu?n Vi?t Nam + `common/` dùng chung (runtime, host lock, RAM/disk guard, SQLite queue, streaming JSONL writer, manifest) |
| [data/](data/README.md) | 1 | Storage runtime crawler: `raw/`, `processed/` (JSONL + manifest + `_SUCCESS`), `state/`, `logs/` — **gitignore**, ch? gi? README |
| [ozone-lakehouse/](ozone-lakehouse/README.md) | 2 | Compose Ozone 2.2.1 (scm·om·datanode·s3g) + `.env.example`; bucket `lakehouse-bronze/silver/gold` |
| [spark-o3fs/](spark-o3fs/README.md) | 4 | Compose Spark 3.5.7 + Iceberg 1.10 + **O3FS overlay** (Hadoop 3.4.3 + client Ozone, jars qua Git LFS) |
| [airflow/](airflow/README.md) | Orchestration | Airflow 3.3.1 + Postgres (Docker): DAG crawler, transfer ? Ozone, Silver/Gold trigger, remote_spark (SSH) |
| `airflow/dags/lakehouse_transfer/` | 3 | Library transfer Bronze ? Ozone: planner, publisher, manifest, reconciliation, retention, prefix lock |
| [silver-pilot/silver/v2/](silver-pilot/README.md) | 4 — Silver | Silver v2 pipeline (normalize, identity history, atomic Iceberg publication, audit/tests) |
| [gold-pilot/gold/](gold-pilot/README.md) | 4 — Gold | Gold v1 pipeline (pin Silver snapshot, 9 datasets, 1 b?ng Iceberg) + tests |
| [TLCN/](TLCN/README.md) | 5 | Loader WebUI + Gold ? NeonDB/PostgreSQL (Gold sync transactional, b?o v? b?ng AI) |`n| [docs/](docs/architecture_overview.md) | — | Runbooks theo t?ng, schema SQL, deployment checklist, design review |
| `eda/`, `explore_data/`, `_analysis/`, `tasks/` | Ph? tr? | EDA/ground-truth, notebook khám phá, phân tích E2E, k? ho?ch (EDA gitignore) |

## Ch?y pipeline (PowerShell, on-demand)

```powershell
# 0.Bootstrap (máy m?i): m?ng + volumes Ozone; build image Spark (git clone t? pull LFS jars)
docker network create lakehouse-network
cd spark-o3fs
docker build -t asus-spark-iceberg:3.5.7-1.10.0 .
docker build -t asus-spark-iceberg-o3fs:3.4.3 -f o3fs.Dockerfile .
Copy-Item ..\ozone-lakehouse\.env.example ..\ozone-lakehouse\.env   # s?a credentials

# 1. Ozone (kho) — gi? ch?y khi làm vi?c v?i pipeline
cd ..\ozone-lakehouse; docker compose up -d

# 2. Crawler (Bronze) — CLI tr?c ti?p ho?c Airflow
cd ..\crawlers\phucanh
python -m src.main --category laptop --max-pages 1        # xem README t?ng ngu?n
# Airflow (crawler + transfer): cd ..\airflow; docker compose up -d

# 3. Transfer Bronze ? Ozone (DAG lakehouse_transfer_batch / _reconcile trong Airflow)

# 4. Silver v2 (Spark ? Iceberg trên O3FS) — manual:
docker exec asus-spark-iceberg-spark-master-o3fs-1 /opt/spark/bin/spark-submit `
    --master local[1] --conf spark.ui.enabled=false `
    --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions `
    /lakehouse/silver-pilot/silver/jobs/silver_v2.py `
    --spark --ozone --ozone-bucket lakehouse-bronze `
    --warehouse o3fs://lakehouse-silver.s3v/silver_v2_prod/warehouse `
    --catalog silver_v2_local --namespace silver_v2_prod_<run> `
    --repo-root /lakehouse --output /run-reports/silver_<run> --write-iceberg
# (ho?c DAG silver_v2_ozone trong Airflow; chi ti?t: docs/silver_v2_ozone_runbook.md)

# 5. Gold v1 (Iceberg, bucket riêng) — chi ti?t: docs/gold_v1_runbook.md
docker exec -e GOLD_O3FS_LOCK_BUCKET=lakehouse-gold asus-spark-iceberg-spark-master-o3fs-1 `
    /opt/spark/bin/spark-submit --master local[1] --conf spark.ui.enabled=false `
    /lakehouse/gold-pilot/gold/jobs/gold_v1.py `
    --spark --write-iceberg `
    --silver-warehouse o3fs://lakehouse-silver.s3v/silver_v2_prod/warehouse `
    --silver-namespace silver_v2_prod `
    --warehouse o3fs://lakehouse-gold.s3v/gold_v1_prod_<run>/warehouse `
    --gold-namespace gold_v1_prod_<run> --config /tmp/gold_v1.json `
    --silver-config /lakehouse/silver-pilot/silver/v2/config/silver_v2.json `
    --output /run-reports/gold_v1_prod_<run>

# 6. Serving: sync Gold ? NeonDB (WebUI/read model + AI)
# Airflow task: sync_gold_to_neon; DSN is read from gold_sync_neon_dsn
# or GOLD_SYNC_NEON_DSN (never put credentials on the command line).
```

Query ad-hoc production (Silver/Gold, read-only):
[docs/silver_v2_ozone_runbook.md ? "Ad-hoc queries"](docs/silver_v2_ozone_runbook.md)
(REPL `silver-pilot/silver/query_prod_sql.py`).

## Cài d?t crawler (Python)

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r crawlers/phucanh/requirements.txt   # t?ng ngu?n
python -m playwright install chromium                          # ch? ngu?n dùng browser
```

M?i crawler có `README.md` + `requirements.txt` riêng; ch?y module t? thu
m?c ngu?n (`cd crawlers/<ngu?n>`).

## Ki?m th? (host-side, không c?n Docker)

```powershell
python -m unittest discover -s silver-pilot/silver/v2/tests   # Silver v2 (core, inputs, ozone_inputs)
python -m unittest discover -s gold-pilot/tests               # Gold v1 (keys, transform, spark contract, loader)
python -m unittest discover -s crawlers/common/tests -v       # crawler runtime
python -m unittest discover -s airflow/tests -v               # DAG/transfer contracts
```

## Runbooks theo t?ng

| T?ng | Tài li?u |
|---|---|
| Ki?n trúc t?ng | [docs/architecture_overview.md](docs/architecture_overview.md) |
| Crawler (CLI, bounded/full, incremental) | [docs/full_catalog_runbook.md](docs/full_catalog_runbook.md) + README t?ng ngu?n |
| Transfer ? Ozone | [docs/lakehouse_transfer_runbook.md](docs/lakehouse_transfer_runbook.md) · [ozone_deferred_transfer_runbook.md](docs/ozone_deferred_transfer_runbook.md) |
| Ozone + Spark O3FS | [ozone-lakehouse/README.md](ozone-lakehouse/README.md) · [spark-o3fs/README.md](spark-o3fs/README.md) |
| Silver v2 | [docs/silver_v2_ozone_runbook.md](docs/silver_v2_ozone_runbook.md) |
| Gold v1 | [docs/gold_v1_runbook.md](docs/gold_v1_runbook.md) |
| Deploy production (checklist) | [docs/production_deployment_commands.md](docs/production_deployment_commands.md) |
| Serving (NeonDB) | [airflow/dags/gold_sync/](airflow/dags/gold_sync/) · [docs/NEON_SYNC_JOB_DE_SPEC.md](docs/NEON_SYNC_JOB_DE_SPEC.md) |

## Crawler — chi ti?t k? thu?t (t?ng 1)

M?t invocation x? lý **m?t category c?a m?t ngu?n**. Snapshot dùng runtime
chung; Phúc Anh/laptop có executor incremental riêng (SQLite commit/recovery).
Host lock ch? cho phép 1 job cùng host/user.

| Component | Trách nhi?m |
|---|---|
| `crawlers/<src>/config/categories.py` | Inventory category: enabled, tier, priority, URL/API params |
| `common/runtime.py`, `common/resources.py` | RunContext, host lock, RAM/disk guard, logging |
| `common/queue.py` | SQLite per-attempt: dedup, checkpoint |
| `common/writer.py` | Streaming JSONL (flush/fsync 200 records), `_SUCCESS` marker, manifest |
| `src/pipeline.py` + parser/mapper riêng | Fetch (HTTP/Playwright/API) ? 22-tru?ng chu?n ? emit JSONL |

Schema chu?n 22 tru?ng (contract, d?nh nghia trong `crawlers/common/writer.py`):

```
source, marketplace, category, item_id, brand, sku, product_name,
original_price, discount_percent, price, currency, condition,
stock_quantity, specifications, description, rating, review_count,
is_pre_order, buying_options, image_url, product_url, crawler_at
```

Output batch:

```
data/processed/<source>/ingest_date=YYYY-MM-DD/batch=<batch-id>/
+-- products_<category>.json      # JSONL
+-- _CATALOG_<category>.json      # catalog scope (manifest v2)
+-- _SUCCESS_<category>
data/processed/_manifests/ingest_date=<date>/batch=<id>/manifest.json
```

6 ngu?n Vi?t Nam:
[CellphoneS](crawlers/cellphones/README.md) ·
[FPT Shop](crawlers/fptshop/README.md) ·
[Phong Vu](crawlers/phongvu/README.md) ·
[Hoàng Hà Mobile](crawlers/hoanghamobile/README.md) ·
[Phúc Anh](crawlers/phucanh/README.md) ·
[Thu?n Computer](crawlers/thuancomputer/README.md).

## Tr?ng thái (2026-11)

### Quy t?c ch?n d? li?u dã hoàn t?t

Trong m?t batch crawl, downstream ch? s? d?ng unit có manifest tr?ng thái
`success`, JSONL canonical và marker `_SUCCESS_<category>` h?p l?. Các file
`_inprogress_*`/`_work_*` ch? là artifact tr?ng thái ho?c workspace c?a crawler;
chúng không du?c xem là input hoàn t?t và không c?n xóa.

### Tr?ng thái tri?n khai

- **Production dev (1 máy, on-demand)**: Ozone + Spark O3FS + Airflow trên Lenovo;
  Silver `silver_v2_prod` (174.573 rows) và Gold `gold_v1_prod_20261118_r2`
  (580.925 rows, 9 datasets) dã publish trên O3FS.
- **Serving WebUI/read model**: NeonDB/PostgreSQL; Gold publication có task
  `sync_gold_to_neon` d? d?ng b? transactional theo export c?a snapshot.
- **Serving AI**: các b?ng/vector workflows v?n là ph?m vi riêng; không du?c
  coi Gold publication là b?ng ch?ng r?ng active retrieval dã b?t.

## Ph?m vi production

Pipeline production hi?n g?m crawler, Airflow orchestration, Apache Ozone làm object store, Spark x? lý Silver/Gold trên Iceberg và loader ph?c v? PostgreSQL/NeonDB. Thu m?c dbt/ dã du?c lo?i b? vì không còn thu?c ki?n trúc tri?n khai hi?n t?i.
