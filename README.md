# Lakehouse Pipelines

Monorepo của pipeline lakehouse **đầu-cuối** cho dữ liệu sản phẩm công nghệ
(6 marketplace: 6 Việt Nam):

```
Crawlers → Bronze (local JSONL) → Ozone S3G → Silver v2 (Spark + Iceberg)
        → Gold v1 (Iceberg, 9 datasets) → NeonDB/PostgreSQL (WebUI + AI)
```

Toàn bộ stack (crawler, Ozone, Spark/Iceberg, Airflow, dbt, loader) nằm trong
repo này; chạy **on-demand** bằng Docker Compose riêng cho từng tầng.

## Kiến trúc tổng thể

```mermaid
flowchart TD
    subgraph CRAWL["1. CRAWL — crawlers/ + data/"]
        A1["Airflow: crawler_batch / crawler_orchestration"]
        C1["crawlers/{cellphones,fptshop,phongvu,<br/>hoanghamobile,phucanh,thuancomputer}<br/>(+ common/)<br/>runtime, queue, writer, guard"]
        C1 --> B1["data/processed: JSONL 22-trường<br/>+ manifest v2 + SHA256 + _SUCCESS"]
    end
    subgraph OZONE["2. OBJECT STORE — ozone-lakehouse/"]
        O1["Apache Ozone 2.2.1 (S3G :9878)<br/>bucket s3v: bronze · silver · gold"]
    end
    subgraph TRANSFER["3. TRANSFER — airflow/dags/lakehouse_transfer/"]
        T1["DAG lakehouse_transfer*: planner → publisher<br/>(committed units, manifest v2, _SUCCESS)"]
    end
    subgraph SPARK["4. SILVER & GOLD — spark-o3fs/ + pipelines"]
        S1["silver-pilot/silver/v2: normalize<br/>22-trường, identity history,<br/>quarantine → 1 bảng Iceberg atomic"]
        G1["gold-pilot/gold/v2: pin Silver snapshot<br/>→ 1 bảng Iceberg, 9 datasets<br/>(5 fact + 4 dim)"]
    end
    subgraph SERVE["5. SERVING — NeonDB/PostgreSQL + dbt/"]
        P1["WebUI catalog (9 bảng) · AI:<br/>embeddings (pgvector), recommendations"]
    end
    A1 --> C1
    B1 --> T1 --> O1
    O1 --> S1 --> G1 --> P1
```

Nguyên tắc: mỗi lớp **public đúng 1 bảng Iceberg** kèm writer lock; người đọc
lấy toàn bộ logical datasets từ **1 snapshot pin** (atomic, deterministic,
idempotent khi chạy lại). Chi tiết: [docs/architecture_overview.md](docs/architecture_overview.md).

## Map thư mục

| Thư mục | Tầng | Vai trò |
|---|---|---|
| [crawlers/](crawlers/) | 1 | Crawler 6 nguồn Việt Nam + `common/` dùng chung (runtime, host lock, RAM/disk guard, SQLite queue, streaming JSONL writer, manifest) |
| [data/](data/README.md) | 1 | Storage runtime crawler: `raw/`, `processed/` (JSONL + manifest + `_SUCCESS`), `state/`, `logs/` — **gitignore**, chỉ giữ README |
| [ozone-lakehouse/](ozone-lakehouse/README.md) | 2 | Compose Ozone 2.2.1 (scm·om·datanode·s3g) + `.env.example`; bucket `lakehouse-bronze/silver/gold` |
| [spark-o3fs/](spark-o3fs/README.md) | 4 | Compose Spark 3.5.7 + Iceberg 1.10 + **O3FS overlay** (Hadoop 3.4.3 + client Ozone, jars qua Git LFS) |
| [airflow/](airflow/README.md) | Orchestration | Airflow 3.3.1 + Postgres (Docker): DAG crawler, transfer → Ozone, Silver/Gold trigger, remote_spark (SSH) |
| `airflow/dags/lakehouse_transfer/` | 3 | Library transfer Bronze → Ozone: planner, publisher, manifest, reconciliation, retention, prefix lock |
| [silver-pilot/silver/v2/](silver-pilot/README.md) | 4 — Silver | Silver v2 pipeline (normalize, identity history, atomic Iceberg publication, audit/tests) |
| [gold-pilot/gold/](gold-pilot/README.md) | 4 — Gold | Gold v1 pipeline (pin Silver snapshot, 9 datasets, 1 bảng Iceberg) + tests |
| [TLCN/](TLCN/README.md) | 5 | Loader WebUI + Gold → NeonDB/PostgreSQL (Gold sync transactional, bảo vệ bảng AI) |
| [dbt/](dbt/README.md) | 5 | dbt: `gold_prod` (Spark/Iceberg qua Thrift) + `demo_docs` (DuckDB demo) |
| [docs/](docs/architecture_overview.md) | — | Runbooks theo tầng, schema SQL, deployment checklist, design review |
| `eda/`, `explore_data/`, `_analysis/`, `tasks/` | Phụ trợ | EDA/ground-truth, notebook khám phá, phân tích E2E, kế hoạch (EDA gitignore) |

## Chạy pipeline (PowerShell, on-demand)

```powershell
# 0.Bootstrap (máy mới): mạng + volumes Ozone; build image Spark (git clone tự pull LFS jars)
docker network create lakehouse-network
cd spark-o3fs
docker build -t asus-spark-iceberg:3.5.7-1.10.0 .
docker build -t asus-spark-iceberg-o3fs:3.4.3 -f o3fs.Dockerfile .
Copy-Item ..\ozone-lakehouse\.env.example ..\ozone-lakehouse\.env   # sửa credentials

# 1. Ozone (kho) — giữ chạy khi làm việc với pipeline
cd ..\ozone-lakehouse; docker compose up -d

# 2. Crawler (Bronze) — CLI trực tiếp hoặc Airflow
cd ..\crawlers\phucanh
python -m src.main --category laptop --max-pages 1        # xem README từng nguồn
# Airflow (crawler + transfer): cd ..\airflow; docker compose up -d

# 3. Transfer Bronze → Ozone (DAG lakehouse_transfer_batch / _reconcile trong Airflow)

# 4. Silver v2 (Spark → Iceberg trên O3FS) — manual:
docker exec asus-spark-iceberg-spark-master-o3fs-1 /opt/spark/bin/spark-submit `
    --master local[1] --conf spark.ui.enabled=false `
    --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions `
    /lakehouse/silver-pilot/silver/jobs/silver_v2.py `
    --spark --ozone --ozone-bucket lakehouse-bronze `
    --warehouse o3fs://lakehouse-silver.s3v/silver_v2_prod/warehouse `
    --catalog silver_v2_local --namespace silver_v2_prod_<run> `
    --repo-root /lakehouse --output /run-reports/silver_<run> --write-iceberg
# (hoặc DAG silver_v2_ozone trong Airflow; chi tiết: docs/silver_v2_ozone_runbook.md)

# 5. Gold v1 (Iceberg, bucket riêng) — chi tiết: docs/gold_v1_runbook.md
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

# 6. Serving: sync Gold → NeonDB (WebUI/read model + AI)
# Airflow task: sync_gold_to_neon; DSN is read from gold_sync_neon_dsn
# or GOLD_SYNC_NEON_DSN (never put credentials on the command line).
```

Query ad-hoc production (Silver/Gold, read-only):
[docs/silver_v2_ozone_runbook.md → "Ad-hoc queries"](docs/silver_v2_ozone_runbook.md)
(REPL `silver-pilot/silver/query_prod_sql.py`).

## Cài đặt crawler (Python)

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r crawlers/phucanh/requirements.txt   # từng nguồn
python -m playwright install chromium                          # chỉ nguồn dùng browser
```

Mỗi crawler có `README.md` + `requirements.txt` riêng; chạy module từ thư
mục nguồn (`cd crawlers/<nguồn>`).

## Kiểm thử (host-side, không cần Docker)

```powershell
python -m unittest discover -s silver-pilot/silver/v2/tests   # Silver v2 (core, inputs, ozone_inputs)
python -m unittest discover -s gold-pilot/tests               # Gold v1 (keys, transform, spark contract, loader)
python -m unittest discover -s crawlers/common/tests -v       # crawler runtime
python -m unittest discover -s airflow/tests -v               # DAG/transfer contracts
```

## Runbooks theo tầng

| Tầng | Tài liệu |
|---|---|
| Kiến trúc tổng | [docs/architecture_overview.md](docs/architecture_overview.md) |
| Crawler (CLI, bounded/full, incremental) | [docs/full_catalog_runbook.md](docs/full_catalog_runbook.md) + README từng nguồn |
| Transfer → Ozone | [docs/lakehouse_transfer_runbook.md](docs/lakehouse_transfer_runbook.md) · [ozone_deferred_transfer_runbook.md](docs/ozone_deferred_transfer_runbook.md) |
| Ozone + Spark O3FS | [ozone-lakehouse/README.md](ozone-lakehouse/README.md) · [spark-o3fs/README.md](spark-o3fs/README.md) |
| Silver v2 | [docs/silver_v2_ozone_runbook.md](docs/silver_v2_ozone_runbook.md) |
| Gold v1 | [docs/gold_v1_runbook.md](docs/gold_v1_runbook.md) |
| Deploy production (checklist) | [docs/production_deployment_commands.md](docs/production_deployment_commands.md) |
| Serving (NeonDB) | [airflow/dags/gold_sync/](airflow/dags/gold_sync/) · [docs/NEON_SYNC_JOB_DE_SPEC.md](docs/NEON_SYNC_JOB_DE_SPEC.md) |

## Crawler — chi tiết kỹ thuật (tầng 1)

Một invocation xử lý **một category của một nguồn**. Snapshot dùng runtime
chung; Phúc Anh/laptop có executor incremental riêng (SQLite commit/recovery).
Host lock chỉ cho phép 1 job cùng host/user.

| Component | Trách nhiệm |
|---|---|
| `crawlers/<src>/config/categories.py` | Inventory category: enabled, tier, priority, URL/API params |
| `common/runtime.py`, `common/resources.py` | RunContext, host lock, RAM/disk guard, logging |
| `common/queue.py` | SQLite per-attempt: dedup, checkpoint |
| `common/writer.py` | Streaming JSONL (flush/fsync 200 records), `_SUCCESS` marker, manifest |
| `src/pipeline.py` + parser/mapper riêng | Fetch (HTTP/Playwright/API) → 22-trường chuẩn → emit JSONL |

Schema chuẩn 22 trường (contract, định nghĩa trong `crawlers/common/writer.py`):

```
source, marketplace, category, item_id, brand, sku, product_name,
original_price, discount_percent, price, currency, condition,
stock_quantity, specifications, description, rating, review_count,
is_pre_order, buying_options, image_url, product_url, crawler_at
```

Output batch:

```
data/processed/<source>/ingest_date=YYYY-MM-DD/batch=<batch-id>/
├── products_<category>.json      # JSONL
├── _CATALOG_<category>.json      # catalog scope (manifest v2)
└── _SUCCESS_<category>
data/processed/_manifests/ingest_date=<date>/batch=<id>/manifest.json
```

6 nguồn Việt Nam:
[CellphoneS](crawlers/cellphones/README.md) ·
[FPT Shop](crawlers/fptshop/README.md) ·
[Phong Vũ](crawlers/phongvu/README.md) ·
[Hoàng Hà Mobile](crawlers/hoanghamobile/README.md) ·
[Phúc Anh](crawlers/phucanh/README.md) ·
[Thuận Computer](crawlers/thuancomputer/README.md).

## Trạng thái (2026-11)

### Quy tắc chọn dữ liệu đã hoàn tất

Trong một batch crawl, downstream chỉ sử dụng unit có manifest trạng thái
`success`, JSONL canonical và marker `_SUCCESS_<category>` hợp lệ. Các file
`_inprogress_*`/`_work_*` chỉ là artifact trạng thái hoặc workspace của crawler;
chúng không được xem là input hoàn tất và không cần xóa.

### Trạng thái triển khai

- **Production dev (1 máy, on-demand)**: Ozone + Spark O3FS + Airflow trên Lenovo;
  Silver `silver_v2_prod` (174.573 rows) và Gold `gold_v1_prod_20261118_r2`
  (580.925 rows, 9 datasets) đã publish trên O3FS.
- **Serving WebUI/read model**: NeonDB/PostgreSQL; Gold publication có task
  `sync_gold_to_neon` để đồng bộ transactional theo export của snapshot.
- **Serving AI**: các bảng/vector workflows vẫn là phạm vi riêng; không được
  coi Gold publication là bằng chứng rằng active retrieval đã bật.
