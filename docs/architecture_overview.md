# Tổng quan kiến trúc — Lakehouse Pipeline (đồ án)

Hệ thống thu thập dữ liệu sản phẩm công nghệ từ 6 marketplace Việt Nam
(eBay crawler vẫn có mã trong repo nhưng đã ngừng crawl), chuyển sang
Ozone, chuẩn hóa 2 lớp (Silver → Gold) bằng
Spark + Iceberg, và xuất sang cơ sở dữ liệu phục vụ WebUI + AI
recommendation.

> Tài liệu này là trang đầu cho người đọc mới: sơ đồ tổng thể, vai trò từng
> thư mục, và đường dẫn đến runbook chi tiết. Các file con (`docs/*runbook.md`)
> chứa lệnh vận hành; file này chỉ mô tả kiến trúc.

## 1. Sơ đồ pipeline tổng thể

```mermaid
flowchart TD
    subgraph CRAWL["Tầng 1 — Thu thập (Bronze)"]
        DAG1["Airflow: crawler_batch / crawler_orchestration"]
        CRAWLERS["crawlers/ — 6 nguồn Việt Nam<br/>phucanh, phongvu, fptshop,<br/>hoanghamobile, thuancomputer, cellphones<br/>(ebay: ngừng crawl, giữ mã)"]
        LOCAL["data/ (raw, processed, state)<br/>JSONL + manifest + SHA256<br/>(gitignored — storage runtime)"]
    end

    subgraph OZONE["Tầng 2 — Object store (Ozone)"]
        OZ["ozone-lakehouse/ (compose)<br/>apache/ozone:2.2.1<br/>scm · om · datanode · s3g:9878"]
        B1["lakehouse-bronze<br/>(products.jsonl + manifest + _SUCCESS)"]
        B2["lakehouse-silver<br/>(Silver Iceberg O3FS)"]
        B3["lakehouse-gold<br/>(Gold Iceberg O3FS)"]
    end

    subgraph TRANSFER["Chuyển Bronze → Ozone"]
        LT["airflow/dags/lakehouse_transfer/ — planner, publisher,<br/>manifest_reader, reconciliation, retention,<br/>prefix_lock (committed units)"]
        DAG2["DAG: lakehouse_transfer / _crawler / _reconcile"]
    end

    subgraph SPARK["Tầng 3 — Tính toán (Spark + Iceberg)"]
        SC["spark-o3fs/ (compose)<br/>Spark 3.5.7 + Iceberg 1.10<br/>+ O3FS overlay (Hadoop 3.4.3)"]
        SILVER["silver-pilot/silver/v2 — Silver v2:<br/>22-trường chuẩn, identity history,<br/>quarantine, atomic Iceberg publication<br/>(writer lock S3/O3FS)"]
        GOLD["gold-pilot/gold/v2 — Gold v1:<br/>pin Silver snapshot, 9 datasets<br/>(5 fact + 4 dim), 1 bảng Iceberg<br/>publication_v1"]
    end

    subgraph SERVING["Tầng 4 — Phục vụ (Serving DB)"]
        PG["Postgres/Supabase<br/>catalog WebUI (9 bảng) + AI<br/>(embeddings vector(1536),<br/>recommendations, webui_events)"]
        DBT["dbt/gold_prod — profile Spark/Iceberg<br/>qua Thrift (HiveServer2)"]
    end

    DAG1 --> CRAWLERS --> LOCAL
    DAG2 --> LT
    LOCAL --> LT --> B1
    B1 --> SILVER --> B2
    B2 --> GOLD --> B3
    B2 --> DBT
    B3 --> PG
```

Nguyên tắc xuyên suốt:

- **Atomic publication**: mỗi lớp (Silver/Gold) publish đúng **1 bảng
  Iceberg** (thay vì nhiều bảng rời) kèm writer lock; người dùng đọc 7/9
  logical dataset từ **1 snapshot pin** → không bao giờ đọc trạng thái nửa
  vời.
- **Determinism**: Gold replan toàn bộ từ 1 Silver snapshot pin → chạy lại
  cùng input là idempotent (`IDEMPOTENT_RECONCILED_NO_WRITE`).
- **Preservation**: raw specifications và raw values luôn được giữ nguyên
  (hash kiểm chứng), chỉ thêm mapping — không bao giờ "nâng cấp" claim
  tương thích bằng dictionary.
- **Tách tầng lưu trữ/tính toán/phục vụ**: Ozone (kho), Spark (tính),
  Postgres (query nhanh + vector) — mỗi tầng độc lập, đồng bộ 1 chiều.

## 2. Vai trò từng thư mục (map nguồn code)

| Thư mục | Tầng | Chức năng chính |
|---|---|---|
| [`crawlers/`](../crawlers/) | 1 — Bronze | Crawler 6 marketplace Việt Nam (+ `crawlers/ebay/` — ngừng crawl, giữ mã): `common/` (runtime, host lock, guard, SQLite queue, streaming JSONL writer, dedup), mỗi nguồn một thư mục (`main.py`, `config/`, `src/` + README riêng). |
| [`data/`](../data/) | 1 — Bronze | Storage runtime crawler: `raw/` (HTML/JSON gốc), `processed/` (JSONL + manifest + `_SUCCESS`), `state/` (SQLite queue), `logs/`. **Gitignore** — chỉ giữ `README.md` mô tả layout. |
| [`airflow/`](../airflow/) | Orchestration | `compose.yaml` (Airflow + Postgres Docker), `dags/`, `tests/`, `secrets/` (SSH key cho remote_spark), `docs/`. |
| `airflow/dags/lakehouse_transfer/` | 1 → Ozone | Library chuyển Bronze → Ozone S3G: `planner` (chọn unit), `publisher` (ghi + manifest schema v2 + `_SUCCESS`), `manifest_reader`, `reconciliation`, `retention`, `prefix_lock`, `dispatch_store`, readiness gate (cửa sổ giờ). |
| `airflow/dags/*.py` | Orchestration | DAGs: `crawler_batch`/`crawler_orchestration`, `lakehouse_transfer*` (4 DAG), `silver_v2_ozone(+_job)` + `remote_spark` (SSH trigger Spark), `gold_v1(+_job)`, `phucanh_observation_pilot`. |
| [`ozone-lakehouse/`](../ozone-lakehouse/) | Ozone | Compose Ozone 2.2.1 (4 container, single-datanode, replication 1) + `.env.example` (credentials S3G). Bucket: `lakehouse-bronze/silver/gold`. |
| [`spark-o3fs/`](../spark-o3fs/) | Ozone + 3 | Compose Spark 3.5.7/Iceberg 1.10 (master + worker) + **O3FS overlay** (`o3fs.Dockerfile`, `ozone_full/` = client Ozone 2.2.1, Git LFS): master thứ 3 (`spark-master-o3fs`) có O3FS classpath để đọc/ghi `o3fs://<bucket>.s3v`. |
| [`silver-pilot/silver/v2/`](../silver-pilot/silver/v2/) | 3 — Silver | Pipeline Silver v2: `core` (strict JSON, 22-trường, hash), `inputs`/`ozone_inputs` (discover committed units, staging), `spark_pipeline` (Spark: normalize + verify + atomic store), `history` (identity event), `publication` (Iceberg + S3/O3FS writer lock), `audit`, `spark_schema`, `config/` (taxonomy + dictionary v2), `tests/`. CLI: `jobs/silver_v2.py`. |
| [`gold-pilot/gold/`](../gold-pilot/gold/) | 3 — Gold | Pipeline Gold v1: `v2/gold_spark` (pin Silver `refs/main`, transform per-listing trên executor, publish 1 bảng + lock), `gold_transform` (9 datasets), `gold_keys` (SHA-256 natural keys), `jobs/gold_v1.py` (CLI + preflight). Tests: `gold-pilot/tests/`. |
| [`gold-pilot/gold_supabase/`](../gold-pilot/gold_supabase/), [`TLCN/`](../TLCN/) | 4 — Serving | Loader catalog WebUI → Postgres/Supabase: `load_gold_to_supabase.py` (allowlist 9 bảng, TRUNCATE RESTRICT child→parent, **bảo vệ 3 bảng AI**), `gold_supabase/load_gold_stage.py`, `silver_to_supabase.py`. |
| [`dbt/`](../dbt/) | 4 — Serving | `gold_prod` (dbt profile Spark/Iceberg qua Thrift: `stg_gold_publication` → `mart_product_catalog_current`), `demo_docs` (DuckDB demo), `docker-compose.yml` (dbt container). |
| [`docs/`](../docs/) | Tài liệu | Runbooks + design review + schema SQL (bảng dưới). |
| [`eda/`](../eda/), [`_analysis/`](../_analysis/), [`explore_data/`](../explore_data/), [`tasks/`](../tasks/) | Phụ trợ | EDA (ground truth, semantic validation fixtures — `eda/*` gitignore), phân tích E2E, notebook khám phá, kế hoạch đồ án. |
| [`graphify-out/`](../graphify-out/) | Phụ trợ | Knowledge-graph cache (gitignore). |
| `silver_dev/`, `.worktrees/` | Lab | Lab cluster + agent worktrees (gitignore). |

## 3. Tài liệu đi kèm (runbook theo tầng)

| Tài liệu | Nội dung |
|---|---|
| [docs/lakehouse_transfer_runbook.md](lakehouse_transfer_runbook.md) | Transfer Bronze → Ozone: unit, manifest v2, readiness window, reconciliation, retention |
| [docs/ozone_deferred_transfer_runbook.md](ozone_deferred_transfer_runbook.md) | Chạy transfer chậm/hoãn theo cửa sổ |
| [docs/silver_v2_ozone_runbook.md](silver_v2_ozone_runbook.md) | Silver trên Ozone: DAG trigger, spark-submit tay, preflight, namespace rules, **query ad-hoc O3FS** (REPL `query_prod_sql.py`) |
| [docs/gold_v1_runbook.md](gold_v1_runbook.md) | Gold: pin snapshot, publish, Thrift/dbt, Supabase load |
| [docs/production_deployment_commands.md](production_deployment_commands.md) | Checklist triển khai 2 máy (Ozone + Spark + Airflow + dbt) |
| [docs/supabase_webui_schema.sql](supabase_webui_schema.sql) | Schema DB phục vụ WebUI + AI (9 catalog + embeddings/recommendations/webui_events) |
| [docs/supabase_gold_v1_migration.sql](supabase_gold_v1_migration.sql) | Migration chuyển DB WebUI sang SHA-256 keys |
| [docs/full_catalog_runbook.md](full_catalog_runbook.md) | Chạy full catalog end-to-end |

## 4. Chạy hệ thống (tóm tắt lệnh)

Cứ theo thứ tự tầng; mỗi stack chạy **on-demand** bằng compose riêng:

```powershell
# 1. Ozone (kho) — bootstrap 1 lần: network + volumes, rồi:
cd ozone-lakehouse; docker compose up -d

# 2. Spark (tính) — build image (LFS tự pull jars O3FS khi clone), rồi:
cd spark-o3fs; docker compose up -d

# 3. Crawler (Bronze) — qua Airflow hoặc CLI trực tiếp:
python -m crawlers.<nguồn> --list-categories; python -m crawlers.<nguồn> --category laptops --batch-id ...

# 4. Transfer Bronze → Ozone: DAG lakehouse_transfer (Airflow) — hoặc spark-submit Silver:
docker exec asus-spark-iceberg-spark-master-o3fs-1 /opt/spark/bin/spark-submit ... (xem runbook)

# 5. Silver / Gold publish: DAG silver_v2_ozone, gold_v1 (xem runbook tương ứng)

# 6. Serving: load Gold → Postgres/Supabase (TLCN/load_gold_to_supabase.py)
```

Chi tiết từng bước: các runbook mục 3.

## 5. Trạng thái triển khai (2026-11-21)

- **Ozone**: production dev trên Lenovo, 3 bucket đã provision (bronze/silver/gold).
- **Silver v2**: publication production `silver_v2_prod` trên O3FS
  (`lakehouse-silver.s3v`), 174.573 rows, verified.
- **Gold v1**: publication `gold_v1_prod_20261118_r2` trên O3FS
  (`lakehouse-gold.s3v` — đã tách khỏi bucket silver ngày 2026-11-21),
  580.925 rows, 9 datasets.
- **Serving WebUI**: Supabase (free tier) đang 103% quota — cần right-size.
- **Serving AI**: kế hoạch Postgres + pgvector local (bảng `product_embeddings`
  1536-dim), chưa triển khai (sync job incremental theo Gold snapshot — thiết kế
  đã có, chờ code).
