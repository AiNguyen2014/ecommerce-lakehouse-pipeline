# Chương 2: Xây Dựng Kiến Trúc Data Lakehouse Sử Dụng Medallion Architecture

---

## 2.1. Tổng Quan Kiến Trúc Hệ Thống Và Mô Hình Data Lakehouse

### 2.1.1. Lý Do Lựa Chọn Kiến Trúc Data Lakehouse

Trước khi đưa ra quyết định kiến trúc, nhóm đã khảo sát ba mô hình phổ biến: **Data Warehouse** truyền thống, **Data Lake** nguyên mẫu, và **Data Lakehouse** - mô hình lai kết hợp ưu điểm của cả hai.

Với bài toán thu thập dữ liệu từ **6 marketplace Việt Nam** (CellphoneS, FPT Shop, Phong Vũ, Hoàng Hà Mobile, Phúc Anh, Thuận Computer), nhu cầu của hệ thống đặt ra ba thách thức cốt lõi mà Data Warehouse hoặc Data Lake đơn lẻ khó giải quyết đồng thời:

| Thách thức | Data Warehouse | Data Lake | Data Lakehouse (Đã chọn) |
|------------|----------------|-----------|--------------------------|
| **Schema-on-read cho dữ liệu thô** | ❌ Cứng nhắc, ETL tốn kém | ✅ Linh hoạt | ✅ Giữ nguyên thô tại Bronze |
| **ACID & Time-travel cho analytics** | ✅ Hỗ trợ tốt | ❌ Thiếu (Parquet/ORC) | ✅ Iceberg/Delta Lake |
| **Hỗ trợ cả BI & ML/AI** | ❌ ML phụ thuộc extract | ✅ Raw data available | ✅ Một kho dữ liệu, nhiều workload |
| **Chi phí lưu trữ** | Cao (SSD/Columnar DB) | Thấp (Object Storage) | Thấp (Object Storage + Open Table Format) |
| **Data Governance** | Mạnh | Yếu | Mạnh (schema enforcement, lineage) |

**Quyết định chọn Lakehouse** xuất phát từ thực tế: dữ liệu crawl về rất đa dạng về cấu trúc (HTML, JSON API, JavaScript-rendered), cần lưu nguyên bản để có thể replay/debug (schema-on-read), nhưng tầng phân tích và phục vụ AI lại đòi hỏi tính nhất quán, ACID, và khả năng truy vấn hiệu năng cao (schema-on-write). **Apache Iceberg trên Apache Ozone (S3G)** trở thành lựa chọn tự nhiên vì:
- **Open Table Format**: Iceberg cung cấp ACID, schema evolution, partition evolution, time-travel mà không gắn vendor.
- **Object Storage tách biệt Compute**: Ozone S3G (port 9878) cho phép scale storage độc lập với Spark cluster.
- **Hỗ trợ O3FS**: Spark đọc/ghi Iceberg trực tiếp trên Ozone qua protocol `o3fs://` mà không cần trung gian S3A.

### 2.1.2. Kiến Trúc Tổng Thể Luồng Dữ Liệu

Hệ thống triển khai **Medallion Architecture** 5 tầng, chạy **on-demand** bằng Docker Compose trên một máy chủ Lenovo (single-host production):

```
┌─────────────┐    ┌──────────────────┐    ┌─────────────────┐    ┌────────────────────┐    ┌─────────────────┐
│  1. CRAWL   │───→│  2. BRONZE       │───→│  3. TRANSFER    │───→│  4. SILVER / GOLD  │───→│  5. SERVING     │
│  (6 Sources)│    │  (Local JSONL +  │    │  (Airflow DAG   │    │  (Spark + Iceberg) │    │  (NeonDB + AI)  │
│             │    │   Manifest v2)   │    │   → Ozone S3G)  │    │                    │    │                 │
└─────────────┘    └──────────────────┘    └─────────────────┘    └────────────────────┘    └─────────────────┘
     │                    │                     │                       │                       │
     ▼                    ▼                     ▼                       ▼                       ▼
- CellphoneS        - 22-field         - lakehouse-           - Silver v2:          - catalog_product
- FPT Shop          - contract         bronze               normalize, identity   - catalog_offer
- Phong Vũ          - _SUCCESS         - lakehouse-         history, atomic       - catalog_attribute
- Hoàng Hà Mobile   - manifest v2      silver               publication           - pgvector (RAG)
- Phúc Anh          - SHA256           - lakehouse-         - Gold v1: 9 datasets - WebUI
- Thuận Computer                  gold                 1 atomic Iceberg table
```

**Đặc điểm vận hành:**
- **Không có scheduler liên tục**: Mọi DAG Airflow đều `schedule=None`, chạy thủ công hoặc trigger bởi upstream.
- **Tách biệt compute/storage**: Airflow (orchestration), Spark (transform), Ozone (storage) chạy trên các container riêng, chung network `lakehouse-network`.
- **Dữ liệu production thực tế**: Silver `silver_v2_prod` (174.573 rows), Gold `gold_v1_prod_20261118_r2` (580.925 rows, 9 datasets).

### 2.1.3. Cơ Sở Lý Thuyết Về Medallion Architecture

**Medallion Architecture** (còn gọi là Multi-hop Architecture) tổ chức dữ liệu qua các tầng tăng dần về độ tinh chế:

| Tầng | Mục đích | Đặc điểm kỹ thuật |
|------|----------|-------------------|
| **Bronze** | "Landing zone" - lưu trữ nguyên bản dữ liệu thô | Immutable, append-only, schema-on-read, full fidelity |
| **Silver** | "Cleansed & Conformed" - chuẩn hóa, gom nhóm, chất lượng | Schema-on-write, deduplication, business rules, slowly changing dimensions |
| **Gold** | "Business-ready" - mô hình dimensional cho BI/ML | Star schema / One Big Table, aggregated, curated, dientang phục vụ |

Trong hệ thống này, Medallion không chỉ là quy ước đặt tên thư mục; nó được **thi hành bằng công nghệ**:
- **Bronze → Silver**: Transfer DAG kiểm tra `_SUCCESS` + `transfer_manifest.json` (schema v2) trước khi Spark đọc.
- **Silver → Gold**: Gold job **pin snapshot** `refs/main` của bảng Iceberg `publication_v2`, đọc as-of, transform deterministic, publish atomic vào 1 bảng Iceberg riêng (`publication_v1`).
- **Writer Lock**: Cả Silver và Gold đều dùng **S3/O3FS conditional put** (`IfNoneMatch='*'`) để serialize publisher, tránh race condition khi commit Iceberg trên object storage.

---

## 2.2. Thiết Kế Hạ Tầng Lưu Trữ Và Định Dạng Dữ Liệu Mở

### 2.2.1. Tổ Chức Lưu Trữ Phân Tầng Trên Object Storage

Apache Ozone 2.2.1 được triển khai qua Docker Compose (`ozone-lakehouse/docker-compose.yml`) với 4 service: SCM, OM, DataNode, **S3G Gateway (port 9878)**. Cấu hình single datanode, replication factor 1 (phù hợp dev/production single-host).

**4 bucket được provision sẵn trên volume `s3v`:**

| Bucket | Vai trò | URI | Nội dung điển hình |
|--------|---------|-----|-------------------|
| `lakehouse-bronze` | Landing zone | `s3v://lakehouse-bronze/` | `source=*/ingest_date=*/batch_id=*/category=*/products.jsonl + _SUCCESS + transfer_manifest.json` |
| `lakehouse-silver` | Silver warehouse | `o3fs://lakehouse-silver.s3v/silver_v2_prod/warehouse` | Bảng Iceberg `silver_v2_local.silver_v2_prod_*.publication_v2` |
| `lakehouse-gold` | Gold warehouse | `o3fs://lakehouse-gold.s3v/gold_v1_prod_*/warehouse` | Bảng Iceberg `gold_v1_local.gold_v1_prod_*.publication_v1` |
| `lakehouse-bronze-acceptance-qualityfix-20261208` | Acceptance test | `s3v://lakehouse-bronze-acceptance-qualityfix-20261208/` | 6 units chất lượng cao để test E2E không đụng production |

**Cấu trúc prefix trong Bronze bucket (tuân thủ Hive-style partitioning):**

```
lakehouse-bronze/
└── source=phucanh/
    └── ingest_date=2026-11-27/
        └── batch_id=20261127T020000Z/
            └── category=laptop/
                ├── products.jsonl           # JSONL 22-field contract
                ├── transfer_manifest.json   # Manifest v2 (schema_version=2)
                └── _SUCCESS                 # Zero-byte marker = committed
```

**Tại sao tổ chức như vậy?**
- **Partition pruning**: Spark/Iceberg tự động cắt partition theo `source`, `ingest_date`, `batch_id`, `category`.
- **Idempotency**: `_SUCCESS` marker + manifest v2 (chứa SHA256, crawler_run_id, completed_at) cho phép Silver **bỏ qua** unit đã committed, **republish** unit mất marker.
- **Cô lập acceptance**: Bucket acceptance dùng connection `ozone_s3_acceptance` riêng, namespace `silver_v2_acceptance_*`, warehouse `o3fs://lakehouse-silver-acceptance.s3v/...` tách hẳn production.

### 2.2.2. Ứng Dụng Open Table Format (Apache Iceberg)

**Lựa chọn Iceberg 1.10** thay vì Delta Lake hay Hudi dựa trên:
- **Vendor-neutral**: Không bị khóa vào Databricks/Confluent.
- **Hidden partitioning**: Partition value tự động suy ra từ dữ liệu (không cần cột partition vật lý), hỗ trợ partition evolution (đổi granularity ngày → giờ không rewrite data).
- **Time-travel & Snapshot isolation**: `SELECT * FROM table FOR VERSION AS OF <snapshot_id>` hoặc `TIMESTAMP AS OF` — Gold dùng chính cơ chế này để pin Silver snapshot.
- **Merge-on-read (MoR) + Row-level deletes**: Phù hợp upsert CDC từ Silver observation history.

**Cấu hình Spark - O3FS Overlay** (`spark-o3fs/`):
- Spark 3.5.7 + Hadoop 3.4.3 + Ozone client jars (qua Git LFS).
- Protocol `o3fs://` cho phép Iceberg HadoopCatalog ghi metadata thẳng lên Ozone S3G, tránh rename inconsistency của S3A committer.
- Container Spark master: `asus-spark-iceberg-spark-master-o3fs-1` (hardcoded trong DAG để fail-closed nếu container sai).

**Ví dụ URI thực tế:**
```python
# Silver warehouse (production)
'o3fs://lakehouse-silver.s3v/silver_v2_prod/warehouse'

# Gold warehouse (production run r2)
'o3fs://lakehouse-gold.s3v/gold_v1_prod_20261118_r2/warehouse'
```

---

## 2.3. Thiết Kế Chi Tiết Các Tầng Dữ Liệu Trong Medallion Architecture

### 2.3.1. Tầng Bronze (Raw Data Layer)

**Đầu vào:** 6 crawler chạy độc lập, mỗi invocation xử lý **một category của một nguồn**.

**Đầu ra:** File JSONL 22 trường + Manifest v2 + `_SUCCESS` marker tại `data/processed/<source>/ingest_date=.../batch=.../`.

#### 22-Field Contract (`crawlers/common/writer.py`)

| Nhóm | Trường | Kiểu | Ghi chú |
|------|--------|------|---------|
| **Identity** | `source`, `marketplace`, `category`, `item_id`, `sku` | string | Khóa nghiệp vụ; `source` ∈ {cellphones, fptshop, phongvu, hoanghamobile, phucanh, thuancomputer} |
| **Product** | `brand`, `product_name`, `condition` | string | `condition` ∈ {New, Used, Refurbished} |
| **Pricing** | `original_price`, `discount_percent`, `price`, `currency` | decimal/string | `currency` = 'VND'; `discount_percent` có thể chuỗi "10%" → parse sang Decimal |
| **Inventory** | `stock_quantity` | integer | Nullable |
| **Specs** | `specifications`, `description` | JSON object / string | `specifications` free-form từ nhà bán; `description` raw HTML |
| **Signals** | `rating`, `review_count`, `is_pre_order`, `buying_options` | decimal/int/bool/array | `rating_scale_status=UNVERIFIED` ở Silver |
| **Media** | `image_url`, `product_url` | string | `product_url` dùng cho identity & RAG crawl |
| **Audit** | `crawler_at` | ISO 8601 UTC | Timestamp crawl |

**Cơ chế ghi an toàn (StreamingWriter):**
- Flush/fsync mỗi **200 records** → giảm rủi ro mất dữ liệu khi crash.
- Ghi file tạm → `rename` atomic khi finalize.
- `_SUCCESS_<category>` marker chỉ xuất hiện khi **toàn bộ batch** valid (schema, min_records, dedup).

**Manifest v2 (`_CATALOG_<category>.json`):**
```json
{
  "source": "phucanh",
  "category": "laptop",
  "batch_id": "20261127T020000Z",
  "records": 5,
  "pages": 1,
  "termination": "api_declared_total",
  "coverage_complete": true,
  "schema_version": 2
}
```
Manifest đóng vai trò **contract giữa Crawler và Transfer** — Silver chỉ đọc unit có manifest schema v2 hợp lệ.

**Đặc thù nguồn Phúc Anh:** Hỗ trợ **incremental crawl** với SQLite checkpoint (`crawlers/phucanh/src/pipeline.py`), commit/recovery theo `item_id`, cho phép resume mà không duplicate.

### 2.3.2. Tầng Silver (Cleansed & Conformed Data Layer)

Silver v2 (`silver-pilot/silver/v2/`) là **tim mạch biến đổi** — nhận Bronze JSONL từ Ozone, xuất **1 bảng Iceberg atomic** (`publication_v2`) chứa 7 dataset logic.

#### 2.3.2.1. Chuẩn Hóa & Validate (Core Pipeline)

| Bước | Xử lý | Fail-closed rule |
|------|-------|------------------|
| **Strict JSON** | `strict_json()` từ chối NaN, duplicate key, non-finite | Raise `ValueError` |
| **22-field contract** | Kiểm tra `set(raw) == set(FIELDS)` | `schema:22_field_mismatch` |
| **Core fields** | `source`, `marketplace`, `product_name` không null | `core_fields:missing` |
| **Numeric precision** | `fixed_decimal(precision=20, scale=4)` cho price; `discount_percent ≤ 100` | `price:scale_no_rounding`, `discount_percent:out_of_range` |
| **Timestamp** | Parse ISO 8601, bắt buộc timezone-aware, chuẩn hoá UTC | `crawler_at:invalid_or_naive` |
| **Description** | `clean_description()`: strip HTML, giữ xuống dòng `\n` | Không làm mất evidence |

#### 2.3.2.2. Taxonomy & Attribute Dictionary (Config-driven)

File cấu hình `silver-pilot/silver/v2/config/silver_v2.json` (version 2.0.0) định nghĩa **toàn bộ ngữ nghĩa nghiệp vụ**:

| Thành phần | Số lượng | Mô tả |
|------------|----------|-------|
| **Main categories** | 9 | `computers`, `computer_components`, `displays`, `office_equipment`, `mobile_devices`, `networking`, `storage`, `peripherals`, `software_services` |
| **Subcategories** | 43 | `laptops`, `desktop_pcs`, `cpus`, `graphics_cards`, `monitors`, `smartphones`, `tablets`, `solid_state_drives`, ... |
| **Classification rules** | 43 | Mỗi subcategory có `product_name_any` (keyword) + `independent_spec_key_candidates` (spec keys độc lập) |
| **Attributes dictionary** | 30 attributes | Mỗi attribute: `data_type`, `canonical_unit`, `applicable_subcategories`, `normalization_rule`, `source_mapping_policy` |
| **Legacy attribute IDs** | 54 | Alias tương thích ngược từ v1 |
| **Mappings (source → canonical)** | 67 | Chỉ `status=APPROVED`, `approval_scope=CONDITIONAL_GUARDED_VALUES_ON_PROFILED_SNAPSHOT` |
| **Atomic bindings v2** | Nhiều | Parser ngữ pháp đầy đủ cho `installed_memory`, `storage_device`, `resolution`, `cpu_claim`, ... |

**Ví dụ mapping spec → attribute chuẩn:**
```json
{
  "source": "phucanh",
  "source_category": "laptop",
  "canonical_attribute_id": "memory.installed_capacity_gb",
  "raw_specification_path": "/specifications/RAM",
  "review_guard": {
    "match_mode": "FULLMATCH",
    "pattern": "^(?P<number>[0-9]+(?:\\.[0-9]+)?)\\s*GB$",
    "operation": "exact_decimal",
    "unit": "GB",
    "requires_verified_local_evidence": true
  }
}
```
→ Chỉ extract khi regex **fullmatch**, đơn vị khớp, có evidence local verified.

#### 2.3.2.3. Identity Resolution & History

Mỗi observation sinh ra **listing_id** ổn định dựa trên policy đã verified:

```python
# core.py - identity()
methods = ['item_id', 'product_url', 'sku']
# policy: {'source': 'phucanh', 'marketplace': 'VN', 'methods': ['item_id'], 'evidence': 'independent-id-contract', 'status': 'VERIFIED'}
```
| Trạng thái | Ý nghĩa |
|------------|---------|
| `VERIFIED` | Khớp policy, method trong `['item_id','product_url','sku']` |
| `REVIEW` | Chưa có policy hoặc identifier không khớp → cần review thủ công |
| `CONFLICT` | Nhiều policy khớp hoặc evidence mâu thuẫn |

**History events** (`history.py`): `VERIFIED`, `MULTIPLE_FIELDS_CHANGED`, `ENCODER_UNKNOWN`, `PRICE_CHANGED`, `SPECS_CHANGED`... Mỗi event gắn `observation_id`, `previous_observation_id`, `duplicate_of` → xây dựng **SCD Type 2** tự nhiên trên Iceberg.

#### 2.3.2.4. Atomic Publication (1 Bảng Iceberg)

**Spark pipeline** (`spark_pipeline.py`) materialize plan → **writer lock** → **MERGE INTO** Iceberg table:

```python
# publication.py - publish()
with writer_lock(warehouse, s3_client, lock_key, lock_bucket):
    # 1. Validate owned table (policy_hash, schema, version)
    # 2. Pin snapshot: snapshot_id = refs/main
    # 3. MERGE: UPDATE khi payload_hash khác, INSERT khi mới
    # 4. Reconcile: actual_hash == expected_hash ∀ keys
```

**Bảng `publication_v2` schema (STORE):**
| Cột | Kiểu | Ý nghĩa |
|-----|------|---------|
| `record_type` | string | `OBSERVATION` / `LEDGER` / `QUALITY` |
| `record_key` | string | PK: `observation_id` / `listing_id` / `quality_rule` |
| `policy_hash` | string | SHA256 của config version + code fingerprint |
| `payload_json` | string | JSON serialized full record |
| `payload_hash` | string | SHA256(payload_json) — dùng cho reconciliation |
| `product` | struct | 22-field normalized + specifications.envelope |
| `identity_status` | string | `VERIFIED` / `REVIEW` / `CONFLICT` / `NOT_APPLICABLE` |
| `event_type` | string | History event type |
| `observation_id` | string | ID duy nhất observation |
| `listing_id` | string | ID ổn định theo identity policy |
| `valid` | boolean | True = observation qua DQ gates |
| `is_current` | boolean | True = observation mới nhất của listing |

**7 Dataset logic đọc từ 1 bảng (qua `dataset_frames()`):**
1. `current_products` — sản phẩm hiện hành, VERIFIED, is_current
2. `observation_history` — toàn bộ lịch sử valid
3. `normalized_product_attributes` — attributes đã map (explode)
4. `unmapped_specifications` — raw specs chưa map (provenance)
5. `quarantine` — NOT valid hoặc CONFLICT
6. `quality_reports` — DQ metrics
7. `processing_ledger` — audit trail

**Idempotency:** Cùng Silver snapshot + config → chạy lại trả về `IDEMPOTENT_RECONCILED_NO_WRITE` (không ghi thêm dữ liệu).

### 2.3.3. Tầng Gold (Curated & Business-Level Data Layer)

Gold v1 (`gold-pilot/gold/v2/`) đọc **chính xác 1 Silver snapshot** (pin `refs/main`), transform per-listing trên executor, publish **1 bảng Iceberg atomic** (`publication_v1`) chứa **9 datasets**.

#### 2.3.3.1. Chiến Lược: Pin Silver Snapshot → GroupByKey trên Executor

```python
# gold_spark.py
silver = spark.read.option('snapshot-id', snapshot_id).table(silver_table)
observations = silver.where("record_type='OBSERVATION' AND valid AND identity_status='VERIFIED'")
# groupByKey listing_id → mapPartitions(listing_results) → merge_listing_results
```

**Ưu điểm:**
- **Không collect to driver**: 100k+ observations aggregate per partition.
- **Deterministic**: Cùng Silver snapshot + config → cùng Gold output (SHA256 row keys).
- **Provenance**: Mỗi row Gold mang `source_snapshot_id`, `source_policy_hash`, `observation_id`.

#### 2.3.3.2. 9 Datasets (5 Fact + 4 Dim)

| Dataset | Row Key (SHA256) | Grain | Số lượng production (r2) |
|---------|------------------|-------|-------------------------|
| `dim_date` | `date_key` | Ngày | ~1,000 |
| `dim_category` | `category_key` | Category code | 9 main + observed |
| `dim_retailer` | `retailer_key` | Source + marketplace | 6 |
| `dim_product_group` | `product_group_key` | Brand + model + category (PROVISIONAL) | ~26k |
| `dim_product` | `product_key` | Listing_id + valid_from + first_obs_id | 26,299 |
| `product_listing` | `listing_key` | Listing_id | 97,821 |
| `fact_product_listing` | `listing_observation_key` | Listing + day + observation | 97,821 |
| `fact_product_specification` | `product_spec_key` | Product + attribute + spec_name + value_hash | 307,868 |
| `fact_product_rating` | `rating_key` | Listing + day + retailer + observation | 97,821 |

**Tổng cộng: 580,925 rows** (Gold production r2, 2026-11-18).

#### 2.3.3.3. Thiết Kế Row Key & Payload

Mọi row Gold dùng **SHA256 nghiệp vụ** (không phải surrogate key DB):

```python
# gold_keys.py
def key_spec(product_key, attribute_id, spec_name, value_hash):
    return hashlib.sha256(f"spec|{product_key}|{attribute_id}|{spec_name}|{value_hash}".encode()).hexdigest()
```

**Payload JSON** chứa: dữ liệu business + provenance (Silver snapshot_id, policy_hash, observation_id) → **full lineage** từ Gold về Bronze.

#### 2.3.3.4. Xử Lý Chất Lượng Tại Gold (Fail-Closed)

| Quy tắc | Xử lý |
|---------|-------|
| **Rating** | Giữ nguyên giá trị nguồn, `rating_scale_status=UNVERIFIED`, **không rescale** |
| **Price** | `price_status ∈ {OK, ZERO, MISSING, INVALID}`, không infer missing |
| **Spec parsing** | `GoldSpecParser` fail-closed: ambiguous/unparseable → ghi `value_status`, không đoán |
| **Duplicate observation_id** | Raise `gold:duplicate_observation_id` |
| **Multiple current per listing** | Raise `gold:multiple_current_observations_for_listing` |

#### 2.3.3.5. Atomic Publication & Reconciliation

Tương tự Silver: **writer lock trên bucket `lakehouse-gold`** → MERGE INTO `publication_v1` → reconcile payload_hash.

**Preflight gates (`gold_v1.py`):**
- `--write-iceberg` bắt buộc (Gold là publish boundary).
- Gold warehouse **phải tách biệt** Silver warehouse (khác bucket hoặc khác path).
- Output directory phải fresh (không ghi đè).

---

## 2.4. Cơ Chế Tự Động Hóa Và Kiểm Soát Chất Lượng Dữ Liệu (Data Quality & Orchestration)

### 2.4.1. Airflow Orchestration (DAGs)

Airflow 3.3.1 chạy trong Docker (`airflow/compose.yaml`), scheduler + API + Triggerer trên network `lakehouse-network`. **Tất cả DAG `schedule=None`** — chạy on-demand.

| DAG | Trách nhiệm | Đặc điểm |
|-----|-------------|----------|
| `crawler_batch` / `crawler_orchestration` | Trigger 6 crawlers, quản lý batch_id, host lock, resource guard | `max_active_runs=1`, bounded pilot (max_pages=1, max_products=5) |
| `lakehouse_transfer_batch` | Planner → Publisher → Reconcile → Retention | Chỉ transfer unit có `_SUCCESS` + manifest v2 |
| `silver_v2_ozone` | Verify Ozone committed → Spark submit Silver v2 | `profile ∈ {production, acceptance_qualityfix}` |
| `gold_v1` | Verify params → Spark submit Gold v1 → Optional Neon sync | `sync_neon` param, `write_iceberg=true` bắt buộc |
| `crawler_orchestration` | Master DAG điều phối full crawl + transfer | Units = list (source, category) |

**Local Docker Spark Execution** (thay thế SSH legacy):
- `airflow/dags/local_spark.py`: `run_spark_submit(argv)` POST đến `http://spark-submit-service:8082/submit` với `X-Spark-Submit-Token`.
- Container target: `asus-spark-iceberg-spark-master-o3fs-1` (hardcoded, fail-closed nếu khác).
- Credentials masking: `-e AWS_SECRET_ACCESS_KEY=***` trong log.

### 2.4.2. Transfer Layer: Planner → Publisher → Reconcile

**Planner** (`planner.py`): Quét `data/processed` tìm unit có `_SUCCESS` → build plan (remote_prefix, local_path, SHA256, crawler metadata).

**Publisher** (`publisher.py`): Mỗi unit độc lập:
1. Kiểm tra remote `_SUCCESS` + `transfer_manifest.json` (schema v2) — **remote-authoritative**.
2. Nếu đã committed & manifest khớp → **SKIP** (idempotent).
3. Upload `products.jsonl` (multipart 8MiB, path-style addressing).
4. Verify `ContentLength` + `Metadata.sha256`.
5. Ghi `transfer_manifest.json` (schema v2, chứa crawler_run_id, completed_at).
6. Ghi `_SUCCESS` (zero-byte) — **final commit marker**.

**Reconcile** (`reconciliation.py`): So sánh local ledger vs remote truth, phát hiện missing marker / manifest mismatch.

**Retention** (`retention.py`): Xóa local raw/processed sau `raw_days=7` / `processed_days=14`; giữ state DB.

### 2.4.3. Data Quality Gates (Multi-Layer)

| Tầng | Gate | Công cụ | Fail Action |
|------|------|---------|-------------|
| **Crawler** | Schema 22-field, min_records, dedup item_id | `crawlers/common/writer.py` + `validate_output()` | Batch fail, không tạo `_SUCCESS` |
| **Transfer** | `_SUCCESS` + manifest v2 + SHA256 match | `publisher.verify_commit()` | Unit không transfer, retry sau |
| **Silver Input** | Ozone unit committed (`_SUCCESS` + manifest v2) | `silver_v2_ozone_job.ozone_unit_committed()` | DAG fail, không submit Spark |
| **Silver Normalize** | 22-field, numeric precision, taxonomy, atomic bindings | `core.normalize()` | Record → `quarantine` (valid=false), issues log |
| **Silver Publication** | Policy hash, schema, snapshot pin, reconciliation | `publication.publish()` | Lock giữ lại, raise RuntimeError |
| **Gold Input** | Valid VERIFIED observations only, no dup observation_id | `gold_transform.validate_records()` | Raise ValueError |
| **Gold Transform** | Spec parser fail-closed, rating UNVERIFIED, price status | `GoldSpecParser`, `_price_status` | `value_status ∈ {ok, ambiguous, unparseable, missing}` |
| **Gold Publication** | Separate warehouse, policy hash, reconciliation | `gold_v1.py` preflight + `publication.publish()` | Lock giữ lại, fail |
| **Neon Sync** | Row count anomaly, parse_report fail_ratio > 5% | `gold_sync_job._extract_report()` | Log warning, không silent proceed |

### 2.4.4. Observability & Lineage

- **Manifest v2** tại Bronze: `crawler_run_id`, `completed_at_utc`, `sha256` → truy vết đến crawl invocation.
- **Transfer manifest**: `dag_id=lakehouse_transfer_batch`, `run_id`, `attempt`, `transferred_at_utc`.
- **Silver policy_hash**: `hash_value({'config': config, 'code': file_hashes, 'version': 'atomic-silver-v2.0.0'})` → fingerprint toàn bộ logic transform.
- **Gold source_policy_hash + source_snapshot_id** trên mọi row → truy vết ngược Silver snapshot chính xác.
- **Sync_run audit table** trên NeonDB: `gold_snapshot_id`, `source_snapshot_id`, `registry_version`, `row_counts`, `parse_report`.

### 2.4.5. Acceptance & Production Isolation

Hệ thống vận hành **hai profile song song** trên cùng infra:

| Profile | Bucket | Connection | Namespace | Warehouse |
|---------|--------|------------|-----------|-----------|
| **Production** | `lakehouse-bronze` / `lakehouse-silver` / `lakehouse-gold` | `ozone_s3` | `silver_v2_prod_*` / `gold_v1_prod_*` | `o3fs://lakehouse-silver.s3v/...` / `o3fs://lakehouse-gold.s3v/...` |
| **Acceptance Qualityfix** | `lakehouse-bronze-acceptance-qualityfix-20261208` | `ozone_s3_acceptance` | `silver_v2_acceptance_*` | `o3fs://lakehouse-silver-acceptance.s3v/...` |

**TransferConfig.from_profile()** enforce fail-closed: production profile **bắt buộc** `bucket=lakehouse-bronze` + `connection_id=ozone_s3`. Acceptance profile dùng bucket/connection/warehouse riêng — **không bao giờ đụng production data**.

---

## 2.5. Kết Luận Chương 2

Chương 2 đã trình bày chi tiết kiến trúc **Data Lakehouse Medallion 5 tầng** được xây dựng từ mã nguồn thực tế:

1. **Bronze**: 6 crawler Việt Nam → JSONL 22-field contract + Manifest v2 + `_SUCCESS` → Ozone S3G (`lakehouse-bronze`).
2. **Transfer**: Airflow DAG planner/publisher/reconcile — chỉ consume unit committed, idempotent, retention tự động.
3. **Silver v2**: Spark + Iceberg + O3FS → normalize, taxonomy 9/43, attribute dictionary 30, atomic bindings, identity history, **1 bảng Iceberg atomic** (`publication_v2`, 174k rows).
4. **Gold v1**: Pin Silver snapshot → per-listing groupByKey → 9 datasets (5 fact + 4 dim) → **1 bảng Iceberg atomic** (`publication_v1`, 580k rows).
5. **Serving**: Gold export → NeonDB/PostgreSQL (4 catalog tables + pgvector) qua `gold_sync` job transactional.
6. **Orchestration & DQ**: Airflow on-demand, local Docker Spark, multi-layer quality gates (crawler → transfer → silver → gold → sync), full lineage qua manifest/hash/policy_hash.

Kiến trúc này giải quyết được bài toán cốt lõi: **lưu trữ nguyên bản dữ liệu thô đa nguồn** (schema-on-read) đồng thời cung cấp **dữ liệu chuẩn hóa, ACID, time-travel, lineage đầy đủ** cho phân tích thị trường và hệ thống AI gợi ý sản phẩm — tất cả trên **open table format (Iceberg)** và **object storage tách biệt (Ozone S3G)**, không vendor lock-in.

---

## Tài Liệu Tham Khảo (Codebase)

| File | Mô tả |
|------|-------|
| `crawlers/common/writer.py` | Schema 22-field, StreamingWriter, Manifest v2 |
| `silver-pilot/silver/v2/core.py` | Normalize, taxonomy, atomic bindings, identity |
| `silver-pilot/silver/v2/publication.py` | Atomic Iceberg publish, writer lock, reconciliation |
| `silver-pilot/silver/v2/config/silver_v2.json` | Taxonomy, dictionary, mappings, atomic bindings config |
| `gold-pilot/gold/v2/gold_transform.py` | 9 datasets derivation, row keys, fail-closed parsing |
| `gold-pilot/gold/v2/gold_keys.py` | SHA256 business key generation |
| `gold-pilot/gold/jobs/gold_v1.py` | CLI, preflight gates, warehouse isolation |
| `airflow/dags/lakehouse_transfer/` | Planner, publisher, manifest, reconciliation, retention |
| `airflow/dags/silver_v2_ozone.py` / `silver_v2_ozone_job.py` | Silver DAG, O3FS validation, spark-submit builder |
| `airflow/dags/gold_v1.py` / `gold_v1_job.py` | Gold DAG, local Spark submit, Neon sync task |
| `airflow/dags/local_spark.py` | Local Docker Spark submit service client |
| `airflow/dags/gold_sync/sync.py` | NeonDB sync, upsert, parse_report |
| `ozone-lakehouse/docker-compose.yml` | Ozone 2.2.1 (SCM, OM, DN, S3G:9878) |
| `spark-o3fs/` | Spark 3.5.7 + Iceberg 1.10 + O3FS overlay |
| `docs/silver_v2_ozone_runbook.md` | Silver production runbook |
| `docs/gold_v1_runbook.md` | Gold production runbook |
| `docs/lakehouse_transfer_runbook.md` | Transfer runbook |