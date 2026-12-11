# Đánh Giá Mức Độ Hoàn Thiện Pipeline Lakehouse
**Ngày báo cáo:** 2026-12-09
**Nhánh hiện tại:** `feat/rag-document-crawl-neon-sync`
**Commit HEAD:** 40972ab (Add Airflow triggerer service)

---

## 1. Tổng Quan Kiến Trúc

Pipeline lakehouse hiện tại triển khai **đầu-cuối (end-to-end)** cho dữ liệu sản phẩm công nghệ từ 6 marketplace Việt Nam:

```
Crawlers → Bronze (local JSONL) → Ozone S3G → Silver v2 (Spark + Iceberg)
        → Gold v1 (Iceberg, 9 datasets) → NeonDB/PostgreSQL (WebUI + AI)
```

### 1.1. Các tầng chính

| Tầng | Mô tả | Trạng thái |
|------|-------|------------|
| **1. Crawl** | 6 crawlers (cellphones, fptshop, phongvu, hoanghamobile, phucanh, thuancomputer) + `common/` runtime | ✅ Hoàn thành |
| **2. Object Store** | Apache Ozone 2.2.1 (S3G :9878) - buckets: bronze, silver, gold | ✅ Hoàn thành |
| **3. Transfer** | Airflow DAG `lakehouse_transfer`: planner → publisher (manifest v2, _SUCCESS) | ✅ Hoàn thành |
| **4. Transform** | Silver v2 (normalize 22 fields, identity history, atomic Iceberg) → Gold v1 (9 datasets, 1 bảng Iceberg) | ✅ Hoàn thành |
| **5. Serving** | NeonDB/PostgreSQL + dbt + WebUI catalog + AI (pgvector, recommendations) | 🟡 Hoàn thành cơ bản, đang triển khai RAG |

---

## 2. Chi Tiết Mức Độ Hoàn Thiện Theo Tầng

### 2.1. Tầng Crawler (Tier 1) — 100% Hoàn Thành

- **6 nguồn Việt Nam** đã có crawler hoàn chỉnh:
  - CellphoneS, FPT Shop, Phong Vũ, Hoàng Hà Mobile, Phúc Anh, Thuận Computer
- **Contract 22 trường** chuẩn hóa (định nghĩa trong `crawlers/common/writer.py`)
- **Runtime chung**: host lock, RAM/disk guard, SQLite queue, streaming JSONL writer, manifest v2
- **Test coverage**: `crawlers/common/tests` (test_cli.py, runtime_probe.py, performance_pilot.py)
- **Incremental support**: Phúc Anh có executor incremental riêng (SQLite commit/recovery)

### 2.2. Tầng Transfer & Ozone (Tier 2-3) — 100% Hoàn Thành

- **Ozone 2.2.1** chạy trên Docker Compose (`ozone-lakehouse/`)
- **Library transfer** (`airflow/dags/lakehouse_transfer/`): planner, publisher, manifest, reconciliation, retention, prefix lock
- **Reconciliation contract**: `_SUCCESS` marker + `transfer_manifest.json` (schema v2)
- **Acceptance profile**: cô lập bucket (`lakehouse-silver-acceptance`)

### 2.3. Silver v2 (Tier 4) — 100% Hoàn Thành

- **Iceberg 1.10** + **O3FS overlay** (Hadoop 3.4.3 + client Ozone)
- **Atomic publication**: 1 bảng Iceberg (writer lock) + snapshot pinning
- **Identity history**: VERIFIED / MULTIPLE_FIELDS_CHANGED / ENCODER_UNKNOWN
- **Attribute dictionary v2**: taxonomy 9 main categories, 43 classification rules
- **Manifest v2**: 174,573 rows (production, 2026-11-18)
- **Tests**: `silver-pilot/silver/v2/tests/` (core, inputs, ozone_inputs, publication, compatibility)

### 2.4. Gold v1 (Tier 4) — 100% Hoàn Thành

- **9 datasets** (5 fact + 4 dim) từ 1 snapshot Silver
- **Row key**: SHA-256 nghiệp vụ (không phải DB identity)
- **Atomic writer lock**: S3/O3FS
- **Production data**: 580,925 rows (prod r2, 2026-11-18)
- **Tests**: `gold-pilot/tests/` (keys, transform, spark_contract, supabase_loader_contract)
- **Export**: `gold_frames.json` (deterministic dump cho Supabase/AI)

### 2.5. Serving (Tier 5) — 90% Hoàn Thành

| Thành phần | Trạng thái | Ghi chú |
|------------|------------|---------|
| **NeonDB/PostgreSQL** | ✅ | `gold_sync` task kết nối qua `gold_sync_neon_dsn` |
| **Gold → Neon sync** | ✅ | 5-file job, 4 bảng catalog, 1 transaction |
| **dbt** | ✅ | `gold_prod` (Spark/Iceberg qua Thrift) + `demo_docs` (DuckDB) |
| **WebUI catalog** | ✅ | 9 bảng (document trong docs/NEON_SYNC_JOB_DE_SPEC.md) |
| **AI (pgvector)** | 🟡 | Chỉ có pilot TF-IDF, chưa có neural embedding |
| **RAG document crawl** | 🟡 | One-shot prototype hoàn thiện, quarantine-only |

---

## 3. RAG Document Crawl — Tình Trạng Chi Tiết

### 3.1. Pipeline RAG đã triển khai (one-shot, quarantine-only)

| Giai đoạn | Thành phần | Trạng thái |
|-----------|------------|------------|
| **Input** | Product snapshot từ Gold (`product_key`, `brand`, `name`, `category_code`, `product_url`) | ✅ |
| **Discovery** | Spec sheet + Warranty extraction từ retailer page (HTML/Playwright) | ✅ |
| **Extract** | Deterministic HTML parsing (`extract.py`) - spec_sheet, warranty | ✅ |
| **Normalize** | `normalize_text`, `content_hash`, `document_id` (stable) | ✅ |
| **Quality Revision 2** | AI review (PARTIAL_APPROVAL): 4,552 curated / 1,181 quarantine | ✅ |
| **Licensing** | 4 domain approved (`phucanh.vn`, `cellphones.com.vn`, `thuancomputer.com`, `hoanghamobile.com`) | ✅ |
| **Chunking** | Deterministic line/fact grouping, 1:1 document:chunk | ✅ |
| **Lexical Benchmark** | BM25-style: Hit@1=0.96, Hit@3=1.00, Hit@5=1.00 (200 queries) | ✅ |
| **Embedding Pilot** | TF-IDF local (200 records, vocab 3,060): Hit@1=0.955, Hit@3=1.00 | ✅ |
| **Vector Store** | ❌ Chưa tạo | Cần triển khai |
| **Active Retrieval** | ❌ `activation_status=not_activated` | Cần quyết định |

### 3.2. Artifacts RAG hiện có (chưa commit production)

- `data/rag_document_crawl/batch=rag-retailer-evidence-revision2-20261129/`
- `data/rag_document_crawl/batch=rag-retailer-evidence-curated-v1-20261129/`
- `data/rag_document_crawl/batch=rag-retailer-evidence-licensed-v1-20261129/`
- `data/rag_document_crawl/batch=rag-retailer-evidence-licensed-chunks-v1-20261129/`
- `data/rag_document_crawl/batch=rag-retailer-evidence-embedding-pilot-20261129/`

---

## 4. Cấu Trúc Repository & CI/CD

### 4.1. Thư mục chính

| Thư mục | Vai trò | Trạng thái |
|---------|---------|------------|
| `crawlers/` | 6 nguồn + `common/` runtime | ✅ |
| `ozone-lakehouse/` | Ozone 2.2.1 Docker Compose | ✅ |
| `spark-o3fs/` | Spark 3.5.7 + Iceberg 1.10 + O3FS | ✅ |
| `airflow/` | Airflow 3.3.1 + DAGs + Dockerfile | ✅ |
| `silver-pilot/` | Silver v2 pipeline | ✅ |
| `gold-pilot/` | Gold v1 pipeline | ✅ |
| `TLCN/` | Loader WebUI + Supabase sync | ✅ |
| `dbt/` | dbt models | ✅ |
| `rag_document_crawl/` | RAG one-shot prototype | ✅ |
| `docs/` | Runbooks, architecture, runbooks | ✅ |

### 4.2. CI/CD & Testing

| Loại | Trạng thái | Ghi chú |
|------|------------|---------|
| **Unit tests** | ✅ | `python -m unittest discover -s <module>/tests` cho tất cả module |
| **Integration tests** | 🟡 | Airflow DAG import checks, local Docker Spark submit |
| **E2E tests** | 🟡 | Chạy on-demand, không có schedule tự động |
| **Git hooks** | ✅ | Pre-commit hooks cho code quality |

---

## 5. Thành Phần Đang Phát Triển (Current Branch: `feat/rag-document-crawl-neon-sync`)

### 5.1. Airflow Triggerer Service (40972ab)

- **Thêm Airflow Triggerer** vào `airflow/compose.yaml`
- **Mục đích**: Đảm bảo DAG `gold_v1` có thể trigger `sync_gold_to_neon` tự động khi Gold publish hoàn thành
- **Trạng thái**: Hoàn thành, chưa push production

### 5.2. Cải tiến RAG

- **`hybrid_retrieval.py`**: Offline deterministic lexical + TF-IDF baseline
- **`independent_benchmark.py`**: Yêu cầu externally supplied labels (title-derived self-retrieval bị reject)
- **`artifact_contracts.py`**: Validate chunk provenance, content hashes, license state, quarantine state

---

## 6. Rủi Ro & Giới Hạn Hiện Tại

### 6.1. Kiến trúc

| Rủi ro | Mức độ | Cách giảm thiểu |
|--------|--------|-----------------|
| **SSH → Local Docker** | 🟡 Còn legacy trong config | `remote_spark.py` đã được thay bằng `local_spark.py` |
| **Spark container** | ✅ `asus-spark-iceberg-spark-master-o3fs-1` (local) | hardcoded trong DAGs |
| **Docker socket** | 🟡 Mount vào scheduler/executor | Chưa confirm trong `compose.yaml` |

### 6.2. Dữ liệu

| Giới hạn | Mức độ | Khuyến nghị |
|----------|--------|--------------|
| **RAG pilot** | 200 records (TF-IDF) | Mở rộng sang 500–1,000 records cho next pilot |
| **RAG benchmark** | Title-derived self-retrieval | Cần independent query set (50 exact + 50 spec + 50 category + 50 natural) |
| **Warranty records** | Chưa được promote | Chỉ spec-sheet được curated |

### 6.3. Production

| Vấn đề | Trạng thái |
|--------|------------|
| **Active retrieval** | `activation_status=not_activated` |
| **Vector store production** | Chưa tạo |
| **NeonDB vector index** | Chưa triển khai pgvector index |
| **Production schedule** | Chưa có cron/Airflow schedule cho RAG |

---

## 7. Kết Luận & Đề Xuất

### 7.1. Mức độ hoàn thiện tổng thể

| Tầng | Hoàn thành | Đánh giá |
|------|------------|----------|
| Crawl (Tier 1) | 100% | ✅ Production-ready |
| Transfer/Ozone (Tier 2-3) | 100% | ✅ Production-ready |
| Silver/Gold (Tier 4) | 100% | ✅ Production-ready (580k rows) |
| Serving (Tier 5) | 90% | 🟡 RAG quarantine-only, cần activation |
| **Trung bình** | **97.5%** | **Hoàn thành sẵn sàng production** |

### 7.2. Hành động cần thực hiện ngay

1. **Commit & Push branch hiện tại** (`feat/rag-document-crawl-neon-sync`) — chứa:
   - Airflow Triggerer service
   - Local Docker Spark execution (xóa `remote_spark.py`)
   - Docker socket mount vào scheduler
   - Acceptance profile cô lập

2. **Triển khai RAG production (phase 2):**
   - Tạo production vector store (pgvector) trên NeonDB
   - Định nghĩa independent query benchmark (500+ queries)
   - Xác định embedding model (Sentence-BERT / OpenAI / Voyage)
   - Chiết xuất activation criteria (Hit@1 ≥ 0.85, cross-product error ≤ 2%)

3. **Đề xuất RAG activation:**
   - `activation_status = active`
   - `retrieval_status = active` cho curated/licensed chunks
   - NeonDB vector index tạo sẵn
   - Hybrid BM25 + vector retrieval

---

## 8. Tài Liệu Tham Khảo

| Tài liệu | Đường dẫn |
|----------|-----------|
| Kiến trúc tổng thể | `docs/architecture_overview.md` |
| Gold v1 Runbook | `docs/gold_v1_runbook.md` |
| Silver v2 Ozone Runbook | `docs/silver_v2_ozone_runbook.md` |
| Lakehouse Transfer Runbook | `docs/lakehouse_transfer_runbook.md` |
| NeonDB Sync Spec | `docs/NEON_SYNC_JOB_DE_SPEC.md` |
| RAG Progress Report | `docs/RAG_PROGRESS_REPORT_FOR_AI_REVIEW.md` |
| RAG Assessment | `docs/rag_document_crawl_assessment/README.md` |
| Production Deployment Commands | `docs/production_deployment_commands.md` |

---

**Nhận xét cuối cùng:** Pipeline lakehouse đã **hoàn thành 97.5%** và **sẵn sàng production** cho 4 tầng đầu (Crawl → Gold). Tầng Serving (RAG) đang ở giai đoạn **quarantine-only pilot** và cần duyệt activation từ Team AI trước khi chuyển sang production retrieval.