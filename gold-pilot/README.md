# Gold v1 pipeline

Gold là tầng **publish cho AI/WebUI**: đọc đúng 1 Silver production
snapshot (Iceberg, atomic), sinh **9 datasets** (5 fact + 4 dim), và
publication **1 bảng Iceberg duy nhất** (`publication_v1`) kèm writer lock.
Toàn bộ logical datasets đọc từ **1 snapshot pin** — không có trạng thái
nửa vời.

```
Silver v2 (o3fs://lakehouse-silver.s3v/silver_v2_prod/warehouse)
  └─ publication_v2 (refs/main snapshot)
       │ pin + as-of read
       ▼
Gold v1: transform per-listing (trên executor, groupByKey)
       │ 1 bảng atomic
       ▼
Gold Iceberg (o3fs://lakehouse-gold.s3v/<namespace>/warehouse)
  └─ publication_v1: 580.925 rows (prod r2, 2026-11-18)
```

## 9 datasets

| Dataset | Row key | Ý nghĩa |
|---|---|---|
| `dim_date`, `dim_category`, `dim_retailer` | natural key | Các dimension nhỏ |
| `dim_product_group` | `product_group_key` | Nhóm sản phẩm (PROVISIONAL) |
| `dim_product` | `product_key` | 26.299 product hiện hành |
| `product_listing` | `listing_key` | Listing hiện tại |
| `fact_product_listing` | `listing_observation_key` | Observation theo listing (97.821) |
| `fact_product_specification` | `product_spec_key` | Spec chuẩn hóa (307.868 — lớn nhất) |
| `fact_product_rating` | `rating_key` | Rating + review (97.821) |

Mỗi dòng = `(dataset_name, row_key, policy_hash, source_snapshot_id,
payload_hash, payload_json)` — key là SHA-256 nghiệp vụ (không phải DB
identity); `payload_json` giữ dữ liệu + provenance (Silver snapshot + policy
hash).

## Code

| File | Vai trò |
|---|---|
| `gold/jobs/gold_v1.py` | CLI + preflight (master, warehouse phân tách Silver/Gold, output mới) |
| `gold/v2/gold_spark.py` | Spark orchestration: pin Silver `refs/main`, transform per-listing trên executor, publish atomic + S3/O3FS writer lock, reconciliation gate |
| `gold/v2/gold_transform.py` | Sinh 9 datasets từ observations |
| `gold/v2/gold_keys.py` | Natural-key → SHA-256 row keys |
| `tests/` | Unit tests (keys, transform, Spark contract, Supabase loader contract) |
| `exports/` | Dump export cho AI adapter (registry `PENDING_DE_APPROVAL`) |

Artifacts mỗi lần publish (ghi vào `--output`): `gold_execution_report.json`
(status, snapshot ids, dataset counts), `gold_frames.json` (deterministic dump
cho Supabase/AI), `ai_recommendation_export.json`.

## Chạy (O3FS, manual)

Chi tiết trong [docs/gold_v1_runbook.md](../docs/gold_v1_runbook.md). Lệnh cốt lõi:

```powershell
docker exec -e GOLD_O3FS_LOCK_BUCKET=lakehouse-gold `
    asus-spark-iceberg-spark-master-o3fs-1 `
    /opt/spark/bin/spark-submit --master local[1] --conf spark.ui.enabled=false `
    /lakehouse/gold-pilot/gold/jobs/gold_v1.py `
    --spark --write-iceberg `
    --silver-catalog silver_v2_local --silver-namespace silver_v2_prod `
    --silver-warehouse o3fs://lakehouse-silver.s3v/silver_v2_prod/warehouse `
    --silver-config /lakehouse/silver-pilot/silver/v2/config/silver_v2.json `
    --gold-catalog gold_v1_local --gold-namespace gold_v1_prod_<run> `
    --warehouse o3fs://lakehouse-gold.s3v/gold_v1_prod_<run>/warehouse `
    --snapshot-id <silver_refs_main> --output /run-reports/gold_v1_prod_<run>
```

Hoặc qua DAG `gold_v1` trong Airflow (trigger SSH `remote_spark`).

## Nguyên tắc

- **Deterministic + idempotent**: cùng Silver snapshot + policy → chạy lại
  phải trả `IDEMPOTENT_RECONCILED_NO_WRITE`.
- **Fail-closed**: thiếu `refs/main`, mixed policy, trùng observation_id,
  snapshot đổi giữa đọc và publish → dừng, giữ lock để reconciliation.
- **Tách bucket**: Silver trong `lakehouse-silver`, Gold trong
  `lakehouse-gold` (preflight từ chối cùng warehouse).
- Gold là **as-of-Silver** dataset: chỉ observations VERIFIED; ratings giữ
  giá trị nguồn, `rating_scale_status=UNVERIFIED`; không phải live inventory.
