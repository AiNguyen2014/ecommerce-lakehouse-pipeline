# docs — tài liệu vận hành theo tầng

| File | Nội dung |
|---|---|
| [architecture_overview.md](architecture_overview.md) | **Tổng quan kiến trúc**: sơ đồ pipeline 5 tầng, map thư mục, nguyên tắc atomic/determinism |
| [lakehouse_transfer_runbook.md](lakehouse_transfer_runbook.md) | Transfer Bronze → Ozone: unit, manifest v2, reconciliation, retention |
| [ozone_deferred_transfer_runbook.md](ozone_deferred_transfer_runbook.md) | Transfer theo cửa sổ giờ (deferred) |
| [full_catalog_runbook.md](full_catalog_runbook.md) | Chạy full catalog end-to-end (crawler → manifest) |
| [silver_v2_ozone_runbook.md](silver_v2_ozone_runbook.md) | Silver trên Ozone/O3FS: DAG, spark-submit, preflight, **REPL query ad-hoc** |
| [gold_v1_runbook.md](gold_v1_runbook.md) | Gold: pin snapshot, publish, Thrift/dbt, NeonDB sync |
| [production_deployment_commands.md](production_deployment_commands.md) | Checklist triển khai 2 máy (Ozone + Spark + Airflow + dbt) |
| [phucanh_incremental_pilot_results.md](phucanh_incremental_pilot_results.md) | Kết quả pilot incremental Phúc Anh |
| [NEON_SYNC_JOB_DE_SPEC.md](NEON_SYNC_JOB_DE_SPEC.md) | Đặc tả Gold → NeonDB sync và read-model reconciliation |
| `supabase_webui_schema.sql`, `supabase_gold_v1_migration.sql` | Legacy Supabase artifacts, không dùng trong active production path |
| `data_description/`, `airflow_docs/`, `crawler_docs/` | Mô tả dữ liệu, docs Airflow UI, docs crawler CLI (1 số thư mục gitignore) |
| `gold_design/`, `silver_design_review_20261023/`, `product_update_research/` | Design review + nghiên cứu (tham chiếu) |

## Thứ tự đọc cho người mới

1. `architecture_overview.md` (toàn cảnh)
2. Runbook tầng mình làm việc (bảng trên)
3. Schema SQL trước khi đụng DB serving
