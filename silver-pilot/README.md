# Silver v2

Silver v2 chuẩn hóa Bronze thành dữ liệu Iceberg có identity history,
quarantine, quality report và publication atomic trên Ozone.

| File | Chức năng |
|---|---|
| `v2/core.py` | Mô hình dữ liệu, chuẩn hóa và các invariant chính. |
| `v2/inputs.py` | Đọc và kiểm tra input Bronze/manifest. |
| `v2/ozone_inputs.py` | Đọc input từ Ozone S3/O3FS. |
| `v2/spark_pipeline.py` | Xây dựng DataFrame và xử lý bằng Spark. |
| `v2/spark_schema.py` | Schema Spark cho dữ liệu Silver. |
| `v2/history.py` | Theo dõi identity history và phiên bản bản ghi. |
| `v2/publication.py` | Ghi Iceberg publication atomic và writer lock. |
| `v2/audit.py` | Audit kết quả, invariant và quality report. |
| `v2/candidate_mappings.py` | Candidate mapping cho taxonomy/spec normalization. |
| `v2/coverage.py` | Tính coverage của mapping và trường chuẩn hóa. |
| `v2/metadata_probe.py` | Kiểm tra metadata và snapshot Iceberg/Ozone. |
| `v2/build_config.py` | Tạo và kiểm tra runtime configuration. |
| `v2/package_snapshot.py` | Đóng gói source/config cho Spark submission. |
| `jobs/silver_v2.py` | CLI entry point chạy Silver trực tiếp hoặc qua Airflow. |

Các file JSON trong `v2/config/` là cấu hình policy. Thư mục `v2/tests/` là
unit/contract tests. Production chạy qua Airflow hoặc `spark-submit`, không
chạy các script coverage/candidate như một bước pipeline độc lập.
