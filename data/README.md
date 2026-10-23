# Dữ liệu crawler tập trung

Đây là root lưu dữ liệu runtime của project, mount vào scheduler tại `/opt/airflow/data`.

- `raw/<source>`: phản hồi HTML/JSON gốc, chia theo ngày và batch.
- `processed/<source>`: JSONL/CSV 22 trường, marker và bằng chứng kết thúc category.
- `processed/_manifests`: plan, trạng thái từng unit, report và manifest đầu vào ingest.
- `state/orchestration`: ownership của run; `state/incremental`: ledger incremental.
- `logs/crawlers/<source>`: log crawler. Log service Airflow ở `../airflow/logs`.
- `research`: bằng chứng kiểm chứng và audit chuyển dữ liệu; không ingest vào Bronze.

Các file runtime được gitignore. Không xóa state hoặc raw khi task đang chạy.
Chỉ ingest file products được manifest thành công liệt kê và đã xác minh marker/checksum.

Xem [hướng dẫn full catalog và UI](../docs/full_catalog_runbook.md).
