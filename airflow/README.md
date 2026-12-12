# Airflow orchestration

Thư mục này chứa image Docker, Compose, DAG và thư viện điều phối lakehouse.
Airflow lập lịch crawler, chuyển Bronze vào Ozone, chạy Silver/Gold và theo
dõi trạng thái các lần chạy.

## Khởi động

```powershell
docker network create lakehouse-network
Copy-Item ..\ozone-lakehouse\.env.example ..\ozone-lakehouse\.env
# Điền secret bắt buộc vào các file .env
docker compose up -d --build
```

Airflow UI/API ở `http://localhost:8090`. Compose gồm PostgreSQL metadata,
API server, scheduler, triggerer và dag-processor. Secret gồm password
PostgreSQL, Fernet key, JWT secret và Spark submit token.

## DAG

| File | Chức năng |
|---|---|
| `crawler_batch.py` | Chạy batch crawler theo nguồn/category, tạo JSONL và manifest Bronze. |
| `crawler_orchestration.py` | Lập lịch crawler, kiểm soát cửa sổ chạy và tài nguyên. |
| `lakehouse_crawler.py` | Entry point crawler tổng quát. |
| `lakehouse_transfer.py` | Publish unit Bronze hoàn tất vào Ozone. |
| `lakehouse_transfer_crawler.py` | Kết hợp kiểm tra crawler với transfer. |
| `lakehouse_transfer_reconcile.py` | Đối soát manifest, `_SUCCESS` và trạng thái publish. |
| `lakehouse_transfer_legacy.py` | Luồng transfer cũ để replay lịch sử. |
| `lakehouse_local_retention.py` | Dọn output local theo retention. |
| `silver_v2_ozone.py` | Submit Silver v2 Spark job và Iceberg publication. |
| `silver_v2_ozone_job.py` | Wrapper tham số và task cho Silver. |
| `gold_v1.py` | Submit Gold v1 từ Silver snapshot đã pin. |
| `gold_v1_job.py` | Wrapper tham số và task cho Gold. |
| `local_spark.py` | Submit Spark trong cluster local/O3FS. |
| `remote_spark.py` | Submit Spark tới service từ xa. |
| `phucanh_observation_pilot.py` | Pilot quan sát dữ liệu, không phải DAG production chính. |
| `gold_sync_job.py` | Entry point tương thích cho serving. Neon sync không dùng Supabase cũ. |

## Luồng production

```text
crawler_batch -> lakehouse_transfer -> silver_v2_ozone -> gold_v1 -> serving/Neon
```

Transfer chỉ nhận unit có JSONL canonical, manifest `success` và marker
`_SUCCESS`. Silver và Gold ghi Iceberg lên Ozone với snapshot/namespace pin.

## Kiểm tra

```powershell
docker compose exec airflow-scheduler airflow dags list
docker compose exec airflow-scheduler airflow dags list-import-errors
docker compose exec airflow-scheduler airflow tasks test <dag_id> <task_id> <logical_date>
```

Không đặt secret trong DAG hoặc command line. Dùng `.env`, Airflow Connection
và Airflow Variable.
