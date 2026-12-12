# Lakehouse Pipeline

Pipeline thu thập, lưu trữ và chuẩn hóa dữ liệu sản phẩm từ sáu marketplace Việt Nam. Kiến trúc production dùng Apache Airflow, Apache Spark, Apache Iceberg và Apache Ozone chạy bằng Docker.

## Kiến trúc

```text
Crawlers -> Bronze local -> Airflow transfer -> Ozone Bronze
        -> Spark Silver/Iceberg -> Spark Gold/Iceberg -> NeonDB/serving
```

Airflow điều phối các bước. Ozone lưu object và Iceberg warehouse. Spark xử lý Silver/Gold. NeonDB là đích serving hiện tại. Supabase và dbt không còn thuộc kiến trúc production.

## Cấu trúc thư mục

| Thư mục | Vai trò |
|---|---|
| `airflow/` | Docker Compose, DAG và thư viện orchestration. |
| `crawlers/` | Sáu crawler marketplace và runtime dùng chung. |
| `data/` | Storage runtime crawler, manifest và marker hoàn tất. |
| `ozone-lakehouse/` | Apache Ozone SCM, OM, Datanode và S3 Gateway. |
| `spark-o3fs/` | Spark, Iceberg và O3FS Docker images/cluster. |
| `spark-submit/` | HTTP service nhận yêu cầu submit Spark job. |
| `silver-pilot/` | Silver v2, chuẩn hóa và publication Iceberg. |
| `gold-pilot/` | Gold v1, dataset Iceberg, audit và export. |
| `docs/` | Runbook, kiến trúc và deployment notes. |
| `TLCN/` | Loader Supabase legacy, chỉ giữ để đối chiếu migration. |
| `silver_dev/` | Lab/learning Spark-Iceberg, không phải runtime production. |
| `eda/`, `explore_data/`, `_analysis/` | Phân tích, mapping và evidence. |
| `silver-isolated-camera-run/` | Report của Silver isolated run. |
| `silver-isolated-camera-enabled-run/` | Report của isolated run có camera mapping. |
| `.github/`, `.worktrees/`, `.claude/` | Metadata CI và môi trường phát triển. |

## Crawler và schema Bronze

Các nguồn gồm CellphoneS, FPT Shop, Phong Vũ, Hoàng Hà Mobile, Phúc Anh và Thuận Computer. Schema chuẩn có 22 trường:

```text
source, marketplace, category, item_id, brand, sku, product_name,
original_price, discount_percent, price, currency, condition,
stock_quantity, specifications, description, rating, review_count,
is_pre_order, buying_options, image_url, product_url, crawler_at
```

Các batch production được phê duyệt là 16/10, 17/10, 20/10, 23/10, 29/10 và 01/11. Chỉ unit có manifest `success`, JSONL canonical và marker `_SUCCESS` mới được transfer sang Ozone.

## Khởi động Docker

```powershell
docker network create lakehouse-network
Copy-Item ozone-lakehouse\.env.example ozone-lakehouse\.env
Set-Location ozone-lakehouse
docker compose up -d
Set-Location ..\spark-o3fs
docker build -t asus-spark-iceberg:3.5.7-1.10.0 .
docker build -t asus-spark-iceberg-o3fs:3.4.3 -f o3fs.Dockerfile .
docker compose up -d
Set-Location ..\airflow
docker compose up -d --build
```

Thứ tự chạy là Ozone, Spark rồi Airflow. Chi tiết cấu hình nằm trong [airflow/README.md](airflow/README.md), [ozone-lakehouse/README.md](ozone-lakehouse/README.md) và [spark-o3fs/README.md](spark-o3fs/README.md).

## Silver và Gold

Silver v2 đọc Bronze từ Ozone, chuẩn hóa schema, tạo identity history, quarantine và ghi Iceberg vào `lakehouse-silver`. Gold v1 pin một Silver snapshot, tạo các dataset phục vụ serving và ghi vào `lakehouse-gold`.

## Artifact và legacy

`silver-candidate-mappings.json` và `silver-camera-candidate-mappings.json` lưu candidate mapping phục vụ review taxonomy/spec. `silver-coverage.json` lưu báo cáo coverage. Đây là evidence/audit, không phải input bắt buộc của runtime.

Hai thư mục `silver-isolated-camera-run` và `silver-isolated-camera-enabled-run` chứa report của các lần chạy cô lập.

`TLCN/` và `gold-pilot/export/gold_to_supabase.py` là legacy Supabase. Giữ tạm để đối chiếu migration sang NeonDB, không gọi từ DAG production mới. `silver_dev/` là lab/learning và test harness cho Spark-Iceberg.

## Kiểm thử

```powershell
python -m unittest discover -s silver-pilot/silver/v2/tests
python -m unittest discover -s gold-pilot/tests
python -m unittest discover -s crawlers/common/tests -v
python -m unittest discover -s airflow/tests -v
```

Không commit `.env`, credentials, dữ liệu runtime, output report lớn hoặc virtual environment. Xem `.gitignore` trước khi thêm file mới.
