# dbt Core + dbt Docs (Docker)

Môi trường demo độc lập, không kết nối Spark, Iceberg, Ozone. Không ghi đè project `dbt_lakehouse` đã có.

## Cài đặt (PowerShell)

Đặt các file này trong `D:\lakehouse-pipelines\dbt`. Trước khi chép, sao lưu những file cùng tên đang có; không xóa `dbt_lakehouse`.

```powershell
cd D:\lakehouse-pipelines\dbt
docker compose --profile cli config
docker compose --profile cli build
docker compose run --rm dbt --version
docker compose run --rm dbt debug
docker compose run --rm dbt build
docker compose run --rm dbt docs generate
docker compose up -d dbt-docs
docker compose ps
```

Mở http://localhost:8085 trên máy chạy Docker Desktop. Xem models `stg_products` và `mart_product_prices` cùng lineage.

## Vận hành

```powershell
docker compose logs dbt-docs
docker compose stop dbt-docs
docker compose run --rm dbt build
docker compose run --rm dbt docs generate
docker compose restart dbt-docs
```

dbt Docs chỉ là giao diện tài liệu/lineage, không phải UI quản lý jobs. Không chạy `docker compose down -v` hay Docker prune trên môi trường Lakehouse chung.

## Tích hợp Gold production (Spark + Iceberg qua Thrift)

Project production là `dbt/gold_prod/` (tách khỏi demo DuckDB `demo_docs`). dbt-spark
nối Spark qua **Spark Thrift Server (HiveServer2), thường port 10000** — KHÔNG dùng
port Spark master RPC `7077` làm endpoint SQL.

Trình tự (các bước hạ tầng do người vận hành thực hiện):

1. Provision/kiểm tra Spark Thrift Server với Iceberg runtime và catalog `gold_v1_local`,
   endpoint Thrift port `10000` (lệnh cụ thể theo image; xem `docs/gold_v1_runbook.md`).
2. Chạy:
   ```powershell
   cd D:\lakehouse-pipelines\dbt
   $env:DBT_THRIFT_HOST='host.docker.internal'   # hoặc host Thrift trên cùng mạng
   $env:DBT_THRIFT_PORT='10000'
   docker compose --profile prod run --rm dbt-gold debug --target spark_iceberg
   docker compose --profile prod run --rm dbt-gold build --target spark_iceberg
   ```

Gate: nếu endpoint Thrift không có thì dbt production là **BLOCKED** — không chạy
DuckDB/7077 thay thế và không gọi đó là production.
