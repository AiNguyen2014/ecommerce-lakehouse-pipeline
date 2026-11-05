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

## Tích hợp thật

Chưa được cấu hình. Cần xác minh Spark Thrift Server, catalog Iceberg, S3 FileIO/Ozone endpoint và quyền ghi Gold trước khi tạo profile Spark và model production. Không dùng port Spark Master 7077 làm Thrift endpoint.
