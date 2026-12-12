# Spark, Iceberg và O3FS

Thư mục này xây dựng cluster Spark standalone có Apache Iceberg và overlay
O3FS để đọc/ghi warehouse native trên Apache Ozone.

## Build image

```powershell
docker network create lakehouse-network
Copy-Item ..\ozone-lakehouse\.env.example ..\ozone-lakehouse\.env
docker build -t asus-spark-iceberg:3.5.7-1.10.0 .
docker build -t asus-spark-iceberg-o3fs:3.4.3 -f o3fs.Dockerfile .
```

## Khởi động

```powershell
docker compose up -d
docker compose ps
```

Các service gồm `spark-master`, `spark-worker`, `spark-master-o3fs`,
`spark-worker-o3fs` và `spark-submit-service`. Spark UI thông thường ở cổng
8080/8081, O3FS master ở cổng 18080 và submit service ở cổng 18082.

## Submit job

Silver và Gold được submit từ O3FS master. Warehouse có dạng
`o3fs://<bucket>.s3v/<prefix>`. Source trong `silver-pilot/` và `gold-pilot/`
được mount read-only vào container.

```powershell
docker exec asus-spark-iceberg-spark-master-o3fs-1 `
  /opt/spark/bin/spark-submit --master local[1] `
  /lakehouse/silver-pilot/silver/jobs/silver_v2.py --help
```

Chạy Ozone trước Spark. Kiểm tra `.env`, network dùng chung, credentials và
Git LFS trước khi build nếu image cần Ozone client jar lớn.
