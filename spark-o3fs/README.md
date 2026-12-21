# Spark SQL, Iceberg và O3FS

Thư mục này xây dựng Spark standalone 3.5.7 với Apache Iceberg 1.10.0 và
O3FS để đọc/ghi Iceberg warehouse native trên Apache Ozone. Cấu hình O3FS
được dùng bởi cả Spark driver và executor.

## Điều kiện trước khi chạy

- Docker Desktop đang chạy.
- Ozone (`om`, `s3g`, datanode và scm) đã khởi động.
- Docker network `lakehouse-network` tồn tại.
- File `../ozone-lakehouse/.env` có credentials cần thiết.
- Image base và image O3FS được build từ đúng thư mục này.

Tạo network và file môi trường nếu chưa có:

```powershell
docker network create lakehouse-network
Copy-Item ..\ozone-lakehouse\.env.example ..\ozone-lakehouse\.env
```

## Build image

Chạy các lệnh sau từ `D:\lakehouse-pipelines\spark-o3fs`:

```powershell
docker build -t asus-spark-iceberg:3.5.7-1.10.0 .
docker compose -f compose.yaml build --no-cache spark-master-o3fs spark-worker-o3fs
```

`o3fs.Dockerfile` copy `config/spark-defaults.conf` vào image O3FS. Vì vậy
phải build lại image sau mỗi thay đổi cấu hình Spark; `up --force-recreate`
không tự build image.

## Khởi động và cập nhật container

```powershell
docker compose -f compose.yaml up -d --force-recreate spark-master-o3fs spark-worker-o3fs
docker compose -f compose.yaml ps
```

Nếu image base đã thay đổi, build lại cả image base trước khi build overlay.
Cảnh báo volume `asus-spark-iceberg_lakehouse already exists` có thể xuất
hiện khi volume đã được tạo từ lần chạy trước; không xóa volume nếu chưa xác
nhận dữ liệu trong đó không còn cần thiết.

Các service chính:

- `spark-master-o3fs`: Spark master, UI host port `18080`.
- `spark-worker-o3fs`: Spark worker, UI host port `18081`.
- `spark-submit-service`: submit service, host port `18082`.

Kiểm tra cấu hình đã được copy vào container:

```powershell
docker exec asus-spark-iceberg-spark-master-o3fs-1 `
  sh -lc "grep -E 'spark.master|spark.driver.host|spark.hadoop.ozone|spark.sql.catalog.gold_v1_local' /opt/spark/conf/spark-defaults.conf"
```

Cấu hình Gold cần có warehouse:

```text
spark.sql.catalog.gold_v1_local.warehouse o3fs://lakehouse-gold.s3v/gold_v1_prod/warehouse
```

## Chạy Spark SQL

Mở Spark SQL tương tác trong container O3FS master:

```powershell
docker exec -it asus-spark-iceberg-spark-master-o3fs-1 `
  /opt/spark/bin/spark-sql --master local[1]
```

Có thể chạy một câu lệnh không tương tác bằng tham số `-e`:

```powershell
docker exec asus-spark-iceberg-spark-master-o3fs-1 `
  /opt/spark/bin/spark-sql --master local[1] `
  -e "SHOW CATALOGS;"
```

`local[1]` chạy Spark SQL trong local mode để kiểm tra/truy vấn trực tiếp.
Khi submit job phân tán, dùng master `spark://spark-master-o3fs:7077` hoặc
dùng giá trị đã có trong `spark-defaults.conf`.

## Truy vấn Iceberg trong bucket `lakehouse-gold`

Catalog Gold là `gold_v1_local`, kiểu Hadoop catalog, với warehouse:

```text
o3fs://lakehouse-gold.s3v/gold_v1_prod/warehouse
```

### 1. Liệt kê catalog

```powershell
docker exec asus-spark-iceberg-spark-master-o3fs-1 `
  /opt/spark/bin/spark-sql --master local[1] `
  -e "SHOW CATALOGS;"
```

### 2. Liệt kê namespace/schema Gold

```powershell
docker exec asus-spark-iceberg-spark-master-o3fs-1 `
  /opt/spark/bin/spark-sql --master local[1] `
  -e "SHOW NAMESPACES IN gold_v1_local;"
```

Ví dụ namespace production là `gold_v1_prod_main`.

### 3. Liệt kê bảng trong namespace

```powershell
docker exec asus-spark-iceberg-spark-master-o3fs-1 `
  /opt/spark/bin/spark-sql --master local[1] `
  -e "SHOW TABLES IN gold_v1_local.gold_v1_prod_main;"
```

### 4. Xem schema và metadata bảng

Thay `<table_name>` bằng tên bảng thực tế:

```powershell
docker exec asus-spark-iceberg-spark-master-o3fs-1 `
  /opt/spark/bin/spark-sql --master local[1] `
  -e "DESCRIBE TABLE gold_v1_local.gold_v1_prod_main.<table_name>;"
```

Các bảng Iceberg cũng có metadata tables, ví dụ:

```sql
SELECT *
FROM gold_v1_local.gold_v1_prod_main.<table_name>.snapshots;

SELECT *
FROM gold_v1_local.gold_v1_prod_main.<table_name>.files;
```

### 5. Đọc dữ liệu

```powershell
docker exec asus-spark-iceberg-spark-master-o3fs-1 `
  /opt/spark/bin/spark-sql --master local[1] `
  -e "SELECT * FROM gold_v1_local.gold_v1_prod_main.<table_name> LIMIT 20;"
```

Đếm dữ liệu hoặc lọc dữ liệu:

```sql
SELECT count(*)
FROM gold_v1_local.gold_v1_prod_main.<table_name>;

SELECT <column_a>, <column_b>
FROM gold_v1_local.gold_v1_prod_main.<table_name>
WHERE <column_a> IS NOT NULL
LIMIT 20;
```

Luôn dùng tên đầy đủ `catalog.namespace.table` để tránh nhầm warehouse
`local` (`file:///warehouse`) với warehouse Gold trên O3FS.

## Submit Spark job

Silver và Gold được submit từ O3FS master. Ví dụ kiểm tra một job:

```powershell
docker exec asus-spark-iceberg-spark-master-o3fs-1 `
  /opt/spark/bin/spark-submit --master local[1] `
  /lakehouse/silver-pilot/silver/jobs/silver_v2.py --help
```

Để submit lên Spark standalone cluster, dùng:

```powershell
docker exec asus-spark-iceberg-spark-master-o3fs-1 `
  /opt/spark/bin/spark-submit `
  --master spark://spark-master-o3fs:7077 `
  /path/to/job.py
```

## Xử lý lỗi thường gặp

### Catalog Gold không xuất hiện

Kiểm tra property đã được nạp:

```powershell
docker exec asus-spark-iceberg-spark-master-o3fs-1 `
  /opt/spark/bin/spark-sql --master local[1] `
  -e "SET spark.sql.catalog.gold_v1_local;"
```

Nếu file trong container còn trỏ tới `spark-master` hoặc thiếu
`gold_v1_local`, hãy build lại image rồi recreate container:

```powershell
docker compose -f compose.yaml build --no-cache spark-master-o3fs spark-worker-o3fs
docker compose -f compose.yaml up -d --force-recreate spark-master-o3fs spark-worker-o3fs
```

### Lỗi Derby `ERROR XSDB6`

Nhiều tiến trình Spark SQL dùng chung embedded Derby metastore có thể gây
lỗi khóa `metastore_db`. Hãy đóng Spark SQL process cũ trước khi chạy lại.
Đây không phải lỗi truy cập Iceberg/O3FS.

### Cảnh báo `NativeCodeLoader` hoặc `HiveConf`

Các cảnh báo này thường không ngăn Spark SQL đọc Iceberg. Hãy dựa vào exit
code và kết quả `SHOW NAMESPACES IN gold_v1_local` để xác nhận truy cập Gold.

## Ghi chú vận hành

Chạy Ozone trước Spark. Kiểm tra `.env`, Docker network dùng chung,
credentials và Git LFS trước khi build nếu image cần Ozone client jars lớn.
