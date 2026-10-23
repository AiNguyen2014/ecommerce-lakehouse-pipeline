# Tự trải nghiệm Spark + Iceberg trước khi thiết kế Silver

Mục tiêu: bạn tự đọc dữ liệu, chạy SQL, quan sát job và xem bảng thay đổi qua snapshot. Đây là **phòng thực hành**, chưa chốt schema, khóa sản phẩm hay quy tắc Silver.

## Bạn sẽ nhìn thấy hệ thống hoạt động ra sao?

```mermaid
flowchart LR
    B["3 file Bronze JSONL\n279 quan sát, chỉ đọc"] --> S["Spark SQL\nđọc file → lập plan → chạy task"]
    C["Bạn gõ SQL trong PowerShell"] --> S
    S --> U["Spark UI localhost:4040\nSQL / Jobs / Stages / Executors"]
    S --> I["Iceberg\nquản lý schema, snapshot và commit"]
    I --> M["Hadoop catalog + metadata\ntra cứu bảng và file thuộc snapshot"]
    I --> P["File dữ liệu Parquet\nwarehouse dev trên ổ D"]
    P --> S
```

Spark là engine thực thi. Iceberg là định dạng bảng và thư viện được Spark nạp, nên bạn dùng Iceberg ngay trong container Spark. Hadoop catalog trong bài này tra cứu bảng bằng filesystem local. Spark UI hiển thị cách engine chạy SQL; dùng câu lệnh SQL để xem dữ liệu và snapshot của bảng.

## 1. Khởi động

Mở Docker Desktop, chờ Engine hoạt động. Chuẩn bị ít nhất **4 GiB RAM khả dụng** cho Windows và WSL theo ngưỡng đã duyệt. Không cần build lại image hoặc cài thêm phần mềm cho bài này.

Mở PowerShell tại repository:

```powershell
cd D:\lakehouse-pipelines
.venv/Scripts/python.exe -B -m silver_dev.lab shell
```

Lệnh kiểm tra tài nguyên, hash nguồn và cấu hình trước khi tạo container. Nếu hiện `BLOCKED`, xử lý nguyên nhân ghi trên màn hình rồi chạy lại; **chưa có UI khi lệnh bị chặn**. Không tự đổi ngưỡng RAM hoặc chạy vòng qua guard.

Chờ dấu nhắc `spark-sql>` và kết quả `BRONZE_INPUT_ROWS` = **279**. Mở trình duyệt:

**http://localhost:4040**

Giữ nguyên cửa sổ PowerShell này trong suốt bài thực hành. Spark UI tồn tại khi ứng dụng Spark đang chạy. Cổng chỉ mở trên máy bạn; network của demo là internal. Các container Airflow đang có không được khởi động bởi lệnh này.

## 2. Đọc dữ liệu, chưa ghi bảng

Tại `spark-sql>`, nhập:

```sql
SOURCE /workspace/learning/sql/01_explore.sql;
```

Bạn sẽ thấy ba file, mỗi file **93 dòng**, và 10 quan sát ví dụ. `price_text` là cách trích chuỗi để xem nhanh; `raw_json` vẫn chứa nội dung JSON gốc. Đây chưa phải quy tắc parse giá hoặc schema Silver. Các quan sát ở ba ngày có thể lặp cùng listing.

Trong trình duyệt:

| Tab Spark UI | Bạn quan sát gì? |
|---|---|
| SQL / DataFrame | Chọn câu query vừa chạy; xem physical plan và các bước scan/aggregate/exchange |
| Jobs | Query nào đã tạo job; thời gian và trạng thái |
| Stages | Các stage/task xử lý phân vùng dữ liệu |
| Executors | Driver trong chế độ local; mức sử dụng tài nguyên |
| Environment | Cấu hình master, memory, extensions, catalog |
| Storage | RDD/DataFrame được cache nếu có; danh sách này không phải danh sách toàn bộ bảng Iceberg |

Nếu Jobs/Stages chạy quá nhanh, xem mục completed; không cần tạo workload lớn chỉ để kéo dài animation.

## 3. Tạo một bảng Iceberg thử nghiệm

```sql
SOURCE /workspace/learning/sql/02_copy_to_iceberg.sql;
```

File tạo `silver_local.playground.bronze_copy` gồm đường dẫn input và raw JSON, rồi append 279 quan sát. Trong warehouse mới, số dòng trước/sau sẽ là **0 → 279**. Nếu từng làm bài này, hãy đọc `BEFORE_APPEND`; mỗi lần chạy lại thêm **279** dòng.

Bạn vừa thấy ba lớp cùng hoạt động: Spark tính dữ liệu cần ghi; Iceberg commit một trạng thái bảng mới; Parquet và metadata được lưu xuống ổ đĩa.

Đọc lại bảng:

```sql
SELECT count(*) FROM silver_local.playground.bronze_copy;
SELECT input_file, raw_json FROM silver_local.playground.bronze_copy LIMIT 3;
```

Tên bảng và hai cột này chỉ phục vụ học cơ chế. Chưa chọn grain/identity hay transformation Silver.

## 4. Xem snapshot và file vật lý

```sql
SOURCE /workspace/learning/sql/03_snapshots_and_files.sql;
```

Quan sát snapshot ID, thời điểm commit, operation và total_records. Bảng `.files` cho biết file dữ liệu nào đang thuộc trạng thái hiện tại. Không sửa tay các file metadata.

Ở một PowerShell khác, xem thư mục dev:

```powershell
Get-ChildItem D:\lakehouse-pipelines\silver_dev\runtime\lab\warehouse -Recurse -File |
    Select-Object FullName,Length
```

Bạn sẽ thấy dữ liệu `.parquet`, metadata JSON và manifest Avro. Warehouse của phòng thực hành này tách khỏi warehouse smoke test trước đó; source `data/processed` vẫn là bind chỉ đọc.

## 5. Tự thấy điều gì xảy ra khi append lại

Chạy lại:

```sql
SOURCE /workspace/learning/sql/02_copy_to_iceberg.sql;
SOURCE /workspace/learning/sql/03_snapshots_and_files.sql;
```

Với bảng mới ở bước 3, số dòng sẽ từ **279 → 558**. Đây là hành vi cố ý minh họa blind append. Quan sát snapshot mới và `total_records`. Không áp dụng cách append lặp này làm chiến lược retry của pipeline thật.

Thử time travel: chép một snapshot ID cũ từ kết quả bước 4, thay `<snapshot_id>` trong câu sau bằng **số cụ thể**, rồi chạy:

```sql
SELECT count(*)
FROM silver_local.playground.bronze_copy VERSION AS OF <snapshot_id>;
```

Snapshot đầu thường cho 279 dòng, còn snapshot sau append lại cho 558 dòng. Bạn đang hỏi trạng thái bảng tại một commit, không suy ra khoảng hiệu lực giá ngoài website.

## 6. So sánh với MERGE chạy lại

```sql
SOURCE /workspace/learning/sql/04_merge_synthetic.sql;
SOURCE /workspace/learning/sql/04_merge_synthetic.sql;
```

Hai lượt dùng cùng hai **ID giả lập**. Lượt đầu bảng mới có 2 dòng; lượt sau vẫn 2. Snapshot có thể tăng dù số dòng không tăng. SQL cần điều kiện match và thư viện/extension phù hợp; Iceberg không tự chọn khóa sản phẩm cho bạn. Bài này chưa dùng native item_id/URL/SKU làm khóa thật.

## 7. Kết thúc và mở lại

```sql
quit;
```

Container thực hành được xóa sau khi thoát; bảng/files trong `silver_dev/runtime/lab/` vẫn còn. UI sẽ ngừng phục vụ. Khởi động lại bằng lệnh bước 1 rồi dùng SQL đọc bảng cũ; dữ liệu bền vững khác với tiến trình Spark.

Nếu cửa sổ bị treo, ở PowerShell khác dùng:

```powershell
.venv/Scripts/python.exe -B -m silver_dev.lab stop
```

Lệnh chỉ dừng container có đúng tên và label project học tập. Không xóa warehouse, không dừng Airflow/Ozone. Nếu cổng 4040 đang được ứng dụng khác dùng, launcher báo lỗi; không tự chiếm hoặc chuyển cổng.

## 8. Ghi nhận trước khi bàn thiết kế Silver

Ghi vào [MY_OBSERVATIONS.md](MY_OBSERVATIONS.md): bước nào bạn đã chạy, số dòng trước/sau, snapshot bạn thấy, thao tác nào chưa rõ, bạn muốn truy vấn gì trên dữ liệu thật. Sau trải nghiệm này mới quay lại thảo luận schema, grain, keys và chất lượng Silver.

## Trạng thái kiểm chứng và lệnh tự kiểm tra

Spark/Iceberg image đã qua smoke test ở Checkpoint B. Cấu hình interactive/Spark UI mới là một profile riêng: kết quả unit/render và runtime của profile này được ghi ở `STATUS.md`, không mặc định kế thừa chứng nhận UI từ smoke test tắt UI.

Khi có đủ RAM, có thể tự chạy bài kiểm tra không tương tác:

```powershell
.venv/Scripts/python.exe -B -m silver_dev.lab check
```

Lệnh đọc đủ 279 dòng, MERGE dữ liệu giả lập hai lần và kiểm tra HTTP của Spark UI khi job đang chạy; ghi bằng chứng dưới `silver_dev/reports/<run>/`. Đây không phải triển khai Silver hoặc kiểm thử full pipeline Airflow/Ozone/dbt.

Tài liệu gốc: [Spark SQL CLI](https://spark.apache.org/docs/3.5.7/sql-distributed-sql-engine-spark-sql-cli.html), [Spark UI](https://spark.apache.org/docs/3.5.7/monitoring.html), [Iceberg metadata/time travel](https://iceberg.apache.org/docs/1.10.0/spark-queries/). Cách bind UI dựa trên [source Spark 3.5.7 WebUI](https://github.com/apache/spark/blob/v3.5.7/core/src/main/scala/org/apache/spark/ui/WebUI.scala): profile dùng bind trong container và chỉ publish loopback trên host.
