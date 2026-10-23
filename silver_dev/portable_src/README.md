# Spark + Iceberg trên Windows máy mới

Gói thực hành độc lập với repo cũ: Spark 3.5.7, Iceberg 1.10.0, Java 17 trong Docker. Chỉ có một container Spark; Iceberg được nạp như thư viện quản lý bảng. Chưa triển khai transformation Silver hay pipeline Airflow/Ozone/dbt.

## 1. Chuẩn bị máy mới

- Windows x86-64, Docker Desktop đang chạy **Linux containers**, backend **WSL 2**. Xem [cài Docker Desktop](https://docs.docker.com/desktop/setup/install/windows-install/) và [WSL backend](https://docs.docker.com/desktop/features/wsl/).
- Không cần cài Python, Java, Spark hay Ubuntu riêng trên host.
- Máy 16 GB vẫn cần ít nhất **4 GiB RAM khả dụng trên Windows và trong WSL** trước mỗi build/chạy. Container giới hạn 3,5 GiB, driver 2 GiB, 2 CPU; không chạy thêm stack nặng trong lúc học.
- Ít nhất **15 GiB trống** trên ổ giải nén và ổ chứa disk image Docker. Launcher kiểm tra ổ giải nén và ổ Windows; nếu bạn chuyển disk image sang ổ khác, tự kiểm tra ổ đó trong Docker Desktop.
- Lần build đầu cần Internet để tải base image Spark (image sau build khoảng 2 GB). Iceberg JAR đã có sẵn và được kiểm tra SHA256. ZIP không chứa sẵn Docker image.

Chép ZIP qua USB/LAN, giải nén hoàn toàn vào một thư mục, ví dụ `D:\spark_iceberg_lab_windows_20261022`. Không chạy trực tiếp bên trong ZIP và không cần chép cả `D:\lakehouse-pipelines`.

## 2. Khởi chạy bằng PowerShell

Mở PowerShell thường tại thư mục có `lab.ps1` và `compose.yaml`:

```powershell
cd D:\spark_iceberg_lab_windows_20261022
powershell -NoProfile -ExecutionPolicy Bypass -File .\lab.ps1 doctor
powershell -NoProfile -ExecutionPolicy Bypass -File .\lab.ps1 build
powershell -NoProfile -ExecutionPolicy Bypass -File .\lab.ps1 shell
```

Chạy từng dòng, chỉ tiếp tục khi dòng trước thành công. `ExecutionPolicy Bypass` chỉ áp dụng cho tiến trình PowerShell được mở bởi lệnh này, không đổi cấu hình máy vĩnh viễn. Launcher kiểm tra hash gói, RAM, dung lượng; chỉ cho một build/phiên SQL của gói này chạy tại một thời điểm. Không chạy `docker compose up -d`: bài này dùng SQL CLI tương tác.

Nếu doctor dừng do thiếu RAM trong WSL, kiểm tra Settings → Resources và cấu hình WSL theo tài liệu Docker bên trên; tăng hạn mức nếu đang quá thấp, đóng workload không cần thiết rồi chạy doctor lại. Launcher không tự thay `.wslconfig`, restart WSL hay dừng ứng dụng khác. Nếu Docker Desktop không mở được, giải quyết Docker/WSL trước khi build.

Chờ dấu nhắc `spark-sql>` và dòng **BRONZE_INPUT_ROWS = 279**. Mở **http://localhost:4040** trên **máy mới**. Giữ nguyên cửa sổ SQL để UI tiếp tục hoạt động; cổng chỉ được publish trên loopback của máy mới. Nếu 4040 đã bận, đóng phiên demo cũ/ứng dụng do bạn quản lý rồi thử lại.

## 3. Tự thực hành và quan sát

Nhập tại `spark-sql>`:

```sql
SOURCE /workspace/learning/sql/01_explore.sql;
SOURCE /workspace/learning/sql/02_copy_to_iceberg.sql;
SOURCE /workspace/learning/sql/03_snapshots_and_files.sql;
```

Đọc file → lập plan → Spark chạy task → Iceberg commit → Parquet và metadata được ghi vào `runtime/warehouse/` trên máy mới. Theo dõi tab **SQL / Jobs / Stages / Executors** trên Spark UI.

| Bài | Kết quả mong đợi với warehouse mới |
|---|---|
| `01_explore.sql` | 3 file Hoàng Hà laptop, 93 dòng/file, tổng 279 lượt ghi nhận qua 3 ngày; không phải 279 sản phẩm khác nhau |
| `02_copy_to_iceberg.sql` | Bảng `silver_local.playground.bronze_copy`: 0 → 279 dòng |
| Chạy lại `02_copy_to_iceberg.sql` | 279 → 558; minh họa append lặp gây trùng |
| `03_snapshots_and_files.sql` | Xem snapshot, operation, tổng dòng và các file Parquet |
| Chạy `04_merge_synthetic.sql` hai lần | Bảng khác có 2 ID giả lập, chạy lại vẫn 2 dòng |

Hướng dẫn time travel và diễn giải từng bước ở [learning/README.md](learning/README.md). Chạy các lệnh PowerShell xem file ở hướng dẫn đó từ thư mục gốc của gói. Ghi số dòng, snapshot ID và câu hỏi vào [MY_OBSERVATIONS.md](MY_OBSERVATIONS.md) để trao đổi thiết kế Silver sau khi thực hành.

## 4. Thoát và giữ kết quả

Tại SQL CLI, nhập `quit;`. Container được xóa, Spark UI ngừng; bảng và log vẫn còn trong `runtime/`. Lần sau chỉ chạy lại lệnh `shell`, không cần build lại.

Nếu phiên treo, mở PowerShell thứ hai tại thư mục gói:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\lab.ps1 stop
```

Lệnh chỉ dừng container có đúng tên và label của lab. Không xóa warehouse. Không dùng `docker system prune` để dừng demo.

## 5. Thành phần và tình trạng kiểm chứng

`inputs/` chứa đúng ba bản sao Bronze JSONL được kiểm tra hash, mount chỉ đọc. `inputs/provenance.json` ghi đường dẫn gốc để đối chiếu, không phải dependency đường dẫn máy cũ. `vendor/` chứa Iceberg JAR; `config/` và `Dockerfile` cố định phiên bản. `checksums.json` kiểm tra các thành phần bất biến; chỉ `MY_OBSERVATIONS.md` và `runtime/` được sửa trong quá trình học. Nếu muốn sửa SQL, giữ riêng một bản gốc của gói để có thể kiểm chứng lại.

Xem [VALIDATION.md](VALIDATION.md): bản chuyển máy đã được kiểm tra cấu trúc và tính toàn vẹn, **chưa được chạy trên máy mới**. UI tương tác cần được xác nhận trong phiên đầu của bạn. Không có credentials, `.env`, state crawler, raw HTML hoặc warehouse cũ trong gói.
