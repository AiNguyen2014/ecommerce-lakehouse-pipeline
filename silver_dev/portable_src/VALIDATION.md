# Phạm vi kiểm chứng

Ngày chuẩn bị: 22/10/2026.

- Image Spark 3.5.7 + Iceberg 1.10.0 cùng Dockerfile/JAR này đã qua smoke test headless trên máy cũ: tạo/đọc/ghi bảng, MERGE chạy lại, schema evolution. Kết quả này không xác nhận Spark UI tương tác.
- Gói portable được kiểm tra sau khi tạo: checksum từng thành phần, 3 JSONL đúng hash và 279 dòng, chạy `lab.ps1 verify` từ đường dẫn có khoảng trắng, từ chối input bị sửa, parse PowerShell và render Docker Compose độc lập với repo cũ.
- Chưa build/chạy gói portable trên máy mới. Máy cũ thiếu RAM nên không dùng nó để xác nhận phiên UI/SQL mới. Không có chứng nhận toàn pipeline Airflow/Ozone/dbt hoặc Silver.

## Khi chạy trên máy mới

Ghi kết quả thực tế vào `MY_OBSERVATIONS.md`: doctor PASS; build thành công; startup đọc 279 dòng; Spark UI HTTP phục vụ tại localhost:4040; bài append cho 279 rồi 558; MERGE giả lập vẫn 2 dòng; sau thoát/mở lại vẫn đọc được bảng. Nếu lỗi, gửi nội dung lỗi cùng bước đang làm, không gửi thông tin đăng nhập Docker.
