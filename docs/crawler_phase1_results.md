# Kết quả triển khai giai đoạn 1 — 2026-10-10

Đã triển khai trong scope người dùng xác nhận: common config/CLI, chuyển bảy
entrypoint sang một unit, discovery/dry-run không cần dependency hoặc credential.

| Nguồn | Inventory giữ nguyên / được chuẩn hóa | Đơn vị thực thi |
|---|---:|---|
| CellphoneS | 12 URL | một category; giữ positional alias |
| Phong Vũ | 11 URL | một category; parse đúng HTML được chọn |
| FPT Shop | 13 URL | một category; giữ key laptops |
| Hoàng Hà | 8 URL | một category |
| Phúc Anh | 14 URL | một category |
| Thuận Computer | 14 URL | một category |
| eBay | 480 unit từ 12 marketplace × 40 keyword | một marketplace × keyword; 160 enabled |

Common chỉ có config.py, cli.py và tests. Các module streaming/state/guard chưa
được tạo. Category modules là pure data. Entry runtime nhập thư viện HTTP/browser
sau discovery/validation. Không sửa selectors, JSON-LD/__NEXT_DATA__, API mapping,
schema22, DAG hoặc dữ liệu lịch sử. Những thay đổi parser đã có trước lượt này
được giữ nguyên.

`--batch-id`, `--output-root`, `--log-level`, list/tier/json và dry-run hoạt động.
Flags chưa nối ở giai đoạn 2/3 bị từ chối trước request. Output/raw batch tồn tại
bị từ chối trước crawl để bảo vệ file cũ. Output filename chưa tách category,
do đó cần ID riêng cho từng invocation cùng nguồn; atomic retry chưa có.

eBay giữ đường dẫn budget chung state/ebay.sqlite3 cho mọi unit; sửa _connect
đóng kết nối sau commit/rollback vì context manager SQLite ban đầu không tự đóng
handle trên Windows. Không đổi logic reserve hoặc giới hạn quota.

Đã chạy 72 tests: 64 tests hiện có trên bảy nguồn (2 + 2 + 2 + 18 + 19 + 18 + 3),
và 8 tests common. Tất cả đạt. Dùng native Python của venv FPT Shop; chạy tests
từng nguồn tuần tự. Common bao gồm subprocess với -S để chứng minh CLI không
cần site-packages; runtime probe stub network/browser nhưng chạy orchestration
thật, kiểm tra URL/unit được chọn, một search page eBay và SQLite quota thực
chia sẻ qua hai unit, dừng đúng safety margin. Test file protection xác nhận
raw và marker cũ giữ nguyên. git diff --check đạt.

Đây là kiểm tra offline; không chạy crawl toàn catalog, không gọi API eBay thật
và không đo peak RSS. Không tuyên bố RAM đã bounded: category lists, DOM load-more,
state commit sớm của eBay và khả năng nhiều terminal chạy chồng vẫn nằm trong
giai đoạn 2/3. Hướng dẫn vận hành tại [CLI phase 1](crawler_cli_phase1.md).

Checkpoint tiếp theo: xác nhận giai đoạn 2 theo optimization rules §11,
rồi triển khai streaming/atomic writer, host lock và process-tree RSS guard.
