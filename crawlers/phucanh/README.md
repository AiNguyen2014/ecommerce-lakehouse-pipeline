# Phuc Anh Crawler

> Từ 2026-10-18, CLI crawl hiện hành chỉ xuất `products_<category>.json` dạng JSON Lines và marker sau khi hoàn tất; không tạo CSV. Schema 22 trường vẫn giữ nguyên. Mô tả CSV bên dưới áp dụng cho hàm export/batch legacy; dữ liệu cũ không bị xóa.

CLI hiện dùng **streaming theo trang, một category mỗi invocation**. Xem
[hướng dẫn giai đoạn 2](../../docs/crawler_cli_phase2.md) cho range, host lock,
RSS/disk guard và output mới `products_<category>.json/.csv`, `_SUCCESS_<category>`.
`common/` phải nằm cạnh thư mục crawler. Phần output cũ bên dưới là tham chiếu
legacy; dùng contract giai đoạn 2 cho các lệnh `src.main` hiện hành.

## Pilot incremental laptop (13/10/2026)

`--mode incremental` đã hỗ trợ riêng `--category laptop`. `auto/full` vẫn chạy
snapshot. Mode incremental chỉ emit sản phẩm mới hoặc record có thay đổi; JSONL
rỗng/CSV header với `_SUCCESS_laptop` là kết quả thành công khi không có delta.
Giữ enrichment trong SQLite, fetch detail cho new/listing-changed/refresh đến hạn;
không dùng timestamp website chưa kiểm chứng, không delist từ bounded scan.

Thêm `--state-path <sqlite-file>` và `--detail-refresh-hours 168` (mặc định).
`--max-products` giới hạn item được xét trong mode incremental; refresh chỉ áp dụng
cho item được xét lại. `--listing-only`/`--parse-only` không hỗ trợ trong pilot này.
Retry batch của chính ledger tự đọc raw đã sở hữu; ledger mới không nhận raw cũ.
State chỉ commit sau marker và kiểm tra hashes. Replay cùng batch/contract không
crawl/ghi lại; retry cũ không thể ghi đè state mới hơn.

Kết quả live: 4 → 1 HTTP requests, 3 → 0 detail calls; replay 0 HTTP và giữ hashes.
[Báo cáo, CLI Docker, output/state và giới hạn triển khai](../../docs/phucanh_incremental_pilot_results.md).
DAG đã hỗ trợ `mode=incremental` + `state_profile` cho Phúc Anh/laptop;
full vẫn mặc định. [Kết quả UI và mẫu +24/+48/+72h](../../docs/airflow_incremental_pilot_results.md).


Crawler độc lập: tải HTML danh mục và chi tiết, parse sản phẩm, chuẩn hóa
22 trường và ghi batch JSON Lines/CSV. Phần mapper/writer kế thừa quy ước
của CellphoneS và Phong Vũ; tải HTTP, JSON-LD và batch partitions theo
cách tổ chức của FPT Shop. Mỗi thư mục có bản code riêng.

## Cấu trúc

```text
config/categories.py          Category và URL
src/crawler.py                Tải HTML danh mục, retry và phân trang
src/product_detail_crawler.py Crawl chi tiết và lưu HTML theo hash URL
src/parser.py                 Parse listing/detail HTML và JSON-LD
src/mapper.py                 Map về schema chuẩn 22 fields
src/writer.py                 Ghi JSONL, CSV và _SUCCESS
src/main.py                   CLI
src/incremental.py            Executor delta pilot, reuse shared lock/guard/writer
src/incremental_state.py      Fingerprints, SQLite candidates/commit/recovery
src/observation.py            Audit ba ID cố định; không advance ledger
data/raw/                     HTML raw và JSON API công khai
data/processed/               Batch output chuẩn hóa
tests/test_mapper.py          Mapper/writer tests
tests/test_parser.py          Parser, phân trang, cache và retry tests
tests/fixtures/               Mẫu dữ liệu thực tế đã rút gọn
```

## Cài đặt và chạy

Chạy từ `D:\lakehouse-pipelines\crawlers\phucanh`.
Dùng Python 3.10 trở lên và cài dependencies vào môi trường riêng:

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m src.main --category laptop --max-products 5 --max-pages 1
```

Liệt kê danh mục đã cấu hình trước khi chọn một category:

```powershell
python -m src.main --list-categories --json
```

Mặc định tối đa 10 trang mỗi danh mục, không giới hạn số sản phẩm trong
các trang đó. Tăng `--max-pages` nếu cần thu thập nhiều hơn. `--max-products`
giới hạn mỗi danh mục; 0 nghĩa là không giới hạn. Đây là snapshot theo
giới hạn đã chọn, không bảo đảm toàn bộ catalog của website.

- `--listing-only`: chỉ đọc dữ liệu danh mục, bỏ qua tải chi tiết.
- `--parse-only`: chỉ dùng cache, không gửi HTTP request.
- `--timeout`: timeout mỗi request, mặc định 30 giây.
- `--max-retries`: số lần thử lại lỗi kết nối, HTTP 429/5xx; mặc định 3.
- `--delay-ms`: nghỉ giữa request, mặc định 1000 ms.
- `--batch-date YYYY-MM-DD`: ngày partition, mặc định ngày UTC.
- `--run-id VALUE`: định danh batch, mặc định timestamp UTC.

Ví dụ tải rồi parse lại cùng dữ liệu:

```powershell
python -m src.main --category laptop --max-products 5 --max-pages 1 --batch-date 2026-10-10 --run-id demo
python -m src.main --category laptop --max-products 5 --max-pages 1 --batch-date 2026-10-10 --run-id demo --parse-only --output-root data/reparsed
```

Parse lại phải dùng cùng category, batch-date, run-id và giới hạn ban đầu.
Nếu lần đầu dùng `--listing-only`, lần parse lại cũng cần tùy chọn đó vì
chưa có cache chi tiết. Output batch đã tồn tại sẽ bị từ chối; dùng output-root mới để parse lại.

## Danh mục

- `laptop`: [/may-tinh-xach-tay-laptop.html](https://www.phucanh.vn/may-tinh-xach-tay-laptop.html)
- `computer_components`: [/linh-kien-pc-lap-rap.html](https://www.phucanh.vn/linh-kien-pc-lap-rap.html)
- `computer_monitors`: [/man-hinh-may-tinh.html](https://www.phucanh.vn/man-hinh-may-tinh.html)
- `desktop_computers`: [/may-tinh-dong-bo.html](https://www.phucanh.vn/may-tinh-dong-bo.html)
- `accessories`: [/gian-hang-phu-kien.html](https://www.phucanh.vn/gian-hang-phu-kien.html)

Parser đọc `.p-item-group` và liên kết “Tiếp theo”. Với danh mục nhóm không có card HTML, crawler lấy `CATEGORY_ID` từ trang và gọi API công khai `/ajax/get_json.php` giống JavaScript của website. JSON gốc được lưu cạnh HTML, hỗ trợ parse lại offline.

## Output và schema

```text
data/raw/batch_date=<date>/run_id=<run-id>/
├── <category>/page-0001.html
├── <category>/api-page-0001.json  # danh mục nhóm
└── details/<sha256-product-url>.html

data/processed/ingest_date=<date>/batch=<run-id>/
├── products.json
├── products.csv
└── _SUCCESS
```

`products.json` là JSON Lines (mỗi sản phẩm một dòng).
CSV dùng UTF-8 BOM, giữ đúng thứ tự 22 trường:

```text
source, marketplace, category, item_id, brand, sku, product_name,
original_price, discount_percent, price, currency, condition,
stock_quantity, specifications, description, rating, review_count,
is_pre_order, buying_options, image_url, product_url, crawler_at
```

`source="phucanh"`, `marketplace="VN"`, `currency="VND"`,
`condition="New"`, `buying_options=["FIXED_PRICE"]`.
`item_id` ưu tiên product ID, id, rồi SKU. Thiếu dữ liệu là null trong
JSONL và ô trống trong CSV; dictionary/list trong CSV được serialize JSON.
Giá liên hệ và khoảng giá không bị gán giá giả. Trạng thái còn hàng
không được dùng làm số lượng tồn kho. API có số lượng `quantity` thì mới điền `stock_quantity`. JSON-LD ghi thương hiệu nhà bán lẻ `Phucanh` sẽ không được dùng làm hãng sản xuất.

URL trùng được loại bỏ trong một batch; sản phẩm thuộc nhiều danh mục giữ
category đầu tiên. Lỗi tải/parse/cache trả exit code 1 và không có
`_SUCCESS`. Marker chỉ được tạo sau khi cả JSONL và CSV ghi thành công;
marker cũ được xóa khi chạy lại.

## Kiểm thử

```powershell
python -m unittest discover -s tests -v
```

Fixtures lấy từ các trang công khai ngày 2026-10-10, chỉ giữ phần cần
cho regression tests. URL/HTML/API có thể thay đổi; cập nhật parser và
fixtures khi website đổi cấu trúc. Kiểm tra log trong `logs/` khi có lỗi.

Tham khảo API thư viện: [Requests: timeout và lỗi HTTP](https://requests.readthedocs.io/en/latest/user/quickstart/#timeouts),
[Beautiful Soup: CSS selectors](https://www.crummy.com/software/BeautifulSoup/bs4/doc/#css-selectors).
