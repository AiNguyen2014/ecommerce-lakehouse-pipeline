# CellphoneS Crawler

> Từ 2026-10-18, CLI crawl hiện hành chỉ xuất `products_<category>.json` dạng JSON Lines và marker sau khi hoàn tất; không tạo CSV. Schema 22 trường vẫn giữ nguyên. Mô tả CSV bên dưới áp dụng cho hàm export/batch legacy; dữ liệu cũ không bị xóa.

> Từ 2026-10-18, CLI crawl hiện hành chỉ xuất `products_<category>.json` dạng JSON Lines và marker sau khi hoàn tất; không tạo CSV. Schema 22 trường vẫn giữ nguyên. Mô tả CSV bên dưới áp dụng cho hàm export/batch legacy; dữ liệu cũ không bị xóa.

Daily Airflow hiện dùng **HTTP SSR trang đầu** để giảm RAM; CLI standalone vẫn
mặc định browser. Opt-in: `--listing-transport http --max-pages 1 --timeout 25
--max-retries 0`. HTTP chỉ hỗ trợ start/end page 1, giữ nguyên parser/mapper/schema,
không tự fallback browser. `--max-details` giới hạn detail fetch, không cap tổng
listing rows; trang rỗng/challenge/detail thiếu Product JSON-LD báo lỗi.
Raw cache retry và marker vẫn dùng contract chung. [Daily và manifest ingest](../../airflow/README.md).

CLI hiện dùng **streaming theo trang, một category mỗi invocation**. Xem
[hướng dẫn giai đoạn 2](../../docs/crawler_cli_phase2.md) cho range, host lock,
RSS/disk guard và output mới `products_<category>.json/.csv`, `_SUCCESS_<category>`.
`common/` phải nằm cạnh thư mục crawler. Phần output cũ bên dưới là tham chiếu
legacy; dùng contract giai đoạn 2 cho các lệnh `src.main` hiện hành.


Crawler Python thu thập sản phẩm từ các trang danh mục CellphoneS bằng
Playwright, sau đó có thể crawl thêm trang chi tiết để bổ sung SKU, giá,
rating và specifications.

## Cấu trúc

```text
config/categories.py          Category và URL
src/crawler.py                Tải HTML danh mục
src/http_pipeline.py          HTTP SSR first-page adapter, bounded body và same-domain redirects
src/product_detail_crawler.py Crawl trang chi tiết
src/parser.py                 Parse listing/detail HTML
src/mapper.py                 Map về schema chuẩn 22 fields
src/writer.py                 Ghi JSONL, CSV và _SUCCESS
src/main.py                   CLI
data/raw/                     HTML raw
data/processed/               Batch output chuẩn hóa
tests/test_mapper.py          Mapper/writer tests
```

Logic scraping và parsing đặc thù được giữ trong `crawler.py`, `parser.py` và
`product_detail_crawler.py`. `mapper.py` là lớp riêng để downstream không phụ
thuộc vào field name nội bộ như `name`.

## Cài đặt

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
playwright install chromium
```

## Chạy

Chạy từ thư mục `crawlers\cellphones`. CellphoneS hiện yêu cầu truyền tên
category, vì vậy `python -m src.main` không thể tự chạy tất cả category trong
một lệnh duy nhất.

```powershell
python -m src.main laptop
python -m src.main mobile_devices --max-clicks 50 --delay-ms 1500
```

Muốn crawl tất cả category, chạy lần lượt các lệnh sau:

```powershell
$categories = @(
  "mobile_devices", "tablet", "laptop", "audio_devices",
  "recording_microphone", "tech_toys", "camera", "accessories",
  "desktop_computers", "computer_monitors", "printers", "televisions"
)
foreach ($category in $categories) {
  python -m src.main $category
}
```

Mỗi lần chạy sẽ tự sinh `batch-date` và `run-id`. Nếu cần chạy lại dữ liệu
đã lưu, dùng `--parse-only` cùng category tương ứng.

Các tùy chọn:

- `--listing-only`: chỉ dùng dữ liệu trang danh mục, không crawl detail.
- `--parse-only`: parse HTML đã lưu, không tải lại website.
- `--max-details N`: giới hạn số trang detail.
- `--batch-date YYYY-MM-DD`: ngày partition.
- `--run-id VALUE`: định danh batch.

Ví dụ batch có thể truy vết:

```powershell
python -m src.main laptop `
  --batch-date 2026-10-07 `
  --run-id manual-20261007-cellphones
```

## Output

```text
data/raw/batch_date=<date>/run_id=<run-id>/
└── laptop.html

data/processed/ingest_date=<date>/batch=<run-id>/
├── products.json
├── products.csv
└── _SUCCESS
```

`products.json` là JSON Lines, một record mỗi dòng. CSV dùng UTF-8 with BOM.
`_SUCCESS` chỉ được tạo khi cả hai file ghi thành công.

## Schema chuẩn 22 fields

```text
source, marketplace, category, item_id, brand, sku, product_name,
original_price, discount_percent, price, currency, condition,
stock_quantity, specifications, description, rating, review_count,
is_pre_order, buying_options, image_url, product_url, crawler_at
```

CellphoneS dùng:

- `source="cellphones"`
- `marketplace="VN"`
- `currency="VND"`
- `condition="New"`
- `buying_options=["FIXED_PRICE"]`
- `item_id`: product ID nếu có, fallback về `sku`

Field không có dữ liệu là `null` trong JSONL và ô trống trong CSV.
`specifications` và `buying_options` được serialize thành JSON string trong
CSV.

## Kiểm thử

```powershell
python -m unittest discover -s tests -v
```

Test kiểm tra exact key set/order, fallback `item_id`, timestamp ISO 8601,
serialization của specifications, hai output files và `_SUCCESS`.
