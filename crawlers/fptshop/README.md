# FPT Shop Crawler

Crawler Python thu thập HTML category/detail từ FPT Shop bằng HTTP session,
parse JSON-LD và HTML selectors, rồi ghi dữ liệu vào batch chuẩn hóa cho
Spark/lakehouse.

## Cấu trúc

```text
config/categories.py          Category và URL
src/crawler.py                Crawl category/detail và lưu raw HTML
src/parser.py                 Parse JSON-LD, HTML và specifications
src/mapper.py                 Chuẩn hóa về 22 fields
src/writer.py                 Ghi JSONL, CSV và _SUCCESS
src/main.py                   CLI
data/raw/                     HTML category/detail
data/processed/               Batch output chuẩn hóa
tests/test_mapper.py          Mapper/writer tests
```

Parser vẫn chịu trách nhiệm extraction theo cấu trúc FPT Shop. Mapper xử lý
riêng các khác biệt tên field, kiểu giá và discount; writer không phụ thuộc
vào field động từ parser.

## Cài đặt

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

## Chạy

Chạy toàn bộ category trong `config/categories.py` (không cần truyền
`--category`):

```powershell
cd crawlers\fptshop
python -m src.main
```

Lệnh trên tự sinh `batch-date` và `run-id`, đồng thời crawl tất cả category.
Có thể giới hạn số trang hoặc số sản phẩm để chạy thử:

```powershell
python -m src.main --max-pages 2 --max-products 100
```

Chỉ chạy một category:

```powershell
python -m src.main --category mobile_devices
```

`--max-products 0` nghĩa là không giới hạn số sản phẩm mỗi category.

## Output

```text
data/raw/batch_date=<date>/run_id=<run-id>/
└── <category>/...html

data/processed/ingest_date=<date>/batch=<run-id>/
├── products.json
├── products.csv
└── _SUCCESS
```

`products.json` là JSON Lines, một record mỗi dòng. CSV dùng UTF-8 with BOM.
`_SUCCESS` chỉ được tạo sau khi JSONL và CSV ghi thành công.

## Schema chuẩn 22 fields

```text
source, marketplace, category, item_id, brand, sku, product_name,
original_price, discount_percent, price, currency, condition,
stock_quantity, specifications, description, rating, review_count,
is_pre_order, buying_options, image_url, product_url, crawler_at
```

FPT Shop dùng:

- `source="fptshop"`
- `marketplace="VN"`
- `currency="VND"`
- `condition="New"`
- `buying_options=["FIXED_PRICE"]`
- `item_id`: product ID nếu có, fallback về `sku`

Mapper chuyển `price` và `original_price` thành số. Nếu website chỉ có hai
mức giá, `discount_percent` được tính theo:

```text
(original_price - price) / original_price * 100
```

Trạng thái `"Còn hàng"` hoặc `"Hết hàng"` không bị chuyển thành số tồn kho
giả; `stock_quantity` sẽ là `null` nếu không có số lượng chính xác.

## Kiểm thử

```powershell
python -m unittest discover -s tests -v
```

Test kiểm tra exact schema, numeric price/discount, timestamp, nested
serialization, output files và `_SUCCESS`.
