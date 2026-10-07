# Lakehouse Pipelines

Monorepo thu thập dữ liệu sản phẩm công nghệ từ ba nhà bán lẻ Việt Nam và
eBay, chuẩn hóa về cùng một schema để đưa vào Spark Bronze, dbt Silver/Gold,
Iceberg, Trino và các ứng dụng recommendation/chatbot.

## Kiến trúc dữ liệu

```text
CellphoneS / FPT Shop / Phong Vũ / eBay
                  |
                  v
             Crawler CLI
                  |
       +----------+----------+
       |                     |
       v                     v
  data/raw/             data/processed/
  HTML/API raw          JSONL + CSV + _SUCCESS
                               |
                               v
                 Airflow -> Ozone/S3 -> Spark Bronze
                               |
                         dbt Silver/Gold
                               |
                        Iceberg -> Trino
```

`data/raw` giữ dữ liệu gốc để có thể parse lại. `data/processed` chứa snapshot
đã chuẩn hóa, có thể upload đệ quy lên Apache Ozone thông qua S3 Gateway.

## Các crawler

### [crawlers/cellphones/](D:/lakehouse-pipelines/crawlers/cellphones/)

Crawler CellphoneS dùng Playwright để tải trang danh mục và hỗ trợ crawl
trang chi tiết sản phẩm.

- `config/categories.py`: category và URL.
- `src/crawler.py`: tải HTML danh mục.
- `src/product_detail_crawler.py`: enrich SKU, giá, rating và thông số.
- `src/parser.py`: parse HTML, không chịu trách nhiệm định nghĩa schema chung.
- `src/mapper.py`: map record CellphoneS sang 22 fields chuẩn.
- `src/writer.py`: ghi JSONL, CSV UTF-8 BOM và `_SUCCESS`.
- `data/raw/`: HTML danh mục.
- `data/processed/`: batch output chuẩn hóa.

Chạy:

```powershell
Push-Location crawlers\cellphones
python -m src.main laptop --max-clicks 30 --delay-ms 1000
Pop-Location
```

CellphoneS hiện yêu cầu truyền một category. Để crawl toàn bộ category, chạy
lần lượt các category được liệt kê trong `crawlers\cellphones\README.md`.
Thêm `--listing-only` để không crawl trang chi tiết, hoặc `--parse-only` để
parse lại HTML đã lưu.

### [crawlers/fptshop/](D:/lakehouse-pipelines/crawlers/fptshop/)

Crawler FPT Shop dùng session HTTP và parser detail để lấy JSON-LD, giá, brand,
rating, description và specifications.

- `config/categories.py`: category và URL.
- `src/crawler.py`: crawl category/detail và lưu raw HTML.
- `src/parser.py`: parse JSON-LD, selector HTML và thông số.
- `src/mapper.py`: chuẩn hóa giá, discount và record về 22 fields.
- `src/writer.py`: ghi JSONL, CSV UTF-8 BOM và `_SUCCESS`.
- `data/raw/`: HTML category/detail.
- `data/processed/`: batch output chuẩn hóa.

Chạy:

```powershell
Push-Location crawlers\fptshop
python -m src.main
Pop-Location
```

Không truyền `--category` để chạy tất cả category trong cấu hình. Có thể thêm
`--max-pages` và `--max-products` để giới hạn lần chạy thử.

### [crawlers/phongvu/](D:/lakehouse-pipelines/crawlers/phongvu/)

Crawler Phong Vũ tải HTML category bằng HTTP và đọc danh sách sản phẩm từ
`__NEXT_DATA__`.

- `config/categories.py`: category và URL.
- `src/crawler.py`: HTTP fetch và lưu raw HTML.
- `src/parser.py`: đọc `__NEXT_DATA__`.
- `src/mapper.py`: map record Phong Vũ về 22 fields chuẩn.
- `src/writer.py`: ghi JSONL, CSV UTF-8 BOM và `_SUCCESS`.
- `data/raw/`: HTML category.
- `data/processed/`: batch output chuẩn hóa.

Chạy:

```powershell
Push-Location crawlers\phongvu
python -m src.main
Pop-Location
```

Không truyền `--category` vì Phong Vũ mặc định crawl tất cả category trong
`config/categories.py`.

Parser có thể chạy độc lập để parse lại một batch raw:

```powershell
python -m src.parser `
  --input data\raw\batch_date=2026-10-07\run_id=manual `
  --output data\processed\ingest_date=2026-10-07\batch=manual
```

### [crawlers/ebay/](D:/lakehouse-pipelines/crawlers/ebay/)

Crawler eBay dùng Browse API chính thức, OAuth application token, nhiều
marketplace và keyword cấu hình bằng YAML.

- `config/marketplaces.yaml`: marketplace primary/secondary.
- `config/keywords.yaml`: category và keyword.
- `crawler/auth.py`: token và refresh sau HTTP 401.
- `crawler/rate_limiter.py`: daily call budget theo UTC.
- `crawler/state_store.py`: incremental state theo seller revision.
- `crawler/search.py`, `crawler/item_detail.py`: Browse API wrappers.
- `crawler/mapper.py`, `crawler/writer.py`: schema và output chuẩn.
- `data/` hoặc output root cấu hình: dữ liệu batch eBay.

Đọc hướng dẫn đầy đủ tại [crawlers/ebay/README.md](D:/lakehouse-pipelines/crawlers/ebay/README.md).

## Schema chuẩn

Tất cả crawler ghi đúng 22 fields theo cùng thứ tự:

```text
source, marketplace, category, item_id, brand, sku, product_name,
original_price, discount_percent, price, currency, condition,
stock_quantity, specifications, description, rating, review_count,
is_pre_order, buying_options, image_url, product_url, crawler_at
```

Quy ước chính:

- Cột không có dữ liệu là `null` trong JSONL.
- Ô tương ứng trong CSV là chuỗi rỗng.
- `specifications` và `buying_options` là JSON text trong CSV.
- CSV dùng UTF-8 with BOM để mở đúng tiếng Việt trong Excel.
- Crawler Việt Nam dùng `marketplace="VN"`, `currency="VND"`,
  `condition="New"`.
- `item_id` ưu tiên product ID nếu nguồn cung cấp, sau đó fallback về `sku`.
- `rating` và `review_count` của eBay luôn là `null`.

## Batch output

Mỗi lần chạy tự sinh `batch_date`/`ingest_date` và `run_id`/`batch` theo thời
điểm chạy. Có thể truyền thủ công các giá trị này khi cần tái lập hoặc truy
vết một batch cụ thể:

```text
crawlers/<name>/data/
├── raw/
│   └── batch_date=YYYY-MM-DD/run_id=<run-id>/
└── processed/
    └── ingest_date=YYYY-MM-DD/batch=<run-id>/
        ├── products.json
        ├── products.csv
        └── _SUCCESS
```

`products.json` là JSON Lines, không phải một JSON array. `_SUCCESS` chỉ xuất
hiện sau khi cả JSONL và CSV ghi thành công. Batch cũ không bị xóa khi chạy
batch mới.

## Cài đặt

Có thể cài dependency riêng trong từng crawler hoặc dùng virtual environment
chung:

```powershell
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m playwright install chromium
```

Khi chạy module Python, thực hiện từ thư mục crawler tương ứng để các import
`config` và `src` được resolve đúng.

## Kiểm thử

Mỗi crawler có mapper/writer tests:

```powershell
Push-Location crawlers\cellphones
python -m unittest discover -s tests -v
Pop-Location

Push-Location crawlers\fptshop
python -m unittest discover -s tests -v
Pop-Location

Push-Location crawlers\phongvu
python -m unittest discover -s tests -v
Pop-Location
```

Các test kiểm tra exact schema, kiểu dữ liệu chính, timestamp ISO 8601, nested
JSON serialization và `_SUCCESS`.

## Airflow và Apache Ozone

Airflow có thể gọi CLI của từng crawler với batch date/run ID do DAG sinh ra.
Chỉ upload các batch đã có `_SUCCESS`.

Khi đưa lên Ozone S3 Gateway, giữ nguyên partition path:

```text
landing/<source>/products/ingest_date=<date>/batch=<batch>/
```

Ví dụ dùng AWS CLI tương thích S3:

```powershell
aws s3 cp crawlers\phongvu\data\processed\ingest_date=2026-10-07\batch=manual `
  s3://landing/phongvu/products/ingest_date=2026-10-07/batch=manual/ `
  --recursive --endpoint-url $env:OZONE_S3_ENDPOINT
```

Credential Ozone không được commit vào repository. Cấu hình chúng qua
environment variables hoặc secret backend của Airflow.
