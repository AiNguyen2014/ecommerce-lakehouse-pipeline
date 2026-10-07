# Phong Vu Crawler

Dự án Python để crawl dữ liệu sản phẩm từ website Phong Vũ theo từng category, lưu HTML raw và chuyển đổi thành dữ liệu đã xử lý ở dạng JSON/CSV phục vụ phân tích hoặc import vào hệ thống khác.

## Mục tiêu

- Thu thập dữ liệu sản phẩm từ các category trên Phong Vũ.
- Lưu HTML raw để có thể xử lý lại sau này.
- Parse dữ liệu từ `__NEXT_DATA__` của trang Next.js.
- Chuẩn hóa dữ liệu sản phẩm thành schema nhất quán.
- Xuất mỗi batch sang JSON Lines và CSV theo cùng schema với các crawler khác.
- Tạo `_SUCCESS` sau khi hoàn tất cả hai file output.

## Công nghệ sử dụng

- Python 3.13+
- `requests`
- `beautifulsoup4`
- `lxml`
- `pandas`
- `python-dotenv`
- `playwright`

## Cấu trúc thư mục

```text
PhongVu_Crawler/
├── .venv/                     # Môi trường ảo Python
├── config/
│   └── categories.py         # Danh sách category và URL tương ứng
├── data/
│   ├── raw/                  # HTML thô sau khi crawl
│   └── processed/            # Các batch JSONL + CSV chuẩn hóa
├── logs/                     # Thư mục log (nếu cần mở rộng)
├── src/
│   ├── __init__.py
│   ├── crawler.py            # Logic crawl HTML từ website
│   ├── parser.py             # Logic parse __NEXT_DATA__ -> parsed records
│   ├── mapper.py             # Map parsed records to the shared 22-field schema
│   ├── writer.py             # Write JSONL, CSV and _SUCCESS
│   ├── main.py               # CLI crawl category
│   └── data_description.txt  # Mô tả dữ liệu đầu ra bằng tiếng Việt
├── .env                      # Cấu hình môi trường và tham số crawl
├── .gitignore
├── requirements.txt          # Danh sách dependencies
├── README.md                 # Tài liệu tổng quan dự án
└── ...
```

## Vai trò từng thành phần

### 1. `config/categories.py`
Chứa các category cần crawl, ví dụ:

- laptop
- apple
- pc
- monitor
- components
- mobile_devices_and_tablets
- pc_components
- accessories
- home_appliances
- clearance_items

Mỗi category tương ứng với một URL chính xác trên website Phong Vũ.

### 2. `src/crawler.py`
Chứa logic:

- tạo session HTTP
- gửi request tới URL category
- thiết lập User-Agent
- lưu HTML raw vào thư mục `data/raw`

### 3. `src/parser.py`
Chứa logic:

- đọc file HTML raw
- trích xuất `__NEXT_DATA__`
- parse dữ liệu JSON từ trang Next.js
- parse dữ liệu sản phẩm để mapper xử lý
- ghi batch chuẩn hóa thông qua `mapper.py` và `writer.py`

### 4. `src/main.py`
CLI để crawl raw HTML và parse ngay batch vừa crawl cho toàn bộ category hoặc
một category cụ thể.

### 5. Batch processed output

Mỗi lần chạy tạo:

```text
data/processed/ingest_date=YYYY-MM-DD/batch=YYYYMMDDTHHMMSSZ/
├── products.json   # JSON Lines, một product object mỗi dòng
├── products.csv    # UTF-8 with BOM
└── _SUCCESS        # chỉ tạo sau khi cả hai file ghi thành công
```

Batch này có thể đồng bộ lên Apache Ozone mà không cần đổi cấu trúc thư mục.
CSV của batch dùng cho:

- phân tích dữ liệu
- import vào Excel / Power BI
- lọc sản phẩm theo brand, category, giá, SKU...

## Cách cài đặt

1. Tạo môi trường ảo:

```bash
python -m venv .venv
```

2. Kích hoạt môi trường ảo:

- Windows PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

- Windows CMD:

```cmd
.venv\Scripts\activate.bat
```

3. Cài dependencies:

```bash
python -m pip install --upgrade pip
pip install -r requirements.txt
```

## Cách chạy

### Crawl toàn bộ categories

Chạy từ thư mục `crawlers/phongvu`:

```bash
cd crawlers\phongvu
python -m src.main
```

Không cần truyền `--category all` vì `all` là giá trị mặc định. Lệnh trên sẽ:

1. Tự động crawl tất cả categories trong `config/categories.py`.
2. Tự động sinh `batch_date` và `run_id` theo thời điểm chạy.
3. Lưu HTML raw vào `data/raw/batch_date=.../run_id=.../`.
4. Parse ngay batch vừa crawl và ghi `products.json`, `products.csv`, `_SUCCESS` vào `data/processed/ingest_date=.../batch=.../`.

Nếu đang đứng sẵn trong thư mục `crawlers/phongvu`, chỉ cần chạy:

```bash
python -m src.main
```

Hoặc chỉ crawl một category cụ thể:

```bash
python -m src.main --category laptop

# Batch output không ghi đè dữ liệu của lần chạy trước
python -m src.main --category laptop --batch-date 2026-09-29 --run-id 20260929T090000Z
```

### Parse dữ liệu HTML thành JSON/CSV

```bash
python -m src.parser
```

## Schema dữ liệu sản phẩm

Mỗi dòng JSONL có đúng 22 field theo thứ tự chuẩn dùng chung với CellphoneS,
FPT Shop và eBay:

```text
source, marketplace, category, item_id, brand, sku, product_name,
original_price, discount_percent, price, currency, condition,
stock_quantity, specifications, description, rating, review_count,
is_pre_order, buying_options, image_url, product_url, crawler_at
```

Phong Vũ dùng `marketplace="VN"`, `currency="VND"`, `condition="New"` và
`buying_options=["FIXED_PRICE"]`. Field không được website cung cấp là `null`
trong JSONL và ô trống trong CSV. `item_id` ưu tiên `product_id`, `id`, rồi
fallback về `sku`.

## Lưu ý

- Dữ liệu crawl là snapshot của thời điểm chạy script.
- URL và cấu trúc HTML của website có thể thay đổi theo thời gian.
- Nếu website thay đổi layout hoặc JSON schema, cần cập nhật parser tương ứng.
- Nên kiểm tra lại file `data/raw` và `data/processed` sau mỗi lần crawl để đảm bảo dữ liệu hợp lệ.

## Ghi chú cho người phát triển

Dự án này tập trung vào việc:

- crawl dữ liệu thương mại điện tử
- chuyển đổi dữ liệu website thành file có thể phân tích
- làm nền tảng cho các bước tiếp theo như: lọc mặt hàng, phân tích giá, thống kê brand, chuẩn hóa dữ liệu, hoặc làm dữ liệu đầu vào cho các hệ thống AI/BI.

## Tài liệu bổ sung

- Xem file `src/data_description.txt` để hiểu rõ schema dữ liệu và ý nghĩa từng cột.
- Xem `config/categories.py` để cập nhật danh sách category mới nếu cần.
