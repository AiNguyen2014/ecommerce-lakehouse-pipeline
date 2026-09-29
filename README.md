# Lakehouse Pipelines

Monorepo thu thập dữ liệu sản phẩm công nghệ từ CellphoneS, FPT Shop, Phong Vu và eBay. Mỗi crawler là một ứng dụng Python độc lập, có virtual environment, dependencies, cấu hình category/keyword, log và thư mục dữ liệu riêng.

Luồng dữ liệu tổng quát:

```text
Website / eBay API
		|
		v
Crawler CLI
		|
		+--> data/raw/batch_date=.../run_id=...   (raw HTML/JSON)
		|
		+--> data/processed/batch_date=.../run_id=... (JSON/CSV)
		|
		v
Airflow DAG --> downstream lakehouse / HDFS / Spark
```

## Cấu trúc thư mục

```text
lakehouse-pipelines/
├── README.md                         # Tài liệu tổng quan và vận hành
├── airflow/
│   └── dags/
│       └── lakehouse_crawlers_batch.py # DAG chạy batch hằng ngày
├── crawlers/
│   ├── cellphones/
│   │   ├── config/categories.py      # 12 category và URL CellphoneS
│   │   ├── data/
│   │   │   ├── raw/                  # HTML danh mục theo batch
│   │   │   └── processed/            # JSON/CSV sản phẩm theo batch
│   │   ├── logs/                     # Log từng lần chạy
│   │   ├── src/
│   │   │   ├── crawler.py             # Playwright tải trang danh mục
│   │   │   ├── product_detail_crawler.py # Crawl thông tin chi tiết
│   │   │   ├── parser.py              # Parse HTML và export JSON/CSV
│   │   │   └── main.py                # CLI CellphoneS
│   │   ├── requirements.txt
│   │   └── README.md
│   ├── fptshop/
│   │   ├── config/categories.py      # 13 category và URL FPT Shop
│   │   ├── data/raw/                 # HTML category/detail theo batch
│   │   ├── data/processed/           # products.json và products.csv
│   │   ├── logs/
│   │   ├── src/
│   │   │   ├── crawler.py             # requests/Playwright crawler
│   │   │   ├── parser.py              # Parse trang sản phẩm
│   │   │   └── main.py                # CLI FPT Shop
│   │   ├── requirements.txt
│   │   └── README.md
│   ├── phongvu/
│   │   ├── config/categories.py      # Category và URL Phong Vu
│   │   ├── data/raw/                 # HTML category theo batch
│   │   ├── data/processed/           # JSON theo category và CSV tổng hợp
│   │   ├── logs/
│   │   ├── src/
│   │   │   ├── crawler.py             # HTTP crawler, retry và lưu raw
│   │   │   ├── parser.py              # Parse __NEXT_DATA__
│   │   │   └── main.py                # CLI crawl category
│   │   ├── requirements.txt
│   │   └── README.md
│   └── ebay/
│       ├── config/keywords.py        # Nhóm keyword tìm kiếm eBay
│       ├── crawler/
│       │   ├── auth.py                # OAuth client credentials
│       │   ├── ebay_client.py         # Browse API client
│       │   ├── search.py              # Pagination và crawl keyword
│       │   ├── parser.py              # Chuẩn hóa API response
│       │   └── utils.py               # Log, deduplicate, export
│       ├── raw/ebay/                  # Raw API response
│       ├── processed/ebay/            # ebay_products.json/csv
│       ├── logs/
│       ├── main.py                    # CLI eBay
│       ├── requirements.txt
│       └── README.md
└── ...
```

### Quy ước batch

Mỗi lần chạy nhận hai tham số:

- `batch_date`: ngày dữ liệu, thường là ngày Airflow `{{ ds }}`.
- `run_id`: định danh lần chạy, thường là Airflow `{{ run_id }}` sau khi chuẩn hóa ký tự filesystem.

Ví dụ:

```text
crawlers/fptshop/data/processed/
└── batch_date=2026-09-29/
	└── run_id=manual-20260929/
		├── products.json
		└── products.csv
```

Không ghi dữ liệu trực tiếp vào `data/raw` hoặc `data/processed` khi chạy production. Luôn truyền batch để các lần chạy không ghi đè nhau và có thể truy vết lại dữ liệu raw.

## Cài đặt crawler

Có thể dùng một virtualenv chung tại `lakehouse-pipelines/.venv`. File [requirements.txt](requirements.txt) ở root là hợp nhất dependency của cả bốn crawler.

```powershell
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m playwright install chromium
```

Khi chạy CLI, vẫn phải chạy từ đúng thư mục crawler để các import như `config.categories` và `src.main` hoạt động, nhưng dùng Python từ virtualenv chung:

```powershell
Push-Location crawlers/cellphones
& ..\..\.venv\Scripts\python.exe -m src.main laptop --listing-only
Pop-Location
```

Các `.venv` riêng trong từng crawler vẫn được hỗ trợ cho môi trường độc lập hoặc debug. Không cần tạo chúng nếu dùng shared venv.

### eBay

```powershell
Copy-Item crawlers/ebay/.env.example crawlers/ebay/.env
```

Điền credential vào `crawlers/ebay/.env` và không commit file này:

```env
EBAY_CLIENT_ID=your_client_id
EBAY_CLIENT_SECRET=your_client_secret
EBAY_BASE_URL=https://api.sandbox.ebay.com
EBAY_MARKETPLACE_ID=EBAY_US
EBAY_MAX_ITEMS_PER_KEYWORD=50
EBAY_FETCH_ITEM_DETAILS=false
```

## Chạy batch thủ công

### CellphoneS

CellphoneS nhận một category mỗi lần. Lặp qua danh sách category để chạy toàn bộ:

```powershell
Push-Location crawlers/cellphones
$batch = "2026-09-29"
$run = "manual-20260929-cellphones"
$categories = @("mobile_devices", "tablet", "laptop", "audio_devices", "recording_microphone", "tech_toys", "camera", "accessories", "desktop_computers", "computer_monitors", "printers", "televisions")
foreach ($category in $categories) {
	& ..\..\.venv\Scripts\python.exe -m src.main $category --max-clicks 30 --delay-ms 1000 --listing-only --batch-date $batch --run-id $run
}
Pop-Location
```

Bỏ `--listing-only` nếu cần crawl thêm trang chi tiết. Đây là chế độ chậm hơn và nên giới hạn bằng `--max-details`.

### FPT Shop

Không truyền `--category` để chạy toàn bộ category đã khai báo trong `config/categories.py`:

```powershell
Push-Location crawlers/fptshop
$env:USE_BROWSER_LOAD_MORE = "0"
& ..\..\.venv\Scripts\python.exe -m src.main `
	--max-pages 20 `
	--max-products 500 `
	--batch-date 2026-09-29 `
	--run-id manual-20260929-fptshop
Pop-Location
```

`--max-products 0` nghĩa là không giới hạn theo category. Nên đặt giới hạn khi kiểm thử hoặc khi nguồn có nhiều sản phẩm.

### Phong Vu

```powershell
Push-Location crawlers/phongvu
& ..\..\.venv\Scripts\python.exe -m src.main --category all `
	--batch-date 2026-09-29 `
	--run-id manual-20260929-phongvu
& ..\..\.venv\Scripts\python.exe -m src.parser `
	--input data/raw/batch_date=2026-09-29/run_id=manual-20260929-phongvu `
	--output data/processed/batch_date=2026-09-29/run_id=manual-20260929-phongvu
Pop-Location
```

### eBay

Không truyền `--category` để chạy toàn bộ nhóm keyword:

```powershell
Push-Location crawlers/ebay
& ..\..\.venv\Scripts\python.exe main.py --max-items 100 `
	--batch-date 2026-09-29 `
	--run-id manual-20260929-ebay
Pop-Location
```

## Cấu hình Airflow

### Nguyên tắc triển khai

Airflow nên chạy trên Linux, WSL2 hoặc Docker trong môi trường production. Airflow không được hỗ trợ native đầy đủ trên Windows. Scheduler/worker phải nhìn thấy:

1. Repository `lakehouse-pipelines`.
2. Thư mục `airflow/dags`.
3. Virtual environment và dependencies của từng crawler.
4. Internet tới ba website và eBay API.
5. Credential eBay qua biến môi trường hoặc secret manager.

### Biến môi trường

`airflow/dags/lakehouse_crawlers_batch.py` tự suy ra repository root từ vị trí file DAG. Có thể cấu hình rõ ràng:

```bash
export LAKEHOUSE_PIPELINES_ROOT=/opt/lakehouse-pipelines
export AIRFLOW__CORE__DAGS_FOLDER=/opt/lakehouse-pipelines/airflow/dags
```

Trên PowerShell:

```powershell
$env:LAKEHOUSE_PIPELINES_ROOT = "D:\lakehouse-pipelines"
$env:AIRFLOW__CORE__DAGS_FOLDER = "D:\lakehouse-pipelines\airflow\dags"
$env:LAKEHOUSE_SHARED_VENV = "D:\lakehouse-pipelines\.venv"
```

Nếu chạy worker Linux, đặt `LAKEHOUSE_SHARED_VENV=/opt/lakehouse-pipelines/.venv` và tạo `.venv/bin/python` tại root. DAG ưu tiên shared venv qua biến này (hoặc mặc định `REPOSITORY_ROOT/.venv`), sau đó mới fallback về `.venv` riêng của từng crawler và Python của Airflow.

Airflow worker và các lệnh thủ công phải dùng cùng một shared venv đã cài đủ dependency trong [requirements.txt](requirements.txt). Airflow có thể nằm trong venv riêng (`.airflow-venv`); crawler subprocess không cần cài Airflow vào shared venv.

### Cài Airflow tối thiểu

Nên cài theo constraints chính thức của phiên bản Python đang dùng. Ví dụ trên Linux/WSL2:

```bash
python3 -m venv .airflow-venv
source .airflow-venv/bin/activate
pip install --upgrade pip
pip install "apache-airflow==2.10.5" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt"

export AIRFLOW_HOME=/opt/airflow
export AIRFLOW__CORE__DAGS_FOLDER=/opt/lakehouse-pipelines/airflow/dags
airflow db migrate
airflow users create \
  --username admin --firstname Data --lastname Engineer \
  --role Admin --email admin@example.com
```

Phiên bản Airflow và Python phải khớp với constraints tương ứng. Không cài Airflow bằng `pip install` không có constraints trong môi trường production.

### Đưa DAG vào Airflow

Kiểm tra DAG được Airflow nhận diện:

```bash
airflow dags list | grep lakehouse_crawlers_daily_batch
airflow dags list-import-errors
```

Chạy thử một lần ngoài lịch:

```bash
airflow dags test lakehouse_crawlers_daily_batch 2026-09-29
```

Khởi động local Airflow:

```bash
airflow scheduler
# terminal khác
airflow webserver --port 8080
```

Mở `http://localhost:8080`, tìm DAG `lakehouse_crawlers_daily_batch` và bật DAG.

### DAG hiện tại

File `airflow/dags/lakehouse_crawlers_batch.py` tạo bốn task độc lập:

| Task | Module | Cấu hình mặc định |
|---|---|---|
| `crawl_cellphones` | `src.main` | `laptop`, 10 lần load-more, listing-only |
| `crawl_fptshop` | `src.main` | `mobile_devices`, 2 trang, tối đa 100 sản phẩm |
| `crawl_phongvu` | `src.main` | category `laptop` |
| `crawl_ebay` | `main` | category `monitor`, tối đa 50 item |

DAG chạy lúc `02:00` mỗi ngày (`0 2 * * *`), không catchup, chỉ cho phép một active run và retry task tối đa hai lần. Bốn task không phụ thuộc nhau nên có thể chạy song song.

Mỗi task truyền:

```text
--batch-date {{ ds }}
--run-id {{ run_id }}
```

Airflow `run_id` được chuẩn hóa trước khi dùng làm tên thư mục. Timeout mỗi task là 55 phút.

### Chạy toàn bộ category qua Airflow

DAG mặc định ở trên là cấu hình kiểm thử đại diện, không phải toàn bộ category. Để vận hành crawl lớn, thay `crawler_args` trong DAG bằng cấu hình batch tương ứng. Ví dụ FPT Shop chạy toàn bộ category:

```python
fptshop = _task(
	"fptshop",
	"src.main",
	["--max-pages", "20", "--max-products", "500"],
)
```

CellphoneS cần tạo một task cho mỗi category hoặc dùng dynamic task mapping vì CLI hiện nhận một category mỗi lần. Khi tăng quy mô, hãy tăng `execution_timeout` và `subprocess.run(..., timeout=...)` tương ứng, đồng thời cân nhắc giới hạn request và điều khoản sử dụng website.

### eBay trong Airflow

Không đưa client secret trực tiếp vào DAG. Worker cần nhận các biến `EBAY_CLIENT_ID`, `EBAY_CLIENT_SECRET`, `EBAY_BASE_URL` và `EBAY_MARKETPLACE_ID` từ Airflow environment, Docker secret, Kubernetes Secret hoặc secret manager. Kiểm tra một keyword nhỏ trước khi tăng `--max-items`.

## Kiểm tra sau mỗi batch

```bash
airflow tasks test lakehouse_crawlers_daily_batch crawl_fptshop 2026-09-29
```

Kiểm tra:

- Có thư mục `data/raw/batch_date=.../run_id=...`.
- Có JSON/CSV trong `data/processed/batch_date=.../run_id=...`.
- Log trong thư mục `logs/` không có lỗi liên tiếp.
- Số record hợp lý so với số URL/category đã crawl.
- Raw và processed cùng thuộc một `batch_date` và `run_id`.

## Lưu ý vận hành

- Không commit `.env`, client secret hoặc token API.
- Tôn trọng `robots.txt`, điều khoản website và rate limit.
- Dữ liệu raw là snapshot để re-parse khi parser thay đổi.
- Không xóa batch cũ nếu chưa có chính sách retention và backup.
- Khi website thay đổi HTML hoặc API schema, cập nhật parser tương ứng và chạy lại từ raw trước khi crawl mới.
- Các crawler có log retry; lỗi một URL chi tiết không nên làm mất toàn bộ batch nếu CLI đã xử lý lỗi cục bộ.
