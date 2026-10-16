# Lakehouse Pipelines

Monorepo Python thu thập dữ liệu sản phẩm công nghệ từ **sáu nhà bán lẻ Việt Nam và eBay**, chuẩn hóa về schema 22 trường và xuất JSON Lines/CSV theo batch. Kiến trúc đang triển khai tập trung vào crawler, runtime dùng chung, lưu dữ liệu cục bộ và kiểm thử; repository có thêm DAG Airflow và notebook khám phá dữ liệu.

## Kiến trúc project hiện tại

```mermaid
flowchart TD
    Airflow["Daily DAG: 72 category enabled / 6 nguồn Việt Nam"] --> CLI
    CLI["src.main: chọn một source/category"] --> Config["config/categories.py: cấu hình và kiểm tra CLI"]
    Config --> Discovery["list-categories / dry-run: in cấu hình, không crawl"]
    Config --> Runtime["common.runtime: host lock, RSS/disk guard, logging"]
    Runtime --> Pipeline["src.pipeline: điều phối riêng từng nguồn"]
    Pipeline --> Fetch["HTTP / Playwright / eBay Browse API"]
    Fetch --> Raw["data/raw: HTML hoặc JSON gốc"]
    Raw --> Parse["Parser riêng của nguồn"]
    Parse --> Mapper["Mapper: schema chuẩn 22 trường"]
    Pipeline <--> Queue["common.queue: SQLite queue, dedup, checkpoint"]
    Mapper --> Writer["common.writer: ghi streaming JSONL và CSV"]
    Writer --> Processed["data/processed: products_category + success marker"]
    Processed --> Manifest["daily_crawl: manifest schema/count/paths/SHA256"]
    Manifest -. "bước ingest tiếp theo" .-> Spark["Spark Bronze / lakehouse"]
```

Một invocation xử lý **một category của một nguồn**. Snapshot dùng runtime chung;
Phúc Anh/laptop có executor incremental riêng, tái dùng lock/guard/queue/writer chung.
Host lock trong thư mục temp chỉ cho phép một job chạy tại một thời điểm trong cùng
môi trường host/user. Khi deploy crawler, giữ `crawlers/common/` cạnh thư mục nguồn.

### Các lớp và trách nhiệm

| Thành phần | Trách nhiệm hiện tại |
| --- | --- |
| `config/categories.py` | Inventory category: tên, trạng thái enabled, schedule tier, priority, max pages và URL/API params. Tier là metadata để lựa chọn category; CLI không tự lập lịch. |
| `src/main.py` | Entrypoint, tùy chọn riêng của nguồn, gọi CLI validation và runtime chung. eBay có thêm `main.py` tương thích. |
| `common/cli.py`, `common/config.py` | Chọn đúng một category, kiểm tra range/batch ID, discovery và dry-run trước khi import runtime crawl. |
| `common/runtime.py` | Tạo run context, quản lý lock, guard, queue, writer, log; flush/checkpoint sau trang và in JSON summary cuối lần chạy. |
| `common/resources.py` | OS lock, kiểm tra RAM của Python cùng child processes và dung lượng đĩa tại raw/output. |
| `common/browser.py`, `common/http.py` | Helper tải trang bằng browser/HTTP, tái sử dụng raw cache và xử lý listing/detail cho pipeline. |
| `common/queue.py` | SQLite theo attempt: hàng đợi công việc, dedup và checkpoint; tránh giữ toàn bộ danh sách detail trong RAM. |
| `src/pipeline.py` | Điều phối fetch → raw → parse → map → emit theo trang, sử dụng helper phù hợp từng website. |
| Parser/mapper riêng | Giữ logic trích xuất đặc thù của nguồn và chuyển dữ liệu sang contract thống nhất. |
| `common/writer.py` | Ghi JSONL/CSV streaming, flush/fsync, đổi tên file tạm và tạo marker hoàn tất theo category. |

Các `src/writer.py`, helper crawler cũ và module eBay trong `crawler/` vẫn tồn tại cho logic riêng, tương thích và kiểm thử. Output của CLI hiện hành được ghi qua `common.writer.StreamingWriter`.

### Các nguồn dữ liệu

| Nguồn | Cơ chế pipeline hiện tại | Thành phần riêng |
| --- | --- | --- |
| [CellphoneS](crawlers/cellphones/README.md) | Playwright mặc định; HTTP SSR trang đầu opt-in, dùng cho daily để giảm RAM | `src/crawler.py`, `http_pipeline.py`, `parser.py`, `product_detail_crawler.py`, `mapper.py` |
| [FPT Shop](crawlers/fptshop/README.md) | Playwright cho listing/load-more mặc định; HTTP cho detail; có nhánh listing HTTP | `src/crawler.py`, `parser.py`, `mapper.py` |
| [Phong Vũ](crawlers/phongvu/README.md) | HTTP, parse `__NEXT_DATA__`; hiện chỉ hỗ trợ page 1 | `src/crawler.py`, `parser.py`, `mapper.py` |
| [Hoàng Hà Mobile](crawlers/hoanghamobile/README.md) | HTTP listing/detail, theo next link | `src/crawler.py`, `parser.py`, `product_detail_crawler.py`, `mapper.py` |
| [Phúc Anh](crawlers/phucanh/README.md) | HTTP HTML và API cho grouped category, có detail | `src/crawler.py`, `parser.py`, `product_detail_crawler.py`, `mapper.py` |
| [Thuận Computer](crawlers/thuancomputer/README.md) | HTTP listing/detail, theo next link | `src/crawler.py`, `parser.py`, `product_detail_crawler.py`, `mapper.py` |
| [eBay](crawlers/ebay/README.md) | Browse API, OAuth; mỗi category là một marketplace × keyword | `crawler/auth.py`, `ebay_client.py`, `search.py`, `item_detail.py`, `rate_limiter.py`, `state_store.py`, `mapper.py` |

Với eBay, cấu hình chạy hiện tại nằm ở `config/categories.py`. `keywords.yaml`, `marketplaces.yaml` và `keywords.py` còn trong repository để tham chiếu cấu hình cũ. Quota dùng SQLite `state/ebay.sqlite3`; revision cache cũ được đọc khi phù hợp, chưa cập nhật item state theo giao thức commit mới.

## Cấu trúc thư mục và file

Cây dưới đây thể hiện các thành phần chính hiện có. `data/`, `logs/`, `state/` có thể được tạo thêm khi chạy; không liệt kê toàn bộ batch, cache hay file môi trường cục bộ.

```text
lakehouse-pipelines/
├── README.md
├── requirements.txt                  # Dependency chung, chưa đủ mọi dependency của CLI mới
├── .gitignore
├── .github/
│   └── copilot-instructions.md
├── airflow/
│   ├── Dockerfile                    # FAB và scheduler crawler build targets
│   ├── compose.yaml                  # PostgreSQL + ba service Airflow
│   ├── requirements-crawlers.txt
│   ├── requirements-crawlers.lock.txt
│   ├── README.md
│   ├── tests/                       # Contract, incremental, timetable và UI harness
│   └── dags/
│       ├── lakehouse_crawlers_batch.py # Preflight + mapped category task
│       ├── crawler_orchestration.py  # CLI, ownership/retry, output validation
│       ├── daily_crawl.py            # Enabled scope, per-unit và batch ingest manifests
│       └── phucanh_observation_pilot.py # Ba mẫu +24/+48/+72h, lịch hữu hạn
├── crawlers/
│   ├── common/
│   │   ├── __init__.py
│   │   ├── cli.py                    # Parse/validate CLI, discovery, dry-run
│   │   ├── config.py                 # Validate inventory category
│   │   ├── runtime.py                # RunContext và execute
│   │   ├── resources.py              # HostLock, MemoryGuard, disk guard
│   │   ├── browser.py                # Playwright session và listing/detail helpers
│   │   ├── http.py                   # HTTP listing/detail helpers
│   │   ├── queue.py                  # SQLite queue, dedup, checkpoint
│   │   ├── writer.py                 # Schema và streaming output
│   │   └── tests/                    # Unit tests, probes, benchmark, inventory
│   ├── cellphones/
│   ├── fptshop/
│   ├── phongvu/
│   ├── hoanghamobile/
│   ├── phucanh/
│   ├── thuancomputer/
│   └── ebay/
│       ├── README.md
│       ├── requirements.txt
│       ├── main.py                   # Entrypoint tương thích
│       ├── config/
│       │   ├── __init__.py
│       │   ├── categories.py         # Inventory marketplace × keyword hiện tại
│       │   ├── keywords.py
│       │   ├── keywords.yaml
│       │   └── marketplaces.yaml
│       ├── src/{__init__,main,pipeline}.py
│       ├── crawler/
│       │   ├── __init__.py
│       │   ├── auth.py
│       │   ├── ebay_client.py
│       │   ├── search.py
│       │   ├── item_detail.py
│       │   ├── rate_limiter.py
│       │   ├── state_store.py
│       │   ├── mapper.py
│       │   ├── parser.py
│       │   ├── writer.py
│       │   └── utils.py
│       ├── tests/                    # Mapper/writer tests và fixtures JSON
│       └── failed_items.jsonl
├── docs/
│   ├── data_description/
│   │   ├── 00_overview.md
│   │   ├── 01_vietnam_sources.md
│   │   └── 02_ebay.md
│   ├── crawler_cli_phase1.md
│   ├── crawler_cli_phase2.md
│   ├── crawler_phase1_results.md
│   ├── crawler_phase2_results.md
│   ├── crawler_resource_audit.md
│   └── data_crawl_flow.png
├── explore_data/
│   └── explored_data.ipynb
├── tasks/{plan,todo}.md
├── agent_rules/                       # Tài liệu quy tắc cục bộ, gitignored
└── graphify-out/                      # Cache phân tích cục bộ, gitignored
```

Sáu crawler Việt Nam có cấu trúc chung:

```text
crawlers/<source>/
├── README.md
├── requirements.txt
├── config/categories.py
├── src/
│   ├── __init__.py
│   ├── main.py
│   ├── pipeline.py
│   ├── crawler.py
│   ├── parser.py
│   ├── mapper.py
│   ├── writer.py
│   ├── data_description.txt
│   └── product_detail_crawler.py      # CellphoneS, Hoàng Hà, Phúc Anh, Thuận Computer
├── tests/                            # Mapper tests; một số nguồn có parser tests/fixtures
├── data/raw/                         # HTML/API raw theo batch
├── data/processed/                   # Output chuẩn hóa theo batch/category
└── logs/                             # Log sinh khi runtime chạy
```

## Contract dữ liệu và batch output

Schema 22 trường được định nghĩa trong `crawlers/common/writer.py`:

```text
source, marketplace, category, item_id, brand, sku, product_name,
original_price, discount_percent, price, currency, condition,
stock_quantity, specifications, description, rating, review_count,
is_pre_order, buying_options, image_url, product_url, crawler_at
```

- JSONL giữ `null` cho dữ liệu không có; CSV dùng ô trống và UTF-8 BOM.
- `specifications` và `buying_options` được serialize thành JSON text trong CSV.
- Các nguồn Việt Nam dùng `marketplace="VN"`, `currency="VND"`, `condition="New"`.
- `item_id` ưu tiên ID của nguồn, fallback theo mapper; eBay luôn để `rating` và `review_count` là `null`.

Output hiện tại của cả bảy nguồn:

```text
crawlers/<source>/
├── data/raw/batch_date=YYYY-MM-DD/run_id=<batch-id>/<category>/
│   └── ...                           # Listing/detail HTML hoặc JSON tùy nguồn
├── data/processed/ingest_date=YYYY-MM-DD/batch=<batch-id>/
│   ├── products_<category>.json       # JSON Lines, một record mỗi dòng
│   ├── products_<category>.csv
│   ├── _SUCCESS_<category>            # Marker tạo sau khi hai file hoàn tất
│   └── _work_<category>_<attempt>.sqlite3
└── logs/crawler_<batch-id>.log
```

Khi chưa hoàn tất, writer giữ file `_inprogress_products_<category>.json/.csv`. Writer flush/fsync mỗi 200 record và sau trang, đổi tên hai file rồi tạo `_SUCCESS_<category>`. Consumer chỉ đọc output có marker tương ứng; batch đã hoàn tất bị từ chối ghi lại. Category khác có thể dùng cùng batch ID nhưng vẫn phải chạy tuần tự.

Retry batch thất bại tạo attempt/queue mới, tái sử dụng raw cache và dựng lại output. Checkpoint phục vụ chẩn đoán, **chưa hỗ trợ resume từ trang cuối**. Các batch legacy `products.json`, `products.csv`, `_SUCCESS` vẫn được giữ; đó không phải tên output của CLI mới.

`--batch-id` dùng timestamp UTC `YYYYMMDDTHHMMSS[Z]`; `--run-id` và `--batch-date` là alias tương thích. `--output-root` đổi gốc processed, raw vẫn nằm dưới crawler. eBay hiện cũng mặc định ghi `data/processed`; muốn giữ landing root cũ thì truyền `--output-root landing/ebay/products`.

## Cài đặt và chạy

Chạy các lệnh cài đặt từ root repository. Dùng requirements của từng nguồn để có dependency runtime mới như `psutil`; file requirements ở root hiện chưa chứa `psutil` và `PyYAML`.

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
foreach ($source in @("cellphones", "fptshop", "phongvu", "hoanghamobile", "phucanh", "thuancomputer", "ebay")) {
    python -m pip install -r "crawlers/$source/requirements.txt"
}
python -m playwright install chromium
```

Sau khi kích hoạt venv, chạy module từ thư mục crawler để resolve đúng `config`, `src` và module riêng của nguồn:

```powershell
Push-Location crawlers\cellphones
python -m src.main --list-categories --tier daily --json
python -m src.main --category laptop --start-page 1 --end-page 2 --dry-run
python -m src.main --category laptop --start-page 1 --end-page 2 --max-memory-mb 1500
Pop-Location

Push-Location crawlers\fptshop
python -m src.main --category laptops --max-pages 1 --max-products 5
Pop-Location

Push-Location crawlers\ebay
python -m src.main --category ebay_us__computer__laptop --max-pages 1 --max-items-per-keyword 50
Pop-Location
```

eBay cần `EBAY_ACCESS_TOKEN` hoặc `EBAY_CLIENT_ID`/`EBAY_CLIENT_SECRET`, qua environment hoặc `.env` của crawler. `python main.py` và `python -m src.main` gọi cùng runtime.

- Tất cả nguồn bắt buộc chọn một category; không truyền category hoặc dùng `all` sẽ báo lỗi. Dùng `--list-categories` để lấy key đúng của từng nguồn.
- Discovery/dry-run không mở browser, gọi HTTP, tạo SQLite hay log.
- `--end-page` tính cả trang cuối; `--max-pages` giới hạn số trang từ `--start-page`. Phong Vũ chỉ chấp nhận page 1.
- `--mode auto/full` chạy snapshot trong phạm vi chọn. `incremental` đã có pilot opt-in riêng cho Phúc Anh/laptop với SQLite commit/recovery; nguồn/category khác vẫn từ chối. Xem [kết quả và CLI pilot](docs/phucanh_incremental_pilot_results.md).
- `--parse-only` dùng raw/detail cache đã lưu với cùng category/batch/range; chọn output root khác nếu batch gốc đã hoàn tất.
- RAM guard mặc định 1500 MB cho process tree, chỉnh bằng `--max-memory-mb` hoặc `MAX_MEMORY_MB`; disk guard mặc định tối thiểu 2 GB.
- JSON summary cuối stdout gồm source/category, counts, pages, peak RSS, duration và status. Exit code hiện tại là 0 khi thành công, 1 khi lỗi.

Chi tiết vận hành, phân trang và giới hạn từng nguồn: [Crawler CLI giai đoạn 2](docs/crawler_cli_phase2.md). Một số README nguồn vẫn chứa ví dụ legacy; dùng contract hiện tại ở tài liệu này và hướng dẫn giai đoạn 2.

## Airflow và hướng mở rộng lakehouse

DAG [lakehouse_crawlers_batch.py](airflow/dags/lakehouse_crawlers_batch.py) có ID `lakehouse_crawlers_daily_batch`, lịch `0 2 * * *` theo UTC (09:00 Việt Nam), `catchup=False`. Source đặt `enable_scheduled=True`, hiện unpaused. `full` vẫn mặc định; opt-in `incremental` hỗ trợ riêng Phúc Anh/laptop, managed `state_profile`, refresh TTL và zero delta đã kiểm tra committed ledger/hashes. UI Trigger/Trigger/Clear đã đạt 3 rows/4 HTTP → 0 rows/1 HTTP → replay 0 HTTP; output/state giữ nguyên khi replay.

Task `preflight` discovery inventory bảy nguồn ở runtime, chọn enabled units theo params và kiểm tra môi trường. Mỗi unit map thành một `crawl_unit`, chạy CLI Linux trong scheduler LocalExecutor qua pool chung một slot. Helper kiểm tra ownership, collision, JSONL/CSV/schema/duplicate và marker; replay batch đã hoàn tất không gọi lại crawler.

Scheduler có venv crawler riêng và mount source/common/output; API/DAG processor giữ
image FAB. **Daily mặc định chọn toàn bộ 72 category enabled của sáu nguồn Việt Nam**,
`units=[]`, một trang/category và cap 30 (CellphoneS cap detail; Phong Vũ xuất full
trang đầu). CellphoneS/FPT dùng HTTP, guard 512 MiB, từng crawler một, eBay ngoài lịch.
Smoke run sáu nguồn đã success với **82 records**, sampled RSS lớn nhất 86,74 MiB;
149 offline tests đạt, gồm dry-run tất cả 72 category. Live chưa kiểm chứng toàn bộ
72 category hoặc full catalog. [Hướng dẫn daily và ingest contract](airflow/README.md).

Output tập trung ở `airflow/data/processed/<source>/ingest_date=<date>/batch=<id>/`.
Manifest ở `airflow/data/processed/_manifests/ingest_date=<date>/batch=<id>/`:
`units/<source>__<category>.json` success cho phép ingest độc lập, `report.json` ghi
category lỗi và `manifest.json` chỉ xuất khi mọi planned unit thành công.
Spark phải chọn đúng JSONL paths trong manifest, kiểm tra marker/hashes và ingest
idempotent theo run/source/category/file hash. Bounded snapshot không có coverage
toàn catalog, không suy ra xóa sản phẩm. Chưa triển khai upload Ozone hoặc Spark write.

DAG nghiên cứu `phucanh_observation_pilot_20261013` có đúng ba event +24/+48/+72h,
17:25:41 ngày 14–16/10/2026 UTC+7. Một listing và ba detail ID cố định được lưu
trong `airflow/data/observations/`, không advance incremental ledger hoặc xuất batch
products. [Báo cáo UI và kế hoạch quan sát](docs/airflow_incremental_pilot_results.md).

Luồng downstream dự kiến:

```text
Batch có _SUCCESS_<category>
    → upload Ozone/S3 landing
    → Spark Bronze
    → dbt Silver/Gold + Iceberg
    → Trino
    → recommendation/chatbot
```

Repository hiện chưa có implementation upload Ozone/S3, Spark jobs, dbt project, cấu hình Iceberg/Trino hoặc ứng dụng recommendation/chatbot. DAG hiện chạy crawler và xác minh marker/output local, chưa có bước upload. Khi tích hợp downstream, giữ partition `ingest_date=<date>/batch=<batch-id>` và kiểm tra marker theo category.

## Kiểm thử và tài liệu

Chạy từ root với venv đã kích hoạt; tách từng crawler để tránh trùng tên module `config`/`src`:

```powershell
python -m unittest discover -s crawlers/common/tests -v
foreach ($source in @("cellphones", "fptshop", "phongvu", "hoanghamobile", "phucanh", "thuancomputer", "ebay")) {
    Push-Location "crawlers/$source"
    python -m unittest discover -s tests -v
    Pop-Location
}
```

Tests hiện bao phủ CLI/config, browser/page/runtime/resource helpers, streaming writer, mapper và parser tùy nguồn. `common/tests/` còn có probe/benchmark riêng; chúng không đồng nghĩa với việc mọi website đã được xác nhận bằng unit tests.

- [Tổng quan dữ liệu](docs/data_description/00_overview.md), [nguồn Việt Nam](docs/data_description/01_vietnam_sources.md), [eBay](docs/data_description/02_ebay.md).
- [CLI giai đoạn 1](docs/crawler_cli_phase1.md), [CLI giai đoạn 2](docs/crawler_cli_phase2.md).
- [Kết quả giai đoạn 1](docs/crawler_phase1_results.md), [kết quả giai đoạn 2](docs/crawler_phase2_results.md), [audit tài nguyên](docs/crawler_resource_audit.md).
- [Khảo sát cập nhật sản phẩm của 7 nguồn và chiến lược incremental](docs/product_update_research/README.md) — mẫu live 13/10/2026, báo cáo từng nguồn và bằng chứng A/B; eBay hiện mới xác minh Sandbox.
- [Pilot incremental Phúc Anh/laptop](docs/phucanh_incremental_pilot_results.md) — delta, SQLite commit/recovery, đo live và giới hạn trước rollout; eBay tạm ngoài scope.
- [Airflow UI incremental và mẫu +24/+48/+72h](docs/airflow_incremental_pilot_results.md) — Trigger, zero delta, replay và DAG quan sát hữu hạn.
- [Notebook khám phá dữ liệu](explore_data/explored_data.ipynb), [sơ đồ crawl](docs/data_crawl_flow.png).
