# Airflow orchestration

Airflow 3.3.1, FAB, PostgreSQL 16 và LocalExecutor trong Docker Desktop.
Scheduler chạy CLI crawler qua Linux venv; API server/DAG processor giữ image FAB.
Crawler xuất output local đã xác minh marker; DAG transfer V2 đưa JSONL vào Ozone
Landing theo event/manifest; DAG `silver_v2_ozone` / `gold_v1` trigger Spark
(Spark/O3FS chạy trong stack `spark-o3fs/`, kết nối qua SSH `remote_spark`).

## DAG inventory

| DAG (`airflow/dags/`) | Tầng | Vai trò |
| --- | --- | --- |
| `lakehouse_crawlers_batch.py` / `crawler_orchestration.py` | 1 — Crawl | Batch crawler 72 category + orchestration CLI/ownership |
| `phucanh_observation_pilot.py` | 1 — Crawl | Pilot +24/+48/+72h (paused) |
| `lakehouse_transfer_crawler.py` (id `lakehouse_transfer_batch`) | 3 — Transfer | Nhận event batch → upload JSONL vào Ozone (cửa sổ 19–23) |
| `lakehouse_transfer_reconcile.py` | 3 — Transfer | Đối soát manifest + ledger pending |
| `lakehouse_local_retention.py` | 3 — Transfer | Retention bản địa (default dry-run) |
| `lakehouse_transfer_legacy.py` | 3 — Transfer | DAG legacy (deprecated, không upload/lịch) |
| `silver_v2_ozone.py` (+`_job`) | 4 — Silver | Trigger Spark Silver v2 trên Ozone/O3FS (SSH `remote_spark`) |
| `gold_v1.py` (+`_job`) | 4 — Gold | Trigger Spark Gold v1, pin Silver snapshot (SSH `remote_spark`) |
| `remote_spark.py` | Orchestration | Helper SSH trigger Spark trên host khác |

## Build và kiểm tra

Chạy các lệnh từ `D:\lakehouse-pipelines\airflow`. Compose dùng `.env` đã cấu hình;
không in expanded config hoặc đưa secret vào command/log.

Image scheduler kế thừa **image FAB local hiện có** để không nâng dependency auth/DB.
Trên checkout mới, build base trước; trên máy đã có image này thì bỏ bước đầu:

```powershell
docker compose build airflow-api-server
docker compose build airflow-scheduler
docker compose config --quiet
docker compose up -d --no-build
docker compose exec -T airflow-scheduler airflow db check
docker compose exec -T airflow-scheduler airflow dags list --local --bundle-name dags-folder --output json
docker compose exec -T airflow-scheduler airflow dags list-import-errors --local --bundle-name dags-folder --output json
docker compose exec -T airflow-scheduler airflow tasks list lakehouse_crawlers_daily_batch
docker compose exec -T airflow-scheduler airflow pools set crawler_serial 1 "One crawler at a time"
```

Dockerfile có targets `airflow-base`, `crawler-runtime` (HTTP) và
`crawler-browser-runtime` (Chromium + Linux dependencies). Compose hiện chọn browser
target cho scheduler để chạy đủ common tests; browser chỉ mở khi pipeline/test cần.
Venv `/opt/crawler-venv` dùng `requirements-crawlers.lock.txt`; file requirements không
lock ghi các constraint đầu vào. Khi cập nhật dependency, resolve lại lock, build và test.
Build context chỉ gồm Dockerfile/requirements, loại `.env`, raw, data và logs.

Trong Airflow 3.3.1, `dags list` mặc định liệt kê các serialized versions trong DB nên có
thể hiển thị nhiều dòng cùng DAG ID sau cập nhật. Dùng `--local --bundle-name dags-folder`
để kiểm tra source trong đúng import context của runtime; `--local` không chỉ rõ bundle
có thể không tìm thấy helper cạnh DAG. Không xóa metadata hoặc lịch sử run để làm gọn
danh sách serialized versions.

## Dữ liệu và thực thi

| Host | Scheduler | Vai trò |
| --- | --- | --- |
| `airflow/dags` | `/opt/airflow/dags` | DAG và orchestration |
| `airflow/logs` | `/opt/airflow/logs` | Log service Airflow |
| `crawlers` | `/opt/lakehouse/crawlers` | Source/common và quota eBay |
| **`data` ở root project** | `/opt/airflow/data` | **Raw, processed, state, log crawler và evidence** |
| `airflow/tests` | `/opt/airflow/orchestration-tests` (RO) | Tests |

Scheduler dùng `LAKEHOUSE_DATA_ROOT=/opt/airflow/data`,
`LAKEHOUSE_OUTPUT_ROOT=/opt/airflow/data/processed` và venv `/opt/crawler-venv/bin/python`.
CLI nhận `--data-root` tường minh; daily không ghi data/log/state vào source.
Source mount RW để tương thích eBay. Không mount Windows venv.
Execution API dùng `http://airflow-api-server:8080/execution/`.

Pool `crawler_serial` một slot, `max_active_tasks=1`, `max_active_runs=1`.
Host lock trong `/tmp` không khóa crawler chạy ngoài Windows host; tránh chạy host
và Docker cùng lúc. Scheduler có 1200 MiB RAM, guard crawler mặc định 512 MiB;
preflight kiểm tra headroom và disk floor 2 GiB. Catalog không mở Chromium.

## Daily và full catalog

DAG `lakehouse_crawlers_daily_batch`: cron `0 2 * * *` UTC, **09:00 UTC+7**,
`catchup=False`, `enable_scheduled=True`. `units=[]` chọn tất cả **72 category enabled**
của sáu nguồn Việt Nam, không lọc tier; eBay ngoài scope.

Default `crawl_scope=catalog`, `mode=full` lấy đến cuối category, bỏ page/product cap.
Deadline `unit_timeout_minutes=180` cho từng category (10–720 phút); task timeout
12 giờ 5 phút. Bounded scope giữ subprocess deadline 5 phút. Không bảo đảm cả catalog
hoàn tất trong 24 giờ; chỉ một run được crawl tại một thời điểm.

**[Trigger từ UI, JSON đầy đủ, retry và hai ngày bỏ lỡ](../docs/full_catalog_runbook.md).**
DAG được pause sau smoke tests; bật toggle khi bắt đầu run mới. Giữ observation pilot Paused.
Conf manual chỉ áp dụng cho run đó; scheduled runs dùng default trong file DAG.

Smoke có giới hạn phải chọn rõ `crawl_scope=bounded`:

```json
{"units":[{"source":"hoanghamobile","category":"laptop"}],"crawl_scope":"bounded","mode":"full","max_pages":1,"max_products":5,"min_records":1}
```

Bounded CellphoneS/FPT HTTP và Phong Vũ giữ trang đầu. Incremental hiện chỉ hỗ trợ
`phucanh/laptop`, chọn scope bounded; cùng state profile để tiếp tục ledger.
Ledger mới ở `data/state/incremental/<profile>/`.

## Output, replay và ingest

```text
data/raw/<source>/batch_date=<date>/run_id=<batch>/...
data/processed/<source>/ingest_date=<date>/batch=<batch>/
  products_<category>.json
  _CATALOG_<category>.json          # Catalog scope
  _SUCCESS_<category>
data/state/orchestration/<source>/<batch>/...
data/logs/crawlers/<source>/crawler_<batch>.log
```

`preflight → crawl_unit[72] → publish_batch → validate_ingest`. Parse DAG không crawl.
Plan nhỏ được đóng băng theo run; records không đi qua XCom. Category lỗi không chặn
mapped tasks độc lập. `publish_batch` dùng `all_done` để ghi partial report;
leaf `validate_ingest` còn phụ thuộc trực tiếp crawl tasks với `all_success`.

Retry cùng run/options tái dùng raw rồi dựng lại output, không append. Batch hoàn tất
được validate/reuse mà không gọi website. Incremental replay còn recover/verify ledger.
Khác run/options nhưng cùng batch bị từ chối. Không Clear run test có data đã xóa.
Clear qua UI đúng mapped task và publish/validate downstream của cùng run, không chọn
Past/Future. Tránh `airflow tasks test` trong scheduler đang chạy vì thêm runtime/RAM overhead.

Manifests ở `data/processed/_manifests/ingest_date=<date>/batch=<batch>/`:
`plan.json`, `units/<source>__<category>.json`, `report.json`, `manifest.json`.
Chỉ có aggregate manifest khi mọi planned unit thành công.

Catalog dùng **schema_version 2**, `output_kind=catalog_snapshot`, coverage true và
terminal proof có checksum. Version 1 vẫn hỗ trợ bounded snapshot/incremental delta
với coverage false. Mọi version giữ `delisting_enabled=false`. Phạm vi là category/API/vùng
được truy cập, không bao gồm sản phẩm ẩn hay union mọi tỉnh.

Batch mới chỉ tạo JSONL; manifest không có descriptor CSV. Consumer gọi
`daily_crawl.read_ingest_manifest`, xác minh JSONL 22 trường và CSV lịch sử nếu được khai báo (gồm BOM),
marker, identity, counts, SHA256. Chỉ đọc `jsonl.path` được manifest liệt kê;
không glob raw/state/metadata/in-progress. Spark JSON Lines dùng `multiLine=false`;
ingest cần ledger theo run/source/category/file hash. V2 transfer Ozone dùng unit manifests riêng;
Silver/Gold Spark jobs chạy qua DAG `silver_v2_ozone` / `gold_v1` (stack `spark-o3fs/`).

## Kiểm thử offline

```powershell
docker compose exec -T airflow-scheduler python -B -m unittest discover -s /opt/airflow/orchestration-tests -v
docker compose exec -T -w /opt/lakehouse/crawlers airflow-scheduler /opt/crawler-venv/bin/python -B -m unittest discover -s common/tests -v
foreach ($source in @("cellphones", "fptshop", "phongvu", "hoanghamobile", "phucanh", "thuancomputer", "ebay")) {
    docker compose exec -T -w "/opt/lakehouse/crawlers/$source" airflow-scheduler /opt/crawler-venv/bin/python -B -m unittest discover -s tests -v
}
```

Browser fixture tests cần Chromium; test suite không crawl website thật.
Kết quả live và cleanup audit xem [runbook](../docs/full_catalog_runbook.md).

## Ozone Landing transfer

Từ 2026-10-18, event lưu batch pending bền vững; dispatcher kiểm tra Ozone mỗi
15 phút trong 19:00–23:00 Việt Nam. Ngoài cửa sổ/offline không tạo category tasks.
Xem [deferred transfer: cấu hình, rollout và rollback](../docs/ozone_deferred_transfer_runbook.md).

`lakehouse_transfer_batch` nhận event exact batch từ crawler, map từng category
qua pool `ozone_transfer` (1 slot), chỉ upload JSONL vào prefix V2 `source=.../`.
`lakehouse_transfer_reconcile` kiểm tra manifest gần đây và ledger pending;
`lakehouse_local_retention` mặc định dry-run. Ba DAG mới ban đầu paused.
`lakehouse_transfer_daily` đã deprecated, không còn khả năng upload hay lịch 19:00.
Xem [Connection, pool, ledger, retention, migration và validation](../docs/lakehouse_transfer_runbook.md).
