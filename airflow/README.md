# Airflow crawler orchestration

Airflow 3.3.1, FAB, PostgreSQL 16 và LocalExecutor trong Docker Desktop.
Scheduler chạy CLI crawler qua Linux venv; API server/DAG processor giữ image FAB.
Scope hiện tại là crawl → output local đã xác minh marker, chưa có Ozone/Spark.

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

## Môi trường chạy và mount

| Host | Container scheduler | Vai trò |
| --- | --- | --- |
| `airflow/dags` | `/opt/airflow/dags` | DAG + helper orchestration |
| `airflow/logs` | `/opt/airflow/logs` | Log Airflow |
| `crawlers` | `/opt/lakehouse/crawlers` | Source/common, raw, source logs, state |
| `airflow/data` | `/opt/airflow/data` | Processed output và pilot evidence |
| `airflow/tests` | `/opt/airflow/orchestration-tests` (RO) | Offline tests |

Source mount hiện RW vì CLI hiện giữ raw/log/state bên dưới source; không có flag raw-root.
`cwd=/opt/lakehouse/crawlers/<source>`, executable `/opt/crawler-venv/bin/python`.
`--output-root=/opt/airflow/data/processed/<source>` chỉ thay gốc processed.
Execution API URL dùng service DNS `http://airflow-api-server:8080/execution/`,
không dùng localhost của scheduler. Python bytecode bị tắt để không sửa file cache tracked.
Không mount Windows venv vào Linux.

Host lock là lock trong `/tmp` của scheduler, không khóa crawler chạy ngoài Windows host.
Trong giai đoạn pilot không chạy CLI host đồng thời với Docker. Một pool chung một slot,
`max_active_tasks=1` và `max_active_runs=1` giới hạn mọi unit của DAG.
Scheduler vẫn giữ limit 1200 MiB; default guard 512 MB. Preflight kiểm tra cgroup headroom
cho crawler + 128 MiB reserve bên cạnh usage hiện tại. Browser live cần đo/chọn RAM phù hợp
trước khi mở rộng, không suy ra guard 1500 MB phù hợp container 1200 MiB.

## Inventory và scope

Parse DAG không gọi discovery, HTTP, browser hay DB. Task `preflight` đọc inventory
của sáu CLI Việt Nam và đóng băng plan cho run. **`units=[]` mặc định chọn tất cả
category enabled**, không lọc schedule tier: hiện có **72 category** (CellphoneS 12,
FPT 13, Phong Vũ 11, Hoàng Hà 8, Phúc Anh 14, Thuận 14). eBay bị loại khỏi DAG này.

Default: full/bounded snapshot, một trang/category, cap 30, detail enrichment,
delay 1500ms, HTTP timeout 25s, một retry/request, guard 512 MiB, disk floor 2 GiB.
CellphoneS/FPT dùng HTTP trang đầu (`listing_transport=http`), không mở Chromium.
Standalone CLI vẫn giữ browser/auto mặc định cũ. HTTP mode trong DAG chỉ hỗ trợ
`max_pages=1`; muốn pagination của hai nguồn này phải chọn browser có đủ RAM.

Mỗi unit map thành task `crawl_unit` và tự preflight dependency/dry-run/path/disk/RAM.
Lỗi của một category không chặn các mapped task độc lập khác. Pool một slot giới hạn
một crawler toàn hệ thống; thứ tự thực thi không là cam kết theo thứ tự nhập units.
XCom giữ plan nhỏ, count/path; không giữ records. Muốn chạy subset manual, truyền:

```json
{"units": [{"source": "hoanghamobile", "category": "laptop"}], "max_pages": 1, "max_products": 5}
```

Phong Vũ chỉ hỗ trợ một page và không có product-count flag; CellphoneS giới hạn detail,
không phải tổng listing rows. FPT/ba HTTP nguồn mới/eBay có giới hạn output count riêng.
`mode=full` vẫn mặc định. Opt-in `mode=incremental` chỉ hỗ trợ Phúc Anh/laptop,
có SQLite commit/recovery và output delta tách riêng theo `state_profile`.
Profile mới bắt đầu baseline; cùng profile tiếp tục cache. `max_products` trong
incremental giới hạn item được xét, không phải số delta record.
eBay chưa có production credential trong rollout này, không xuất hiện trong scope
daily hoặc source enum của UI. Helpers CLI cũ vẫn hỗ trợ eBay cho công việc sau này.

## Lịch và pilot an toàn

Giữ cron `0 2 * * *` theo UTC (09:00 Việt Nam), `catchup=False`.
Hiện source đặt `enable_scheduled=True` và DAG đang unpaused; scope daily mặc định
là 72 category enabled của sáu nguồn, mode full. `enable_scheduled=False` chặn non-manual runs khi
đặt ở cấu hình mặc định; giá trị trong conf của một manual run chỉ áp dụng run đó.
Pilot có `retries=0`; subprocess timeout 5 phút và task timeout 7 phút, process group
được thu dọn khi timeout/SIGTERM/SIGINT. Incremental opt-in không tự đổi scope daily.

Manual UI Trigger/Trigger/Clear đã đạt cho Phúc Anh: baseline 3 rows/4 requests,
follow-up 0 rows/1 request, replay 0 requests và giữ nguyên output/state.
Xem [JSON UI, bằng chứng và hướng dẫn replay](../docs/airflow_incremental_pilot_results.md).

**Trigger không sửa conf sẽ chọn toàn bộ 72 category.** Muốn smoke test, điền subset
units và cap nhỏ ở Advanced Options. Không dùng `dags test` với defaults nếu chỉ
muốn kiểm tra một category. Lịch daily giữ `catchup=False`: bỏ lỡ ngày khi máy tắt
không tự tạo snapshot lịch sử giả; bật Docker lại để tiếp tục mốc daily kế tiếp.

Replay đúng mapped task sau khi batch hoàn tất:

```powershell
docker compose exec -T airflow-scheduler airflow tasks test lakehouse_crawlers_daily_batch crawl_unit <EXISTING_RUN_ID> --map-index 0
```

Không dùng một DAG run khác hoặc thay crawl options để retry batch cũ.
Sau khi clear crawl task, clear `publish_batch` và `validate_ingest` của cùng run
để cập nhật báo cáo/kiểm tra ingest. Không chọn Past/Future nếu chỉ replay một run.

## Output, ownership và retry

```text
airflow/data/processed/<source>/ingest_date=YYYY-MM-DD/batch=YYYYMMDDTHHMMSSZ/
    products_<category>.json
    products_<category>.csv
    _SUCCESS_<category>
    _work_<category>_<attempt>.sqlite3
```

Batch ID lấy UTC logical_date, fallback run_after khi manual run không có logical_date;
không nối source/category vào timestamp. Ownership nằm ở
`crawlers/<source>/.runtime/airflow/<batch-id>/`, gồm identity run và options category.
Đây là metadata orchestration, không phải crawler incremental/commit ledger.

- Cùng run/options, chưa marker: retry rebuild qua raw cache và attempt mới của writer.
- Cùng run/options, có marker, mode full: validate paired output rồi trả `reused=True`; không mở crawler.
- Incremental có marker: CLI xác minh/recover ledger, trả replay zero HTTP; validator kiểm tra committed state, sidecar và hashes.
- Khác run/options nhưng trùng batch: fail collision; không ghi đè.
- Batch legacy/unowned hoặc ownership corrupt: fail closed; không tự adopt/xóa raw.
- File final thiếu marker, schema/source sai, JSONL/CSV mismatch hoặc duplicate: task fail.

Validator dùng schema từ writer chung và đọc từng record; dedup validation dùng SQLite
tạm trên đĩa. CSV phải có BOM và đúng header/content/count. Marker luôn phải tồn tại.
Writer cho phép zero rows; default `min_records=1` áp dụng snapshot.
Snapshot rỗng cần chọn `min_records=0` trước khi tạo batch mới. Incremental cho phép
zero delta dù `min_records=1`, nhưng marker/sidecar/ledger committed phải hợp lệ.

Incremental output ở `airflow/data/processed/incremental/<profile>/phucanh/`,
ledger ở `airflow/data/processed/.state/<profile>/phucanh_laptop.sqlite3`.
Sidecar `_INCREMENTAL_laptop.json` mô tả kind/count/hashes và coverage flags.
Consumer không dùng delta thay toàn catalog hoặc suy ra sản phẩm bị xóa.

Consumer sau này chỉ nhận JSONL/CSV khi marker category tương ứng đã có. Không ship
raw/state/work DB/in-progress/ownership files. Chưa thêm task upload hoặc ingest.

## Manifest đầu vào Spark

Luồng mới: `preflight -> crawl_unit[72] -> publish_batch -> validate_ingest`.
`publish_batch` chạy `all_done` để ghi báo cáo kể cả category lỗi; leaf
`validate_ingest` còn phụ thuộc trực tiếp toàn bộ crawl tasks với `all_success`,
không biến DagRun lỗi thành success. Xem [Airflow 3.3.1 về leaf task/trigger rules](https://airflow.apache.org/docs/apache-airflow/3.3.1/core-concepts/dag-run.html#dag-run-status).

```text
airflow/data/processed/_manifests/ingest_date=<date>/batch=<id>/
  plan.json                   # run/options/category selection đã đóng băng
  units/<source>__<category>.json # pending/failed/success; một unit success là ingestible
  report.json                 # tổng số thành công/thất bại, danh sách category lỗi
  manifest.json               # chỉ xuất khi tất cả planned units đã thành công
```

Contract `schema_version=1`, đúng 22 `schema_fields`, `output_kind=bounded_snapshot`
hoặc `incremental_delta`; mỗi entry có source/category/batch/date/records, scope,
đường dẫn JSONL/CSV/marker tương đối với processed root, bytes và SHA256.
`coverage_complete=false`, `delisting_enabled=false`: crawl mọi category không có
nghĩa đã lấy mọi sản phẩm. CellphoneS cap detail, Phong Vũ xuất full trang đầu nên
record count có thể vượt cap. Không xóa sản phẩm chỉ vì vắng mặt trong batch giới hạn.

Spark chọn `units/*.json` có `status=success` để ingest từng category, kể cả khi
run tổng bị partial; hoặc đợi `manifest.json` để ingest toàn bộ run đầy đủ. Hàm
`read_ingest_manifest` trong [daily_crawl.py](dags/daily_crawl.py) xác minh schema,
batch/path identity, paired JSONL/CSV, marker và hashes; không crawl lại. Không đọc
recursive glob mọi `.json` dưới processed vì có cả metadata và file chưa hoàn tất.

Consumer chỉ đọc **những đường dẫn `jsonl.path` được manifest liệt kê**, ghép với
data root mà Spark nhìn thấy. JSON Lines cần `multiLine=false`; xem
[Spark JSON data source](https://spark.apache.org/docs/latest/sql-data-sources-json.html).
Nên lưu Bronze `raw_json` cùng source/category/batch_id/file hash, giữ nguyên
trường lồng nhau và kiểu khác nhau giữa nguồn; chuẩn hóa type/dedup ở Silver.
Ingest phải có ledger theo `(run_id, source, category, json_sha256)` để replay
không tạo duplicate. Chỉ committed sink thành công mới advance ingest ledger.

Các đường dẫn trong manifest portable, không chứa Windows/container absolute root.
Nếu Spark ở host khác, cần ship products + marker + manifest lên Ozone/S3 hoặc
mount cùng dữ liệu trước khi ingest; bước truyền và Spark write chưa triển khai.

Smoke run `manual__daily_six_source_smoke_20261013T115008Z` ngày 13/10/2026 đã
success qua scheduler: **6 category / 82 records**, manifest validation đạt.
CellphoneS/FPT HTTP có sampled RSS 84,76/86,74 MiB, không là benchmark 72 category.
Toàn bộ 72 category đạt CLI dry-run; live mới kiểm chứng một category của mỗi nguồn.

## Quan sát sản phẩm qua nhiều ngày

DAG `phucanh_observation_pilot_20261013` chạy đúng ba event +24/+48/+72h sau baseline UI:
**17:25:41 ngày 14, 15, 16/10/2026 (UTC+7)**, cùng pool `crawler_serial`.
Nó đọc một listing và detail của ba ID cố định 62492/62597/63030 để audit tín hiệu
bỏ sót, không cập nhật ledger hoặc xuất batch products. Report/raw nằm trong
`airflow/data/observations/ui_20261013_airflow/samples/<24h|48h|72h>/`.
Máy/Docker cần hoạt động để lấy đúng thời điểm; chạy muộn ghi lateness rõ ràng.
Sau event cuối timetable không tạo thêm event. Pause DAG này nếu cần dừng mẫu chưa chạy.
[Chi tiết, giới hạn và kết quả tương lai](../docs/airflow_incremental_pilot_results.md).

## Offline verification

```powershell
docker compose exec -T airflow-scheduler /opt/crawler-venv/bin/python -B -m unittest discover -s /opt/airflow/orchestration-tests -v
docker compose exec -T airflow-scheduler /opt/crawler-venv/bin/python -B -m unittest discover -s /opt/lakehouse/crawlers/common/tests -v
foreach ($source in @("cellphones", "fptshop", "phongvu", "hoanghamobile", "phucanh", "thuancomputer", "ebay")) {
    docker compose exec -T -w "/opt/lakehouse/crawlers/$source" airflow-scheduler /opt/crawler-venv/bin/python -B -m unittest discover -s tests -v
}
```

Common browser test route mọi website request về fixture offline, cần Chromium đã cài.
Kết quả và giới hạn kiểm chứng: [pilot report](../docs/airflow_crawler_pilot_results.md).
