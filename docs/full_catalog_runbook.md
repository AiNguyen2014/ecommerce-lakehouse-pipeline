# Crawl toàn bộ catalog từ 16/10/2026

Phạm vi: tất cả category `enabled` của sáu nguồn Việt Nam; eBay tiếp tục ngoài lịch.
`units=[]` chọn toàn bộ inventory hiện hành: CellphoneS 12, FPT 13, Phong Vũ 11,
Hoàng Hà 8, Phúc Anh 14, Thuận Computer 14 — tổng 72 unit.
Phong Vũ `accessories` và `accessories_` hiện cùng URL sau khi bỏ fragment;
inventory được giữ nguyên theo yêu cầu mọi category enabled. Sản phẩm có thể xuất hiện
ở nhiều category; tổng record không phải số sản phẩm duy nhất trên toàn bộ website.

## Chạy từ giao diện Airflow

1. Mở `http://localhost:8080`, đăng nhập và chọn DAG `lakehouse_crawlers_daily_batch`.
2. Bật toggle của DAG sang **Unpaused**. Giữ DAG `phucanh_observation_pilot_20261013` ở **Paused**.
3. Chọn **Trigger DAG**, mở cấu hình JSON/Advanced Options, dùng:

   ```json
   {
     "units": [],
     "mode": "full",
     "crawl_scope": "catalog",
     "unit_timeout_minutes": 180,
     "listing_transport": "http",
     "min_records": 0,
     "memory_mb": 512,
     "min_free_disk_gb": 2,
     "request_timeout": 25,
     "request_retries": 1,
     "delay_ms": 1500
   }
   ```

4. Bấm Trigger **một lần**. Giữ ngày chạy hiện tại; không đặt logical date về 14–15/10.
5. Mở Grid/Graph của run mới. Luồng chạy là `preflight → crawl_unit[72] → publish_batch → validate_ingest`.
   Chỉ một crawler chạy cùng lúc; các unit còn lại chờ pool `crawler_serial`.
6. Theo dõi Logs của từng mapped `crawl_unit`, xem `source/category`, số trang,
   số record và lỗi cụ thể. Run thành công khi tất cả unit và `validate_ingest` thành công.

`units` là trường tùy chọn: `[]`, `null` hoặc để trống đều chọn mọi category enabled.
Schema cho phép `null` để form không báo "This field is required" với mảng rỗng;
xem [Param tùy chọn trong Airflow 3.3.1](https://airflow.apache.org/docs/apache-airflow/3.3.1/core-concepts/params.html#use-params-to-provide-a-trigger-ui-form).
Nếu đang mở form từ trước khi DAG cập nhật, đóng form và nhấn Ctrl+F5 rồi mở Trigger lại.

Trong `catalog`, `max_pages` và `max_products` không giới hạn crawl. Không cần nhập
một số rất lớn để giả lập "không giới hạn". CLI dùng `--until-end` và xử lý từng trang,
không tải toàn bộ catalog vào RAM. `unit_timeout_minutes` là deadline cho từng category;
deadline hết thì task thất bại, không được công bố là đã lấy đủ dữ liệu.

Muốn thử một category trước, thay `units` bằng:

```json
[{"source": "phongvu", "category": "laptop"}]
```

Muốn kiểm thử có giới hạn, chọn `crawl_scope="bounded"`, `max_pages=1`,
`max_products=5`, `min_records=1`. Trong bounded scope, CellphoneS cap detail và
Phong Vũ vẫn xuất trọn trang đầu. Incremental hiện chỉ hỗ trợ Phúc Anh/laptop,
phải chọn `crawl_scope="bounded"` và `mode="incremental"` với subset phù hợp.

## Vị trí dữ liệu duy nhất

Host: `D:\lakehouse-pipelines\data`; scheduler: `/opt/airflow/data`.
Compose mount `../data:/opt/airflow/data`; `LAKEHOUSE_DATA_ROOT` và CLI `--data-root`
cùng điều khiển raw/log/state. Không tạo lại `airflow/data` hoặc data/log bên trong nguồn.

```text
data/
  raw/<source>/batch_date=YYYY-MM-DD/run_id=<batch>/...
  processed/<source>/ingest_date=YYYY-MM-DD/batch=<batch>/
    products_<category>.json        # JSON Lines, 22 trường
    products_<category>.csv
    _CATALOG_<category>.json        # Bằng chứng kết thúc catalog
    _SUCCESS_<category>            # Chỉ xuất khi category hoàn tất
  processed/_manifests/ingest_date=YYYY-MM-DD/batch=<batch>/
    plan.json
    units/<source>__<category>.json
    report.json
    manifest.json                  # Chỉ có khi mọi unit thành công
  state/orchestration/<source>/<batch>/...
  state/incremental/<profile>/phucanh_laptop.sqlite3
  logs/crawlers/<source>/crawler_<batch>.log
  research/                        # Bằng chứng kiểm chứng và audit chuyển dữ liệu
```

Log của chính Airflow tiếp tục ở `airflow/logs`. PostgreSQL dùng named volume hiện có.
SQLite quota eBay ở `crawlers/ebay/state/ebay.sqlite3` được giữ nguyên; eBay chưa tham gia daily.
Helper legacy/parser chạy riêng có thể có default cũ: dùng entrypoint `python -m src.main`.

## Xác nhận lấy đủ và retry

- CellphoneS: public GraphQL `GetProductsByCateId`, ID category đọc từ Nuxt SSR;
  lấy metadata/thông số trực tiếp từ API, không gọi HTML detail mặc định.
  CLI `--enrich-details` cho phép bổ sung detail khi cần. Terminal rỗng hoặc `null`
  sau chunk cuối dưới 20 item và không có GraphQL errors được kiểm tra; `null` ngay
  trang đầu hoặc sau trang đủ 20 item bị từ chối. Dùng vùng đã quan sát `province_id=30`
  và nhóm stock của giao diện; không phải union mọi tỉnh hay sản phẩm ẩn của website.
- FPT: public API `fulltext-search-service/category`, `skipCount` theo chunk 24;
  lấy detail bằng parser hiện có. Tổng API phải nhất quán trong lần crawl.
- Phong Vũ: public discovery `search-skus-v2`, chunk 40; giữ từng SKU, kể cả khi
  nhiều SKU chung canonical URL. `item_id` là SKU, parent ID nằm trong specifications.
- Hoàng Hà/Thuận Computer: theo next link thực trong HTML. Phúc Anh full dùng category
  API với tổng số item được xác minh, tránh nhầm block giới thiệu là cả catalog;
  bounded vẫn dùng HTML/fallback. Chu kỳ URL/trang lặp là lỗi, không phải dấu hiệu đã hết.
- Trang lỗi, parse lỗi, thiếu raw khi replay offline, thay đổi tổng API hoặc mismatch
  count đều không được tạo marker hoàn tất. Category rỗng chỉ hợp lệ khi có terminal evidence.

Manifest catalog dùng `schema_version=2`, `output_kind=catalog_snapshot`,
`coverage_complete=true` cho phạm vi category/API đã quan sát. Manifest bounded và
incremental giữ version 1, coverage false. Cả hai version đều giữ `delisting_enabled=false`.
Không suy ra sản phẩm bị xóa chỉ vì vắng trong một snapshot.

Nếu task lỗi do mạng/timeout: trong **cùng run**, chọn đúng mapped task rồi **Clear**,
giữ nguyên config; clear thêm `publish_batch` và `validate_ingest` downstream.
Không chọn Past/Future. Raw đã tải được dùng lại; output dựng lại từ đầu, không append.
Batch hoàn tất được validate/reuse và không crawl lại khi clear đúng run.
Checkpoint chưa hỗ trợ tiếp tục trực tiếp từ trang cuối. Nếu website thay đổi catalog
làm total không nhất quán, tạo run mới với quan sát mới.

`report.json` cho biết category nào lỗi. Unit manifest `status=success` có thể ingest
độc lập khi run tổng partial; chỉ dùng `manifest.json` khi muốn đợi đủ mọi unit.
Spark đọc đúng `jsonl.path` trong manifest và xác minh marker/SHA256; không glob toàn bộ JSON.
Chưa triển khai upload Ubuntu/Ozone hoặc Spark ingest trong thay đổi này.

## Hai ngày bỏ lỡ và chạy hằng ngày

`catchup=False`: không backfill snapshot lịch sử khi máy tắt. Crawl hôm nay lấy trạng thái
được website trả **hôm nay**, không khôi phục giá/tồn kho ngày 14–15/10. Một số observation
cũ chạy muộn ngày 16 được giữ dưới `data/research/observations-20261016` để tham khảo lateness.

Lịch daily giữ `0 2 * * *` UTC, tức **09:00 UTC+7**, khai báo trong
`airflow/dags/lakehouse_crawlers_batch.py`. Default mới là full catalog của 72 category.
Bật DAG thì các lần scheduled sau dùng default này; conf manual chỉ áp dụng cho manual run đó.
Full catalog có thể kéo dài nhiều giờ, deadline mặc định 180 phút/category và không song song.
`max_active_runs=1` ngăn hai run crawl đồng thời, không bảo đảm hoàn thành cả catalog trong 24 giờ.
Giữ Docker và máy hoạt động trong lúc crawl; nếu shutdown, retry task bị gián đoạn sau khi bật lại.
Không dùng `docker compose down -v` hoặc xóa data/state để khởi động lại.

## Chuyển dữ liệu ngày 16/10

- Giữ raw, processed, ownership và log mới ngày 16; giữ các observation đến muộn và protocol evidence.
- Xóa 934 file test cũ, khoảng 536,26 MiB, trong data/log/runtime cũ và `airflow/data`.
- Không xóa database/user Airflow, credential, source, fixtures hay SQLite quota eBay.
- Nhật ký đường dẫn di chuyển/xóa: `data/research/storage-reset-20261016.json`.
- Dùng run mới sau reset; không Clear những run test cũ có dữ liệu đã xóa.

## Kiểm chứng live qua scheduler

| Run | Category | Kết quả |
| --- | --- | --- |
| `manual__catalog_smoke_20261016_050307` | Phong Vũ/laptop | 403 SKU, 11 trang, manifest v2 hợp lệ |
| `manual__catalog_adapters_20261016` | CellphoneS/recording_microphone | 64 item, 4 trang, API terminal đã xác minh |
| Cùng run adapter | FPT/software | 40 item, 2 trang, tổng API và output khớp |

Trong triển khai, các attempt sai đã fail trước marker: dedup canonical làm mất SKU
Phong Vũ; FPT trả totalCount=0 ngoài phạm vi; CellphoneS có detail 404 và terminal null.
Các lỗi đã được tái hiện, sửa và thêm regression tests; giữ lịch sử attempt để chẩn đoán.
CellphoneS sau khi dùng rich API có peak RSS khoảng 46 MiB; FPT attempt live có detail
đạt khoảng 104 MiB; Phong Vũ khoảng 38 MiB. Đây là số đo các category mẫu, không là
benchmark cho toàn bộ 72 category.

CLI dry-run toàn bộ 72 category đạt; full live mới kiểm chứng ba category ở trên.
Chưa chạy full toàn bộ 72 category. Một category có layout đổi, URL lỗi hoặc bị chặn
có thể fail và hiện trong report; không thay lỗi bằng batch rỗng để báo thành công.

Regression cuối: **178 tests offline pass** — orchestration/DAG 39, common 34,
CellphoneS 10, FPT 5, Phong Vũ 5, Hoàng Hà 18, Phúc Anh 46, Thuận Computer 18,
eBay 3 (không gọi eBay thật). DAG import không lỗi; Compose hợp lệ.
Replay run adapter qua scheduler thành công; SHA256 của **136 file raw/products/proof**
giữ nguyên, không chạy lại crawler. Bằng chứng: `data/research/catalog-replay-result.json`.
Sau xác minh, cả hai DAG được pause, không còn run queued/running; chưa tự trigger full 72 category.
