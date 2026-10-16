# Pilot incremental Phúc Anh/laptop — 13/10/2026

**Cập nhật tiếp theo trong ngày:** đã tích hợp DAG và kiểm thử Trigger/Trigger/Clear
từ UI thành công. Xem [báo cáo Airflow incremental và lịch +24/+48/+72h](airflow_incremental_pilot_results.md).
Số đo dưới đây giữ nguyên cho pilot CLI trước đó.

**Đã triển khai chế độ opt-in và kiểm chứng pilot live thành công.** Lượt đầu lấy ba detail; lượt kế tiếp với cùng ba sản phẩm chỉ lấy listing, xuất delta rỗng. Replay không gọi HTTP, không sửa output hay tăng generation state. eBay được tạm bỏ khỏi triển khai theo yêu cầu người dùng; các nguồn Việt Nam khác chưa có incremental trong thay đổi này.

[Bằng chứng live](product_update_research/evidence/phucanh_incremental_pilot.json) · [Khảo sát website trước pilot](product_update_research/README.md) · [Hướng dẫn crawler](../crawlers/phucanh/README.md).

## Kết quả đo trong Docker

Chạy CLI thực trong venv của `airflow-scheduler`, một trang laptop, tối đa **ba sản phẩm được xét**, timeout 25s, delay 1500ms, retries 0, memory guard 512 MiB, disk floor 2 GiB. Dùng output/state mới, riêng với dữ liệu snapshot và khảo sát trước đó. Đây là CLI trong Docker, **chưa phải DAG run incremental từ UI**.

| Chỉ số | Baseline | Follow-up | Replay follow-up |
|---|---:|---:|---:|
| Batch UTC | 20261013T074423Z | 20261013T074436Z | 20261013T074436Z |
| Sản phẩm được xét | 3 | 3 | Không crawl; xác minh output cũ |
| Record delta | 3 | 0 | Giữ 0 |
| HTTP requests thực | 4 | 1 | 0 |
| Detail fetch calls | 3 | 0 | 0 |
| Body decoded bytes | 1.880.342 | 553.279 | 0 |
| Thời gian CLI (s) | 12,720 | 5,648 | 0,067 |
| Sampled process-tree RSS (MiB) | 79,89 | 62,47 | 38,38 |
| Item trong ledger | 3 | 3 | 3 |
| State generation | 1 | 2 | 2 |

Baseline bắt đầu khoảng **14:44:23 UTC+7**, follow-up khoảng 14:44:36. Follow-up giảm **75% HTTP requests**, **70,6% body decoded bytes**, bỏ ba lượt detail; thời gian quan sát giảm khoảng 55,6%. Không suy rộng các tỷ lệ này thành SLA hoặc tỷ lệ giảm cho full catalog. RSS đo ở checkpoint, không phải peak chính xác; body decoded không là byte trên đường truyền/compressed bytes.

Lượt listing đọc 30 card nhưng caps chỉ xét ba card đầu. Ba ID `62492`, `62597`, `63030` giữ SKU/specs trong cache. Follow-up cập nhật last_seen, giữ detail_at của baseline; không giả định detail đã được tải lại. Pending item count sau replay bằng 0. SHA256 JSONL, CSV, marker và sidecar giữa follow-up/replay giống nhau.

Thư mục host đã tạo:

```text
airflow/data/incremental-pilot/2026-10-13/phucanh-a9d44ecd86b4/
  results.json
  state/phucanh.sqlite3
  processed/ingest_date=2026-10-13/
    batch=20261013T074423Z/
    batch=20261013T074436Z/
```

Raw giữ tại `crawlers/phucanh/data/raw/batch_date=2026-10-13/run_id=<batch>/`; chỉ baseline có detail cache. Runtime này không được đưa vào Git. [Controller](product_update_research/phucanh_incremental_pilot.py) có thể tạo một pilot mới với output/state riêng khi gọi `--live`; không ghi đè pilot cũ.

## Quyết định triển khai

Giữ `auto/full` là snapshot như trước. Chỉ **Phúc Anh/laptop** được phép `--mode incremental`; source/category khác vẫn báo lỗi trước runtime. Không tự chuyển job full, thay schedule, rollout các nguồn khác hoặc sửa DAG trong bước này.

State/fingerprint thuộc Phúc Anh, chưa xây abstraction chung cho cả sáu nguồn vì ID, stock, context và revision của mỗi website khác nhau. Shared CLI chỉ thêm khả năng khai báo category hỗ trợ incremental. Dùng lại `HostLock`, `MemoryGuard`, `RunContext`, disk queue và `StreamingWriter` để giữ contract schema/marker, tạo executor riêng cho lifecycle delta + commit/recovery.

Hai fingerprint có nhiệm vụ khác nhau:

- Listing fingerprint: product_id, URL, tên listing, giá và giá gốc. SKU/brand/rating thiếu ở listing không làm mất enrichment hoặc tạo false change.
- Record fingerprint: toàn bộ record chuẩn hóa trừ `crawler_at`. Refresh có thể lấy detail mà không xuất delta nếu dữ liệu kinh doanh không đổi.

Identity ưu tiên `id:<product_id>`, fallback URL nếu thiếu ID; namespace cố định `phucanh:VN:anonymous-default:laptop:v1`. URL đổi với cùng ID kích hoạt detail; ID khác không được hợp nhất. Chưa hỗ trợ region/store/variant selector khác với anonymous/default đã khảo sát.

## Luồng và an toàn state

```text
listing HTTP mới hoặc raw thuộc retry cùng run
  -> chọn tối đa max_products item, dedup theo identity
  -> new / listing changed / refresh đến hạn: đọc detail
  -> unchanged, cache còn hạn: dùng enrichment đã lưu
  -> so record fingerprint; chỉ emit new/changed
  -> stage mọi item được xét, kể cả không emit
  -> flush JSONL/CSV + lưu hashes/sidecar/candidates bền vững
  -> finalize JSONL/CSV + _SUCCESS_laptop
  -> kiểm tra marker/hashes + commit items/last_seen/run trong một SQLite transaction
```

Detail phải có Product JSON-LD khớp URL yêu cầu. ID detail khác listing hoặc giá listing/detail khác nhau làm run thất bại, giữ baseline để phát hiện lại; không tự quyết định giá nào đúng. Cách xử lý này bảo thủ: bất đồng giá tạm thời sẽ cần run mới thay vì âm thầm cập nhật fingerprint và bỏ sót giá sau đó.

Crash trước marker giữ raw/temp/pending, chưa advance items; retry cùng batch/contract rebuild vào temp mới từ raw đã sở hữu. Crash sau marker nhưng trước commit được recovery xác minh hashes rồi promote pending, không fetch lại. Replay batch đã commit kiểm tra output/sidecar và trả success; không append/overwrite/increment generation. Output bị sửa, marker mất hoặc contract đổi sẽ bị từ chối.

Generation ngăn retry của run chưa hoàn tất ghi đè baseline mới hơn. Nếu run khác đã commit, retry cũ phải dùng batch ID mới. Ledger mới không được nhận raw đã tồn tại của một batch ngoài quyền sở hữu. `--parse-only` và `--listing-only` không hỗ trợ trong incremental pilot; snapshot vẫn giữ hai tùy chọn đó. Không có `--force` hoặc hành vi xóa state/output.

## Output delta và CLI

Mỗi batch có:

```text
products_laptop.json       # JSON Lines, đúng 22 trường
products_laptop.csv        # UTF-8 BOM, cùng schema/thứ tự
_INCREMENTAL_laptop.json   # kind, counts, metrics, hashes, coverage flags
_SUCCESS_laptop            # sau khi finalize cả hai data file
```

**Zero delta là success hợp lệ:** JSONL rỗng, CSV có BOM/header, sidecar records_emitted=0 và marker. Consumer phải hiểu `output_kind=incremental_delta`; không dùng batch delta làm snapshot thay thế catalog, không suy ra xóa/delisted từ record vắng mặt.

`--max-products` trong mode này giới hạn **số item được xét**, không phải số record thay đổi. Nhờ vậy run không đổi không bất ngờ quét thêm hàng nghìn sản phẩm để cố đạt cap output. `--detail-refresh-hours` mặc định 168; chỉ áp dụng khi sản phẩm được chọn lại, không bảo đảm toàn catalog được refresh trong bảy ngày nếu caps không bao phủ nó.

`--state-path` chỉ hợp lệ trong incremental. Mặc định state ở `.runtime/incremental/<hash-output-root>/state.sqlite3`, tách theo output root; explicit state path được bind với namespace và output root trong DB. Khi đổi output root, dùng state mới. Giữ cùng state/output root cho các batch kế tiếp; batch ID mới cho run mới.

Ví dụ chạy manual từ `D:\lakehouse-pipelines\airflow`:

```powershell
$batch = [DateTime]::UtcNow.ToString('yyyyMMddTHHmmssZ')
docker compose exec -T -w /opt/lakehouse/crawlers/phucanh airflow-scheduler `
  /opt/crawler-venv/bin/python -B -m src.main `
  --category laptop --mode incremental --max-pages 1 --max-products 3 `
  --max-retries 0 --delay-ms 1500 --timeout 25 --max-memory-mb 512 `
  --detail-refresh-hours 168 `
  --output-root /opt/airflow/data/manual-incremental/phucanh/processed `
  --state-path /opt/airflow/data/manual-incremental/phucanh/state.sqlite3 `
  --batch-id $batch
```

Lượt kế tiếp tạo `$batch` mới, giữ state/output root. Replay dùng nguyên batch ID và scope/refresh contract. Đây là thư mục manual mới, không adoption vào ledger của pilot đo ở trên. Muốn chạy lại controller với state riêng hoàn toàn:

```powershell
$OutputEncoding = [System.Text.UTF8Encoding]::new($false)
Get-Content -Raw -Encoding utf8 ../docs/product_update_research/phucanh_incremental_pilot.py |
  docker compose exec -T airflow-scheduler /opt/crawler-venv/bin/python -B - --live
```

Summary metrics `http_requests` đo response thực, bao gồm redirects/retries nếu có; `detail_requests` đếm fetch call detail. Khi replay, counts output là counts của batch cũ; metrics HTTP/pages bằng 0 mô tả invocation hiện tại.

## Kiểm thử đã thực hiện

**83 tests offline đạt trong Docker:** 39 Phúc Anh, 25 shared crawler, 19 orchestration. Cụ thể:

- Fixture HP Victus ID 62492 giá 26.990.000 → 28.490.000 giữa hai control: đúng một detail fetch và một delta record.
- Run ổn định: zero delta, bỏ detail; refresh không đổi cũng zero delta; specs-only đổi phát hiện khi refresh đến hạn.
- Cache giữ SKU/specs, URL alias/ID variant không trộn, timestamp crawler không gây false change.
- Cap xét item vẫn dừng đúng khi output rỗng; item không nằm trong bounded window vẫn còn trong ledger.
- Listing rỗng/challenge, detail không đúng Product, lỗi fetch giả lập 429 và giá bất đồng không finalize/advance state.
- Inject failure và **kill tiến trình thật** trước/sau marker: recover không gọi mạng, không duplicate; OS lock được giải phóng.
- Replay, changed contract, output tamper, marker không sở hữu, batch ngoài output root, stale retry, raw batch không sở hữu đều có kiểm tra an toàn.
- Regression snapshot/parser/mapper/writer, dry-run không dependencies, inventory và Airflow command/validation vẫn đạt.

Test giá đổi/specs đổi dùng fixture offline, không sửa website. Live cùng ngày chỉ có sample ổn định. Host Python ngoài venv thiếu dependencies cho full shared suite; kiểm chứng runtime dùng Docker crawler venv. Chưa kiểm thử mất điện/Docker Desktop crash hoặc nhiều host cùng ghi ledger.

Các lệnh từ thư mục `airflow`:

```powershell
docker compose exec -T -w /opt/lakehouse/crawlers/phucanh airflow-scheduler /opt/crawler-venv/bin/python -B -m unittest discover -s tests -v
docker compose exec -T -w /opt/lakehouse/crawlers airflow-scheduler /opt/crawler-venv/bin/python -B -m unittest discover -s common/tests -v
docker compose exec -T airflow-scheduler python -B -m unittest discover -s /opt/airflow/orchestration-tests -v
```

## Giới hạn và bước triển khai tiếp

Chưa có reliable product revision, nên vẫn cần listing và refresh detail. Brand/SKU/specs/stock chỉ đổi ở detail có thể chậm đến refresh và chỉ cho item trong scope được xét. Chưa chuyển vùng/store/variant, chưa đo nhiều ngày hoặc full catalog; chưa có rotating coverage/discovery/delisting. Sidecar luôn ghi coverage_complete=false và delisting_enabled=false.

DAG sau bước tích hợp đã có `mode=incremental`, managed `state_profile` và `detail_refresh_hours`.
Zero delta được xác minh qua committed ledger/sidecar/hashes và replay CLI zero HTTP.
Đổi units/caps vẫn chưa đủ: cần chọn đúng mode/profile. Lịch daily và defaults trước
bước tích hợp được giữ nguyên. [Báo cáo UI hiện hành](airflow_incremental_pilot_results.md).

Trước khi rollout incremental hàng ngày: hoàn tất mẫu cùng cohort sau 24h/48h/72h,
đối chiếu listing/detail rồi thiết kế coverage để không chỉ xét sản phẩm đầu trang.
DAG quan sát hữu hạn đã cấu hình ba mốc 14–16/10/2026, chưa đến hạn khi viết báo cáo.
Sau đó mới áp dụng adapter phù hợp cho Hoàng Hà, Thuận, Phong Vũ, CellphoneS, FPT.
eBay giữ ngoài scope hiện tại.
