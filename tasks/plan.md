# Kế hoạch tối ưu tài nguyên bảy crawler

Ngày: 2026-10-10. Trạng thái: giai đoạn 2 hoàn tất; chờ xác nhận giai đoạn 2b.
Căn cứ: [optimization rules](../agent_rules/crawler_optimizations_rules.md)
và [audit](../docs/crawler_resource_audit.md).
Tasks nằm trong [todo.md](todo.md).

Mục tiêu: một source/category/page-range mỗi lần chạy; RAM theo một trang;
không chạy chồng nhà cung cấp trên laptop; incremental có commit an toàn.
Giữ schema 22 trường, URL/key category hiện có, extraction logic và dữ liệu cũ.

## Giai đoạn 0 — Audit (hoàn tất)

Đã đọc luồng CLI, listing/detail, parser/export wrappers, writer/state cho
bảy crawler và đọc DAG hiện có. Đã ghi bảng so sánh, điểm tăng RAM,
nguy cơ output collision và eBay state tiến trước output.
Đây là static audit; chưa có số đo RSS hoặc thay đổi runtime.

## Giai đoạn 1 — Config và CLI (hoàn tất)

1. Duyệt layout `crawlers/common/` trong audit; tạo nền tảng config/CLI.
2. CellphoneS trước: `--category` rõ ràng; hỗ trợ alias positional cũ nếu
   cần cho lệnh thủ công, luôn chỉ một category; giữ URL/key hiện có.
3. Chuyển Phong Vũ, FPT Shop, Hoàng Hà, Phúc Anh, Thuận Computer lần lượt,
   mỗi lần một nguồn. Không có default all trong entrypoint chạy job.
4. eBay có `src.main` shim, giữ entrypoint legacy gọi cùng runtime;
   chọn một marketplace × keyword thay vì vòng mọi marketplace.
5. `--list-categories --json` import config không cần HTTP, browser,
   credentials hoặc mở state DB. Metadata tier/priority có default,
   không bịa URL hoặc lịch crawl thực tế.
6. Giữ `--run-id/--batch-date` compatibility khi an toàn; `--batch-id`
   là contract chính. Các cờ range/mode/resource sẽ được nối đầy đủ ở
   giai đoạn 2/3; trước đó nếu chưa hỗ trợ phải báo lỗi rõ, không giả
   vờ đã áp dụng.

Checkpoint: category inventory/keys/URLs không mất; CLI tests từng nguồn;
category missing/all bị từ chối trong job; dry-run không gửi request.
Dừng báo cáo để xác nhận giai đoạn 2 theo §11.

## Giai đoạn 2 — Streaming và giới hạn tài nguyên (hoàn tất)

1. Một module writer: iterable records, append/flush mỗi 200, fsync,
   in-progress/final naming, marker category, schema validation.
2. Host lock dùng chung cho cả bảy entrypoints (mặc định một job);
   kiểm tra free disk, RSS process tree, checkpoint/close/gc trước exit.
3. Thay category/batch dict trong orchestration bằng xử lý từng trang.
   Disk dedup/detail queue; không tích lũy list toàn category.
4. Browser một instance/job; routing chặn ảnh/media/font; một page
   đồng thời; recycle context và guard trong load-more/detail.
5. Page range thực sự theo source, kiểm chứng navigation; không
   coi max-clicks của DOM tích lũy là page count nếu không có bằng chứng.
6. Bounded pilot theo thứ tự CellphoneS → các nguồn còn lại, mỗi nguồn
   được test riêng trước khi chuyển tiếp; không chạy crawl cùng lúc.

Checkpoint: đo peak RSS before/after cùng giới hạn; synthetic test nhiều
trang không tăng RAM theo tổng data; thử process lock, guard và writer crash.
Dừng xác nhận giai đoạn 2b.

## Giai đoạn 2b — Outbox local và profiles

Dùng output-root/OUTBOX_ROOT, state directory và resource environment
profiles; crawl không phụ thuộc VM. Không đổi .wslconfig hoặc điều khiển
services tự động. Thiết kế manifest cho upload sau này.
Ship/Ozone upload chỉ triển khai khi người dùng yêu cầu riêng.

Checkpoint: VM không online vẫn crawl/finalize local được; thiếu đĩa
fail trước tải; dữ liệu cũ không bị xóa hoặc ghi đè.
Dừng xác nhận giai đoạn 3.

## Giai đoạn 3 — State và incremental

SQLite WAL per source/category; pending/run ledger/disk queue, committed
items. Mode auto full lần đầu, incremental từ state đã commit.
Hash listing từ một constant volatile-field list, không hash crawler_at.
Fetch detail cho new/changed hoặc quá detail_refresh_days (default 30).
Không emit bản ghi mất detail vì bỏ bước fetch.

eBay dùng revision; quota giữ chung mọi task marketplace/keyword;
budget accounting tách khỏi item state staging. Tránh xem hai revision
null là bằng chứng không thay đổi.

State commit sau output final + marker. Recovery giải quyết cả crash
giữa marker và transaction. Replay cùng batch giữ payload/timestamp,
force không tính lại delta rồi ghi mất batch đã thành công.

Checkpoint: unchanged → 0; một giá đổi → 1; refresh có full record;
crash không advance committed state; same batch/retry không duplicate.
Dừng xác nhận giai đoạn 4.

## Giai đoạn 4 — Manifest, status và tài liệu

Atomic manifest, summary JSON cuối stdout, status/exit 0/1/3, logs xoay vòng.
Cập nhật README của bảy nguồn và contract output so với project rules §4.
Test combined end-to-end chạy tuần tự từng nguồn; ghi số đo thật và hạn chế.

## Ngoài phạm vi hiện tại

Không sửa/viết DAG, ship dữ liệu, Spark/dbt/Trino hoặc jobs trên VM.
DAG hiện tại có vấn đề concurrency và args eBay đã ghi rõ trong audit;
nếu cần sửa, xin scope riêng. Không thêm delisting detection phase 2.

## Rủi ro và kiểm soát

| Rủi ro | Kiểm soát |
|---|---|
| Load-more giữ DOM lớn dù Python streaming | Guard mỗi click, bounded chunk, navigation được xác minh, recycle an toàn |
| Consumer chỉ nhận products.json/_SUCCESS cũ | Batch cũ giữ nguyên; document pattern mới, kiểm tra consumer trước chuyển |
| SQLite/dedup/queues giữ toàn bộ rows trong RAM | Cursor/bounded fetch; staging nằm trên đĩa |
| Marker final nhưng state chưa commit | Recovery ledger trước xử lý retry/force |
| Nhiều terminal hoặc task chạy chồng | Host lock tại entrypoint mỗi nguồn, không chỉ scheduler |
| Mapping config làm parser cũ lỗi | Adapter URL, tests inventory/legacy paths, giữ extraction |
| Phong Vũ hiện chưa có pagination đầy đủ | Xác minh navigation thật, không bịa API hoặc URL |
| Quota eBay bị nhân lên theo category | Shared application budget reservation, mọi request/retry qua guard |

## Điều kiện hoàn tất toàn bộ

- Cả bảy crawler cùng config/CLI/output contract, một unit mỗi invocation.
- Cấu hình host có thể chạy một vendor/category mỗi thời điểm.
- RSS guard có Chromium; page-bounded output; không giữ category lists.
- Incremental, idempotency và recovery đạt tests với số đo runtime.
- Schema và dữ liệu lịch sử không đổi; README phản ánh hành vi đã test.
