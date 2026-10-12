# Kết quả triển khai giai đoạn 2 — 2026-10-10

Bảy entrypoint chính đã chuyển sang streaming theo trang, disk queue/dedup,
writer dùng chung, host lock, process-tree RSS guard và free-disk guard.
Schema 22 fields, selectors và API field mapping giữ nguyên; parser thay đổi
đã có trước lượt này được giữ nguyên. Không sửa DAG, VM, Ozone hoặc Spark/dbt.

Common thêm writer.py, queue.py, resources.py, runtime.py, browser.py, http.py.
src/pipeline.py của mỗi nguồn chỉ điều phối parser/fetcher/mapper hiện có.
CLI list/dry-run vẫn dependency-free; mode incremental vẫn chờ giai đoạn 3.

Output mới products_<category>.json/.csv, _SUCCESS_<category>; fsync trước rename,
marker cuối cùng. Batch finalized/legacy được bảo vệ. Retry batch chưa thành công
dùng attempt mới và raw cache, rebuild output, giữ file dở cũ. Hard kill giữa hai
rename có thể để lại final-named file chưa có marker: consumer phải yêu cầu marker.
Chưa hỗ trợ force/replay ledger hoặc resume tiếp từ page checkpoint.

Host lock trên Windows đã thử liên tiến trình và hard kill; không có lỗi stale PID.
Guard đếm toàn cây Python/Node/Chromium, flush/recycle/gc rồi exit 1 nếu vẫn vượt.
Mặc định 1500 MB và 2 GB free disk; queue/SQLite cache giới hạn 2 MB, query pending
có index, một detail tại một thời điểm. psutil được thêm vào requirements bảy nguồn.

Navigation xác minh trực tiếp trên web bằng một lần load-more:

- CellphoneS: GetProductsByCateId page=2, size=20, response data.products.
- FPT Shop: nút Xem thêm … kết quả, skipCount=24/maxResultCount=24, response items.
  Nút Xem thêm đầu tiên không làm tăng card: đã sửa orchestration chọn đúng nút.
- Browser mở lại bootstrap cho từng chunk, đổi tham số transport đã quan sát,
  website tự render, chỉ lưu card mới. Tối đa bootstrap + một chunk trong DOM;
  page đóng sau visit, context recycle mỗi 50 visit, FPT đóng trước detail HTTP.
- Phong Vũ chỉ một page được xác minh, range vượt 1 fail rõ.
- Ba nguồn HTTP theo next link thật; grouped Phúc Anh giữ API CATEGORY_ID/page có sẵn.

Các pilot chạy từng nguồn lần lượt, không crawl toàn catalog. RSS dưới đây là
process-tree được sampler 20 ms đo bên ngoài guard; khác peak trong summary tại
checkpoint. Số đo một lần trên web có nhiễu network/browser, không chứng minh
mọi category hay phiên bản code cuối sẽ có cùng RSS.

| Nguồn / giới hạn | Records trước → sau | Peak RSS MB trước → sau |
|---|---:|---:|
| CellphoneS, 2 listing chunks, không detail | 49 → 49 | 909.99 → 829.45 |
| Phong Vũ, 1 listing page | 40 → 40 | 40.70 → 41.98 |
| FPT Shop, 1 page + 5 detail | 5 → 5 | 523.46 → 567.41 |
| Hoàng Hà, 1 page, max 5 listing records | 5 → 5 | 45.64 → 50.07 |
| Phúc Anh, 1 page, max 5 listing records | 5 → 5 | 52.35 → 62.00 |
| Thuận Computer, 1 page, max 5 listing records | 5 → 5 | 47.55 → 53.72 |

Không tuyên bố giảm RSS cho các pilot nhỏ ngoài CellphoneS: guard/queue có overhead.
FPT lần đầu chờ hydration có peak 667.14 MB; bỏ chờ không cần thiết trên SSR và
đóng context sớm còn 567.41 MB; vẫn chưa thấp hơn baseline trong lần đo này.
Core lợi ích được kiểm tra là ngăn RAM tăng theo số trang và chặn jobs chạy chồng.

Range live riêng: CellphoneS start=end=2 xuất 20 records, peak sampler 860.39 MB;
FPT start=end=2 xuất 5 detail từ 24 links của chunk thứ hai, peak 702.67 MB.
Offline browser route tests chọn chunk 3 cho cả hai nguồn, kiểm tra không chứa
card của chunk 1, media bị chặn, page đóng và context recycle. Không thêm mapping API.

Synthetic offline với record lớn:

| Workload | Pipeline cũ MB | Streaming MB | Records |
|---|---:|---:|---:|
| Hoàng Hà, 20 trang × 25 record, description 8 KB | 43.80 | 43.06 | 500 |
| Hoàng Hà, 400 trang × 25 record, description 8 KB | 134.91 | 43.15 | 10.000 |
| eBay, 20 trang × 200 item, description 8 KB | 62.51 | 26.47 | 4.000 |

Synthetic Hoàng Hà chạy orchestration crawler cũ và pipeline mới thật; fetch/parser
được giả lập để tạo payload nhất quán. eBay baseline tái hiện candidates/records
accumulation của luồng cũ, after chạy pipeline mới; API boundary giả lập,
không gọi API thật hoặc dùng credential. Đây là RSS Python, không có browser.
Số đo cho thấy tăng 20 → 400 trang không làm RSS streaming tăng theo tổng record.
Điểm CPU phát hiện: guard tree sau mỗi record listing-only làm test 400 trang mất
108.84 s; chuyển về checkpoint trang giữ RSS ~43 MB và còn 14.64 s.

Kết quả cuối: **88 tests đạt** (24 common + 64 tests của bảy nguồn); `git diff --check` đạt.
Tests ba nguồn HTTP cần chạy ngoài sandbox vì sandbox chặn `TemporaryDirectory`
trong thư mục tests; chạy offline ngoài sandbox hoàn tất, không gọi website.

Tests bao gồm inventory/CLI, pipeline thật với website boundary giả lập cho bảy
nguồn, quota SQLite eBay chung qua hai unit, legacy state không advance, low disk
fail trước import, memory child process thật 64 MB, lock liên tiến trình, hard kill
writer, lỗi rename thứ hai, retry không duplicate và bảo vệ batch finalized.
Các tests parser/mapper/writer hiện có chạy riêng từng nguồn, schema22 giữ nguyên.

eBay cache revision legacy chỉ đọc trong giai đoạn 2; không ghi state sớm.
Quota vẫn reserve mọi real request/retry. State commit/incremental/refresh ledger
thuộc giai đoạn 3. Profiles/outbox/VM split thuộc giai đoạn 2b; ship chỉ khi được yêu cầu.
Manifest, phân loại blocked/exit3/log rotation thuộc giai đoạn 4.

Hướng dẫn hiện hành tại [CLI phase 2](crawler_cli_phase2.md). Artifacts live pilot
nằm trong .runtime/pilots/ của từng nguồn (git-ignored); không xóa raw/output lịch sử.
Peak guard là mẫu tại checkpoint, không phải OS hard limit. Tài liệu giai đoạn 1
giữ làm lịch sử; không dùng tên output/flags phase 1 cho job hiện hành.
