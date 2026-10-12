# Vận hành crawler sau giai đoạn 2

Chạy từ `crawlers/<source>` bằng venv của nguồn đó. Cài lại requirements để có
psutil. Giữ crawlers/common/ cạnh các thư mục nguồn khi copy/deploy.
Tất cả entrypoint chính đi qua cùng host lock: một thời điểm chỉ một job
nguồn/category chạy. Job thứ hai trả exit 1, không tự chạy song song.
Lock nằm trong thư mục temp của user; OS giải phóng lock khi process kết thúc.

```powershell
python -m src.main --list-categories --tier daily --json
python -m src.main --category laptop --start-page 1 --end-page 2 --max-memory-mb 1500 --dry-run
python -m src.main --category laptop --start-page 1 --end-page 2 --max-memory-mb 1500 --batch-id 20261010T010203Z
```

Chờ lệnh hoàn tất rồi chạy category/nguồn tiếp theo. Không chạy all.
Discovery/dry-run không mở browser, HTTP, SQLite hoặc log. Key/URL không đổi.
FPT Shop giữ key laptops; eBay dùng ebay_us__computer__laptop. eBay main.py
và python -m src.main gọi cùng runtime.

```powershell
python -m src.main --category laptops --start-page 2 --end-page 2 --max-products 5
python -m src.main --category ebay_us__computer__laptop --max-pages 1 --max-items-per-keyword 50
```

max-pages giới hạn số trang được chọn từ start-page; end-page inclusive.
Mặc định CellphoneS/FPT Shop/ba nguồn HTTP là 10, eBay 50, Phong Vũ 1.
eBay search page có limit 200, offset=(page-1)*200; max-items-per-keyword
giới hạn record, mặc định 200. Job dừng khi đủ item hoặc website hết trang mới.

Navigation theo từng nguồn:

- CellphoneS: query GraphQL GetProductsByCateId có page, size 20. Mỗi chunk
  mở lại bootstrap, thay page trong request website tạo, giữ card HTML mới.
  Website tự render, parser cũ đọc HTML. Không tích lũy DOM toàn category.
  max-clicks là alias cap clicks+1 chunk, không phải số HTTP page.
- FPT Shop: nút Xem thêm … kết quả gọi API với skipCount/maxResultCount 24.
  Thay offset theo size thực tế rồi giữ card mới, đóng context trước tải detail
  HTTP. Nút Xem thêm chung đầu trang không phải pagination sản phẩm.
  USE_BROWSER_LOAD_MORE=0 chỉ theo liên kết trang thật mà extractor nhận diện.
- Hoàng Hà/Thuận Computer/HTML Phúc Anh theo next link thật. Range từ N cần
  tải/lưu bootstrap trước N để tìm URL, chỉ emit trang được chọn. Phúc Anh
  grouped category lấy CATEGORY_ID từ HTML, dùng API page/show=30 đã có.
- Phong Vũ chỉ page 1 đã xác minh; range/max-pages vượt 1 bị từ chối.

Queue/dedup nằm trong SQLite của attempt; một detail mỗi thời điểm. Một browser,
một page mở cùng lúc, chặn image/media/font; đóng page sau khi lưu raw,
recycle context tối đa mỗi 50 visit (FPT đóng sớm hơn). Retry tối đa 3, delay
có jitter. max-products/max-details/listing-only giữ ý nghĩa giới hạn/debug;
listing-only có thể thiếu detail như trước. Delay HTTP/API mặc định 1000 ms.

RSS guard tính Python + child process (Node/Chromium), mặc định 1500 MB,
có thể đặt --max-memory-mb hoặc MAX_MEMORY_MB. Kiểm tra tại ranh giới trang/detail
và khi browser chờ API. Khi vượt: flush/fsync, đóng context, gc, đo lại; vẫn
vượt thì exit 1, checkpoint không có success marker. Recycle trên trang đang
tải có thể khiến job fail an toàn để retry từ raw. Đây là guard hợp tác;
đỉnh rất ngắn giữa checkpoint có thể cao hơn peak_rss_mb trong summary.
Free disk kiểm tra trước runtime import và sau trang, mặc định tối thiểu 2 GB
trên cả volume raw/output; --min-free-disk-gb đặt floor (0 chỉ nên dùng tests).
Không xóa dữ liệu hoặc attempt cũ khi thiếu đĩa.

Output mới cho cả bảy nguồn:

```text
data/processed/ingest_date=YYYY-MM-DD/batch=<batch-id>/
    _inprogress_products_<category>.json
    _inprogress_products_<category>.csv
    products_<category>.json             # JSON Lines, đúng 22 fields
    products_<category>.csv              # UTF-8 BOM
    _SUCCESS_<category>                  # tạo cuối cùng
    _work_<category>_<attempt>.sqlite3    # queue, dedup, checkpoint
```

Append, flush/fsync mỗi 200 record và sau trang; finalize rename hai file,
marker cuối cùng. Không có marker nghĩa là chưa hoàn tất: consumer/sync phải
yêu cầu marker tương ứng. JSON sót sau kill giữa hai rename chưa finalized.
Lỗi rename catch được sẽ rollback về temp. Retry batch thất bại dùng temp/queue
mới, đọc raw đã có rồi rebuild toàn output tránh duplicate; giữ attempt cũ.
Chưa resume tiếp từ last_page_done; checkpoint phục vụ chẩn đoán. Batch có
_SUCCESS_<category> bị từ chối; --force/replay ledger thuộc giai đoạn 3.
Category khác nhau có thể cùng batch-id nhờ filename riêng, vẫn chạy lần lượt.
Batch lịch sử products.json/_SUCCESS không thay đổi.

--output-root đặt gốc processed cho nguồn; raw vẫn dưới nguồn. eBay chuyển
mặc định landing/ebay/products sang data/processed; nếu consumer dùng vị trí
cũ, truyền --output-root landing/ebay/products. Tên eBay JSONL chuyển từ
EBAY_US.jsonl sang products_<unit>.json. Shipping, OUTBOX_ROOT profiles,
manifest chưa triển khai. Các helper crawl_category/writer legacy còn để
tương thích tests/benchmark; job dùng src.main để có lock/guard/streaming.

eBay giữ quota chung state/ebay.sqlite3; cache revision cũ chỉ đọc trong phase 2,
không upsert item state trước output final. Ngân sách reserve mỗi request/retry.
Budget hết: batch fail, giữ raw/in-progress. Incremental/commit ledger thuộc
giai đoạn 3; mode incremental bị từ chối, auto chạy snapshot trong phạm vi chọn.

Parse-only dùng cùng category/run-id/batch-date/range và raw/detail cache đã có;
chọn output-root khác nếu batch gốc finalized. Last stdout là JSON counts/pages/
peak_rss_mb/duration/status. Hiện exit 0 success, 1 failure; blocked/exit3,
manifest/log rotation hoàn thiện ở giai đoạn 4. Schema/mapping không đổi.

Tham khảo [psutil process memory/children](https://psutil.io/) và
[Playwright network routing](https://playwright.dev/python/docs/network).
