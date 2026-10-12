# CLI crawler sau giai đoạn 1

Tài liệu lịch sử. CLI hiện hành xem [giai đoạn 2](crawler_cli_phase2.md).

Mỗi invocation xử lý một nhà cung cấp và một category. Chạy lệnh từ thư mục
`crawlers/<source>` bằng môi trường Python của nguồn đó; cài requirements trước
khi crawl thật. `common/` là package dùng chung nằm cạnh các nguồn, cần giữ layout
này khi copy/deploy. Không còn mặc định crawl toàn bộ category.

```powershell
python -m src.main --list-categories --json
python -m src.main --list-categories --tier daily --json
python -m src.main --category laptop --dry-run --batch-id 20261010T010203Z
python -m src.main --category laptop --batch-id 20261010T010203Z
```

FPT Shop giữ key `laptops`; eBay dùng key như `ebay_us__computer__laptop`.
CellphoneS giữ alias positional `python -m src.main laptop`. eBay vẫn hỗ trợ
`python main.py --category ebay_us__computer__laptop`; hai entrypoint gọi cùng code.
eBay không còn nhận group rộng `--category computer` hoặc bộ lọc `--keyword` riêng.

Config sáu nguồn Việt Nam giữ nguyên 72 key và URL trước migration. Mỗi entry
có `name`, `url`, `enabled`, `schedule_tier`, `max_pages`, `priority`. Tier daily,
priority 10 là metadata mặc định để cấu hình sau, chưa tạo lịch chạy. eBay có
480 marketplace × keyword lấy từ 12 marketplace và 40 keyword YAML cũ; 160 unit
thuộc bốn marketplace primary được bật. 320 unit secondary có enabled=False,
tier weekly; bật entry trong `config/categories.py` khi cần. Biến
`EBAY_INCLUDE_SECONDARY` và YAML không còn quyết định inventory runtime.

Discovery và dry-run chỉ import thư viện chuẩn + config; không tải `.env`,
khởi động browser, gửi request, tạo log hay mở state DB. Lệnh thiếu category,
`all`, unknown/disabled category và input không hợp lệ kết thúc với exit 1.

Các cờ đã nối vào runtime:

- `--batch-id`: timestamp UTC `YYYYMMDDTHHMMSS`, có thể thêm Z; ingest_date lấy
  từ ngày UTC của timestamp. `--run-id` và `--batch-date` là alias legacy;
  không truyền giá trị mâu thuẫn với batch-id.
- `--output-root`: thư mục gốc processed cho nguồn đang chạy, các partition
  `ingest_date=.../batch=...` được thêm phía dưới. Raw vẫn ở data/raw của nguồn.
- `--log-level`: DEBUG/INFO/WARNING/ERROR.
- `--max-pages`: FPT Shop và ba crawler HTTP mặc định 10; eBay mặc định 50
  search response, đồng thời giới hạn `--max-items-per-keyword` mặc định 200.
  CellphoneS dùng `--max-clicks`, Phong Vũ hiện tải một HTML; hai nguồn này
  từ chối max-pages vì chưa có pagination contract được xác minh.
- `--mode full`: chạy logic đầy đủ hiện có; eBay bỏ cache detail khi chọn full.
  `auto` giữ runtime hiện có (sáu nguồn Việt Nam vẫn full; eBay còn cache revision).

`--mode incremental`, start-page khác 1, end-page và max-memory-mb hiện báo lỗi
trước network. Incremental chung thuộc giai đoạn 3; range và RSS guard thuộc
giai đoạn 2. Không có giới hạn RAM hoặc host lock trong giai đoạn 1. Chạy các
lệnh lần lượt, chờ một nguồn/category hoàn tất trước khi bắt đầu lệnh kế tiếp.

Output giữ filename/marker cũ: sáu nguồn Việt Nam ghi products.json (JSONL),
products.csv và _SUCCESS; eBay ghi EBAY_<market>.jsonl/.csv và _SUCCESS.
Schema 22 trường, selectors và API field mapping không đổi. Batch đã có raw
hoặc processed được từ chối để bảo vệ dữ liệu cũ; phase 2 sẽ có atomic lifecycle.
Vì filename chưa tách category, dùng batch-id khác nhau cho từng invocation
trong cùng nguồn. Chưa hỗ trợ `--force` hoặc resume batch thất bại.

Parse-only dùng lại raw với run-id/batch-date gốc và chọn output-root mới:

```powershell
python -m src.main --category laptop --run-id demo --batch-date 2026-10-10 --parse-only --output-root data/reparsed
```

Dùng cùng giới hạn trang/sản phẩm và listing-only như lần tải cache ban đầu.

Kiểm tra offline từ repo root (Python đã cài dependencies cho tests từng nguồn):

```powershell
python -m unittest discover -s crawlers/common/tests -v
```

Tests common kiểm tra inventory, CLI không có dependencies, orchestration
mock chỉ chọn một unit, quota SQLite eBay dùng chung và bảo vệ file cũ.
Các test của từng nguồn chạy riêng từ thư mục nguồn: `python -m unittest discover -s tests -v`.
