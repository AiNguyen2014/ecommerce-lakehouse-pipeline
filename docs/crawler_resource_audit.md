# Rà soát tài nguyên crawler

Ngày: 2026-10-10. Phạm vi: cellphones, phongvu, fptshop, ebay, phucanh,
thuancomputer, hoanghamobile. Tên thư mục thực tế là `fptshop`, không phải
`ftpshop`; workspace là `lakehouse-pipelines`.

Đây là kết quả rà soát mã nguồn ở giai đoạn 0 của
[quy tắc tối ưu](../agent_rules/crawler_optimizations_rules.md).
Chưa thay đổi code crawler, parser, mapper, schema, DAG hay dữ liệu hiện có.
Chưa chạy crawl hoặc đo peak RSS; các điểm tăng RAM dưới đây được xác định từ
cấu trúc giữ dữ liệu trong code, không phải số đo runtime.

## Kết quả theo nhà cung cấp

| Nguồn | Chọn danh mục hiện tại | Dữ liệu giữ trong RAM | Output hiện tại |
|---|---|---|---|
| cellphones | 12 danh mục; category positional bắt buộc; tối đa 100 click xem thêm mặc định | DOM tích lũy trong Chromium; parse toàn HTML thành list; detail tạo `targets=list(products)`; export tạo list mapped | `data/processed/ingest_date=.../batch=.../products.json`, CSV, `_SUCCESS` |
| phongvu | 11 danh mục; `--category` mặc định all; mỗi danh mục tải một HTML, chưa có range trang | `parse_categories` quét các HTML trong raw batch, gom `all_products`, tạo thêm `standardized` | JSON Lines `products.json`, CSV, `_SUCCESS` |
| fptshop | 13 danh mục; không truyền category thì chạy tất cả; max-pages mặc định 10 | Listing giữ product_urls và seen_products; main giữ seen_by_url cho mọi danh mục; export tạo list mapped. Nhánh Playwright xem thêm tích lũy DOM tối đa 30 click mặc định | JSON Lines `products.json`, CSV, `_SUCCESS` |
| ebay | YAML marketplace/category/keyword; mặc định mọi nhóm đang bật; 200 items mỗi keyword | Gom candidates của toàn marketplace qua mọi keyword; giữ records; writer tạo bản sao records_list | `landing/ebay/products/ingest_date=.../batch=.../<marketplace>.jsonl`, CSV, marker chung |
| phucanh | 14 danh mục; `--category` mặc định all; max-pages 10 | Listing/API gom dict products cả danh mục; main gom dict products cả batch; export tạo list mapped | JSON Lines `products.json`, CSV, `_SUCCESS` |
| thuancomputer | 14 danh mục; `--category` mặc định all; max-pages 10 | Listing gom dict products cả danh mục; main gom dict products cả batch; export tạo list mapped | JSON Lines `products.json`, CSV, `_SUCCESS` |
| hoanghamobile | 8 danh mục; `--category` mặc định all; max-pages 10 | Listing gom dict products cả danh mục; main gom dict products cả batch; export tạo list mapped | JSON Lines `products.json`, CSV, `_SUCCESS` |

Số danh mục của sáu nguồn Việt Nam được kiểm tra bằng AST/literal_eval của
`config/categories.py`; tất cả hiện là mapping key → URL string.
eBay main đọc `marketplaces.yaml` và `keywords.yaml`, không dùng
`config/keywords.py` làm cấu hình runtime.

Trong từng tiến trình, luồng tải chính hiện chạy tuần tự. Tuy nhiên việc
giữ mọi sản phẩm cho đến cuối batch vẫn khiến RAM tăng theo số sản phẩm;
chạy nhiều tiến trình sẽ cộng thêm mức dùng RAM của từng tiến trình.

## Các phát hiện cần ưu tiên

1. **DAG có thể chạy đồng thời nhiều crawler.**
   [DAG hiện tại](../airflow/dags/lakehouse_crawlers_batch.py) đặt
   `max_active_tasks=4`, không gắn pool và không nối thứ tự các task.
   `max_active_runs=1` chỉ giới hạn số DAG run; nó không buộc các task
   trong cùng run chạy tuần tự. Đây là cấu hình cho phép chạy chồng,
   chưa phải bằng chứng rằng scheduler hiện đang chạy bốn task.

2. **Có nguy cơ CellphoneS ghi đè output giữa các danh mục.**
   DAG truyền cùng batch-date/run-id cho từng task CellphoneS; CLI ghi
   cùng `products.json`, `products.csv`, `_SUCCESS` trong một batch,
   không có tên category. Dù chạy tuần tự, task sau vẫn có thể thay file
   của task trước. Chưa đối chiếu dữ liệu để kết luận đã mất bản ghi.

3. **DAG và CLI eBay không tương thích.**
   DAG luôn truyền `--batch-date` và `--run-id`, nhưng eBay parser
   hiện chỉ nhận category, keyword, max-items-per-keyword. Theo code
   hiện tại, lời gọi này bị argparse từ chối.

4. **Chưa có giới hạn RAM theo process tree hoặc khóa chung trên host.**
   Không có memory guard bằng psutil, kiểm tra đĩa trước run hoặc khóa
   ngăn hai nguồn chạy đồng thời. CellphoneS/FPT Shop không chặn
   image/media/font hoặc recycle context trong nhánh browser.

5. **Sáu nguồn Việt Nam chưa có state incremental lâu dài.**
   `--parse-only` của một số nguồn chỉ là xử lý cache HTML, không phải
   cơ chế phát hiện sản phẩm thay đổi. Run bình thường vẫn tải chi tiết
   lại các sản phẩm đã gặp.

6. **eBay mới tiết kiệm detail calls, chưa tiết kiệm output.**
   Revision không đổi có thể dùng detail cache, nhưng item đó vẫn được
   append vào records và ghi lại. `state.upsert` ở main dòng 122 diễn
   ra trước `write_batch` dòng 130. State có thể tiến trước output;
   chưa đáp ứng protocol staging/commit. Nếu thêm skip-output cho item
   không đổi, phải sửa thứ tự commit trước để tránh bỏ lỡ thay đổi.

7. **Writer chưa có lifecycle atomic dùng chung.**
   Các writer nhận list và ghi trực tiếp final files. eBay writer nhận
   Iterable nhưng lại materialize thành records_list. Không có temp
   files + fsync + atomic rename + manifest theo category.
   Ba crawler mới xóa marker cũ, nhưng vẫn chưa chống overwrite
   finalized batches hoặc ghi trực tiếp file final.

8. **Chưa có status blocked thống nhất.**
   403/captcha/429 hết retries chưa được chuyển thành exit code 3 cho
   tất cả nguồn. eBay có quota reservation trước Browse request, nhưng
   orchestration còn tiếp tục các vòng lặp sau khi hết budget hoặc
   gặp lỗi API. Cần dừng task có trạng thái rõ ràng.

## Các điểm mã nguồn để kiểm tra lại

- CellphoneS: `src/crawler.py:56` browser; `:76` vòng load-more;
  `src/main.py:59` list sản phẩm; `src/product_detail_crawler.py:55`
  tạo targets; `src/parser.py:153` tạo mapped.
- Phong Vũ: `src/parser.py:111` all_products; `:123` standardized.
- FPT Shop: `src/crawler.py:202` browser; `:277` seen_products;
  `src/main.py:74` seen_by_url; `:110` tạo all_products.
- eBay: `main.py:82` candidates; `:109` records; `:122` state commit;
  `crawler/writer.py:21` records_list.
- Ba nguồn mới: `src/main.py:54` default all; `:83` products;
  `src/crawler.py` dict tích lũy và `src/parser.py` export list mapped.
- DAG: `:54` truyền batch-date; `:99` max_active_tasks=4;
  `:123` tasks CellphoneS; `:131` list không tạo dependency.

## Thiết kế đề xuất để xem xét

Một tiến trình = một source + một category + một khoảng trang. Mặc định chỉ
một job crawler trên toàn host, một browser và một detail worker.
Các con số này là cấu hình đề xuất, chưa được áp dụng.

```text
crawlers/common/             # chỉ tạo sau xác nhận theo §9
  __init__.py
  config.py                 # pure-data category contract, validation
  cli.py                    # CLI thống nhất
  runtime.py                # vòng xử lý từng trang, summary, exit codes
  resources.py              # host lock, process-tree RSS, free disk
  browser.py                # bounded pages, routing, recycle
  writer.py                 # streaming JSONL/CSV, flush, fsync, finalize
  state.py                  # SQLite staging/commit, disk queue
  manifest.py               # atomic category manifest updates
  logging.py                # rotating logs
  tests/                    # contract, resource và failure tests
```

Giữ parser/selectors/API mapping đang hoạt động. Adapter gọi parser trên
một trang, map từng record rồi ghi ngay; không gọi các export wrapper đang
gom cả batch. Các phần gom dữ liệu trong wrapper orchestration phải được
tách khỏi extraction, không đổi selectors.

Với CellphoneS/FPT Shop, load-more tạo DOM tích lũy. Chỉ thêm generator
Python chưa đủ đáp ứng RAM theo một trang. Cần xác minh cách chia lần
load-more/navigation và checkpoint, recycle browser trong từng slice.
Không đoán URL phân trang hoặc xóa DOM nếu chưa kiểm chứng hành vi website.
Memory guard cần kiểm tra cả sau load-more và detail, không chỉ cuối
một danh mục dài.

Category config giữ nguyên key và URL hiện có, chuyển value sang metadata
`name/url/enabled/schedule_tier/max_pages/priority`. Với eBay, unit nhỏ
là marketplace × keyword, gắn thêm nhóm category; giữ quota chung cấp
ứng dụng, không tạo quota 5.000 riêng cho mỗi category.

Output mới (chỉ dành cho batch mới):

```text
<output-root>/ingest_date=YYYY-MM-DD/batch=<batch-id>/
  products_<category>.json
  products_<category>.csv
  _SUCCESS_<category>
  _manifest.json
```

Trong lúc chạy dùng `_inprogress_*`; final files được rename sau flush/fsync.
Giữ nguyên dữ liệu raw và batch cũ. Tên file/marker mới là thay đổi contract
so với `agent_rules/agent_rules.md` §4, được optimization rules §5 cho phép;
cần cập nhật tài liệu contract và kiểm tra consumer trước khi dùng output mới.

State chỉ commit sau finalize và marker. Nếu crash giữa marker và commit,
run ledger/staging phải cho phép hoàn tất commit idempotently; không bỏ
pending hoặc từ chối retry chỉ vì marker đã tồn tại. `--force` của batch
đã thành công cần replay ledger để không mất dữ liệu incremental; giữ
timestamp và payload gốc khi yêu cầu output giống hệt.

## Phạm vi triển khai tiếp theo

Chi tiết và checklist trong [kế hoạch](../tasks/plan.md) và
[tasks](../tasks/todo.md). Sau giai đoạn audit cần xác nhận theo rules §11.
Chưa tạo `crawlers/common/` vì §9 yêu cầu duyệt layout trước.

Trong yêu cầu hiện tại, không sửa DAG hoặc triển khai shipping/Ozone,
Spark/dbt/Trino. Có thể sửa DAG hiện có ở một bước riêng sau khi người dùng
cho phép; host lock tại crawler vẫn cần thiết để kiểm soát cả run thủ công.
Outbox local và profiles được thiết kế để crawl không cần VM online.

## Cách xác minh khi được triển khai

- Chạy tuần tự từng nguồn, một danh mục nhỏ, cùng giới hạn trang trước/sau;
  đo RSS toàn process tree, không chỉ Python.
- Test synthetic nhiều trang: RAM không tăng tuyến tính theo tổng records.
- Test lock: job thứ hai không mở browser/request khi job thứ nhất giữ lock.
- Test incremental: run thứ hai không đổi → 0 records; đổi một giá → 1 record.
- Test crash tại các ranh giới writer/marker/state; retry phục hồi đủ record.
- Test cùng batch-id và force: không duplicate hoặc advance state sai.
- Test schema đủ 22 trường, CSV BOM, summary JSON cuối stdout.
- Không xóa dữ liệu để đo hoặc giải phóng đĩa.
