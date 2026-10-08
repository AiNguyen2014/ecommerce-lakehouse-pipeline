# Mô tả dữ liệu nhóm B — eBay Browse API

> **Generated from:** `explore_data/explored_data.ipynb` (code và output đã lưu) và các file `EBAY_*.jsonl` của batch mới nhất. Batch eBay không có `products.json`; đây là discrepancy về cấu trúc lưu trữ và không được thay thế âm thầm.  
> **Generated on:** 2026-10-08  
> **Row counts:** `EBAY_AU` 0; `EBAY_DE` 5; `EBAY_GB` 4; `EBAY_US` 5; tổng 14 bản ghi có dữ liệu.

## Phạm vi và phương pháp

Tài liệu này chỉ mô tả nhóm B, tách theo marketplace và không gộp giá giữa các currency. Batch dùng là `crawlers/ebay/data/processed/ingest_date=2026-10-07/batch=20261007T035154Z/`. Các thống kê được tính lại từ từng dòng JSONL; `price` được ghi nhận là `string` trong batch này nên không tính median số học. Tỷ lệ null được tính trên chính marketplace và làm tròn 1 chữ số thập phân. Các ví dụ HTML được cắt không quá 100 ký tự.

## EBAY_AU

File `EBAY_AU.jsonl` và `EBAY_AU.csv` trong batch đều có **0 bản ghi**. Vì vậy không có phạm vi thời gian, category, currency, giá, null rate hay profile quan sát được cho 22 cột. Đây là marketplace đã được yêu cầu nhưng không trả về bản ghi trong batch, không phải bằng chứng rằng các cột có giá trị null.

**Chất lượng:** không có bản ghi để kiểm tra duplicate, giá, URL hoặc JSON lồng.  
**Discrepancy:** marketplace có file đầu ra nhưng rỗng; cần kiểm tra log/API request nếu AU phải có dữ liệu.

## EBAY_DE

**Batch/file:** `crawlers/ebay/data/processed/ingest_date=2026-10-07/batch=20261007T035154Z/EBAY_DE.jsonl`  
**Phạm vi:** 5 bản ghi, 5 `item_id` khác nhau; `crawler_at` từ `2026-10-07T03:52:06.716975+00:00` đến `2026-10-07T03:52:06.746002+00:00`. Category `computer` (5); currency `EUR` (5).

| column | dtype | non-null | null % | null type | distinct | min / median / max hoặc top 5 values | ví dụ |
|---|---|---:|---:|---|---:|---|---|
| `source` | string | 5 | 0,0% | — | 1 | ebay (5) | ebay |
| `marketplace` | string | 5 | 0,0% | — | 1 | EBAY_DE (5) | EBAY_DE |
| `category` | string | 5 | 0,0% | — | 1 | computer (5) | computer |
| `item_id` | string | 5 | 0,0% | — | 5 | mỗi giá trị tần suất 1 | v1\|110590970730\|0 |
| `brand` | string | 5 | 0,0% | missing | 4 | MICREAR 2; Microsoft 1; HP 1; Auusda 1 | MICREAR |
| `sku` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `product_name` | string | 5 | 0,0% | — | 5 | mỗi giá trị tần suất 1 | Laptop Ryzen 7 5825U... |
| `original_price` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `discount_percent` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `price` | string | 5 | 0,0% | type discrepancy | 5 | 529.99; 819.00; 699.00; 2 giá trị khác | 529.99 |
| `currency` | string | 5 | 0,0% | — | 1 | EUR (5) | EUR |
| `condition` | string | 5 | 0,0% | — | 1 | Neu (5) | Neu |
| `stock_quantity` | number | 5 | 0,0% | — | 1 | 1 / 1 / 1 | 1 |
| `specifications` | string | 5 | 0,0% | — | 5 | mỗi giá trị tần suất 1 | `[{"type":"STRING","name":"Betriebssystem",...}]` |
| `description` | string | 5 | 0,0% | — | 5 | mỗi giá trị tần suất 1 | `<div style="width:100%;max-width:none;...` |
| `rating` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `review_count` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `is_pre_order` | boolean | 5 | 0,0% | default-filled | 1 | false (5) | false |
| `buying_options` | string | 5 | 0,0% | — | 1 | `["FIXED_PRICE"]` (5) | `["FIXED_PRICE"]` |
| `image_url` | string | 5 | 0,0% | — | 5 | mỗi URL tần suất 1 | `https://images4.joy-sourcing.com/...` |
| `product_url` | string | 5 | 0,0% | — | 5 | mỗi URL tần suất 1 | `https://sandbox.ebay.de/itm/...` |
| `crawler_at` | string | 5 | 0,0% | — | 5 | mỗi timestamp tần suất 1 | `2026-10-07T03:52:06.716975+00:00` |

### Chất lượng và Discrepancies

Không có duplicate `item_id`, giá không dương hoặc URL không hợp lệ. `rating` và `review_count` là structural null theo thiết kế API. `sku`, `original_price` và `discount_percent` cũng null 100,0% trong batch. `price` và `specifications` được lưu dạng string thay vì kiểu số/object kỳ vọng; cần parse/chuẩn hóa ở Silver, không sửa nguồn.

## EBAY_GB

**Batch/file:** `crawlers/ebay/data/processed/ingest_date=2026-10-07/batch=20261007T035154Z/EBAY_GB.jsonl`  
**Phạm vi:** 4 bản ghi, 4 `item_id` khác nhau; `crawler_at` từ `2026-10-07T03:52:03.273973+00:00` đến `2026-10-07T03:52:03.288231+00:00`. Category `computer` (4); currency `GBP` (4).

| column | dtype | non-null | null % | null type | distinct | min / median / max hoặc top 5 values | ví dụ |
|---|---|---:|---:|---|---:|---|---|
| `source` | string | 4 | 0,0% | — | 1 | ebay (4) | ebay |
| `marketplace` | string | 4 | 0,0% | — | 1 | EBAY_GB (4) | EBAY_GB |
| `category` | string | 4 | 0,0% | — | 1 | computer (4) | computer |
| `item_id` | string | 4 | 0,0% | — | 4 | mỗi giá trị tần suất 1 | v1\|110590958212\|410111752464 |
| `brand` | string | 4 | 0,0% | — | 1 | Unbranded (4) | Unbranded |
| `sku` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `product_name` | string | 4 | 0,0% | — | 4 | mỗi giá trị tần suất 1 | Adjustable Laptop Table Desk... |
| `original_price` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `discount_percent` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `price` | string | 4 | 0,0% | type discrepancy | 4 | 33.99; 18.99; 20.99; 1 giá trị khác | 33.99 |
| `currency` | string | 4 | 0,0% | — | 1 | GBP (4) | GBP |
| `condition` | string | 4 | 0,0% | — | 1 | New (4) | New |
| `stock_quantity` | number | 4 | 0,0% | — | 2 | 1 / 1 / 10 | 1 |
| `specifications` | string | 4 | 0,0% | — | 4 | mỗi giá trị tần suất 1 | `[{"type":"STRING","name":"Colour",...}]` |
| `description` | string | 4 | 0,0% | — | 4 | mỗi giá trị tần suất 1 | `<div style="font-family:Arial,...` |
| `rating` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `review_count` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `is_pre_order` | boolean | 4 | 0,0% | default-filled | 1 | false (4) | false |
| `buying_options` | string | 4 | 0,0% | — | 1 | `["FIXED_PRICE"]` (4) | `["FIXED_PRICE"]` |
| `image_url` | string | 4 | 0,0% | — | 4 | mỗi URL tần suất 1 | `https://i.ebayimg.sandbox.ebay.com/...` |
| `product_url` | string | 4 | 0,0% | — | 4 | mỗi URL tần suất 1 | `https://sandbox.ebay.co.uk/itm/...` |
| `crawler_at` | string | 4 | 0,0% | — | 4 | mỗi timestamp tần suất 1 | `2026-10-07T03:52:03.273973+00:00` |

### Chất lượng và Discrepancies

Không có duplicate `item_id`, giá không dương hoặc URL không hợp lệ. `rating` và `review_count` là structural null theo thiết kế API; `sku`, `original_price` và `discount_percent` cũng null 100,0%. `price` và `specifications` là string, cần chuẩn hóa kiểu ở Silver.

## EBAY_US

**Batch/file:** `crawlers/ebay/data/processed/ingest_date=2026-10-07/batch=20261007T035154Z/EBAY_US.jsonl`  
**Phạm vi:** 5 bản ghi, 5 `item_id` khác nhau; `crawler_at` từ `2026-10-07T03:51:58.956026+00:00` đến `2026-10-07T03:51:58.977043+00:00`. Category `computer` (5); currency `USD` (5).

| column | dtype | non-null | null % | null type | distinct | min / median / max hoặc top 5 values | ví dụ |
|---|---|---:|---:|---|---:|---:|---|
| `source` | string | 5 | 0,0% | — | 1 | ebay (5) | ebay |
| `marketplace` | string | 5 | 0,0% | — | 1 | EBAY_US (5) | EBAY_US |
| `category` | string | 5 | 0,0% | — | 1 | computer (5) | computer |
| `item_id` | string | 5 | 0,0% | — | 5 | mỗi giá trị tần suất 1 | v1\|110591042924\|0 |
| `brand` | string | 5 | 0,0% | — | 2 | Fuhefree 4; Generic 1 | Fuhefree |
| `sku` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `product_name` | string | 5 | 0,0% | — | 2 | Fuhefree... (4); Test Laptop... (1) | Test Laptop Computer 16GB RAM... |
| `original_price` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `discount_percent` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `price` | string | 5 | 0,0% | type discrepancy | 2 | 499.99 (1); 400.00 (3); 399.99 (1) | 499.99 |
| `currency` | string | 5 | 0,0% | — | 1 | USD (5) | USD |
| `condition` | string | 5 | 0,0% | — | 1 | New (5) | New |
| `stock_quantity` | number | 1 | 80,0% | missing | 1 | 1 / 1 / 1 | 1 |
| `specifications` | string | 5 | 0,0% | — | 2 | cấu trúc đầu (4); cấu trúc khác (1) | `[{"type":"STRING","name":"Brand",...}]` |
| `description` | string | 5 | 0,0% | — | 5 | mỗi giá trị tần suất 1 | Test laptop listing created through... |
| `rating` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `review_count` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `is_pre_order` | boolean | 5 | 0,0% | default-filled | 1 | false (5) | false |
| `buying_options` | string | 5 | 0,0% | — | 1 | `["FIXED_PRICE"]` (5) | `["FIXED_PRICE"]` |
| `image_url` | string | 5 | 0,0% | — | 5 | mỗi URL tần suất 1 | `https://images.unsplash.com/...` |
| `product_url` | string | 5 | 0,0% | — | 5 | mỗi URL tần suất 1 | `https://sandbox.ebay.com/itm/...` |
| `crawler_at` | string | 5 | 0,0% | — | 5 | mỗi timestamp tần suất 1 | `2026-10-07T03:51:58.956026+00:00` |

### Chất lượng và Discrepancies

Không có duplicate `item_id`, giá không dương hoặc URL không hợp lệ. `rating` và `review_count` là structural null theo thiết kế API; `sku`, `original_price` và `discount_percent` cũng null 100,0%. `stock_quantity` missing 80,0%. `price` là string và có hai giá trị lặp `400.00`, cần parse số trước khi phân tích USD.

## Tóm tắt nhóm B

| marketplace | records | category | currency | distinct item_id |
|---|---:|---|---|---:|
| EBAY_AU | 0 | Chưa có dữ liệu | Chưa có dữ liệu | 0 |
| EBAY_DE | 5 | computer | EUR | 5 |
| EBAY_GB | 4 | computer | GBP | 4 |
| EBAY_US | 5 | computer | USD | 5 |

Không so sánh các giá trị `price` giữa EUR, GBP và USD. `rating` và `review_count` null 100,0% ở mọi marketplace có bản ghi, phù hợp với giới hạn của Browse API đã nêu trong quy tắc. Batch eBay không có `products.json`; đề xuất chuẩn hóa về một schema JSONL/JSON thống nhất chỉ là đề xuất, không phải thay đổi đã thực hiện.
