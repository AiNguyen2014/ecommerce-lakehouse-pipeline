# Tổng quan mô tả dữ liệu sản phẩm

> **Generated from:** `explore_data/explored_data.ipynb` (code và output đã lưu), các batch được liệt kê trong hai tài liệu nhóm.  
> **Generated on:** 2026-10-08  
> **Row counts:** nhóm A có 1.278 bản ghi; nhóm B có 14 bản ghi có dữ liệu và một marketplace rỗng (`EBAY_AU`).

## Phạm vi dữ liệu

Tài liệu mô tả hai nhóm dữ liệu crawled nhưng giữ hoàn toàn tách biệt:

- **Nhóm A — website bán lẻ Việt Nam:** `cellphones`, `fptshop`, `phongvu`; marketplace quan sát là `VN`, currency là `VND`.
- **Nhóm B — eBay Browse API:** `EBAY_AU`, `EBAY_DE`, `EBAY_GB`, `EBAY_US`; currency quan sát lần lượt là chưa có dữ liệu, `EUR`, `GBP`, `USD`.

Notebook được đọc trước khi đối chiếu dữ liệu thật. Output notebook đã lưu mô tả 37 CSV. Các con số trong tài liệu nhóm được tính lại từ file JSON/JSONL của batch mới nhất và không dùng suy đoán từ schema đích.

## Batch đã dùng

| Nhóm | source/marketplace | Batch | File chính | Bản ghi |
|---|---|---|---|---:|
| A | cellphones | `20261007T051947Z` | `products.json` | 520 |
| A | fptshop | `manual-20261007-fptshop` | `products.json` | 318 |
| A | phongvu | `20261007T075438Z` | `products.json` | 440 |
| B | EBAY_AU | `20261007T035154Z` | `EBAY_AU.jsonl` | 0 |
| B | EBAY_DE | `20261007T035154Z` | `EBAY_DE.jsonl` | 5 |
| B | EBAY_GB | `20261007T035154Z` | `EBAY_GB.jsonl` | 4 |
| B | EBAY_US | `20261007T035154Z` | `EBAY_US.jsonl` | 5 |

eBay không có `products.json` trong batch này; việc dùng `EBAY_*.jsonl` là theo file thực tế. Đây là một discrepancy về format lưu trữ, không phải thay đổi dữ liệu.

## So sánh phạm vi, không so sánh giá

| Nhóm | Sources/marketplaces có dữ liệu | Bản ghi | Category quan sát | Currency quan sát |
|---|---|---:|---|---|
| A | cellphones, fptshop, phongvu | 1.278 | laptop và các category bán lẻ khác | VND |
| B | EBAY_DE, EBAY_GB, EBAY_US | 14 | computer | EUR, GBP, USD |
| B | EBAY_AU | 0 | Chưa có dữ liệu | Chưa có dữ liệu |

Không thực hiện phép cộng, trung vị, xếp hạng hoặc so sánh `price` giữa `VND`, `EUR`, `GBP` và `USD`. Profile giá phải đọc trong tài liệu riêng của từng source/marketplace.

## Cách đọc tài liệu

- [Mô tả nhóm A — website Việt Nam](./01_vietnam_sources.md): mỗi source có profile 22 cột và được chia thành năm nhóm bảng logic.
- [Mô tả nhóm B — eBay](./02_ebay.md): mỗi marketplace được mô tả riêng; các null của `rating` và `review_count` được ghi là structural null theo giới hạn API.

Các discrepancy, duplicate, giá không hợp lệ, kiểu dữ liệu và giá trị default được giữ nguyên trong tài liệu nhóm. Không có SRS hoặc crawler code nào được sửa để che giấu discrepancy.
