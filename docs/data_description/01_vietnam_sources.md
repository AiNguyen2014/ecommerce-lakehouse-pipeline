# Mô tả dữ liệu nhóm A — website bán lẻ Việt Nam

> **Generated from:** `explore_data/explored_data.ipynb` (code và output đã lưu) và các file `products.json` trong ba batch bên dưới.  
> **Generated on:** 2026-10-08  
> **Row counts:** cellphones 520; fptshop 318; phongvu 440; tổng 1.278 bản ghi.

## Phạm vi và phương pháp

Tài liệu này chỉ mô tả nhóm A, gồm `cellphones`, `fptshop` và `phongvu`. Notebook được đọc trước khi đối chiếu dữ liệu thực tế; output của notebook cho biết có 37 CSV được quét. Các thống kê dưới đây được tính lại từ từng dòng JSON trong `products.json` của batch mới nhất được duyệt. Tỷ lệ null là số giá trị null hoặc rỗng chia cho số bản ghi của chính nguồn, làm tròn 1 chữ số thập phân. Với cột số, `min / median / max` được tính trên các giá trị non-null. Với cột phân loại, phần “top 5” ghi tối đa năm giá trị có tần suất cao nhất; ví dụ được cắt không quá 100 ký tự.

## cellphones

**Batch:** `crawlers/cellphones/data/processed/ingest_date=2026-10-07/batch=20261007T051947Z/products.json`  
**Phạm vi:** 520 bản ghi, 520 `item_id` khác nhau; `crawler_at` từ `2026-10-07T05:50:12.247919+00:00` đến `2026-10-07T05:50:12.254401+00:00`. Category: `laptop` (520).

### Profile theo nhom cot

#### Dinh danh

| column | dtype | non-null | null % | null type | distinct | min / median / max hoac top 5 values | vi du |
|---|---|---:|---:|---|---:|---|---|
| `source` | string | 520 | 0,0% | — | 1 | cellphones (520) | cellphones |
| `marketplace` | string | 520 | 0,0% | — | 1 | VN (520) | VN |
| `category` | string | 520 | 0,0% | — | 1 | laptop (520) | laptop |
| `item_id` | string | 520 | 0,0% | — | 520 | 5 giá trị đầu đều tần suất 1 | laptop-asus-vivobook-14-x1404va-eb355w |
| `brand` | string | 520 | 0,0% | — | 9 | ASUS 127; Lenovo 95; Acer 74; Apple 68; HP 58 | ASUS |
| `sku` | string | 520 | 0,0% | — | 520 | 5 giá trị đầu đều tần suất 1 | laptop-asus-vivobook-14-x1404va-eb355w |

#### Gia

| column | dtype | non-null | null % | null type | distinct | min / median / max hoac top 5 values | vi du |
|---|---|---:|---:|---|---:|---|---|
| `original_price` | number | 507 | 2,5% | missing | 78 | 390.000 / 2.190.000 / 94.990.000 | 2190000 |
| `discount_percent` | string | 453 | 12,9% | missing | 31 | 2% 47; 6% 40; 5% 40; 4% 36; 3% 36 | 12% |
| `price` | number | 520 | 0,0% | — | 190 | 0 / 29.990.000 / 133.990.000 | 22990000 |
| `currency` | string | 520 | 0,0% | — | 1 | VND (520) | VND |

#### Ton kho va giao dich

| column | dtype | non-null | null % | null type | distinct | min / median / max hoac top 5 values | vi du |
|---|---|---:|---:|---|---:|---|---|
| `condition` | string | 520 | 0,0% | default-filled | 1 | New (520) | New |
| `stock_quantity` | number | 58 | 88,8% | structural + missing | 28 | 1 / 23 / 67 | 14 |
| `is_pre_order` | boolean | 520 | 0,0% | default-filled | 2 | false 515; true 5 | false |
| `buying_options` | array | 520 | 0,0% | — | 1 | `["FIXED_PRICE"]` (520) | `["FIXED_PRICE"]` |

#### Noi dung va danh gia

| column | dtype | non-null | null % | null type | distinct | min / median / max hoac top 5 values | vi du |
|---|---|---:|---:|---|---:|---|---|
| `product_name` | string | 520 | 0,0% | — | 519 | Surface Pro 12 inch (2); 4 giá trị khác (1) | Laptop ASUS Vivobook 14 X1404VA-EB355W |
| `specifications` | object | 520 | 0,0% | — | 508 | 5 cấu trúc đầu: 3, 2, 2, 2, 2 | `{"Loại card đồ họa":"Intel Graphics",...}` |
| `description` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `rating` | number | 63 | 87,9% | missing | 4 | 4 / 5 / 5 | 5 |
| `review_count` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |

#### Metadata va thoi gian

| column | dtype | non-null | null % | null type | distinct | min / median / max hoac top 5 values | vi du |
|---|---|---:|---:|---|---:|---|---|
| `image_url` | string | 520 | 0,0% | — | 520 | 5 URL đầu đều tần suất 1 | `https://cdn2.cellphones.com.vn/...` |
| `product_url` | string | 520 | 0,0% | — | 520 | 5 URL đầu đều tần suất 1 | `https://cellphones.com.vn/laptop-...` |
| `crawler_at` | string | 520 | 0,0% | — | 520 | 5 timestamp đầu đều tần suất 1 | `2026-10-07T05:50:12.247919+00:00` |

### Null, giá trị mặc định và chất lượng

`condition = New`, `is_pre_order = false` và `buying_options = ["FIXED_PRICE"]` được xem là giá trị mặc định/chuẩn hóa của crawler, không phải bằng chứng rằng website cung cấp đầy đủ các thuộc tính đó. `description` và `review_count` null 100,0% là structural null trong batch này. `stock_quantity` null 88,8%; `rating` có 63 giá trị và 457 missing null.

Có 0 `item_id` trùng trong batch, 2 bản ghi có `price <= 0`, 372 bản ghi có `original_price < price`, và 0 URL không hợp lệ theo mẫu HTTP(S). `specifications` và `buying_options` đã được đọc thành object/array nên không phát hiện JSON lồng malformed.

### Discrepancies

1. Hai bản ghi có `price <= 0`, khác với kỳ vọng giá bán dương.
2. 372 bản ghi có `original_price < price`, khác với quan hệ giá niêm yết/giá bán thường kỳ vọng.
3. `description` và `review_count` đạt 100,0% null trong khi SRS mô tả các trường này là dữ liệu sản phẩm; cần xác minh crawler có gọi trang chi tiết hay không.

## fptshop

**Batch:** `crawlers/fptshop/data/processed/ingest_date=2026-10-07/batch=manual-20261007-fptshop/products.json`  
**Phạm vi:** 318 bản ghi, 308 `item_id` khác nhau; `crawler_at` từ `2026-10-07T07:50:19.003197+00:00` đến `2026-10-07T07:50:19.005811+00:00`. Có 12 category; top: `accessories` 80, `mobile_devices` 28, `printers` 28, `computer_monitors` 25, `computer_components` 24.

### Profile theo nhom cot

#### Dinh danh

| column | dtype | non-null | null % | null type | distinct | min / median / max hoac top 5 values | vi du |
|---|---|---:|---:|---|---:|---|---|
| `source` | string | 318 | 0,0% | — | 1 | fptshop (318) | fptshop |
| `marketplace` | string | 318 | 0,0% | — | 1 | VN (318) | VN |
| `category` | string | 318 | 0,0% | — | 12 | accessories 80; mobile_devices 28; printers 28; computer_monitors 25; computer_components 24 | accessories |
| `item_id` | string | 307 | 3,5% | missing | 307 | 5 giá trị đầu đều tần suất 1 | 00851509 |
| `brand` | string | 307 | 3,5% | missing | 75 | Apple 17; E-Power 17; Xiaomi 16; HP 15; Samsung 10 | Belkin |
| `sku` | string | 307 | 3,5% | missing | 307 | 5 giá trị đầu đều tần suất 1 | 00851509 |

#### Gia

| column | dtype | non-null | null % | null type | distinct | min / median / max hoac top 5 values | vi du |
|---|---|---:|---:|---|---:|---|---|
| `original_price` | null | 0 | 100,0% | missing | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `discount_percent` | null | 0 | 100,0% | missing | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `price` | number | 307 | 3,5% | missing | 184 | 0 / 2.790.000 / 64.990.000 | 405000 |
| `currency` | string | 318 | 0,0% | — | 1 | VND (318) | VND |

#### Ton kho va giao dich

| column | dtype | non-null | null % | null type | distinct | min / median / max hoac top 5 values | vi du |
|---|---|---:|---:|---|---:|---|---|
| `condition` | string | 318 | 0,0% | default-filled | 1 | New (318) | New |
| `stock_quantity` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `is_pre_order` | boolean | 318 | 0,0% | default-filled | 1 | false (318) | false |
| `buying_options` | array | 318 | 0,0% | — | 1 | `["FIXED_PRICE"]` (318) | `["FIXED_PRICE"]` |

#### Noi dung va danh gia

| column | dtype | non-null | null % | null type | distinct | min / median / max hoac top 5 values | vi du |
|---|---|---:|---:|---|---:|---|---|
| `product_name` | string | 318 | 0,0% | — | 318 | 5 giá trị đầu đều tần suất 1 | Cáp USB-C to Lightning MFI 1m Belkin dây dù |
| `specifications` | object | 318 | 0,0% | — | 318 | 5 cấu trúc đầu đều tần suất 1 | `{"1/5":"1/5 Xem AR",...}` |
| `description` | string | 318 | 0,0% | — | 318 | 5 giá trị đầu đều tần suất 1 | Cáp USB-C to Lightning MFI 1m Belkin dây dù |
| `rating` | number | 307 | 3,5% | missing | 1 | 49 / 49 / 49 | 49 |
| `review_count` | number | 307 | 3,5% | missing | 133 | 1 / 50 / 3819 | 596 |

#### Metadata va thoi gian

| column | dtype | non-null | null % | null type | distinct | min / median / max hoac top 5 values | vi du |
|---|---|---:|---:|---|---:|---|---|
| `image_url` | string | 318 | 0,0% | — | 1 | một URL lặp 318 lần | `https://cdn2.fptshop.com.vn/unsafe/...` |
| `product_url` | string | 318 | 0,0% | — | 318 | 5 URL đầu đều tần suất 1 | `https://fptshop.com.vn/phu-kien/...` |
| `crawler_at` | string | 318 | 0,0% | — | 318 | 5 timestamp đầu đều tần suất 1 | `2026-10-07T07:50:19.003197+00:00` |

### Null, giá trị mặc định và chất lượng

`condition = New`, `is_pre_order = false` và `buying_options = ["FIXED_PRICE"]` là giá trị mặc định/chuẩn hóa. `original_price`, `discount_percent` và `stock_quantity` đều null 100,0%; đây là giới hạn của đầu ra batch này và không nên suy diễn thành “không có giảm giá” hoặc “hết hàng”. Các null của `item_id`, `brand`, `sku`, `price`, `rating` và `review_count` là missing null ở cấp bản ghi.

Có 10 bản ghi trùng `item_id`, 2 bản ghi có `price <= 0`, 0 bản ghi có `original_price < price`, và 0 URL không hợp lệ. JSON lồng trong `specifications` và `buying_options` parse được.

### Discrepancies

1. `original_price`, `discount_percent` và `stock_quantity` null 100,0%, khác với kỳ vọng có thể có dữ liệu ở nguồn bán lẻ.
2. `rating` có giá trị số `49` trong 307 bản ghi; cần xác minh đây là thang điểm/giá trị parse đúng theo SRS.
3. Có 10 `item_id` trùng trong cùng batch; cần loại trùng hoặc xác định khóa phiên bản trước khi nạp Silver.
4. Hai bản ghi có `price <= 0`.

## phongvu

**Batch:** `crawlers/phongvu/data/processed/ingest_date=2026-10-07/batch=20261007T075438Z/products.json`  
**Phạm vi:** 440 bản ghi, 400 `item_id` khác nhau; `crawler_at` từ `2026-10-07T07:55:09.197412+00:00` đến `2026-10-07T07:55:09.199785+00:00`. Có 11 category; top: `accessories` 40, `accessories_` 40, `apple` 40, `clearance_items` 40, `components` 40.

### Profile theo nhom cot

#### Dinh danh

| column | dtype | non-null | null % | null type | distinct | min / median / max hoac top 5 values | vi du |
|---|---|---:|---:|---|---:|---|---|
| `source` | string | 440 | 0,0% | — | 1 | phongvu (440) | phongvu |
| `marketplace` | string | 440 | 0,0% | — | 1 | VN (440) | VN |
| `category` | string | 440 | 0,0% | — | 11 | accessories 40; accessories_ 40; apple 40; clearance_items 40; components 40 | accessories |
| `item_id` | string | 440 | 0,0% | — | 400 | 260902854 (2); 260805921 (2); 260805908 (2); 260805052 (2); 260805053 (2) | 260902854 |
| `brand` | string | 440 | 0,0% | — | 61 | Asus 41; Apple 40; Phong Vũ 35; Mipow 20; Acer 19 | Logitech |
| `sku` | string | 440 | 0,0% | — | 400 | 260902854 (2); 260805921 (2); 260805908 (2); 260805052 (2); 260805053 (2) | 260902854 |

#### Gia

| column | dtype | non-null | null % | null type | distinct | min / median / max hoac top 5 values | vi du |
|---|---|---:|---:|---|---:|---|---|
| `original_price` | number | 440 | 0,0% | — | 168 | 169.000 / 4.990.000 / 409.000.000 | 4390000 |
| `discount_percent` | string | 386 | 12,3% | missing | 47 | -12% 23; -17% 23; -7% 19; -10% 18; -18% 16 | -12% |
| `price` | number | 440 | 0,0% | — | 184 | 65.000 / 4.390.000 / 399.000.000 | 4390000 |
| `currency` | string | 440 | 0,0% | — | 1 | VND (440) | VND |

#### Ton kho va giao dich

| column | dtype | non-null | null % | null type | distinct | min / median / max hoac top 5 values | vi du |
|---|---|---:|---:|---|---:|---|---|
| `condition` | string | 440 | 0,0% | default-filled | 1 | New (440) | New |
| `stock_quantity` | number | 440 | 0,0% | — | 6 | 1 / 1000 / 1000 | 2 |
| `is_pre_order` | boolean | 440 | 0,0% | default-filled | 1 | false (440) | false |
| `buying_options` | array | 440 | 0,0% | — | 1 | `["FIXED_PRICE"]` (440) | `["FIXED_PRICE"]` |

#### Noi dung va danh gia

| column | dtype | non-null | null % | null type | distinct | min / median / max hoac top 5 values | vi du |
|---|---|---:|---:|---|---:|---|---|
| `product_name` | string | 440 | 0,0% | — | 365 | Màn hình LCD LG 27'' 27MR400-B.ATV (10); Laptop Asus Vivobook S16... (5); Acer EK221Q E3 (5); MacBook Air M5... (4); Edifier M203BT (3) | Combo bao da + bàn phím Logitech Flip Folio... |
| `specifications` | null | 0 | 100,0% | missing | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `description` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |
| `rating` | number | 440 | 0,0% | — | 1 | 0 / 0 / 0 | 0 |
| `review_count` | null | 0 | 100,0% | structural | 0 | Chưa có dữ liệu | Chưa có dữ liệu |

#### Metadata va thoi gian

| column | dtype | non-null | null % | null type | distinct | min / median / max hoac top 5 values | vi du |
|---|---|---:|---:|---|---:|---|---|
| `image_url` | string | 440 | 0,0% | — | 390 | URL googleusercontent đầu tiên (10); 4 URL khác (2) | `https://lh3.googleusercontent.com/...` |
| `product_url` | string | 440 | 0,0% | — | 387 | iphone-18-pro... (4); macbook-air-m5... (4); 3 URL khác (3) | `https://phongvu.vn/combo-bao-da-...` |
| `crawler_at` | string | 440 | 0,0% | — | 440 | 5 timestamp đầu đều tần suất 1 | `2026-10-07T07:55:09.197412+00:00` |

### Null, giá trị mặc định và chất lượng

`condition = New`, `is_pre_order = false` và `buying_options = ["FIXED_PRICE"]` là giá trị mặc định/chuẩn hóa. `specifications`, `description` và `review_count` null 100,0%; đây là giới hạn/missing của batch, không được diễn giải lần lượt là không có thông số, không có mô tả hoặc không có đánh giá trên website. `discount_percent` có 54 missing null. `rating = 0` ở cả 440 bản ghi là giá trị quan sát được nhưng cần xác minh có phải giá trị sentinel hay không.

Có 40 bản ghi trùng `item_id`, 0 bản ghi có `price <= 0`, 0 bản ghi có `original_price < price`, và 0 URL không hợp lệ. JSON lồng trong `buying_options` parse được; `specifications` là null chứ không phải JSON malformed.

### Discrepancies

1. `specifications`, `description` và `review_count` null 100,0%, khác với kỳ vọng dữ liệu chi tiết trong SRS.
2. `rating = 0` ở 100,0% bản ghi; cần xác minh có phải giá trị mặc định/sentinel hay không.
3. Có 40 `item_id` trùng trong cùng batch.
4. Category có cả `accessories` và `accessories_`, cho thấy khác biệt chuẩn hóa tên category.

## Tóm tắt nhóm A

| source | records | category coverage | marketplace | currency | distinct item_id |
|---|---:|---|---|---|---:|
| cellphones | 520 | laptop | VN | VND | 520 |
| fptshop | 318 | 12 category | VN | VND | 308 |
| phongvu | 440 | 11 category | VN | VND | 400 |

Tổng 1.278 là tổng số dòng của ba nguồn, không thay thế cho profile riêng từng nguồn. Không thực hiện so sánh giá giữa các currency; nhóm A chỉ quan sát `VND`. Nhóm B/eBay chưa được viết trong tài liệu này.
