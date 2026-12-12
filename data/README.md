# Data runtime

`data/` là vùng lưu trữ runtime cho crawler. Dữ liệu thật không được quản lý
như source code Git. Airflow mount thư mục này vào container crawler để ghi
Bronze local, manifest và state trước khi transfer sang Apache Ozone.

## Luồng dữ liệu

```text
crawler -> data/processed -> manifest/_SUCCESS -> Airflow transfer -> Ozone Bronze
```

Các unit được coi là hoàn tất khi có JSONL canonical, manifest trạng thái
`success` và marker `_SUCCESS`. Unit lỗi hoặc `_inprogress` không được đưa vào
Silver.

## Schema chuẩn 22 trường

`source`, `marketplace`, `category`, `item_id`, `brand`, `sku`,
`product_name`, `original_price`, `discount_percent`, `price`, `currency`,
`condition`, `stock_quantity`, `specifications`, `description`, `rating`,
`review_count`, `is_pre_order`, `buying_options`, `image_url`, `product_url`,
`crawler_at`.

Các batch production được phê duyệt là 16/10, 17/10, 20/10, 23/10, 29/10 và
01/11. Muốn replay, chạy lại crawler với batch id mới và để manifest quyết định
unit nào được publish.
