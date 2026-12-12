# Crawlers

`crawlers/` thu thập dữ liệu sản phẩm từ sáu marketplace Việt Nam. Mỗi nguồn
chuẩn hóa dữ liệu về cùng schema 22 trường và ghi JSONL theo batch. Runtime
dùng chung ở `crawlers/common/` cung cấp queue SQLite, checkpoint, host lock,
resource guard, streaming writer, manifest và marker `_SUCCESS`.

## Các crawler

| Thư mục | Nguồn | Chức năng |
|---|---|---|
| `cellphones/` | CellphoneS | Thu thập catalog và chi tiết sản phẩm công nghệ. |
| `fptshop/` | FPT Shop | Thu thập catalog, giá, tồn kho và thông tin sản phẩm. |
| `phongvu/` | Phong Vũ | Thu thập sản phẩm và thông số kỹ thuật theo category. |
| `hoanghamobile/` | Hoàng Hà Mobile | Thu thập catalog và dữ liệu chi tiết sản phẩm. |
| `phucanh/` | Phúc Anh | Thu thập sản phẩm, thông số và thông tin bán hàng. |
| `thuancomputer/` | Thuận Computer | Thu thập catalog và chi tiết sản phẩm máy tính. |
| `common/` | Dùng chung | CLI, runtime, queue, writer, resource guard, schema và test contract. |

Mỗi nguồn có README và requirements riêng. Chạy từ thư mục nguồn, ví dụ:

```powershell
cd crawlers\phucanh
python -m src.main --category laptop --max-pages 1
```

Output hoàn tất được ghi vào `data/processed/<source>/` và được Airflow
transfer lên bucket Bronze của Ozone. Các ngày dữ liệu production được phê
duyệt là 16/10, 17/10, 20/10, 23/10, 29/10 và 01/11.
