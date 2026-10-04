# FPTShop Crawler

Công cụ Python dùng để crawl HTML sản phẩm từ các danh mục trên FPT Shop và chuẩn bị dữ liệu cho bước parse sang JSON/CSV.

## Cấu trúc

- `config/categories.py`: Danh sách category và URL.
- `data/raw/`: HTML thô sau khi crawl.
- `data/processed/`: Dữ liệu đã parse.
- `src/crawler.py`: Tải và lưu HTML.
- `src/parser.py`: Parse HTML sang dữ liệu có cấu trúc.
- `src/main.py`: CLI crawl theo category.

## Cài đặt

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## Chạy crawl

```powershell
python -m src.main --category mobile_devices --max-pages 2 --max-products 100

# Chạy một batch có định danh cố định để Airflow dễ theo dõi
python -m src.main --category mobile_devices --batch-date 2026-09-29 --run-id 20260929T090000Z
```

Hãy kiểm tra điều khoản sử dụng và robots.txt của website trước khi crawl ở quy mô lớn.
