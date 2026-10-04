# CellphoneS Crawler

Du an Python crawl HTML danh muc san pham tu CellphoneS, parse du lieu va xuat JSON/CSV.

## Cau truc

- `config/categories.py`: Danh sach category va URL.
- `data/raw/`: HTML thô sau khi crawl.
- `data/processed/`: Ket qua JSON va CSV.
- `src/crawler.py`: Logic tai HTML.
- `src/parser.py`: Logic parse HTML va export.
- `src/main.py`: CLI chinh.

## Cai dat

```powershell
py -m venv .venv
.venv\\Scripts\\Activate.ps1
pip install -r requirements.txt
playwright install chromium
```

## Su dung

Chay tu thu muc `CellphoneS_Crawler`:

```powershell
$env:PYTHONPATH = "."
python -m src.main mobile_devices
python -m src.main laptop
```

Crawler se tu dong click nut `Xem them` cho den khi khong con san pham moi.
Gioi han va toc do co the dieu chinh:

```powershell
python -m src.main laptop --max-clicks 50 --delay-ms 1500

# Lưu raw/processed theo batch, không ghi đè lần chạy trước
python -m src.main laptop --batch-date 2026-09-29 --run-id 20260929T090000Z
```

Parse lai HTML da luu:

```powershell
python -m src.main dien-thoai --parse-only
```

Hay ton trong `robots.txt`, dieu khoan su dung website va gioi han tan suat request khi crawl that.
