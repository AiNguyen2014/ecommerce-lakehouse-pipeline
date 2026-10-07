# eBay Browse API crawler

This crawler performs an incremental, keyword-driven crawl across configured eBay
marketplaces and writes the standardized product contract as both JSONL and CSV.
JSONL remains the source-format output for Spark ingestion; CSV is generated in
the same batch for inspection and systems that require tabular files.

## Layout

```text
config/marketplaces.yaml   Marketplace selection (primary and optional secondary)
config/keywords.yaml       Category -> keyword configuration
crawler/auth.py            Application token and one-time 401 refresh
crawler/rate_limiter.py    UTC daily SQLite call budget
crawler/state_store.py     sellerItemRevision and detail payload state
crawler/search.py          item_summary/search wrapper
crawler/item_detail.py     getItem wrapper
crawler/mapper.py          Strict standardized output mapper
crawler/writer.py          JSONL and _SUCCESS writer
main.py                    Crawl orchestration
tests/test_mapper.py       Mapper contract tests
```

The previous `parser.py` and legacy `crawl_keyword` flow are no longer used:
they emitted source-specific fields, fetched details only optionally, and did
not maintain incremental state.

## Configuration and run

Copy `.env.example` to `.env`, set the credentials (or an existing
`EBAY_ACCESS_TOKEN`), then install dependencies:

```powershell
cd crawlers\ebay
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe main.py
```

`main.py` là entrypoint trực tiếp của eBay (không nằm trong `src`), vì vậy
lệnh trên sẽ chạy toàn bộ marketplace/category/keyword đang bật trong các file
YAML cấu hình. `ingest_date` và `batch` được tự sinh theo thời điểm chạy.

The default API is production. For sandbox, set both `EBAY_BASE_URL` and
`EBAY_BROWSE_BASE_URL` to their sandbox equivalents. `EBAY_INCLUDE_SECONDARY`
enables the lower-frequency marketplace list. `EBAY_OUTPUT_BASE_DIR` controls
the landing root and defaults to `landing/ebay/products`.

Each run writes:

```text
landing/ebay/products/
  ingest_date=YYYY-MM-DD/
    batch=YYYYMMDDTHHMMSSZ/
      EBAY_US.jsonl
      EBAY_US.csv
      ...
      _SUCCESS
```

The SQLite state and budget database is `state/ebay.sqlite3`. Failed item
requests are appended to `failed_items.jsonl`; they do not fail the process.
The process exits successfully when the safety margin is reached.

Each marketplace CSV uses the same 22 columns and column order as the JSONL
records. Array fields such as `specifications` and `buying_options` are stored
as JSON text inside one CSV cell. CSV files use UTF-8 with BOM so they open
correctly in Microsoft Excel.

## Output contract

Each JSONL record contains all 22 keys listed in the project requirement,
in the exact shared field order used by the Vietnamese crawlers, including null
values for unavailable fields. `rating` and `review_count` are
always null for eBay. `specifications` and `buying_options` are JSON-serialized
arrays.
