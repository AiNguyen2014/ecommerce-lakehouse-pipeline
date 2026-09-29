# eBay Crawler for Data Lakehouse

## 1. Project Overview

This project creates a Python-based crawler for the official eBay Developer API. It is designed to run in sandbox mode during development and testing, using OAuth 2.0 application access tokens and the eBay Browse API to collect product listings for technology and office equipment categories.

The crawler is intended to fit into a Data Lakehouse ecosystem where raw JSON is stored first, then processed into structured JSON/CSV formats that can later be ingested into HDFS and processed by Apache Spark.

## 2. Architecture

The data flow is:

eBay API
→ OAuth 2.0 Application Access Token
→ Browse API Search / Item Detail
→ Python Crawler
→ Raw JSON storage
→ Processed JSON/CSV storage
→ HDFS
→ Spark Bronze
→ Spark Silver
→ Spark Gold

## 3. Requirements

- Python 3.11+
- pip
- eBay Developer account with a sandbox app
- Internet access for API calls

## 4. eBay Developer Setup

1. Go to the eBay Developer Program portal.
2. Create a sandbox application for testing.
3. Copy the Sandbox App ID as the Client ID.
4. Copy the Sandbox Cert ID / Secret as the Client Secret.
5. Keep the secret secure and never commit it to Git.
6. Create a local `.env` file in the project root.

Use:

```powershell
cp .env.example .env
```

Then edit `.env`:

```env
EBAY_CLIENT_ID=...
EBAY_CLIENT_SECRET=...
```

Do not share the Client Secret publicly. The project intentionally does not commit real credentials.

## 5. OAuth Flow

The crawler uses the eBay OAuth 2.0 Client Credentials flow:

Client ID + Client Secret
↓
OAuth 2.0 token endpoint
↓
Application Access Token
↓
Browse API calls

This is an Application Access Token, not a user access token. It is appropriate for machine-to-machine data retrieval from public browse/search endpoints.

## 6. API Endpoints

The project uses the following endpoints:

- Sandbox OAuth token URL:
  https://api.sandbox.ebay.com/identity/v1/oauth2/token
- Sandbox Browse Search API:
  https://api.sandbox.ebay.com/buy/browse/v1/item_summary/search
- Sandbox Get Item API:
  https://api.sandbox.ebay.com/buy/browse/v1/item/{item_id}

## 7. Marketplace

The crawler sends the header:

```http
X-EBAY-C-MARKETPLACE-ID: EBAY_US
```

This project uses the `EBAY_US` marketplace because the keyword set is tuned for U.S. English-language product search and mainstream U.S. eBay listing patterns.

## 8. Configuration

The crawler reads these settings from `.env`:

- `EBAY_MAX_ITEMS_PER_KEYWORD`: controls how many items to fetch per keyword. Default: `50`.
- `EBAY_FETCH_ITEM_DETAILS`: set to `true` to fetch full item details after summary search. Default: `false`.
- `EBAY_MARKETPLACE_ID`: configures the eBay marketplace header. Default: `EBAY_US`.
- `EBAY_BASE_URL`: eBay API base URL. Default: Sandbox (`https://api.sandbox.ebay.com`).

The crawler is designed to allow a future production switch by changing the base URL rather than rewriting the logic.

## 9. Keyword categories

The project includes a keyword dictionary in `config/keywords.py` with categories such as:

- `computer`: laptop, desktop computer, workstation, mini PC, gaming PC
- `monitor`: LCD/LED monitor, 24"-32" monitors, 4K, ultrawide, gaming
- `storage`: SSD, NVMe SSD, HDD, external drive, USB flash drive
- `memory`: RAM, DDR4, DDR5, SODIMM
- `peripherals`: keyboard, mouse, ergonomic input devices
- `printer`: laser printer, inkjet printer, scanner, barcode printer
- `networking`: router, switch, Wi-Fi adapter, Ethernet adapter
- `webcam_meeting`: webcam, conference camera, meeting camera
- `audio`: headset, microphone, computer speakers, speakerphone
- `office_equipment`: projector, shredder, laminator, document camera
- `accessories`: docking station, charger, HDMI cable, USB hub, monitor stand, power strip
- `power_and_electrical`: smart power strip, electrical socket, extension cord, UPS battery backup

These are intentionally English-language keywords aligned to the eBay US marketplace and avoid extremely broad terms that would produce noisy data.

## 10. Run

On Windows PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy .env.example .env
python main.py

# Chạy một category/keyword theo batch
python main.py --category monitor --batch-date 2026-09-29 --run-id 20260929T090000Z --max-items 50
```

If PowerShell blocks script execution, run:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
```

Then start the virtual environment again and run the crawler.

## 11. Output

The crawler writes outputs to:

- `data/raw/batch_date=.../run_id=.../`: raw eBay JSON responses
- `data/processed/batch_date=.../run_id=.../`: normalized JSON and CSV outputs
- `logs/`: runtime logs

The processed dataset keeps consistent fields such as:

- source
- marketplace
- keyword
- item_id
- title
- brand
- category
- category_id
- price
- currency
- condition
- seller_username
- seller_feedback_percentage
- seller_feedback_score
- shipping_cost
- shipping_currency
- item_web_url
- image_url
- buying_options
- location
- item_creation_date
- item_end_date
- crawl_timestamp

## 12. Pagination

The crawler uses the eBay Browse Search endpoint with `limit` and `offset` parameters. It continues fetching pages until either the requested cap is reached or no more results are returned by the API. This prevents infinite loops and supports controlled pagination.

## 13. Deduplication

The crawler deduplicates records by `item_id` before final output. This is essential because multiple keywords can surface the same listing. Example patterns include:

- `laptop`
- `business laptop`
- `Dell laptop`

All can return the same product item. The unique key used at the pipeline level is `item_id`.

## 14. Error Handling

The crawler handles several categories of failures:

- 401: invalid or expired token or missing application access token
- 403: forbidden or insufficient scope/permissions
- 429: rate limiting; retry with backoff
- 5xx: server-side transient error; retry with backoff
- timeout: request is timed out and logged

The code avoids crashing the whole run because one failing request is isolated to a single keyword or item fetch.

## 15. Sandbox vs Production

The current project uses the eBay Sandbox environment:

- OAuth URL: `https://api.sandbox.ebay.com/identity/v1/oauth2/token`
- Browse base URL: `https://api.sandbox.ebay.com`

This is deliberate to support safe development and verification without touching production data. The code is structured so a future switch to production is just a configuration change to the base URL while keeping the same request logic and processing pipeline.

## 16. Data Lakehouse Integration

This crawler is designed as an upstream source for a data lakehouse:

Windows crawler
→ Raw JSON/CSV
→ HDFS
→ Spark Bronze
→ Spark Silver
→ Spark Gold

Example HDFS ingestion flow:

```bash
hdfs dfs -mkdir -p /raw/ebay
hdfs dfs -put processed/ebay/ebay_products.csv /raw/ebay/
```

Spark can then read the raw files and build Bronze/Silver/Gold layers as part of downstream analytics.

## 17. Security

The project follows these security practices:

- never commit `.env`
- never commit the eBay Client Secret
- never commit access tokens
- never hard-code credentials in source files
- raw data is kept free of credentials and secrets
- do not upload secrets to GitHub

## 18. Troubleshooting

Common issues and checks:

- `invalid_client`: verify `EBAY_CLIENT_ID` and `EBAY_CLIENT_SECRET` values in `.env`
- `invalid_scope`: confirm the scope `https://api.ebay.com/oauth/api_scope` is supported for the sandbox app
- `401 Unauthorized`: token expired, invalid token, or wrong app credentials
- `403 Forbidden`: sandbox app permissions or token configuration mismatch
- `429 Too Many Requests`: reduce request rate or add backoff/retry logic
- timeout: check network connectivity and API availability
- missing environment variable: ensure `.env` exists and is loaded properly

## 19. Project Structure

```text
Ebay_Crawler/
├── crawler/
│   ├── __init__.py
│   ├── auth.py
│   ├── ebay_client.py
│   ├── search.py
│   ├── parser.py
│   └── utils.py
├── config/
│   ├── __init__.py
│   └── keywords.py
├── raw/
│   └── ebay/
├── processed/
│   └── ebay/
├── logs/
├── .env.example
├── .gitignore
├── requirements.txt
├── main.py
└── README.md
```

## 20. Notes

This project intentionally does not scrape HTML from the public website. It uses the official eBay Browse API, which is stable, documented, and suitable for structured product data collection.
