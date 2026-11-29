# Context

The existing marketplace/catalog crawl is already processed and must remain unchanged. The new request is a one-time, product-scoped document crawl prototype so the user can inspect a CSV sample before deciding on further ingestion. The selected scope is:

- Product input: local Gold export `gold-pilot/reports/gold_v1_prod_20261118_r2_goldbucket/gold_frames.json`.
- Sources: only the existing retailer `product_url` pages already present in that export; no external search or manufacturer-site discovery in this first prototype.
- Sample: approximately 15 current products: 10 `laptop` and 5 `desktop_computers`.
- Output: a reviewable CSV sample containing normalized document records, while also preserving JSONL/manifest/quarantine output for lineage.
- No schedule, no Airflow daily DAG, no changes to existing catalog/offer data or the 22-field marketplace writer.

## Recommended implementation

Create an isolated prototype under `rag_document_crawl/` with its own CLI, data contract, HTML extraction, validation, and tests.

### 1. Product snapshot and selection

- Add a loader that reads Gold `gold_frames.json`, filters `dim_product` to `is_current == true`, and selects a deterministic sample by sorted `product_key`: 10 `laptop` rows and 5 `desktop_computers` rows (or all available if fewer).
- Preserve `product_key`, `brand`, `product_name`, `category_code`, `product_url`, Gold snapshot ID, and source snapshot ID.
- Reject missing/non-HTTP product URLs from the crawl input into a product-level status rather than silently guessing.
- Write the exact selected input to `product_snapshot.jsonl` so the crawl is reproducible and demonstrably product-scoped rather than offer-scoped.

### 2. One-shot crawl CLI

- Add `rag_document_crawl/run.py` with explicit arguments for `--gold-frames`, `--output-root`, `--batch-id`, `--limit-laptop`, `--limit-desktop`, request timeout, delay, and optional `--offline`/fixture input for tests.
- Use a fresh batch directory such as `data/rag_document_crawl/batch=<batch_id>/`; never write under `data/processed/<marketplace>` and never overwrite an existing successful batch.
- Fetch only the selected `product_url` pages using an allowlisted HTTP transport, timeout, bounded response size, retry, user agent, and per-host delay. Do not bypass robots, login, paywall, anti-bot controls, or source terms.
- Keep per-product failure states (`fetch_failed`, `blocked_or_not_allowed`, `no_evidence`, `parse_failed`) so one missing page does not fail the whole sample.
- Reuse small safe primitives from the existing crawler stack where practical, but use a new document writer/contract rather than `crawlers/common/writer.py`.

### 3. Deterministic document extraction

- Add an extractor module that parses HTML with BeautifulSoup/lxml and removes script/style/navigation/form/ad noise.
- Produce one `spec_sheet` document from the product page when a meaningful specification table/list or structured specification block exists.
- Produce a separate `warranty` document only when an explicit warranty/guarantee section or labeled field is found; otherwise record no warranty evidence rather than inventing one.
- Preserve title, headings, table labels/values, warnings, negations, units, source URL, and extraction section metadata. Do not summarize with an LLM.
- Avoid `user_manual` and `user_review` claims in this first retailer-page-only prototype unless the page explicitly exposes a clearly labeled source section; the CSV should make the document type visible.
- Normalize whitespace deterministically and compute SHA-256 from the normalized text.
- Create stable document IDs from canonical source URL + document type, not fetch timestamp.

### 4. Validation, quarantine, and output

- Add a document schema/validator enforcing `document_id`, `product_key`, `document_type`, `title`, `language`, `source_url`, `source_name`, `license_note`, `fetched_at`, `content_hash`, `mapping_tier`, `mapping_status`, `crawl_status`, `retrieval_status`, `batch_id`, `product_snapshot_id`, `is_mock`, and `text`.
- Set `mapping_tier=source_url` and `mapping_status=matched` only because the document is extracted from the selected product's own `product_url`; use `retrieval_status=active` only for non-empty validated text and an explicit approved source/license policy. Keep the policy note explicit that this is a prototype and requires DE approval before production retrieval.
- Write `documents.jsonl`, `quarantine.jsonl`, `product_snapshot.jsonl`, `report.json`, `manifest.json`, and `_SUCCESS` into the new batch directory. Include counts by product, document type, and status; include source snapshot and batch IDs.
- Add a CSV exporter with stable columns such as `document_id`, `product_key`, `category_code`, `brand`, `product_name`, `document_type`, `title`, `source_url`, `source_name`, `mapping_status`, `crawl_status`, `retrieval_status`, `fetched_at`, `content_hash`, `text_length`, `text_preview`, and `error_reason`. The CSV is a review projection, not the canonical storage format; use UTF-8 and safe quoting.
- Keep full text in JSONL; use a bounded preview in CSV so the sample remains usable in an editor.

### 5. Tests

- Add unit tests for deterministic product selection (10 laptop + 5 desktop, stable ordering, current-only filtering), URL validation, HTML noise removal, table/spec extraction, warranty detection, text normalization, SHA-256, stable document IDs, schema validation, quarantine behavior, CSV escaping/columns, and idempotent successful batch handling.
- Add fixture HTML pages representing at least one retailer page with a specification table, one with warranty text, one with missing sections, and one blocked/error case. Tests must not call live retailer sites.
- Keep all existing crawler/Silver/Gold tests untouched.

### 6. Verification and sample generation

After implementation, run the new unit-test module plus the relevant existing common tests. Then run the CLI against the local Gold export with the selected 10+5 sample and a new batch ID, using the normal network-enabled mode. Verify:

- the CLI exits with the documented partial-success behavior;
- the output manifest reconciles JSONL and CSV counts;
- every active document maps to one selected `product_key` and has a source URL/hash/timestamp;
- failures/quarantine are visible and do not become active retrieval;
- catalog/offer files and existing Gold export are unchanged;
- the generated CSV path and summary counts are reported to the user for review.

Do not add schedule configuration, modify serving schema, ingest vectors, or commit/push anything as part of this prototype.
