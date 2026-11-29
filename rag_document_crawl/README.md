# One-shot RAG document crawl prototype

This package crawls the existing `product_url` pages of a deterministic product sample from Gold. It is deliberately separate from the marketplace crawler and does not write catalog, offer, Silver, Gold or serving rows.

## Dry/offline fixture test

```powershell
$env:PYTHONPATH = "D:\lakehouse-pipelines"
python -m unittest discover -s rag_document_crawl/tests -v
```

## One-shot sample

```powershell
$env:PYTHONPATH = "D:\lakehouse-pipelines"
python -m rag_document_crawl.run `
  --gold-frames D:\lakehouse-pipelines\gold-pilot\reports\gold_v1_prod_20261118_r2_goldbucket\gold_frames.json `
  --output-root D:\lakehouse-pipelines\data\rag_document_crawl `
  --batch-id rag-once-20261127-sample `
  --laptop-limit 10 `
  --desktop-limit 5
```

The first prototype only extracts evidence already present in the retailer page: `spec_sheet` and explicit `warranty`. It does not claim that a retailer page is a user manual or a user review. A source policy can be supplied with `--source-policy`; without it, fetched pages are retained as raw evidence but remain `blocked_or_not_allowed` rather than active documents.

Output:

```text
data/rag_document_crawl/batch=rag-once-.../
  product_snapshot.jsonl
  raw/<sha256(product_url)>.html
  documents.jsonl
  quarantine.jsonl
  documents_review.csv
  manifest.json
  _SUCCESS
```

`documents_review.csv` is the human-review projection. Full normalized text remains in `documents.jsonl`; the CSV has `text_preview` and status/error rows for products that have no usable evidence.
