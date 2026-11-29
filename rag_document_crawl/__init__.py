"""One-shot RAG document crawl prototype (retailer product pages only).

Input : local Gold export (gold_frames.json) -> product snapshot
Source: the product_url already stored on the selected products
Output: JSONL + manifest + quarantine + review CSV under
        data/rag_document_crawl/batch=<batch_id>/
No schedule, no writes into catalog/offer/attribute tables.
"""

__all__ = ['snapshot', 'normalize', 'extract', 'csv_export']
