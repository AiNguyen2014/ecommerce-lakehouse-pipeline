# Context

The user authorized the data for RAG deployment. A licensed batch of 4,552 product spec documents and a licensed chunk batch already exist, but no embeddings have been created. The repository has no embedding dependency or existing embedding implementation. The next step is a small, reproducible embedding pilot using a local deterministic TF-IDF vectorizer implemented with the Python standard library, not a remote model or external service. This validates vectorization/storage/provenance without committing to a model or creating a production index.

# Recommended approach

## 1. Implement a local embedding pilot

- Add `rag_document_crawl/embedding_pilot.py` with a standard-library TF-IDF vectorizer over a small deterministic subset: first 200 documents/chunks sorted by `chunk_id`, preserving all four source domains proportionally where possible.
- Build vocabulary deterministically from the subset, cap it to a documented maximum (for example 8,192 terms), use L2-normalized sparse vectors, and serialize vectors as compact `{term_id: weight}` JSON objects. Do not add numpy/scikit-learn or call a remote embedding API.
- Use the existing license gate for `embed` and `store_vector`; require `license_status=approved`, explicit domain allowlist, and `permitted_operations.embed/store_vector=true` for every selected record.
- Preserve `chunk_id`, `parent_document_id`, `document_id`, `product_key`, `content_hash`, source URL/name, batch IDs, license fields, vector dimension, nonzero count, and `embedding_model=tfidf_local_v1`.

## 2. Add vector similarity smoke benchmark

- Use deterministic title-derived queries for the same selected subset and compute cosine similarity against the sparse vectors.
- Report hit@1/hit@3/hit@5, top candidates, query provenance, vector dimension, vocabulary size, and cross-product boundary violations.
- Label results as an embedding/vectorization pilot only; do not call it production relevance validation.

## 3. Write a separate immutable pilot batch

- Output to `data/rag_document_crawl/batch=rag-retailer-evidence-embedding-pilot-20261129`.
- Write `vectors.jsonl`, `vectors.json`, `manifest.json`, `reconciliation.json`, `vector_benchmark.json`, `README.md`, and `_SUCCESS`.
- Keep `activation_status=not_activated`, `retrieval_status=quarantined`, and explicitly record `pilot_only=true`; do not write an active vector database or alter licensed chunks.

## 4. Tests and verification

- Add tests for deterministic vocabulary/vector output, L2 normalization, cosine ranking, license denial, missing provenance, and subset size/domain coverage.
- Run all existing tests and py_compile.
- Verify exactly 200 vectors, no external dependencies, no active/vector database files, all license approvals preserved, and prior batches unchanged.
