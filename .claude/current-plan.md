# Context
Team AI approved the RAG artifacts for pilot/integration only, but identified gaps before activation review: license metadata must be canonical and consistent; benchmark queries must be independent of title-derived self-retrieval; provenance/quarantine/vector invariants need executable validation; and retrieval needs a deterministic hybrid baseline with hard product/scope filters. Production activation remains disabled.

# Recommended implementation

1. **Canonical license contract**
   - Extend `rag_document_crawl/license_gate.py` with a manifest validator requiring a canonical schema/version, approval reference/timestamp, approved domains, permitted operations, and explicit `activation_status=not_activated` / `approved_for_* = 0` safety fields.
   - Update `rag_document_crawl/license_approval_manifest.json` and generated reports/README wording so license approval and retrieval activation are distinct and never contradictory.
   - Make promotion and pilot builders call the validator and propagate canonical approval fields.

2. **Independent benchmark package**
   - Add `rag_document_crawl/independent_benchmark.py` with a versioned query schema, externally supplied labels, acceptable document IDs, hard negatives, relevance scope, validation, and evaluation for Hit@1/3/5, MRR, cross-product/wrong-variant errors, quarantine leakage, provenance ownership errors, and duplicate/template attribution.
   - Support multiple acceptable documents and report breakdowns by query type/category/domain. Never synthesize expected labels from indexed titles.
   - Add fixtures and unit tests for hard negatives, multi-document relevance, and safety failures.

3. **Executable artifact contracts**
   - Add `rag_document_crawl/artifact_contracts.py` to validate chunk/vector uniqueness, parent/product/scope/source preservation, offsets/hash reconstruction, finite and consistent vector dimensions, model consistency, license approval, and quarantined status.
   - Add batch validation that excludes warranty/policy/shared/uncertain records from product-evidence corpus without mutating source batches; invoke from handoff/pilot builders.

4. **Deterministic hybrid retrieval baseline**
   - Add `rag_document_crawl/hybrid_retrieval.py`, reusing BM25/tokenization and TF-IDF/cosine helpers.
   - Apply product/category/document-scope/retrieval-status/license filters before ranking; combine normalized lexical/vector scores deterministically; preserve source URL, parent/chunk IDs, and provenance; keep it offline pilot-only.
   - Add tests for exact model/SKU terms, natural-language matching, cross-product/warranty filtering, and stable ties.

5. **Failure analysis and documentation**
   - Add reusable deterministic failure analysis for the known TF-IDF mismatch (`spec_sheet-860dc...` vs `spec_sheet-773...`) when pilot output is supplied.
   - Update RAG progress and Batch B handoff documentation with canonical license status, independent benchmark requirements, hybrid baseline status, and explicit non-activation gates.

# Verification
- Run `python -m unittest discover -s rag_document_crawl/tests -v`.
- Exercise new modules/CLIs with fixtures.
- Run `git diff --check` and inspect manifests/reports for consistent license metadata and disabled activation.
