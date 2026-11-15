# Context

Silver v2 currently overwrites the normalized product's `category` with the taxonomy classifier's `subcategory` in `v2/core.py`. When classification abstains, this makes `product.category` null even though the crawled raw record has a non-null source category. The requested behavior is to preserve the crawler's raw category in the normalized product.

# Recommended approach

1. **Preserve raw category in the product contract**
   - Update `v2/core.py` so `normalize()` assigns `product['category'] = raw['category']` after validating the raw/descriptor source-category match.
   - Keep `classify(raw, config)` unchanged and continue storing its result in `classification_json`; taxonomy resolution remains available as separate evidence and can still abstain.
   - Keep the existing `taxonomy:UNKNOWN` issue when the classifier's `subcategory` is null, so unresolved canonical taxonomy is not silently treated as resolved merely because the source category exists.

2. **Prevent unresolved taxonomy from becoming current data**
   - Update `v2/history.py`'s `is_current` gate. Since `product.category` will now always contain the raw category, current eligibility must require a resolved classifier subcategory in `classification_json` in addition to the existing validity/identity checks. Use a Spark JSON extraction expression against `classification_json`, or add a narrowly scoped derived predicate without changing the physical 22-field product schema.
   - This preserves the safety invariant that unknown taxonomy cannot be promoted to `current_products`.

3. **Add regression coverage**
   - Extend `v2/tests/test_core.py` with a raw-category case where classification abstains and assert that normalized `product['category']` equals the raw category while the classification subcategory remains null and `taxonomy:UNKNOWN` is reported.
   - Extend distributed/history or Spark contract tests to assert that a record with raw category but unresolved taxonomy is not marked `is_current`, while a resolved taxonomy record retains existing behavior.
   - Update any fixtures/assertions that currently assume `product.category` is the canonical taxonomy subcategory.

4. **Rebuild the worker artifact and verify**
   - Ensure the changed core/history code is included in `v2_worker.zip`, because Spark executors load the bundled worker code.
   - Run the full v2 unit/contract suite and a targeted Spark test.
   - Run a representative read-only E2E against Ozone and inspect counts: `taxonomy_unknown` may remain, but normalized product categories should be populated from raw input; `current_products` must not increase solely because raw categories are now retained.

# Critical files

- `silver-pilot/silver/v2/core.py` — raw category assignment and taxonomy classification.
- `silver-pilot/silver/v2/history.py` — current-product eligibility gate.
- `silver-pilot/silver/v2/spark_pipeline.py` — verification and report counts.
- `silver-pilot/silver/v2/spark_schema.py` — fixed 22-field product contract; should remain unchanged.
- `silver-pilot/silver/v2/tests/test_core.py` and `silver-pilot/silver/v2/tests/spark_contracts.py` — regression coverage.

# Verification

- Run the v2 Python test suites.
- Inspect generated worker zip contents.
- Run the targeted Spark contract test with the fixed Docker Spark image.
- Run read-only E2E before any Iceberg rewrite; confirm raw `category` is non-null in normalized records, unresolved taxonomy remains quarantined/non-current, and no Iceberg publish occurs during validation.
