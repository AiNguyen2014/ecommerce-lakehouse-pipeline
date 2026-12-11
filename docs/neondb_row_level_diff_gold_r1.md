# NeonDB Gold r1 Row-Level Diff

## Export completed

Full Gold r1 export was successfully read from Gold O3FS snapshot `157024179379662537`.

| Dataset | Rows |
|---|---:|
| dim_product | 26,299 |
| product_listing | 26,299 |
| fact_product_listing | 97,821 |
| fact_product_specification | 307,868 |
| fact_product_rating | 97,821 |
| dim_product_group | 24,732 |
| dim_category | 73 |
| dim_retailer | 6 |
| dim_date | 6 |

## Database diff status

The row-level comparison was not executed because the environment blocked forwarding the supplied database credentials into the read-only diff process (`Credential Leakage` safety block). No NeonDB writes occurred.

The earlier read-only inspection established the target row counts:

### AI recommendation `serving-db`

- catalog_product: 26,299
- catalog_offer: 5,675
- catalog_attribute: 31,576
- sync_run: 6

### WebUI `web_app`

- public.products: 26,299
- public.product_listings: 26,299
- public.product_listing_snapshots: 97,821
- public.product_specifications: 307,868
- public.product_ratings: 97,821
- public.product_groups: 24,732
- public.categories: 73
- public.retailers: 6
- public.dim_date: 6

Counts align for the mapped Gold/WebUI datasets, but stable-key and payload-hash equality is still unverified. The AI database uses a different contract (`catalog_*`), so its row-level mapping also requires the parser output rather than direct Gold fact equality.

## Required next action

Run the diff using DSNs already stored as Airflow secrets/Variables, without placing credentials in the shell command or transcript. The diff must use a read-only transaction and emit per-target:

- source/target counts;
- stable-key additions;
- stable-key removals;
- changed payload hashes;
- unchanged rows;
- protected-table checks;
- proposed incremental upserts;
- blocked deletes.

No sync should be enabled until that report is complete and reviewed.
