# Gold Schema Design — v1 (2026-11-02)

Scope: Gold layer for TLCN lakehouse. 2 facts (AI recommendation, WebUI) + 5 dimensions.
Consumes **Silver RC publication frames** (candidate D, fingerprint `7e5474af57ca`):
`current_products`, `product_ratings`, `product_attributes`, `customer_reviews`,
`quarantine` (quarantine is NOT a Gold input — it stays Silver evidence).

## Consumer decisions (fixed 2026-11-02)
- **AI recommendation**: user asks a need → answer can show N products. Grain = 1 row =
  1 product (in 1 category, of 1 retailer). Session correlation kept nullable.
- **WebUI**: relational tables for browsing products / categories / retailers; event
  fact carries real events (`VIEW`, `CART`, `CLICK`).
- **SCD2** (no Type 1 overwrite) + `dim_date`.
- **Ratings keep the DQ flag**: `scale_status` travels with the value (fptshop=49 must
  remain machine-detectable as unverified scale; never laundered into "49/5 stars").

## Sources → tables
| Silver frame / field            | Gold target                                   |
|---------------------------------|-----------------------------------------------|
| `current_products` (22 fields)  | `dim_product` (current version)               |
| `current_products` + rating frame| `dim_product` rating block (flags below)     |
| taxonomy projection             | `dim_category` (hierarchy + `category_status`) |
| source/marketplace attrs        | `dim_retailer`                                |
| `product_attributes` (KV)       | `dim_product_specification`                   |
| reco service output (downstream)| `fact_recommended`                            |
| web analytics (downstream)      | `fact_webui_event`                            |

## DQ flags carried verbatim into `dim_product`
From Silver `product_ratings` frame (fail-closed, no invention):
- `rating_value` (raw source number, e.g. 49), `rating_presence` (ABSENT/RAW_NOT_PARSED/…)
- `rating_numeric_status` (NONNEGATIVE_SOURCE_NUMBER/INVALID/ABSENT)
- `rating_scale_status` — `UNVERIFIED` until DQ G2 scale approval flips it to `APPROVE_SCALE`
  (per DQ decision: approval changes the policy fingerprint → **new namespace, consumers re-pin**)
- `review_count` + `review_count_semantics` (SOURCE_COUNT_UNVERIFIED / UNVERIFIED_ZERO)
- `normalized_rating` — currently always NULL; AI ranking MUST gate on
  `rating_scale_status = 'APPROVE_SCALE'` before using any cross-retailer rating.

---

## DDL (Spark SQL, Iceberg namespace `gold`), one table per section

### dim_product (SCD2)
Grain: 1 row = 1 product identity × 1 version. PK `(products_key)`.
Natural key: `(listing_id)` — Silver identity projection (`source` + source-specific
`item_id`, e.g. fptshop UPC code). Surrogate `products_key`.

```sql
CREATE TABLE gold.dim_product (
  products_key        INT COMMENT 'surrogate, PK',
  listing_id          STRING COMMENT 'natural key, from Silver listing identity',
  source              STRING COMMENT 'fptshop/hoanghamobile/phucanh/phongvu/thuancomputer/ebay',
  item_id             STRING COMMENT 'source-native id',
  sku                 STRING,
  product_name        STRING,
  brand               STRING,
  categories_key      INT COMMENT 'FK -> dim_category (current version at valid_from)',
  retailers_key       INT COMMENT 'FK -> dim_retailer',
  date_key            INT COMMENT 'FK -> dim_date (first observed date)',
  price               DECIMAL(18,2),
  original_price      DECIMAL(18,2),
  discount_percent    DECIMAL(6,2),
  currency            STRING,
  condition           STRING COMMENT 'new/refurb/used/unknown',
  stock_quantity      INT,
  is_pre_order        BOOLEAN,
  buying_options      ARRAY<STRING>,
  image_url           STRING,
  product_url         STRING,
  description         STRING,
  -- rating block (DQ flags, see table above)
  rating_value        DECIMAL(6,2),
  rating_presence     STRING,
  rating_numeric_status STRING,
  rating_scale_status STRING COMMENT 'UNVERIFIED | APPROVE_SCALE',
  normalized_rating   DECIMAL(4,2) COMMENT 'NULL until scale approved',
  review_count        INT,
  review_count_semantics STRING,
  -- lineage
  observation_id      STRING COMMENT 'Silver observation that produced this version',
  crawler_at          TIMESTAMP COMMENT 'source observation time (not load time)',
  valid_from          TIMESTAMP,
  valid_to            TIMESTAMP COMMENT '9999-12-31 while current',
  is_current          BOOLEAN,
  load_ts             TIMESTAMP COMMENT 'load ETL stamp (not a source fact)'
) USING iceberg
PARTITIONED BY (source);
```

### dim_product_specification (M:N KV, replaces the draft "specs" sketch)
Grain: 1 row = 1 product × 1 spec key × value. PK `(products_key, spec_name)`.

```sql
CREATE TABLE gold.dim_product_specification (
  products_key  INT  COMMENT 'FK -> dim_product (CURRENT version; see as-of rule)',
  spec_name     STRING,
  spec_value    STRING,
  spec_unit     STRING,
  value_type    STRING COMMENT 'string|number|boolean|list',
  PRIMARY KEY (products_key, spec_name) NOT ENFORCED
) USING iceberg;
```
Source: Silver `product_attributes` atomic claims (typed units W/GB/ppm already
normalized in Silver). One row per (product, key); lists stay `ARRAY<STRING>` — do
not explode arrays into pseudo-rows.

### dim_retailer
Grain: 1 row = 1 (source, marketplace). PK `(retailers_key)`. No reverse product key.

```sql
CREATE TABLE gold.dim_retailer (
  retailers_key  INT,
  source         STRING,
  marketplace    STRING COMMENT 'null for direct-store sources; ebay markets carry country',
  retailer_name  STRING,
  base_currency  STRING,
  PRIMARY KEY (retailers_key) NOT ENFORCED
) USING iceberg;
```

### dim_category (self-referencing hierarchy, SCD1)
Grain: 1 row = 1 category node. Source: Silver taxonomy projection.

```sql
CREATE TABLE gold.dim_category (
  categories_key      INT,
  parent_categories_key INT COMMENT 'self-FK, null = root',
  category_code       STRING COMMENT 'source-native slug/id',
  category_name       STRING,
  category_status     STRING COMMENT 'VERIFIED | UNKNOWN (taxonomy gap, keep flag)',
  level               INT,
  path                STRING COMMENT 'root/.../leaf for cheap drill-down',
  PRIMARY KEY (categories_key) NOT ENFORCED
) USING iceberg;
```

### dim_date
Standard calendar, one row per day.

```sql
CREATE TABLE gold.dim_date (
  date_key   INT COMMENT 'yyyymmdd',
  full_date  DATE,
  year       SMALLINT,
  quarter    TINYINT,
  month      TINYINT,
  week_of_year TINYINT,
  day_of_month TINYINT,
  day_name   STRING,
  is_weekend BOOLEAN
) USING iceberg;
```

### fact_recommended
Grain: 1 row = 1 product shown in 1 recommendation answer.
PK `(fact_recommended_key)`; uniqueness business key
`(date_key, products_key, reco_session_id)`.

```sql
CREATE TABLE gold.fact_recommended (
  fact_recommended_key INT,
  date_key            INT COMMENT 'FK -> dim_date (day of the user question)',
  products_key        INT COMMENT 'FK -> dim_product; MUST be the version with valid_from <= question_ts < valid_to (as-of)',
  categories_key      INT COMMENT 'FK -> dim_category',
  retailers_key       INT COMMENT 'FK -> dim_retailer',
  reco_session_id     STRING COMMENT 'nullable; links all products of one answer ("many products at once")',
  user_intent_tag     STRING COMMENT 'nullable, free-text normalized intent for later analytics',
  PRIMARY KEY (fact_recommended_key) NOT ENFORCED
) USING iceberg
PARTITIONED BY (date_key);
```
Notes: no `name/sku/parent_category_key` duplicated in the fact — those come from the
dims. `reco_session_id` is what lets WebUI/AI re-group the N products of one answer.

### fact_webui_event
Grain: 1 row = 1 event. PK = source event id.

```sql
CREATE TABLE gold.fact_webui_event (
  event_key     STRING COMMENT 'source event id (dedupe on rebuild)',
  date_key      INT COMMENT 'FK -> dim_date',
  products_key  INT COMMENT 'FK -> dim_product (as-of event_ts)',
  retailers_key INT,
  event_type    STRING COMMENT 'VIEW | CART | CLICK',
  event_ts      TIMESTAMP,
  session_id    STRING COMMENT 'nullable, for funnel',
  user_segment  STRING COMMENT 'guest/known; PII stays out of Gold by design'
) USING iceberg
PARTITIONED BY (date_key);
```

---

## SCD2 rules (dim_product)
1. **Versioning fields** (new version on change): `price, original_price,
   discount_percent, stock_quantity, condition, is_pre_order, buying_options,
   rating_value, review_count, sku`.
2. **In-place fields** (no new version): `image_url, description, product_name, brand`
   (rarely change; if name/brand truly change, also version — flag in review).
3. **As-of alignment for facts**: a fact row pointing to `products_key` must use the
   version where `valid_from <= event/question ts < valid_to`. Both facts store the
   `products_key` of that version, never the "current" key blindly.
4. `valid_to = 9999-12-31` and `is_current = true` on the open version; close the
   previous version atomically in the same commit (single Spark transaction).
5. Rebuilds are idempotent: facts regenerate from source events; dim versions are
   deterministic from Silver observation order (`crawler_at` + `observation_id`).

## Invariants the ETL must assert (fail-closed, mirror Silver style)
- Every fact FK resolves to a dim row (no orphans, as-of aligned).
- `dim_product.is_current` exactly one version open per `listing_id`.
- `rating_scale_status != 'APPROVE_SCALE'` ⇒ `normalized_rating IS NULL`
  (no laundering; enforces the DQ decision).
- `category_status = 'UNKNOWN'` rows are queryable but excluded from AI ranking
  inputs until taxonomy gap closes.
- Partition sizes bounded like Bronze (304 active files cap applies to Gold tables).

## Open (blocking nothing, decide when ETL is written)
- Reco service: does it emit `reco_session_id` + intent tag, or does Gold just ingest
  (date, product, category, retailer)? → changes `fact_recommended` columns only.
- Web events: source system? (web analytics pipeline not built yet) → `fact_webui_event`
  stays empty until then; schema is the contract.
- Iceberg table format version & branch for backfill — align with Silver RC conventions.
