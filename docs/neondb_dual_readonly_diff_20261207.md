# Dual NeonDB Read-Only Diff

**Scope:** Read-only inspection of the two NeonDB databases. No INSERT, UPDATE, DELETE, TRUNCATE, DDL, migration, or sync was performed.

## Targets

| Role | Database | User | Result |
|---|---|---|---|
| AI recommendation | `serving-db` | `gold_sync` | Connected read-only |
| WebUI | `web_app` | `serving-db_owner` | Connected read-only |

Credentials are intentionally omitted from this report.

## AI recommendation database: `serving-db`

Tables and counts:

| Table | Rows |
|---|---:|
| `public.catalog_product` | 26,299 |
| `public.catalog_offer` | 5,675 |
| `public.catalog_attribute` | 31,576 |
| `public.sync_run` | 6 |

The schema is the active `gold_sync` read model. It has primary keys, foreign keys from offers/attributes to products, non-null checks, and attribute status validation (`ok`, `ambiguous`, `missing`, `unparseable`).

Latest recorded sync (`sync_run` 6):

- Gold snapshot: `5582750431266143111`
- Silver snapshot: `2406937415074480924`
- Products: 26,299
- Offers: 5,675
- Attributes: 31,576
- Parse report: 28,862 `ok`, 2,687 `missing`, 27 `ambiguous`, 0 `unparseable`

## WebUI database: `web_app`

The WebUI database contains application state in `app`, plus a separate public/serving data model.

### Application-owned data

| Table | Rows |
|---|---:|
| `app.users` | 4 |
| `app.chat_conversations` | 15 |
| `app.chat_messages` | 113 |
| `app.chat_message_products` | 96 |
| `app.recommendation_requests` | 79 |
| `app.recommendation_results` | 612 |
| `app.events` | 1,059 |
| `app.explicit_profiles` | 1 |
| `app.carts` | 1 |
| `app.cart_items` | 1 |
| `app.favorites` | 1 |
| `app.verification_codes` | 1 |
| `app.flyway_schema_history` | 5 |

These tables must be protected from any Gold sync.

### Public/serving data

| Table | Rows |
|---|---:|
| `public.categories` | 73 |
| `public.dim_date` | 6 |
| `public.product_groups` | 24,732 |
| `public.product_listings` | 26,299 |
| `public.product_listing_snapshots` | 97,821 |
| `public.product_ratings` | 97,821 |
| `public.product_specifications` | 307,868 |
| `public.products` | 26,299 |
| `public.retailers` | 6 |
| `public.product_embeddings` | 0 |
| `public.recommendations` | 0 |
| `public.webui_events` | 0 |

There are also empty legacy/alternate serving tables under schema `serving`: `categories`, `offers`, `price_history`, `product_variants`, `products`, `suppliers`.

## Important finding about the WebUI database

The WebUI database is not limited to website-only tables. It currently contains populated Gold-shaped tables in `public`:

- `public.products`: 26,299
- `public.product_listings`: 26,299
- `public.product_listing_snapshots`: 97,821
- `public.product_specifications`: 307,868
- `public.product_ratings`: 97,821
- `public.product_groups`: 24,732
- `public.categories`: 73
- `public.retailers`: 6
- `public.dim_date`: 6

Therefore the statement that WebUI has no dim/fact data is not true for the current database state. The active WebUI database includes both application tables and a populated product/read-model layer. The current repository sync code targets the AI schema (`catalog_*`) and does not describe the WebUI `public`/`app` contract.

## Gold r1 comparison

Validated current Gold r1:

- Gold snapshot: `157024179379662537`
- Silver snapshot: `4285164161063802009`
- Products: 26,299
- Current offers: 5,675
- Specification rows: 307,868
- Listing facts: 97,821
- Rating facts: 97,821
- Product groups: 24,732
- Categories: 73
- Retailers: 6

Count-level comparison:

| Logical dataset | AI `serving-db` | WebUI `web_app` | Gold r1 | Assessment |
|---|---:|---:|---:|---|
| Products | 26,299 | 26,299 | 26,299 | Counts align; payload diff still required |
| Current offers/listings | 5,675 | 26,299 listings + 97,821 snapshots | 5,675 current offers / 97,821 listing facts | Different contracts, not interchangeable |
| Specifications/attributes | 31,576 parsed attributes | 307,868 raw Gold-shaped specs | 307,868 specification facts | AI is parser-filtered; WebUI is broader |
| Ratings | Not represented in AI catalog | 97,821 | 97,821 | WebUI matches Gold count |
| Product groups | Not represented in AI catalog | 24,732 | 24,732 | WebUI matches Gold count |
| Categories | Not represented in AI catalog | 73 | 73 | WebUI matches Gold count |
| Retailers | Embedded as offer text/source | 6 | 6 | Requires contract-level mapping |

The available local inspection proves count alignment for several WebUI Gold-shaped tables, but it does not prove row-level payload equality. A true row diff requires extracting current Gold r1 rows and comparing stable keys plus canonical payload hashes to both target schemas.

## Safety and routing findings

1. Two DSNs now identify two distinct databases and roles.
2. The active `gold_sync` implementation only knows the AI `catalog_*` contract and one DSN; it must not be pointed at `web_app`.
3. The WebUI database contains user/application data and must have an explicit table allowlist. `app.*`, `public.product_embeddings`, `public.recommendations`, `public.webui_events`, and all `serving.*` tables must be protected unless a separate approved contract says otherwise.
4. The current sync implementation performs destructive `DELETE + INSERT` on the AI catalog tables. It is not safe for preserving existing AI data without staging/diff approval.
5. No writes were performed during this inspection.

## Decision

**Do not run the existing sync job against either database yet.**

Before production sync:

- Build separate AI and WebUI exporters/adapters.
- Generate row-level dry-run diffs from Gold r1 using stable keys and canonical hashes.
- Define explicit allowlists per database.
- Stage and reconcile before swap/upsert.
- For WebUI, preserve all `app.*` state and user-generated data.
- For AI, preserve or version existing recommendation/embedding data according to its contract.
- Rotate both credentials because they were exposed in chat and should not remain long-lived.
