# NeonDB Read-Only Diff Report

**Date:** 2026-12-07  
**Scope:** Read-only inspection only; no NeonDB writes were performed.

## Executive summary

The configured NeonDB target is reachable and was inspected in a read-only transaction. It is a single database, `serving-db`, with the `gold_sync` role. The repository/runtime currently exposes only one DSN variable, `gold_sync_neon_dsn`; separate WebUI and AI-recommendation DSNs were not found in the active Airflow configuration.

Therefore, a safe two-database diff is **not yet possible**. The current sync implementation is also a destructive full rebuild (`DELETE` followed by inserts), so it must not be run against either database until separate targets and a staging/diff workflow are established.

## Read-only database inspection

| Item | Result |
|---|---|
| Database | `serving-db` |
| Role | `gold_sync` |
| Server | NeonDB (`*.neon.tech`) |
| Transaction mode | Read-only |
| Schemas/tables | `public.catalog_product`, `public.catalog_offer`, `public.catalog_attribute`, `public.sync_run` |
| Writes performed | None |

### Current row counts

| Table | Rows |
|---|---:|
| `public.catalog_product` | 26,299 |
| `public.catalog_offer` | 5,675 |
| `public.catalog_attribute` | 31,576 |
| `public.sync_run` | 6 |

### Current schema

The database matches the active `gold_sync` read-model schema:

- `catalog_product`: product identity, category, source, product metadata, Gold/Silver snapshot lineage.
- `catalog_offer`: current offer fields, price/stock status, `eligible`, observed timestamp.
- `catalog_attribute`: typed parsed attributes with `value_status` in `ok`, `ambiguous`, `missing`, `unparseable`.
- `sync_run`: snapshot lineage, row counts, parse report and timestamps.

## Existing Neon sync history

The latest recorded sync is run `6`:

| Field | Existing value |
|---|---|
| Gold snapshot | `5582750431266143111` |
| Silver snapshot | `2406937415074480924` |
| Products | 26,299 |
| Offers | 5,675 |
| Attributes | 31,576 |
| Parse `ok` | 28,862 |
| Parse `missing` | 2,687 |
| Parse `ambiguous` | 27 |
| Parse `unparseable` | 0 |

This is older than the validated current Gold production snapshot:

- Current Gold snapshot: `157024179379662537`
- Current Silver snapshot: `4285164161063802009`
- Current Gold publication rows: `580,925`
- Current Gold products: `26,299`
- Current current products/offers: `5,675`
- Current specification rows: `307,868`

## Snapshot-level diff: current Gold vs NeonDB latest sync

| Dimension | Existing NeonDB run 6 | Current Gold r1 | Difference / status |
|---|---:|---:|---|
| Gold snapshot | `5582750431266143111` | `157024179379662537` | Source changed |
| Silver snapshot | `2406937415074480924` | `4285164161063802009` | Source changed |
| Products | 26,299 | 26,299 | Count unchanged; row identity not yet compared |
| Current offers | 5,675 | 5,675 | Count unchanged; payload not yet compared |
| Attributes/specifications | 31,576 | 307,868 Gold specification rows | Not directly comparable: Neon parser emits mapped attributes only |
| Parse report | 28,862 ok / 2,687 missing / 27 ambiguous | Not exported to Neon yet | Must generate current Gold parser dry-run |

The equal product and offer counts do **not** prove row-level equality. A row-level diff requires exporting current Gold r1 records and comparing stable keys and payload hashes against the read-only Neon tables.

## WebUI and AI database separation

The active configuration currently has only:

```text
gold_sync_neon_dsn
```

No active separate variables or Airflow connections for a WebUI database and an AI-recommendation database were found. The checked database contains only the four `gold_sync` catalog/audit tables; it does not prove that this database is the intended WebUI target, AI target, or both.

Legacy WebUI/Supabase artifacts exist in the repository, but they are not evidence of active NeonDB targets and must not be used for production routing.

## Safety finding

`airflow/dags/gold_sync/sync.py` currently performs:

```text
DELETE FROM catalog_attribute
DELETE FROM catalog_offer
DELETE FROM catalog_product
INSERT current export
INSERT sync_run audit row
```

Although this occurs in one transaction, it is a full rebuild and can remove existing rows in the target database. It is not a non-destructive upsert or staging diff.

## Decision

**NeonDB production sync is NOT approved yet.**

Required before any write:

1. Configure and verify two distinct DSNs/roles:
   - WebUI NeonDB.
   - AI recommendation NeonDB.
2. Inspect both databases read-only and capture schemas, row counts and protected tables.
3. Build a current Gold r1 export for each target contract.
4. Run a row-level dry-run diff using stable keys and payload hashes.
5. Reject any unexpected deletes or writes outside explicit allowlists.
6. Load into staging tables first; reconcile counts, keys, hashes and parse reports.
7. Replace destructive `DELETE + INSERT` with an approved staging/upsert/swap strategy.
8. Run the first real sync under an explicit backup/rollback plan.

**No NeonDB data was changed by this inspection.**
