# Silver MVP — Coverage & Quality Report

**Date:** 2026-11-10  
**Scope:** MVP (S0 framework + P1 mappings for the approved source/category set)  
**Status:** `silver-pilot/silver/tests/test_normalizers.py` → **711 checks, ALL PASSED**  
**Method:** read-only audit over `data/processed` (Bronze); nothing written to Iceberg, `silver/v2/` or published tables.

## 1. Verdict: did it work on real data?

**Yes.** The framework runs end-to-end on all six real source/category files
without a single crash or batch abort, and every normalized value carries the
full provenance record (value, raw, raw_path, mapping_id, observation_id,
method, basis, validation). The numbers below are the *result* of that run,
not a target.

Key properties held on real data:

- **No data loss.** Zero records lost. Every record's raw `specifications`
  map is retained under `specifications.unmapped` (confirmed by test
  `engine.*.unmapped_present`).
- **No rejected values anywhere.** `rejected_reasons` is empty in all six
  cases. Nothing was discarded — the framework has no delete path.
- **Conflicts are genuine disagreements only.** After the normalized-value
  identity fix, `cellphones` reports 139 conflicts (e.g. two different CPU
  part numbers on one machine, NVMe vs SATA storage) and 0 conflicts where
  several keys just state the same fact in different words.
- **No duplicates.** Same raw path + same raw value emitted twice: 0 in all
  cases.
- **Failure isolation.** 711-assert test run plus the full-file audit
  completed with no exception; a broken record would surface as
  `issues[]` on that record, never as a crash.

## 2. Per-source results

| Source / Category | Records | With ≥1 attr | Coverage | Pass | Warning | Unresolved | Rejected | Conflicts | Duplicates |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| hoanghamobile / computer_monitors | 208 | 142 | 68.3% | 63 | 0 | 145 | 0 | 0 | 0 |
| thuancomputer / motherboards | 105 | 95 | 90.5% | 2 | 5 | 98 | 0 | 5 | 0 |
| phucanh / networking_devices | 401 | 232 | 57.9% | 105 | 0 | 296 | 0 | 0 | 0 |
| cellphones / desktop_computers | 117 | 117 | 100.0% | 0 | 80 | 37 | 0 | 139 | 0 |
| phongvu / pc_components | 1,503 | 1,503 | 100.0% | 1,054 | 0 | 449 | 0 | 0 | 0 |
| fptshop / gaming_devices | 7 | 7 | 100.0% (brand only; gaming specs deferred) | 0 | 0 | 7 | 0 | 0 | 0 |

**Totals:** 2,341 records, 0 rejected, 144 conflicts, 0 duplicates, 0 crashes.

### How to read "coverage"

The "with ≥1 attribute" column is a **floor**, not a KPI: it only counts
records where at least one *canonical* attribute fired. For
`phucanh/networking_devices`, 57.9% is driven by universal connectivity and
brand claims that are now retained for adapters and cables. The remaining
network-specific coverage is still intentionally gated: 131 records have a
`null` specification map, and 163 were gated out because their subtype
resolved to `cables` (63) or stayed unresolved (100 adapters / 4G modems).
The four `network.*` attributes do
not apply to adapters and cables, so gating them is correct. Every record
that had specs *and* a network subtype produced network attributes — 107 of
107 switches, plus the 2 routers and 1 access point.

`phongvu/pc_components` shows 100.0%, but that number is driven by
`manufacturer.brand`, which is a universal attribute (43 of 43 subcategories)
and therefore fires even on the 705 records whose subtype is unresolved. The
*technical* coverage is narrower: connectivity 724, DPI 215, dimensions 80,
weight 29. Read the attribute table, not the headline.

### Subtype resolution

- `monitors` (hoanghamobile): 206 of 208 at TIER_1/TIER_2, 2 insufficient.
- `motherboards` (thuancomputer): 105 of 105.
- `networking_devices` (phucanh): 107 switches + 2 routers + 1 access point;
  the remaining 228 split between `cables` (63, gated), unresolved (165,
  adapters/4G modems have no P1 attribute set — left raw, correct).
- `desktop_computers` (cellphones): 81 of 117 at TIER_1/TIER_2; the remaining
  records retain universal brand identity but their computer-specific claims
  stay gated when subtype evidence is insufficient.
- `pc_components` (phongvu): 798 mice resolved; the other 705 (keyboards,
  chairs, hubs, ...) have no P1 mapping in the MVP set and correctly stay raw.
- `gaming_devices` (fptshop): 7 of 7 resolved; validated brand is emitted,
  while gaming-specific attributes remain deferred because the current source
  extract contains navigation/metadata rather than a verified product section.

## 3. Unresolved values (retained, with stated reasons)

Top reasons across all six sources:

| Reason | Count | Meaning |
|---|---:|---|
| `specifications:null` | 192 | Source emitted an empty spec map — nothing to parse. |
| `description:no_label_value_lines` | 426 | Phong Vũ description with no `Label: value` lines (marketing copy only). |
| `subtype:not_a_network_device` | 163 | Category mixes routers/switches/adapters/cables; P1 attributes apply to the first two. |
| `attribute:not_in_dictionary` | 190 | Thuân Computer's `Socket` / form-factor keys: no canonical attribute exists yet. |
| `attribute:subtype_scope_excluded` | 119 | A scoped attribute met an unresolved subtype. |
| `value:ram_*_not_separable` | 65 | Compound RAM strings whose parts do not multiply out or that mix marketing text. |
| `value:not_a_resolution_pair` | 74 | Resolution values that are not `W×H` (labels only, or ranges). |
| `value:range_not_representable_in_dictionary` | 1 | Refresh-rate range "48 to 300Hz" — kept raw, not collapsed. |

Everything above is retained in the record with its raw path and raw value;
none of it is dropped or guessed.

## 4. Rejected values

**0 across all sources.** The quality checks that can reject (unknown
attribute, type mismatch, non-finite, out-of-range, missing raw) never fired
on real data, which is expected: the grammars refuse to parse anything they
cannot read, so the values that reach the validator are well-formed by
construction.

## 5. Conflicts (144 total)

All in `cellphones/desktop_computers` (139) and `thuancomputer` (5). These
are *expected and informative*, not defects: the source genuinely lists two
different CPU part numbers (`cpu` vs `pc_lap_rap_cpu`), or two different
GPU models, for one assembled PC. The framework keeps both claims and
reports the disagreement instead of silently picking one.

| Example | Values in conflict |
|---|---|
| `cpu.model` | `Intel Core i3-12100F` vs `Intel Core i3 13100F` |
| `storage.protocol` | `NVMe` vs `SATA` |
| `motherboard.chipset` (thuancomputer) | 5 records state two chipset spellings |

Duplicates: **0.**

## 6. What this MVP proves

1. **The frozen v2 dictionary is the single source of truth** — the framework
   emitted only attributes that exist in it, in scope for the resolved
   subtype.
2. **Evidence-tier subtyping works** — P1 attributes fired only for
   TIER_1/TIER_2 records; TIER_3 records were left raw (2 monitors, 36
   desktop PCs, 165 networking items).
3. **Exact-unit semantics** — `Nits → cd/m2`, `TB → GB`, `g → kg` applied
   exactly; `MHz` vs `MT/s` never mixed; qualifiers like `GtG` kept as
   qualifiers.
4. **Conflict vs corroboration is now distinguishable** — the normalized-value
   identity rule (§3 of the design) turned 328 false conflicts into 144
   genuine ones on `cellphones`.
5. **Abstention is a first-class outcome** — FPT Shop's 7 records produced 0
   attributes and 7 stated reasons; that is the reference behavior, not a bug.

## 7. Explicitly out of scope (deferred, not lost)

- Motherboard socket/form-factor, PSU on `cellphones`, mouse button count,
  battery capacity, chipset-as-string: retained in `unmapped`, emitted once
  the dictionary grows.
- All remaining source/category pairs: raw map retained, `no_source_normalizer`
  recorded, no data loss.
- Spark/Iceberg publication: this MVP is single-process and read-only;
  publishing is a separate, later step and was deliberately not started.
