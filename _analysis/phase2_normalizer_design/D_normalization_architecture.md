# D. Normalization architecture

Target location: `silver-pilot/silver/normalizers/` — **additive**, sibling to the existing
`silver-pilot/silver/v2/`. Nothing under `silver-pilot/silver/v2/`, `crawlers/`, `data/raw/`,
`data/processed/`, or the Spark/Iceberg configuration is modified by Phase 3.

## D0. Relationship to the existing v2 implementation

```
silver-pilot/silver/
├── v2/                     # EXISTING — untouched. Bronze→Silver, Iceberg publication.
│   ├── core.py             #   normalize(), normalize_specs(), parse_atomic(), classify()
│   ├── config/silver_v2.json   #   the 73-attr dictionary + 67 mappings + 304-file snapshot
│   └── ...
└── normalizers/            # NEW — source/category-specific extraction, host-side
    ├── common/             #   generic: parsing, units, engine, validation
    ├── <source>/           #   per-website: mapping.py + per-category modules
    └── ...
```

**What the new framework does NOT do**
- It does not define a second canonical dictionary. It *imports* the v2 one via a thin adapter.
- It does not re-implement `core.classify()` (taxonomy resolution) or `core.normalize()`
  (the 22-field contract). It consumes the resolved subcategory as an input.
- It does not write to Iceberg/Ozone. It produces a normalized-attribute payload + quality
  report that a future integration step can feed into the existing publication contract.

**What the new framework DOES do**
- It extracts *many more* canonical attributes from the same Bronze records than the current
  67-mapping set (which populates only 11 of 73 attributes).
- It handles source-specific structures the current mappings cannot express: bundled values
  that must be split, Vietnamese-prefixed product strings, description-derived labels
  (phongvu), alias clusters (thuancomputer), and source-wide exclusion sets (cellphones
  metadata, fptshop footer keys).
- It emits the **same provenance shape** as v2's `atomic_value()` so the new output can be
  merged into the existing `specifications.attributes` map without a second provenance model.

## D1. `common/` — genuinely shared processing logic only

| Module | Responsibility | Must NOT contain |
|---|---|---|
| `value_parser.py` | Grammar-level parsing of a single raw string: numbers with units, ranges, `NxM` pairs, bracketed qualifiers, `count x capacity` bundles, label:value lines, HTML strip + `<br>` split. Returns **structured parse results**, never a canonical attribute id. | Any Vietnamese label vocabulary, any source name, any canonical attribute id. |
| `unit_normalizer.py` | Unit token recognition and conversion between units of the same dimension (GB/TB/MB, MHz/GHz, Hz, mm/cm/inch, W, Mbps/Gbps, ms, kg, dpi, count, Nits↔cd/m²). Returns `(value, canonical_unit, original_unit)`. Never converts across dimensions. | Per-source unit quirks beyond "this source prints `Nits`". |
| `normalization_engine.py` | Orchestration: resolve source → source normalizer → category normalizer → apply rules → unit-normalize → validate → assemble provenance → return result + quality report. Owns the registry and the per-record error isolation. | Any mapping table. |
| `quality_validator.py` | Schema checks (attribute id known, type, unit, range), raw-retention check, duplicate/conflict detection, PASS/WARNING/REJECT/UNRESOLVED classification. | Business rules about specific sources. |
| `dictionary_adapter.py` *(new)* | Thin adapter over the **existing** v2 dictionary: loads `silver_v2.json`, exposes `attribute(id)`, `has(id)`, `data_type(id)`, `canonical_unit(id)`, `applies_to(id, subcategory)`, `all_ids()`. **No definitions copied.** | Any new attribute definition — extensions live in a separate, explicitly-labelled proposal file pending review. |
| `provenance.py` *(new)* | Builds the atomic-value record in the **exact shape** of `core.atomic_value()` so the payload is drop-in compatible with `specifications.attributes`. | Alternative provenance fields. |

**Why `dictionary_adapter.py` and `provenance.py` are new files (justified, not gratuitous):**
`common/` must not import from `v2/` directly if we want the framework usable standalone, yet
the dictionary must not be copied. The adapter solves that without duplication.
`provenance.py` exists because `core.atomic_value()` lives inside a module that also does the
22-field normalization and imports `Decimal`/hash machinery; extracting the *record shape*
keeps the new framework independent while remaining byte-compatible with the existing contract.

## D2. New parsing grammars needed (attribute ids already exist)

These live in `common/value_parser.py` as **pure grammar functions**, invoked by source/category
rules with an explicit context flag:

| Grammar | Input shape | Outputs |
|---|---|---|
| `parse_measurement` | `<number> <unit>` with optional bracketed qualifier | number, canonical unit, original unit, qualifier |
| `parse_range` | `48 to 300Hz`, `16-32GB`, `100 - 25.600 DPI`, `20-30 User` | min, max, unit — **only usable when the target attribute can hold a range**; otherwise UNRESOLVED |
| `parse_resolution_labeled` | `FHD (1920x1080)`, `2560 x 1440 (WQHD)` | width, height, label |
| `parse_module_bundle` | `4 khe (Tối đa 256GB) DDR5`, `2 x DDR5 (Max 96GB)`, `1 x 16GB DDR4 3200MHz` | slot_count, supported_maximum, technology, module_count, capacity_per_module, frequency — **each part optional** |
| `parse_storage_description` | `Ổ cứng SSD Transcend 110S NVMe PCIe Gen3 x4 256GB` | device_type, capacity, protocol, interface — the existing v2 `parse_atomic('storage_device')` requires a strict `256GB NVMe SSD` ordering and fails on this |
| `parse_psu_rating` | `Nguồn máy tính MSI Mag A750BN PCIe5 III 750W (80 Plus Bronze)` | watts, efficiency_claim |
| `parse_description_labels` | `<p>Label: value<br>Label: value</p>` | ordered list of (label, value) — used **only** by the phongvu path |

All grammars are **fullmatch-oriented** and return `None` (not an exception) on any deviation,
so an unmatched value becomes UNRESOLVED with the raw preserved, never a wrong scalar.

## D3. Provenance and confidence

Reuse the **v2 `atomic_value()` shape verbatim**:

```json
{
  "text_value": "16", "number_value": 16, "boolean_value": null,
  "unit": "GB", "qualifier": null,
  "raw_value": "\"16GB DDR5\"", "raw_path": "/specifications/laptop_ram",
  "original_unit": "GB", "relationship_id": "<hash>",
  "mapping_id": "<rule id>", "observation_id": "<id>",
  "source": "cellphones", "source_category": "desktop_computers",
  "schema_version": 1, "input_sha256": "<sha>"
}
```

Additions, justified because v2 has no place to put them:

| Addition | Why v2 is insufficient | Where it goes |
|---|---|---|
| `normalization_method` | v2 infers the method from `mapping_id`; the new framework has 3 levels (direct / alias / regex / rule-based) and the task requires it explicitly per value | new key in the atomic value (additive; v2 ignores unknown keys) |
| `status` | v2 has no per-value status (a value is either present or absent) | new key: `NORMALIZED` / `UNRESOLVED` / `REJECTED` |
| `validation` | v2 reports issues at record level, not per value | new key: `PASS` / `WARNING` / `REJECT` |

**Confidence:** the task forbids formal-looking confidence numbers. The framework therefore emits
**no numeric confidence**. Instead it emits a `status` plus a `basis` code describing *why* the
value was accepted:

- `EXPLICIT_SOURCE_FIELD` — the key itself names the quantity.
- `DECLARED_UNIT_AND_SCALE` — the value carries an explicit unit and magnitude.
- `KEY_ROLE_EVIDENCE` — the key names the component role (e.g. `pc_lap_rap_vga`), the value
  supplies the measurement.
- `DESCRIPTION_LABEL_EVIDENCE` — extracted from a labelled description line.
- `ALIAS_CLUSTER` — the key is a known alias of the canonical field.

This satisfies "biết phương pháp chuẩn hóa" and "biết trạng thái xử lý" without inventing a
pseudo-quantitative score. Where a numeric score is wanted later, `basis` is the auditable input
to deriving one.

## D4. Unit normalization

`unit_normalizer.py` holds a **dimension table**, not per-source aliases:

| Dimension | Members → canonical | Conversion |
|---|---|---|
| `capacity` | B, KB, MB, GB, TB, PB | decimal (1 TB = 1000 GB) — exact |
| `frequency_clock` | Hz, kHz, MHz, GHz | exact ×1000 |
| `data_rate` | Mbps, Gbps, MT/s, MB/s | Mbps→Gbps ×1000; **MT/s never equated with MHz** (v2 already refuses clock↔transfer inference) |
| `length` | mm, cm, m, inch | mm→cm→m exact; **inch NOT converted to mm** (v2 keeps `display.size_inches` in inch) |
| `mass` | g, kg | ×1000 |
| `power` | W, kW | ×1000 |
| `time` | ms, s | ×1000 |
| `luminance` | Nits, cd/m² | **synonyms, 1:1** |
| `count` | count, cổng, ports, khe, slots | dimensionless |
| `dpi` | dpi | dimensionless-ish, own dimension |
| `angle` | °, độ | synonym |
| `frequency_refresh` | Hz | own dimension (never folded into `frequency_clock`) |

Rules:
- Every conversion is **exact**; no rounding, no approximate factors.
- `original_unit` always keeps the printed token.
- An unrecognised unit → the value stays UNRESOLVED; **never** assumed.
- Unit normalization never changes the canonical unit declared in the dictionary — a mismatch is a
  `WARNING` (v2's `attribute:canonical_unit_mismatch` rule).

## D5. Registry and extension points

```python
# common/normalization_engine.py
REGISTRY: dict[str, SourceNormalizer] = {}     # keyed by source name
def register(source): ...                        # decorator
def normalize_record(raw, descriptor) -> NormalizationResult
```

`SourceNormalizer` (one per website) provides:
- `source` name,
- `excluded_spec_keys` — source-global metadata keys (cellphones' catalog metadata set),
- `excluded_spec_patterns` — regex families of non-technical keys (fptshop's footer/UI),
- `category_rules(source_category) -> CategoryRule | None`,
- `resolve_subcategory(record) -> str | None` — **delegates** to `core.classify()` when the v2
  config is available; otherwise returns `None` (→ UNRESOLVED, never guessed).

`CategoryRule` (one per source+category) provides:
- `target_subcategories` — the canonical subcategories this rule may fire for,
- `direct_mappings` — path → (attribute_id, guard),
- `soft_rules` — path/label → (grammar, attribute_id, context flags),
- `description_rules` — enabled only for phongvu.

**Adding a website**: create `silver-pilot/silver/normalizers/<name>/mapping.py` with a
`SourceNormalizer` subclass and `@register("<name>")`. Nothing else changes.
**Adding a category**: create `silver-pilot/silver/normalizers/<name>/<category>.py` returning a
`CategoryRule`, and list it in that source's `mapping.py`. Nothing else changes.
**Extending the canonical schema**: *not* done in code. Extensions are proposed in
`_analysis/phase2_normalizer_design/C_dictionary_compatibility.md` §C4 and, once approved, land
in the v2 dictionary via the existing `build_config.py` regeneration path (which refuses to
overwrite a drifted config). The framework then picks them up through the adapter automatically.

## D6. Subtype-scope decisions that need an explicit ruling

The dictionary's `applicable_subcategories` gate is enforced by v2 only for `atomic_bindings_v2`
entries, **not** for `mappings` rows (mappings gate on `product_subtypes` instead). The new
framework enforces **both**:

| Attribute | v2 `applicable_subcategories` | Proposed firing scope | Issue |
|---|---|---|---|
| `motherboard.chipset` | `motherboards` | `motherboards` + `desktop_pcs` | cellphones `pc_lap_rap_chip_set` = `H610M` on a desktop_pc record. Either lift the dictionary scope (a dictionary change) or **do not fire** on desktop_pcs in Phase 3. **Proposed: do not fire** — keeps the dictionary untouched; the value stays raw. |
| `network.lan_speed` | `routers, network_switches, access_points, nas_devices` | same | phucanh `networking_devices` mixes routers/switches/adapters/cabinets → the rule must fire only when the **resolved subcategory** is one of the four. The v2 classifier resolves `routers`/`network_switches` from the product name; adapters and cabinets resolve to something else → correctly excluded. |
| `network.port_count` | same four | same | `Số cổng` on a switch record → fires; on a cable record → subcategory is `cables` → does not fire. |
| `cpu.socket` | `cpus` + whole-machine subtypes | `desktop_pcs` | cellphones desktop `Socket` = `LGA 1700` — the attribute *is* scoped to `desktop_pcs` already → fires. |
| `mouse.sensor_dpi` | `mice` | `mice` | phongvu `pc_components` contains mice → the rule fires only on `mice`-resolved records. |
| `connectivity.interfaces` | all subcategories | all | safe everywhere. |

**Ruling applied in Phase 3**: the framework enforces the dictionary's `applicable_subcategories`
**strictly** (stricter than v2's mappings do). Any attribute whose dictionary scope excludes the
record's resolved subcategory does not fire, and the raw value is preserved as UNRESOLVED with
reason `attribute:subtype_scope_excluded`. This is conservative and requires **no dictionary
change** — the price is that a few cellphones desktop chipset values stay raw (≈93 records).

## D7. Phong Vũ description path (new mechanism, separately evidenced)

The v2 pipeline's `specifications:metadata_is_not_hardware` flag for phongvu stays as-is. The new
description extraction is a **distinct mechanism**:

- It is enabled only for `phongvu`, only for records whose resolved subcategory is in the rule's
  target set (e.g. `mice`).
- It reads `description`, strips `<p>`/`</p>`, splits on `<br>`, then splits each line on the
  **first** `:` into (label, value).
- A label matches only via an explicit, reviewed label list in the phongvu category module.
- Each extracted value then goes through the **same** grammars, unit normalization, dictionary
  gate, provenance and validation as any other path. The only difference is the `raw_path`
  (`/description`) and the `basis` = `DESCRIPTION_LABEL_EVIDENCE`.
- Nothing is extracted from a free-text sentence: only `Label: value` lines.

This is the mechanism the task's §7 asks for ("Phong Vũ: cần kiểm tra cả specifications và
description"), implemented without touching the v2 flags.

## D8. Failure isolation (task §9)

`normalize_record()` never raises for a data problem:

| Condition | Behaviour |
|---|---|
| unknown source | result with `status=UNRESOLVED`, reason `no_source_normalizer`; raw retained |
| source known, category unknown | source-level rules may still apply; category-specific rules skipped with reason `no_category_normalizer` |
| `specifications` is None | record is valid with **zero** attributes; `reason=no_specifications` (NULL is not an error) |
| `specifications` is not a dict | `REJECT` for the spec block, reason `specifications:invalid_type`; record still returned |
| a single mapping rule fails | that rule yields UNRESOLVED; all other rules still run |
| a single record is malformed | caught, recorded as an issue, batch continues |
| a value violates the dictionary | `REJECT` for that value, raw retained, other values unaffected |

## D9. Quality report shape

```json
{
  "source": "cellphones", "source_category": "desktop_computers",
  "resolved_subcategory": "desktop_pcs",
  "counts": {"records": 127, "values_normalized": 512, "unresolved": 88, "rejected": 3, "warning": 11},
  "by_attribute": {"memory.installed_capacity_gb": {"normalized": 123, "unresolved": 4}},
  "issues": [{"code": "attribute:subtype_scope_excluded", "attribute_id": "motherboard.chipset",
              "raw_path": "/specifications/pc_lap_rap_chip_set", "count": 93, "sample_raw_value": "H610M"}],
  "unresolved_samples": [{"raw_path": "...", "raw_value": "...", "reason": "..."}]
}
```

Counts distinguish **records**, **raw values** and **emitted attributes** — never pooled
(task §12.B).

## D10. What is explicitly out of scope for Phase 3

- No changes to `crawlers/`, `data/raw/`, `data/processed/`.
- No changes to `silver-pilot/silver/v2/**` (core, config, publication, spark_*, audit).
- No Iceberg/Ozone writes, no Spark job changes, no full Silver publication run.
- No new canonical attribute definitions in code (extensions are proposals in §C4 only).
- No fptshop technical extraction.
- No product-name-based inference anywhere (the v2 design review forbids it).
