# E. Ordered implementation plan (Phase 3)

Ordering is driven by **source-data complexity and expected normalization coverage**, not by
source name. The plan is additive: every step lands under `silver-pilot/silver/normalizers/`.

## Step 0 — Scaffolding and the dictionary adapter (no source logic)

Files:
- `silver-pilot/silver/normalizers/__init__.py`
- `silver-pilot/silver/normalizers/common/__init__.py`
- `silver-pilot/silver/normalizers/common/dictionary_adapter.py` — loads the **existing**
  `silver-pilot/silver/v2/config/silver_v2.json`; exposes `has/get/data_type/canonical_unit/
  applies_to/all_ids/legacy_ids`. **Zero definitions copied.**
- `silver-pilot/silver/normalizers/common/provenance.py` — builds the atomic-value record in the
  exact `core.atomic_value()` shape + the three additive keys (`normalization_method`, `status`,
  `validation`, `basis`).
- `silver-pilot/silver/normalizers/common/value_parser.py` — the grammars listed in §D2.
- `silver-pilot/silver/normalizers/common/unit_normalizer.py` — the dimension table in §D4.
- `silver-pilot/silver/normalizers/common/quality_validator.py` — the 10 checks of task §8.
- `silver-pilot/silver/normalizers/common/normalization_engine.py` — the registry + orchestration.
- `silver-pilot/silver/normalizers/common/taxonomy.py` — thin wrapper that **delegates** to
  `silver.v2.core.classify()`; returns `None` if the v2 config cannot be loaded (never guesses).

Exit criteria: a record with `specifications=None` normalizes to zero attributes without raising;
a record with an unknown attribute id is REJECTed, not accepted; a unit round-trip preserves
`original_unit`.

## Step 1 — thuancomputer / motherboards (highest density, no source ambiguity)

Why first: 105 records / 102 with specs; ~50 distinct keys; **key-set varies per record**, so this
proves the key-driven design. Every candidate attribute already exists in the dictionary except
form factor and socket (→ UNRESOLVED per §D6 ruling).

Files: `normalizers/thuancomputer/{__init__.py,mapping.py,motherboards.py}`.
Rules: `Chipset`/`Chiipset` → `motherboard.chipset`; `Model` → `product.model`;
`Thương hiệu` → `manufacturer.brand` (already mapped in v2 — do not duplicate);
`Khe cắm RAM`/`Số khe RAM`/`Hỗ trợ RAM` → SPLIT into `memory.slot_count`,
`memory.supported_maximum`, `memory.technology`; `Loại RAM` → `memory.technology`;
`Cổng xuất hình`/`USB`/`Cổng kết nối` → `connectivity.interfaces` (verbatim);
`Kích thước`=`n/a` → treated as absent.

Expected yield: ~34 chipset + ~27 model + ~90 slot-count + ~90 max-RAM + ~90 technology + ~110
connectivity values over 105 records.

## Step 2 — hoanghamobile / computer_monitors (highest record count, rich key space)

Why second: 208 records; 555 distinct keys; exercises alias clusters, unit synonyms, ranges,
qualified measurements, and the "value + measurement basis" problem.

Files: `normalizers/hoanghamobile/{__init__.py,mapping.py,computer_monitors.py}`.
Rules: `Độ phân giải` → SPLIT (`display.resolution_width_px`, `_height_px`, `display.resolution_label`);
`Tấm nền` → `display.panel` with a `fast` qualifier for `Fast IPS`;
`Tần số quét` → `display.refresh_rate_hz` for bare values, UNRESOLVED+EXTENSION for ranges;
`Thời gian phản hồi` → `display.response_time` + basis qualifier (GtG/MPRT), UNRESOLVED for the
two-value form; `Độ sáng` → `display.brightness` (Nits↔cd/m²), UNRESOLVED for `SDR:`-prefixed;
`Kích thước màn hình` → `display.size_inches`; `Trọng lượng` → `physical.weight`;
`Cổng kết nối`/`Kết nối`/`Âm thanh` → `connectivity.interfaces` (verbatim);
aspect-ratio / contrast / viewing-angle / HDR / bit-depth → UNRESOLVED (EXTENSION proposals).

## Step 3 — phucanh / networking_devices (four network attributes, all string/decimal)

Why third: 408 records, 131 with `specifications=None` — exercises NULL handling; four canonical
attributes (`network.lan_speed`, `network.port_count`, `network.poe_capabilities`,
`network.wifi_bands`) exist and are **never populated today**, so the coverage gain is immediate
and the string-type attributes need no risky parsing.

Files: `normalizers/phucanh/{__init__.py,mapping.py,networking_devices.py}`.
Rules: `Tốc độ LAN` → `network.lan_speed` (verbatim); `Số cổng` → `network.port_count`
(`8 Cổng` → 8, unit `count`); `Switch POE` → `network.poe_capabilities` (verbatim — "Không tích hợp"
is a valid *absence claim*, distinct from NULL); `Băng tần Wifi` → `network.wifi_bands` (verbatim);
`Kích thước` → `physical.dimensions` (verbatim); `Cổng kết nối`/`Cổng giao tiếp` →
`connectivity.interfaces` (verbatim). **All gated on the resolved subcategory ∈
{routers, network_switches, access_points, nas_devices}** so adapters/cabinets do not fire.

## Step 4 — cellphones / desktop_computers (highest value, most conflict risk)

Why fourth: 127 records with 6 competing storage claims and 3 competing CPU claims. This is where
the conflict detector and the "do not auto-pick" rule get exercised.

Files: `normalizers/cellphones/{__init__.py,mapping.py,desktop_computers.py}`.
Rules: source-global **exclusion list** for the ~40 catalog-metadata keys (confirmed in A1);
`laptop_cpu`/`cpu` → `cpu.model` + `cpu.manufacturer` with the conflict detector active;
`laptop_ram` → `memory.installed_capacity_gb` (bare capacity only);
`laptop_loai_ram` → `memory.technology` / SPLIT into module_count + capacity_per_module +
frequency when the value is `N x NGB DDRx NNNNMhz`; `hdd_sdd` → `storage.capacity_gb`
(device_type UNRESOLVED — the source does not say SSD or HDD);
`pc_lap_rap_ssd`/`SSD`/`o_cung_laptop` → SPLIT into `storage.device_type`/`capacity_gb`/`interface`/`protocol`;
`pc_lap_rap_chip_set` → **not fired** (§D6: `motherboard.chipset` scope excludes `desktop_pcs`) → UNRESOLVED;
`pc_lap_rap_vga` → `gpu.manufacturer` (guarded), `gpu.vram_capacity` (strict `\d+GB` with key-role evidence);
`pc_lap_rap_nguon` → `power.psu_rating` + `power.efficiency_claim` (SPLIT);
`Socket` → `cpu.socket`; `Manufacturer` → `manufacturer.brand` (guarded by the existing
brand-corroboration rule).

## Step 5 — phongvu / pc_components (new description mechanism)

Why fifth: it is the only source needing the description path, so it depends on Steps 0–1 being
stable. Note `pc_components` contains mice, chairs and other types → the rules must be
subtype-gated to `mice`.

Files: `normalizers/phongvu/{__init__.py,mapping.py,pc_components.py}`.
Rules: `specifications.parent_product_id` → **never** an attribute (excluded by rule);
description `<p>`/`<br>`/`Label: value` split; `DPI tối đa` → `mouse.sensor_dpi` (subtype `mice`);
`Độ phân giải` (a DPI range) → UNRESOLVED (EXTENSION); `Kết nối`/`Kết nối chuột` →
`connectivity.wireless`; `Số nút bấm`/`Dung lượng pin` → UNRESOLVED (EXTENSION).
`specifications` is otherwise empty for this source → `specifications:metadata_is_not_hardware`
stays the record-level issue (unchanged v2 behaviour).

## Step 6 — fptshop (abstention only)

Why last and why it is still required: the task names FPT Shop explicitly, and the deliverable
must state *why* it produces no attributes rather than silently skipping it.

Files: `normalizers/fptshop/{__init__.py,mapping.py,gaming_devices.py}`.
Behaviour: a `SourceNormalizer` whose exclusion patterns cover the confirmed footer/UI keys and
whose category rule has **zero** mappings. Every record yields `status=UNRESOLVED`,
`reason=fptshop:product_section_extraction_defect`, with the raw `specifications` retained.
A test asserts that **no** canonical attribute is produced for fptshop gaming_devices.

## Step 7 — Tests (task §11)

Location: `silver-pilot/silver/normalizers/tests/`.
Framework: **pytest** (not currently installed in the system python; `requirements.txt` has no
test deps). Two options: (a) add `pytest` to the repo `requirements.txt` and install it, or
(b) write the tests as plain-assert functions with a tiny runner so they run with no new
dependency. **Proposed: (b)** — the repo's existing tests (`silver-pilot/silver/v2/tests/*.py`)
already use plain `assert` functions, so this matches house style and avoids a dependency change.

Test data: **real records**, copied (not mutated) from the Bronze JSONL into
`silver-pilot/silver/normalizers/tests/fixtures/` as small JSONL snippets with the raw bytes
preserved, plus the source sha256 recorded so the fixture's provenance is verifiable.

Coverage:
- direct mapping (thuancomputer `Chipset`, cellphones `laptop_ram`)
- alias mapping (thuancomputer `Chiipset`; hoanghamobile `Tỷ lệ tương phản` ↔ `Độ tương phản`)
- regex/grammar extraction (`FHD (1920x1080)` → 1920/1080 + label `FHD`)
- range parsing (`48 to 300Hz` → UNRESOLVED, not a wrong scalar; `100 - 25.600 DPI` → UNRESOLVED)
- unit conversion (Nits↔cd/m², TB→GB, exact only)
- NULL handling (`specifications=None` → zero attributes, no exception)
- invalid values (non-dict specifications → REJECT for the spec block only)
- category-specific rules (phucanh `Số cổng` fires on a switch, not on a cable)
- source-specific rules (cellphones metadata key `ads_base_image` never becomes an attribute)
- provenance (every emitted value carries source, raw_path, raw_value, method, status)
- quality validation (unknown attribute → REJECT; subtype-scope exclusion → UNRESOLVED)
- conflict detection (cellphones `laptop_cpu` vs `cpu`)
- fptshop abstention (no attributes produced)

## Step 8 — Sample-data audit (task §12) and Phase 6 integration assessment

- Run the framework over the six representative Bronze files (read-only) and produce:
  - a mapping-coverage report per source/category/attribute (records / listings / unique products
    kept distinct),
  - a quality report (PASS / WARNING / REJECT / UNRESOLVED counts + issue causes),
  - a limitations list.
- Do **not** run a full Silver publication and do **not** write to Iceberg/Ozone.
- Integration assessment: propose the smallest change that would let the new attributes reach
  the existing publication — i.e. adding rows to the v2 `mappings`/`atomic_bindings_v2` arrays
  (which are hash-pinned and descriptor-pinned) versus a separate parallel table. **Recommend and
  justify, but do not implement**, because it touches the publication contract.

## Sequencing rationale

| Step | Why here |
|---|---|
| 0 | every later step depends on the adapter, grammars, units, provenance |
| 1 | simplest source ambiguity (key-driven, no sub-type splitting) → validates the design cheaply |
| 2 | exercises the hardest **value shapes** (ranges, qualifiers, synonyms, aliases) while the risk is still local to one module |
| 3 | exercises **subtype gating** and NULL handling; attributes are string-typed → low parsing risk |
| 4 | exercises **conflicts** and multi-source storage claims; placed after the conflict detector is proven in steps 1–3 |
| 5 | the only new mechanism (description parsing) → after the core pipeline is stable |
| 6 | abstention only; no risk, but must be present for completeness |
| 7–8 | tests after the rules exist; the audit is what produces the honest coverage numbers |

## Risk register

| Risk | Mitigation |
|---|---|
| A grammar silently accepts a wrong value | every grammar is fullmatch-oriented and returns None on deviation → UNRESOLVED, raw preserved |
| The new framework drifts from the v2 dictionary | the adapter reads the v2 config at runtime; a dictionary change is picked up automatically and never copied |
| Duplicate/conflicting values for one attribute | the framework never overwrites; each emission keeps its own `relationship_id`, and the quality report raises a conflict |
| Subtype gating rejects legitimate values (e.g. cellphones chipset on a desktop_pc) | accepted trade-off (§D6): value stays raw and UNRESOLVED rather than the dictionary being silently widened |
| fptshop yields nothing | deliberate, documented, and asserted by a test so it cannot regress into guessing |
| A Phase-3 mistake corrupts the published Silver table | Phase 3 touches **no** v2 module and writes **no** Iceberg table; integration is Phase 6 and requires explicit approval |
