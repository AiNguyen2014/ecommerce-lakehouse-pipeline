# C. Existing dictionary compatibility report

Dictionary: `silver-pilot/silver/v2/config/atomic_dictionary_v2.json` — 73 attribute ids
(`silver_v2.json` → `dictionary.attributes`), 54 legacy ids, 5 compatibility aliases
(`display.refresh`→`display.refresh_rate_hz`, `display.size`→`display.size_inches`,
`memory.module_capacity`→`memory.capacity_per_module_gb`, `storage.device_capacity`→`storage.capacity_gb`,
`memory.installed_capacity`→`memory.installed_capacity_gb`).

Evidence of population: `_analysis/silver_full_20261110_090841/quality_report.json`
(host complete scan, 127,173 observations, version `silver-semantic-guards-1.0.1-dev`).

## C1. Confirmed populated by real data (11 attributes)

| attribute | records with value |
|---|---:|
| `display.refresh_rate_hz` | 1,299 |
| `display.panel` | 881 |
| `manufacturer.brand` | 834 |
| `memory.technology` | 738 |
| `display.size_inches` | 734 |
| `software.operating_system` | 635 |
| `cpu.cores` | 571 |
| `cpu.threads` | 523 |
| `display.resolution_width_px` | 105 |
| `display.resolution_height_px` | 105 |
| `cpu.base_power` | 75 |

Per supplier: `products_with_attributes` = thuancomputer 1220, phucanh 1098, hoanghamobile 426,
cellphones 96, phongvu 0, fptshop 0.

## C2. Confirmed unpopulated in the current run (62 of 73)

All of: `connectivity.*`, `gpu.*` (7), `memory.*` beyond `memory.technology` (12),
`motherboard.chipset`, `mouse.sensor_dpi`, `network.*` (4), `power.*` (3), `storage.*` (8),
`physical.dimensions`, `physical.weight`, `printer.*` (2), `product.model`, `audio.*` (2),
`battery.capacity_wh`, `cpu.model`, `cpu.socket`, `cpu.manufacturer`, `cpu.cache_capacity`,
`cpu.base_frequency_ghz`, `cpu.max_frequency_ghz`,
`display.aspect_ratio`, `display.brightness`, `display.response_time`, `display.resolution_label`,
`display.color_gamut*` (3), `display.anti_glare`, `software.license_duration`.

This is **by construction**: the current 67 mappings target only 15 source/category pairs
(hoanghamobile laptop/monitors, phucanh laptop/monitors, thuancomputer various,
cellphones monitors/desktop/laptop), and none of them emit e.g. `network.*`. So "defined"
≠ "populated". A Phase 3 normalizer must treat a *newly populated* attribute (e.g.
`network.lan_speed` from phucanh) as a change to the published attribute set — see §D5.

## C3. Attributes reused by the proposed mapping matrix (B)

| attribute | B pairs | status |
|---|---|---|
| `cpu.manufacturer`, `cpu.model` | cellphones desktop_computers | reusable — grammar exists in `parse_atomic('cpu_claim')` but is currently **not wired to any mapping** (no mapping emits `cpu.model` today; the 11 populated attributes confirm) |
| `cpu.socket` | cellphones desktop_computers (`Socket`) | reusable — attribute id exists; currently emitted only as a cpus-category mapping |
| `memory.installed_capacity_gb` | cellphones `laptop_ram`, `Dung lượng RAM` | reusable — the *grammar* needs the `installed_kit_verified` context flag (today only `atomic_bindings_v2` entries carry context; a mapping's `review_guard` does not) → **adapter decision D3** |
| `memory.technology`, `memory.frequency_mhz`, `memory.module_count`, `memory.capacity_per_module_gb` | cellphones `laptop_loai_ram`, thuancomputer `Khe cắm RAM` | reusable — `parse_atomic('installed_memory')` already decomposes all four |
| `memory.slot_count`, `memory.supported_maximum` | thuancomputer motherboards | reusable — but the bundled-string split (`4 khe (Tối đa 256GB) DDR5`) has **no grammar today**; needs a new `memory_ram_slot_bundle` grammar (D2) |
| `motherboard.chipset` | cellphones `pc_lap_rap_chip_set`, thuancomputer `Chipset` | reusable — note `applicable_subcategories` = `motherboards` only; cellphones desktop_computers needs either the subtype gate lifted or an alias (D6) |
| `storage.capacity_gb`, `storage.device_type`, `storage.protocol` | cellphones `hdd_sdd`, `pc_lap_rap_ssd`, `SSD` | reusable — `parse_atomic('storage_device')` handles `256GB NVMe SSD`-shaped strings, but the Vietnamese-prefixed `Ổ cứng SSD Transcend 110S NVMe PCIe Gen3 x4 256GB` fails its FULLMATCH → needs a guarded extension (D2) |
| `network.lan_speed`, `network.port_count`, `network.poe_capabilities`, `network.wifi_bands` | phucanh | reusable as **verbatim strings** — the attribute types are `string`/`decimal(count)`; `network.lan_speed` is a *string* attribute, so no parsing grammar needed. `network.port_count` needs `8 Cổng` → `8` (unit `count`) — existing `exact_integer` guard + `count` unit already supports this |
| `connectivity.interfaces`, `connectivity.wireless` | hoanghamobile/phucanh/thuancomputer | reusable as **verbatim string preservation** — matches the attribute's own `value_shape` ("composite legacy claims retained as evidence") |
| `display.brightness`, `display.response_time` | hoanghamobile monitors | reusable — `cd/m²`/`Nits` synonym handling is a unit_normalizer concern (D4); the GtG/MPRT qualifier needs the qualifier mechanism (D3) |
| `display.resolution_label` | hoanghamobile `Độ phân giải` | reusable — label grammar already exists in the resolution binding (`2560 × 1440 pixels` → width/height; `FHD (1920x1080)` → label) |
| `physical.dimensions`, `physical.weight` | phucanh `Kích thước`, hoanghamobile `Trọng lượng` | reusable |
| `product.model`, `manufacturer.brand` | thuancomputer motherboards | reusable (`manufacturer.brand` already mapped for that pair) |
| `mouse.sensor_dpi` | phongvu description labels | reusable — decimal/dpi; needs the description-extraction path (D7) |

## C4. Observed source values that CANNOT be represented by the current dictionary

| Observed value (evidence) | Missing concept | Proposed extension (id · type · unit · subcategories) |
|---|---|---|
| `Tỷ lệ khung hình` = `16:9` (hoanghamobile monitors, 53 recs) | aspect ratio | `display.aspect_ratio` · string · — · monitors, laptops, televisions, projectors |
| `Tỷ lệ tương phản` = `3000:1` (hoanghamobile, 54 recs) | contrast ratio | `display.contrast_ratio` · string · — · monitors, televisions, projectors *(string, not decimal: `1000:1 typ.; 700:1 min.` is a claim, not a number)* |
| `Góc nhìn` = `178°/178°` (hoanghamobile, 70 recs) | viewing angle | `display.viewing_angle_h` / `display.viewing_angle_v` · decimal · degree · monitors |
| `Tần số quét` = `48 to 300Hz` (hoanghamobile, 120 recs incl. ranges) | refresh range | `display.refresh_rate_min_hz` / `display.refresh_rate_max_hz` · decimal · Hz · monitors |
| thuancomputer `Socket` = `AM5`, `LGA 1851` (92+2 recs) | motherboard socket | `motherboard.socket` · string · — · motherboards *(existing `cpu.socket` is scoped to `cpus` and whole-machine subtypes; lifting its scope is a dictionary change, a new id is not)* |
| thuancomputer form factor `Kích thước` = `ATX`/`mATX` (97 recs) | form factor | `motherboard.form_factor` · string (enum `ATX/mATX/ITX/E-ATX/...`) · — · motherboards |
| thuancomputer `Khe cắm ổ cứng` = `4 x M.2 slots and 4x SATA 6Gb/s ports` (89 recs) | M.2/SATA counts | `motherboard.m2_slot_count` / `motherboard.sata_port_count` · decimal · count · motherboards |
| thuancomputer `Khe cắm mở rộng` = `3x PCI-E x16 slot ,1x PCI-E x1 slot` (81 recs) | PCIe slots | `motherboard.pcie_slot_config` · string · — · motherboards *(string: the x4/x8 modes make a count unsafe)* |
| hoanghamobile `HDR` = `HDR10, HDR Effect` (24 recs) | HDR standard | `display.hdr_standard` · string · — · monitors, televisions |
| hoanghamobile `Độ sâu màu` = `10 bit, 8 bit cộng FRC` (17 recs) | bit depth | `display.bit_depth` · string · — · monitors, televisions |
| hoanghamobile `Đế treo màn hình` = `VESA: 100 x 100 mm` (28 recs) | VESA mount | `display.vesa_mount` · string · — · monitors, monitor_accessories |
| phucanh `Rack` = `6U` (7 recs) | rack size | `physical.rack_size` · string · — · nas_devices, network_switches |
| phongvu `Số nút bấm` = `6` (mice descriptions) | button count | `mouse.button_count` · decimal · count · mice |
| phongvu `Dung lượng pin` = `500mAh` | battery capacity mAh | `battery.capacity_mah` · decimal · mAh · mice, webcams, computer_accessories *(existing `battery.capacity_wh` is a different quantity)* |
| thuancomputer `BIOS` = `128Mb AMI UEFI` (1 rec) | BIOS | low value for now — **do not extend**; keep raw |
| phucanh `Số thiết bị truy cập` = `20-30 User` | user capacity | low value — **do not extend**; keep raw |

**Decision rule**: extend only rows 1–8 (aspect ratio, contrast, viewing angle, refresh range,
motherboard socket, form factor, M.2/SATA counts, PCIe config, HDR, bit depth, VESA, button
count, mAh, rack size). These are backed by ≥7 records each in the surveyed snapshots,
excluding `physical.rack_size` and `battery.capacity_mah` which are backed but low-coverage.
Rows marked "do not extend" stay UNRESOLVED.

## C5. No value was lost silently

The existing v2 output already retains the complete raw `specifications` root under
`specifications.unmapped['/specifications']` (verified in the published preview record) —
so *every* above case is auditable today. The extensions are purely additive attribute
definitions; the raw retention behaviour does not change.

## C6. Summary counts

- 73 dictionary attributes.
- 11 confirmed populated from real data.
- 21 more are directly reusable by the B-matrix without any dictionary change
  (the C3 list minus the "new grammar" flags in D2/D3).
- 4 attributes need a **new parsing grammar** but no new attribute id
  (`memory.slot_count`, `memory.supported_maximum` from bundled strings;
  `storage.*` from Vietnamese-prefixed strings; `display.brightness` nits/cd·m² synonyms).
- 14 extension proposals above; 2 explicitly *not* proposed.
- fptshop: 0 reusable, 0 proposed — extraction defect upstream.
- phongvu: `mouse.sensor_dpi` + `connectivity.wireless` reusable via a new description path
  (D7); the rest need extensions or stay UNRESOLVED.
