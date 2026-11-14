# B. Canonical mapping matrix (evidence-backed only)

Target canonical dictionary: `silver-pilot/silver/v2/config/atomic_dictionary_v2.json`
(`silver_v2.json` → `dictionary.attributes`, 73 ids).
Level: **L1** direct path/key mapping · **L2** soft (alias/regex/pattern within one raw value) ·
**L3** unresolved (keep raw; no attribute emission).

Status codes:
- **READY** — canonical attribute exists, value grammar is unambiguous enough for a FULLMATCH guard.
- **SPLIT** — one raw value must be decomposed into ≥2 canonical attributes before emission.
- **UNRESOLVED** — no reliable mapping; keep raw + record reason.
- **EXTENSION** — requires a new dictionary attribute; not implementable in Phase 3 without a schema change.

## B1. cellphones / desktop_computers → subtype `desktop_pcs`

| Source field (raw path) | Example value | Canonical attribute | Level | Status | Notes |
|---|---|---|---|---|---|
| `laptop_cpu` | `Intel Core i5` | `cpu.model` | L2 | READY (guarded) | family-level claim only; do not emit `cpu.cores`/`threads` |
| `laptop_cpu` | `Intel Core i5` | `cpu.manufacturer` | L2 | READY | prefix grammar `Intel\|AMD\|Apple\|Qualcomm` |
| `cpu` | `Intel Core i3-12100F` | `cpu.model` | L1+L2 | READY | richer model; prefer over `laptop_cpu` when both present, record provenance |
| `laptop_ram` | `8GB` | `memory.installed_capacity_gb` | L1 | READY | only when value is **bare capacity** |
| `laptop_ram` | `8GB` | — | — | — | no technology/speed claimed |
| `laptop_loai_ram` | `DDR4` | `memory.technology` | L1 | READY | existing mapping already covers `Loại RAM`/`laptop_loai_ram` for cellphones laptop — **same grammar, new category scope** |
| `laptop_loai_ram` | `2 x 8GB DDR4 3200Mhz` | `memory.module_count` + `memory.capacity_per_module_gb` + `memory.technology` + `memory.frequency_mhz` | L2 | SPLIT | the v2 `parse_atomic('installed_memory')` grammar already handles `count x capacity GB [technology]` |
| `hdd_sdd` | `256GB` | `storage.capacity_gb` | L1 | READY | **device_type UNRESOLVED** (source does not say SSD or HDD) |
| `hdd_sdd` | `1TB` | `storage.capacity_gb` (=1000) | L1 | READY | TB→GB exact for decimal units |
| `pc_lap_rap_cpu` | `Intel Core i7-14700KF(Tray)` | `cpu.model` | L2 | UNRESOLVED-as-single-attribute | suffix `(Tray)` is a commercial qualifier; guard must **exclude** it from `cpu.model` or record it in `qualifier` — do not emit the raw as-is |
| `pc_lap_rap_ram` | `RAM PC VSP DDR4 3200MHZ 8GB (1*8GB)` | — | L2 | SPLIT→UNRESOLVED | 4 facts in one product-name string; brand VSP + DDR4 + 3200 + 8 + 1×8 — none of them is the *installed* claim without a cross-check against `laptop_ram`/`laptop_loai_ram`; keep raw until a separately-approved decomposition rule exists |
| `pc_lap_rap_ssd` | `Ổ cứng SSD Transcend 110S NVMe PCIe Gen3 x4 256GB` | `storage.device_type`, `storage.capacity_gb`, `storage.interface` | L2 | SPLIT | device_type is explicit (`SSD`); interface is explicit (`NVMe PCIe Gen3 x4` → `NVMe`); capacity is extractable. A separate `storage.protocol` is derivable |
| `pc_lap_rap_ssd` | `Ổ cứng SSD Kingston NV3 PCIe 4.0 NVMe 1TB` | same | L2 | SPLIT | PCIe version is an *evidence* token, not a canonical attribute — do not emit `PCIe 4.0` as an attribute |
| `pc_lap_rap_main` | `Mainboard ASRock H610M-HVS/M.2 R2.0` | `motherboard.chipset` (as **model context**) | L2 | UNRESOLVED | chipset is **not** the mainboard model; the model is `product.model` (motherboard). Keep raw unless a separate `motherboard.model` attribute is approved |
| `pc_lap_rap_chip_set` | `H610M` | `motherboard.chipset` | L1 | READY | for subtypes `desktop_pcs`; the existing `motherboard.chipset` attribute lists only `motherboards` in `applicable_subcategories` → see **D6** scope decision |
| `pc_lap_rap_vga` | `VGA MSI GeForce RTX 5070 12GB VENTUS 2X OC` | `gpu.manufacturer` | L2 | READY (guarded) | `MSI` in the value is a **product** brand, `GeForce` → `NVIDIA` is the GPU manufacturer |
| `pc_lap_rap_vga` | `VGA Gigabyte Radeon RX 6500 XT Eagle 4GB GV-R65XTEAGLE-4GD` | `gpu.vram_capacity` | L2 | SPLIT | `4GB` is embedded in a product-name string; only emit when a strict fullmatch on `\b4GB\b` with role evidence from the *key* `pc_lap_rap_vga` (key names the component) — needs the approved `role_verified` context flag |
| `pc_lap_rap_nguon` | `Nguồn máy tính MSI Mag A750BN PCIe5 III 750W (80 Plus Bronze)` | `power.psu_rating` | L2 | SPLIT | `750W` is extractable; `80 Plus Bronze` is an efficiency claim → `power.efficiency_claim` (string) |
| `pc_lap_rap_tan_nhiet` | `Tản nhiệt nước MSI Mag Coreliquid A13 360<br>x3 Quạt LED Xigmatek Infinity Pro 8` | — | L2 | UNRESOLVED | no cooling attribute in the dictionary; `<br>` embedded HTML makes a single scalar unsafe |
| `pc_loai_case` | `Case máy tính VSP V3 3F ATX` | — | L2 | UNRESOLVED | no case attribute in the dictionary; `ATX` is a **form-factor** claim, not a case attribute by itself |
| `Socket` | `LGA 1700` | `cpu.socket` | L1 | READY | existing mapping already covers cellphones/desktop_computers? No — it is only declared for `computer_monitors`/`laptop` in the current config. **New** mapping row |
| `Manufacturer` | `intel` | `manufacturer.brand` | L1 | UNRESOLVED-in-current-config | existing mapping has an `additional_guard` (brand must equal raw). This record's `brand` = `intel` and the raw value `manufacturer` = `intel` → the guard passes; emit |
| `Dung lượng RAM` | `8GB` | `memory.installed_capacity_gb` | L1 | READY | an *installed* claim under this key name — the v2 `installed_memory` parser requires an `installed_kit_verified` context flag; a separate reviewed rule must pin this flag |
| `VGA` | `MSI GeForce RTX 3050 VENTUS 2X 6G OC` | — | L2 | UNRESOLVED | the value is a card model; no `gpu.model` extraction without a separately-approved rule |
| `Mainboard` | `Mainboard ASRock H610M-HVS/M.2 R2.0` | — | L2 | UNRESOLVED | see `pc_lap_rap_main` |
| `SSD` | `Ổ cứng SSD Transcend 110S NVMe PCIe Gen3 x4 256GB` | `storage.device_type`, `storage.capacity_gb`, `storage.interface` | L2 | SPLIT | richer key name than `pc_lap_rap_ssd`; both keys coexist → record conflict when both present (see §quality) |

## B2. fptshop / gaming_devices → subtype `gaming_devices`

| Source field | Example value | Canonical attribute | Level | Status | Notes |
|---|---|---|---|---|---|
| (any key in `specifications`) | `TẢI ỨNG DỤNG FPT SHOP ...` | — | — | UNRESOLVED | extraction defect; emit no attribute |
| `description` | `...Intel Core Ultra 7 258V, màn hình 120 Hz...` | — | — | UNRESOLVED | name/marketing inference forbidden by existing design review §A2 |

**No mappings to declare in Phase 3.** The correct behaviour is a **source-level abstention**
with reason `fptshop:product_section_extraction_defect`, recorded per record so the audit trail
makes the gap visible. This matches the existing `specifications:insufficient_product_section_extraction`
issue raised unconditionally in `core.normalize()`.

## B3. hoanghamobile / computer_monitors → subtype `monitors`

| Source field | Example value | Canonical attribute | Level | Status | Notes |
|---|---|---|---|---|---|
| `Độ phân giải` | `FHD (1920x1080)` | `display.resolution_width_px` + `display.resolution_height_px` + `display.resolution_label` | L2 | SPLIT | the three-part decomposition; label is only the bracketed token when present |
| `Độ phân giải` | `2560 x 1440 (WQHD)` | same | L2 | SPLIT | width/height only; `WQHD` → `display.resolution_label` |
| `Tấm nền` | `Fast IPS` / `VA` / `IPS` | `display.panel` | L1+L2 | READY | `Fast IPS` is a compound → emit `IPS` with a `qualifier` field carrying `fast`; the existing guard (`IPS\|VA\|TN\|OLED` FULLMATCH) already *rejects* `Fast IPS` — Phase 3 extends the guard to emit `panel=IPS, qualifier=fast` |
| `Tần số quét` | `100Hz` / `200 Hz` | `display.refresh_rate_hz` | L1 | READY | bare Hz values |
| `Tần số quét` | `48 to 300Hz` | — | L2 | EXTENSION | **range**; the dictionary has no `display.refresh_rate_min_hz`/`_max_hz` pair → keep raw + propose schema extension |
| `Thời gian phản hồi` | `0.5ms (GtG, Min.)` | `display.response_time` | L2 | SPLIT | base + measurement-basis (GtG/MPRT) + qualifier (Min.) |
| `Thời gian phản hồi` | `1ms (MPRT) / 4ms (GtG)` | — | L2 | UNRESOLVED | two measurements with two bases; no schema for a *pair* |
| `Độ sáng` | `250 Nits` / `250 cd/m²` | `display.brightness` | L1 | READY | `Nits` and `cd/m²` are synonyms — unit normalizer handles both |
| `Độ sáng` | `SDR: 300 cd/m²` | — | L2 | UNRESOLVED | `SDR:` prefix is a qualifier that changes semantics (peak vs typical) |
| `Độ sáng` | `SDR: 300 cd/m²` | `display.brightness` (with qualifier) | L2 | EXTENSION | alternative: emit 300 with `qualifier='SDR'` — requires the qualifier string to be a documented enum; decide in Phase 3 review |
| `Kích thước màn hình` | `24.5 inch` | `display.size_inches` | L1 | READY | existing mapping row covers this exact path for hoanghamobile/computer_monitors |
| `Kích thước màn hình` | `34 inch (Đường chéo)` | `display.size_inches` | L1+L2 | READY | bracketed token is a qualifier, not a value change |
| `Trọng lượng` / `Trọng lượng sản phẩm` | `5.95Kg` / `3.5 kg / 4.65kg` | `physical.weight` | L1 / SPLIT | READY / UNRESOLVED | `5.95Kg` → 5.95; the two-number value is two claims (product + boxed) → UNRESOLVED |
| `Tỷ lệ khung hình` | `16:9` | — | L1 | EXTENSION | no `display.aspect_ratio` attribute; see §C |
| `Tỷ lệ tương phản` | `1.000:1` / `3000:1` | — | L1 | EXTENSION | no `display.contrast_ratio` attribute |
| `Góc nhìn` | `178°/178°` | — | L1 | EXTENSION | no `display.viewing_angle_h` / `_v` |
| `HDR` | `HDR10, HDR Effect` | — | L1 | UNRESOLVED | no HDR attribute in the dictionary |
| `Tỉ lệ màu` / `Khả năng hiển thị màu sắc` / `Số màu hiển thị` | `16.7 triệu màu (8 bit)` | — | L1 | UNRESOLVED | no bit-depth attribute in the dictionary |
| `Cổng kết nối` | `1 x HDMI 1.4 1 x VGA 1 x Audio Out (3.5mm)` | `connectivity.interfaces` | L1 | READY | the attribute is a **string**, so verbatim preservation is correct; do *not* attempt to parse into a structured list |
| `Cổng kết nối` | `1 x DisplayPort 1.4a 2 x HDMI™ 2.0b (FHD@240Hz) 1 x Headphone-out` | `connectivity.interfaces` | L1 | READY | same |
| `Âm thanh` | `1x Cổng xuất âm thanh 3.5mm, 2x Loa tích hợp 2W` | `connectivity.interfaces` (audio part) | L2 | UNRESOLVED | audio-output + built-in speaker in one key; do not force into a single attribute |
| `Đế treo màn hình` / `Treo tường` | `Hỗ trợ treo tường chuẩn VESA: 100 x 100 mm` | — | L1 | UNRESOLVED | no VESA attribute in the dictionary |

## B4. phongvu / pc_components → subtypes `mice`, `computers` (no subtype: category is mixed)

`specifications` carries only `parent_product_id` for **all** Phong Vũ categories (confirmed A4).
All technical data is in `description` as HTML `<p>…<br>Label: value<br>…</p>`.

| Source | Example value (from `description`) | Canonical attribute | Level | Status | Notes |
|---|---|---|---|---|---|
| `description` label `DPI tối đa` | `12000 DPI` | `mouse.sensor_dpi` | L2 | READY (guarded) | **subtype gate: `mice` only** — `pc_components` contains mice, chairs and other types; a DPI claim under a chair record must NOT fire |
| `description` label `Độ phân giải` | `100 - 25.600 DPI` | `mouse.sensor_dpi` | L2 | EXTENSION | a range — `mouse.sensor_dpi` is a single decimal; no `sensor_dpi_max`/`_min` pair exists |
| `description` label `Sở hữu cảm biến` | `Corsair Marksman X` | — | L2 | UNRESOLVED | no sensor-model attribute in the dictionary |
| `description` label `Số nút bấm` | `6` | — | L1 | EXTENSION | no button-count attribute |
| `description` label `Dung lượng pin` | `500mAh` | — | L1 | EXTENSION | no mAh attribute; `battery.capacity_wh` is a different quantity |
| `description` label `Kết nối` | `Wireless 2.4GHz / Bluetooth / Có dây` | `connectivity.wireless` | L2 | READY (guarded) | subtype `mice`; value is a **list** separated by `/` |
| `description` label `Kết nối chuột` | `2.4 GHz Wireless, USB Type C` | `connectivity.wireless` | L2 | READY | same, different label |
| `description` label `Phươngthức kết nối` | `có dây` | — | L1 | UNRESOLVED | "wired" is a *mode*, not a wireless claim; do not map |
| `specifications/parent_product_id` | `901092` | — | — | EXCLUDED | a reference field, not a spec; must not be emitted as an attribute |
| `description` (chairs) | `Ngả lưng lên đến 115 độ` | — | L1 | UNRESOLVED | no tilt-angle attribute; chair is not a `mice` subtype |

**Decision:** Phase 3 implements a **description-label extractor** for phongvu scoped to
`mice`-class records only, with an explicit `evidence_tier: profiled_description_label_extraction`.
The existing v2 pipeline raises `specifications:metadata_is_not_hardware` unconditionally for
phongvu — that is correct; description extraction must be a **separate, independently-reviewed**
mechanism (`atomic_bindings_v2` style with `raw_path=/description`), not a modification of that flag.

## B5. phucanh / networking_devices → subtypes `routers`, `network_switches`, `access_points`, `nas_devices` (mixed)

| Source field | Example value | Canonical attribute | Level | Status | Notes |
|---|---|---|---|---|---|
| `Tốc độ LAN` | `Gigabit 1000Mbps` | `network.lan_speed` | L1 | READY | string attribute → verbatim |
| `Tốc độ LAN` | `10/100Mbps` | `network.lan_speed` | L1 | READY | same |
| `Số cổng` | `8 Cổng` / `16 Cổng` / `5 Cổng` | `network.port_count` | L1 | READY | decimal count; type gate: `network_switches`, `routers` |
| `Switch POE` | `Không tích hợp` | `network.poe_capabilities` | L1 | READY | the attribute is a string; the value "not integrated" is a **valid** absence claim, distinct from NULL |
| `Switch cổng quang` | `Không tích hợp` | — | L1 | EXTENSION | no fiber-port attribute in the dictionary |
| `Switch quản lý` | `Unmanaged Switch` | — | L1 | EXTENSION | no management-level attribute |
| `Băng tần Wifi` | `AC1200Mbps` | `network.wifi_bands` | L1 | READY | string attribute; verbatim is safe |
| `Băng tần Wifi` | `WiFi tốc độ cao - Tốc độ lên tới 600Mbps...` | — | L2 | UNRESOLVED | prose; do not parse |
| `Chuẩn kết nối` | `Chuẩn AC` / `Chuẩn AX (Wifi 6)` | `network.wifi_bands` (as a *standard* claim) | L2 | UNRESOLVED | "standard" (AC/AX) is not the same thing as "band"; `network.wifi_bands` is ambiguous; do not conflate |
| `Công nghệ Mesh` | `EasyMesh` / `Không` | — | L1 | EXTENSION | no mesh attribute |
| `Kích thước` | `cao 350 * rộng 600 * sâu 400 mm` | `physical.dimensions` | L1 | READY | string attribute → verbatim |
| `Rack` | `6U` / `10U` | — | L1 | UNRESOLVED | no rack-unit attribute in the dictionary |
| `Số thiết bị truy cập` | `20-30 User` | — | L1 | EXTENSION | range, no attribute |
| `Cổng giao tiếp` | `3 port x Giga Lan, 1x Giga Wan, RAM 256MB, 128 Flash.` | — | L2 | UNRESOLVED | mixed facts; do not force into `connectivity.interfaces` (which is a string and would preserve it verbatim — **this is actually READY as verbatim**) |

**Revised:** `Cổng giao tiếp` is **READY as `connectivity.interfaces` verbatim** (the attribute
type is `string`, so no parsing is attempted). The risk is only that it mixes facts that are
*not all connectivity* (`RAM 256MB` is a memory claim) — but the attribute's own `semantic_definition`
("interfaces; not software drivers") does not preclude mixed content as long as the value is
preserved verbatim. Status: READY with a documented note.

## B6. thuancomputer / motherboards → subtype `motherboards`

| Source field | Example value | Canonical attribute | Level | Status | Notes |
|---|---|---|---|---|---|
| `Socket` | `AM5` / `AM4` | `motherboard.chipset`? **No** — `cpu.socket`? **No** | L1 | EXTENSION | **No socket attribute for motherboards in the dictionary.** `cpu.socket` is scoped to `cpus` and whole-machine subtypes. The closest fit is `connectivity.interfaces` (string) — **semantically wrong**. This is a genuine dictionary gap. |
| `Socket` | `Supports Intel® Core™ Ultra Processors (Series 2) LGA 1851` | — | L2 | UNRESOLVED | two facts; not emit-able without a socket attribute |
| `Socket CPU` | `LGA AM4` / `LGA 1851` | — | L1 | EXTENSION | same gap |
| `Hỗ trợ socket` | `AMD Ryzen™ Socket AM5 cho dòng 7000, 8000 và 9000` | — | L2 | UNRESOLVED | support-range prose |
| `Chipset` / `Chiipset` | `AMD A520` / `Intel® B760M` | `motherboard.chipset` | L1 | READY | the alias cluster `{Chipset, Chiipset}` maps to `motherboard.chipset`; scope: `motherboards` only |
| `Kích thước` | `ATX` / `mATX` | — | L1 | EXTENSION | **No form-factor attribute in the dictionary.** `physical.dimensions` is dimensions, not form factor |
| `Khe cắm RAM` | `4 khe (Tối đa 256GB) DDR5` | `memory.slot_count` + `memory.supported_maximum` + `memory.technology` | L2 | SPLIT | three separate emissions from one value; each part is individually safe |
| `Khe cắm RAM` | `2 khe cắm DDR4 UDIMM` | `memory.slot_count` + `memory.technology` | L2 | SPLIT | `UDIMM` is a module form, not a technology — do not emit; keep in raw |
| `Số khe RAM` | `4` / `2 (max 64GB)` | `memory.slot_count` (+`memory.supported_maximum` when the max token is present) | L1+L2 | SPLIT | `4` alone → slot_count only; `2 (max 64GB)` → two facts |
| `Hỗ trợ RAM` / `RAM Hỗ trợ` | `2 x DDR5 (Max 96GB)` | `memory.slot_count` + `memory.technology` + `memory.supported_maximum` | L2 | SPLIT | same three-part decomposition |
| `Loại RAM` / `Loại Ram` | `DDR4` | `memory.technology` | L1 | READY | existing mapping already covers `thuancomputer/ram` with this exact key; **new** category-scope row for `motherboards` |
| `Khe cắm ổ cứng` | `4 x M.2 slots and 4x SATA 6Gb/s ports` | — | L2 | EXTENSION | no M.2/SATA count attribute |
| `Khe cắm mở rộng` | `3x PCI-E x16 slot ,1x PCI-E x1 slot` | — | L2 | EXTENSION | no PCIe-slot attribute |
| `Cổng xuất hình` | `1 x HDMI™` / `1 x VGA port; 1 x HDMI port` | `connectivity.interfaces` | L1 | READY | string attribute → verbatim |
| `LAN` | `2.5 Gigabit LAN 10/100/1000/2500 Mb/giây` | `network.lan_speed` | L2 | UNRESOLVED | the attribute is scoped to `routers, network_switches, access_points, nas_devices` — **not** `motherboards` → out of scope |
| `USB` | `2 x USB 3.2 Gen1 Type-C; 5 x USB 3.2 Gen1 Type-A; 6 x USB 2.0` | `connectivity.interfaces` | L1 | READY | string attribute → verbatim |
| `Hỗ trợ` | `1 x PCIe 5.0 x16 slot (supports x16 mode); ...` | — | L2 | UNRESOLVED | ambiguous key; do not emit |
| `Thương hiệu` | `MSI` / `Colorful` | `manufacturer.brand` | L1 | READY | existing mapping already covers `thuancomputer/motherboards` (confirmed in the current config) |
| `Model` | `PRO A520M-S` / `PRIME B760M-F` | `product.model` | L1 | READY | the attribute is scoped to `motherboards`; a new mapping row |
| `Khe cắm` / `Ổ cứng hỗ trợ` / `Cổng SATA` | mixed | — | L2 | UNRESOLVED | no attribute; key-name varies per record |
| `Form` / `Chuẩn mainboard` / `Kích thước Main` / `Kích cỡ` | `ATX Form Factor: 9.6-in x 9.6-in, 24.4 cm x 24.4 cm` | — | L2 | EXTENSION | same form-factor gap |
| `BIOS` | `128Mb AMI UEFI Legal BIOS` | — | L1 | UNRESOLVED | no BIOS attribute in the dictionary |
| `Thời gian bảo hành` | `36 tháng` | — | L1 | UNRESOLVED | no warranty attribute in the dictionary |
| `Card âm thanh` | `7.1 CH HD Audio (Realtek ALC897 Audio Codec)` | — | L1 | UNRESOLVED | no audio-coding attribute in the dictionary |

## B7. Cross-source conflicts (quality validator must detect)

| Case | Sources | Behaviour |
|---|---|---|
| `laptop_cpu` vs `cpu` both present with different model strings | cellphones desktop_computers | Record a **conflict**; do not auto-pick; emit the more specific one only when the less specific is a strict prefix; otherwise both go to `attributes` with their own `relationship_id` and the quality report flags the pair |
| `hdd_sdd` vs `o_cung_laptop` vs `pc_lap_rap_ssd` all present | cellphones desktop_computers | Three storage claims on the same product — no single `storage.capacity_gb` slot; each carries its own `relationship_id`; quality report flags the triple |
| `Tốc độ LAN` = `Gigabit 1000Mbps` on a `routers`-scoped record vs a `network_switches` record | phucanh | Subtype gate must be `routers OR network_switches OR access_points OR nas_devices` — a `routers`-only gate would incorrectly reject switch records |
| Two different key spellings for the same concept in one record | thuancomputer (`Chipset` and `Chiipset`) | The alias cluster handles it; both go to `motherboard.chipset`; quality report flags the duplicate if the two raw values differ |
| `Tần số quét` vs `Tần số quét màn` (thuancomputer computer_monitors) | thuancomputer | Alias cluster; the existing config already declares both — consistent |
