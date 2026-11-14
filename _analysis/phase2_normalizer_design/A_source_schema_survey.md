# A. Source Schema Survey — 6 Vietnamese retail sources

Date: Phase 2 (design only, no implementation).
Method: read-only scan of real Bronze JSONL under `data/processed/{source}/ingest_date=*/batch=*/products_{category}.json`.
Scripts: `_analysis/tmp_survey/survey.py` → `survey_out.json` (per-path counts + 3 verbatim samples each).

Surveyed file per source/category = the **largest** file for that pair (most complete batch), not a convenience sample.

> Category names below are the **actual directory names** on disk. The task's descriptive names
> (`desktop_computers`, `gaming_devices`, `computer_monitors`, `pc_components`,
> `networking_devices`, `motherboards`) all exist literally for at least one source; where the
> requested name did not exist, the actual name is given.

---

## A0. Cross-source summary

| Source | Spec container | Sibling record fields present in *every* record | Technical data density |
|---|---|---|---|
| cellphones | flat dict, ~60 keys, technical fields **mixed with catalog metadata** | no | high (technical keys present on 60–100% of records) |
| fptshop | flat dict of **page-rendered labels** (footer/UI/promo) | no | **none usable** — specs are extraction artifacts |
| hoanghamobile | flat dict of Vietnamese label→value, or `None` | no | high when present (150/208 have specs) |
| phongvu | dict with **exactly one key** `parent_product_id` | no | **none** — technical data lives in `description` (HTML) |
| phucanh | flat dict of Vietnamese label→value, or `None` | no | high when present (277/408 have specs) |
| thuancomputer | flat dict of Vietnamese/English label→value, or `None` | no | high when present (102/105 for motherboards) |

**Confirmed for all six**: `specifications` values are **scalar** (str/int/bool) at the leaves.
There is **no nested dict** inside `specifications` anywhere in the six surveyed pairs — the
`basic`/`full_by_group` keys on cellphones are **empty lists**, not containers.

---

## A1. cellphones / desktop_computers

- File: `data/processed/cellphones/ingest_date=2026-10-16/batch=20261016T054946Z/products_desktop_computers.json`
- Records: **127**. `specifications` is a dict in 127/127. `description` is a str in 76/127, None in 51/127.
- Real record (verbatim, trimmed):

```json
{
  "source": "cellphones", "category": "desktop_computers", "item_id": "PC.GM.02",
  "brand": "intel", "product_name": "PC CPS Gaming G02 i3 12100F / 8GB - 256GB / RTX 3050",
  "price": 13790000, "discount_percent": "35%", "crawler_at": "2026-10-16T04:18:15.477531+00:00",
  "specifications": {
    "Dung lượng RAM": "8GB", "Loại RAM": "DDR4", "CPU": "CPU Intel Core i3 13100F",
    "VGA": "MSI GeForce RTX 3050 VENTUS 2X 6G OC",
    "RAM": "RAM PC VSP DDR4 3200MHZ 8GB (1*8GB)",
    "SSD": "Ổ cứng SSD Transcend 110S NVMe PCIe Gen3 x4 256GB",
    "Mainboard": "Mainboard ASRock H610M-HVS/M.2 R2.0",
    "Socket": "LGA 1700", "Chipset (PC lắp ráp)": "H610M"
  }
}
```

### Technical-spec leaf paths (count / 3 verbatim values)

| Path | n | Values |
|---|---:|---|
| `/specifications/laptop_cpu` | 127 | `Intel Core i3` / `Intel Core i5` / `Intel Core i7` |
| `/specifications/laptop_ram` | 123 | `8GB` / `8GB` / `32GB` |
| `/specifications/laptop_vga_filter` | 125 | `NVIDIA GeForce Series` |
| `/specifications/hdd_sdd` | 118 | `256GB` / `256GB` / `1TB` |
| `/specifications/pc_lap_rap_cpu` | 99 | `CPU Intel Core i3 13100F` / `Intel Core i7-14700KF(Tray)` |
| `/specifications/pc_lap_rap_ram` | 99 | `RAM PC VSP DDR4 3200MHZ 8GB (1*8GB)` / `Ram PC Kingston Fury DDR5 5600MHz 32GB (2*16) KF556C40BBK2-32WP` |
| `/specifications/pc_lap_rap_ssd` | 97 | `Ổ cứng SSD Transcend 110S NVMe PCIe Gen3 x4 256GB` / `Ổ cứng SSD Kingston NV3 PCIe 4.0 NVMe 1TB` |
| `/specifications/pc_lap_rap_nguon` | 98 | `Nguồn máy tính MSI Mag A750BN PCIe5 III 750W (80 Plus Bronze)` |
| `/specifications/pc_lap_rap_chip_set` | 93 | `H610M` / `B760M` / `A520M` |
| `/specifications/pc_lap_rap_main` | 92 | `ASUS TUF Gaming B760M-Plus WiFi D5 (SN)` / `Mainboard MSI A520M-A Pro D4 AM4` |
| `/specifications/pc_lap_rap_vga` | 89 | `VGA MSI GeForce RTX 5070 12GB VENTUS 2X OC` / `VGA Gigabyte Radeon RX 6500 XT Eagle 4GB GV-R65XTEAGLE-4GD` |
| `/specifications/pc_lap_rap_tan_nhiet` | 61 | `Tản nhiệt nước MSI Mag Coreliquid A13 360<br>x3 Quạt LED Xigmatek Infinity Pro 8` |
| `/specifications/pc_loai_case` | 91 | `Case máy tính VSP V3 3F ATX` / `Case máy tính Corsair 3500X` |
| `/specifications/cpu` | 72 | `Intel Core i3-12100F` / `Intel Core i5-12400F` |
| `/specifications/vga` | 72 | `GeForce RTX 3050 VENTUS 2X 6G OC` / `GEFORCE GTX 1650 4GB` |
| `/specifications/o_cung_laptop` | 70 | `SSD 256GB Sata III` / `SSD 256GB M2 PCIe` |
| `/specifications/laptop_loai_ram` | 74 | `DDR4` / `2 x 8GB DDR4 3200Mhz` / `1 x 16GB DDR4 3200MHz` |

### Metadata / non-technical keys confirmed present (must be excluded)

`ads_base_image`, `image`, `meta_image`, `small_image`, `thumbnail_label`, `image_label`,
`small_image_label`, `basic` (always `[]`), `full_by_group` (always `[]`), `id`, `product_id`,
`url_key`, `url_path`, `meta_title`, `status`, `is_imported`, `tax_vat`, `loaisp`,
`product_condition`, `product_state`, `warranty_information`, `flash_sale_price`, `flash_sale_from`,
`tien_coc`, `title_price`, `options_container`, `product_feed_type`, `msrp_enabled`,
`msrp_display_actual_price_type`, `change_layout_preorder`, `short_description_*`, `sim_special_group`,
`smember_sms`, `mobile_accessory_type`, `nhu_cau_su_dung`, `key_selling_points` (HTML),
`tag_sforum`, `macbook_anh_bao_mat` / `macbook_anh_dong_chip` / `macbook_anh_intelligence`
(literal `no_selection`).

### Unresolved / cannot map safely

- `weight` — strings like `167.0000`, `480.0000` (dot as thousands separator, not a decimal).
- `nhu_cau_su_dung` — marketing intent list (`Gaming`, `Đồ họa - Kỹ thuật`), not a canonical attribute.
- `key_selling_points` — HTML marketing blob.
- `pc_lap_rap_ram` — product-name string mixing brand + technology + speed + capacity + module config.
  A single scalar cannot represent it; needs decomposition.
- `hdd_sdd` — `256GB` / `1TB` with **no device type** → cannot distinguish SSD vs HDD.
- `pc_lap_rap_vga` — `VGA MSI GeForce RTX 5070 12GB VENTUS 2X OC` contains VRAM but as part of a name.

---

## A2. fptshop / gaming_devices

- File: `data/processed/fptshop/ingest_date=2026-10-16/batch=20261016T054946Z/products_gaming_devices.json`
- Records: **8**. `specifications` is a dict in 8/8. `description` is a str in 8/8.
- Products: `Tay cầm chơi game IINE Athena L969`, `Tay cầm chơi game IINE Bastet L977`,
  `Tay cầm chơi game Rapoo V610M`, `Máy chơi game cầm tay Asus ROG Xbox Ally RC73YA-NH002W AMD Z2A`,
  `Máy chơi game Sony PlayStation 5 Slim (PS5 Slim)`,
  `Máy chơi game cầm tay MSI Claw 7 AI+ A2VM Ultra7-258V/32GB/512GB/7"FHD/Win11`,
  `Máy chơi game cầm tay Asus ROG Xbox Ally X RC73XA-NH011W AMD AI Z2`.

### Confirmed: `specifications` is a page-extraction artifact, not a spec table

Top keys are **entire rendered page labels**:

| Key (verbatim) | n | Value |
|---|---:|---|
| `Thông tin vận chuyển Giao hàng tận nơi Nhận tại cửa hàng ... Xem tất cả cửa hàng có hàng` | 8 | shipping/footer blob |
| `Đánh giá sản phẩm` | 8 | `Điểm đánh giá 4.9 /5 18 lượt đánh giá Đánh giá sản phẩm` |
| `Gửi bình luận` | 8 | `Đánh giá sản phẩm Gửi bình luận` |
| `Hệ thống FPT Shop trên toàn quốc` | 8 | store-directory blob |
| `Bao gồm Cửa hàng FPT Shop, Trung tâm Điện máy, F.Studio, Garmin Brand Store` | 8 | store-directory blob |
| `Xem danh sách cửa hàng` | 8 | `Xem danh sách cửa hàng` |
| `TẢI ỨNG DỤNG FPT SHOP ... TỔNG ĐÀI MIỄN PHÍ ... 1800.6601` | 8 | hotline blob |
| `VỀ CHÚNG TÔI Giới thiệu về công ty ...` | 8 | footer sitemap |
| `WEBSITE CÙNG FPT RETAIL ...` / `Cửa hàng uỷ quyền bởi Apple:` / `Trung tâm bảo hành uỷ quyền Apple:` | 8 | footer |
| `Mua iPhone 18 Pro Max: https://... © 2007 - 2026 Công Ty ... GPĐKKD số 0311609355` | 8 | legal footer |
| `Xem AR`, `1/5`, `1/1`, `1/6` | 6/2/2 | gallery widget |
| `Màu sắc Đen` / `Đen` / `Màu sắc Trắng` / `Trắng` | 3–4 | colour swatch labels; values are **full page dumps**, not colour names |
| `Cách tải game miễn phí trên laptop`, `Cách quay màn hình trên Windows`, `RTX và GTX khác nhau như thế nào?` | 2 | article links |
| `Ưu đãi được hưởng: 690.000đ 590.000đ Giảm ngay 100,000đ ... Xem chi tiết` | 1 | promo widget |
| `BV`, `TT`, `+4`, `NP`, `NK`, `DV`, `ĐV`, `BN`, `MV`, `NT`, `CA`, `HM`, `NV`, `AD`, `TĐ`, `NN` | 1–2 | **uninterpretable 2–3 letter codes** |

### Confirmed: `description` carries no technical specs

All 8 descriptions are either the product name verbatim (`Tay cầm chơi game IINE Athena L969`, length 34)
or a single marketing sentence. Example (the only long one):

```
"Máy chơi game cầm tay MSI Claw 7 AI+ A2VM Ultra7 với bộ xử lý Intel Core Ultra 7 258V, màn hình 120 Hz hỗ trợ VRR cùng pin dung lượng lớn. Mua gái tốt ở FPTShop"
```

This one description contains a CPU model and `120 Hz` — but the 22-field record for the **same
product** carries `description` = product name only in some records, and the `Mô tả` wording
appears inconsistently. Description-derived extraction for FPT would be **product-name inference**,
which the existing design review forbids.

### Conclusion for FPT

**Confirmed:** no reliable technical-spec source exists in Bronze for fptshop.
This is a **crawler/extraction defect**, not a mapping defect. The existing v2 pipeline already
encodes this correctly: `core.classify()` returns `INSUFFICIENT_PRODUCT_SECTION_EXTRACTION` for
`source == 'fptshop'` and `core.normalize()` raises
`specifications:insufficient_product_section_extraction`.

**Not a normalizer task.** Normalization cannot create data the crawler did not capture. Any
fptshop "mapping" would be guesswork. Per the task's own rule 14.8 ("Không coi mọi nội dung
trong description là thông số kỹ thuật") and §7 ("Gaming Devices"), the correct behaviour is:
**emit no technical attributes, keep raw, report UNRESOLVED with reason
`SOURCE_SECTION_EXTRACTION_DEFECT`.**

---

## A3. hoanghamobile / computer_monitors

- File: `data/processed/hoanghamobile/ingest_date=2026-10-29/batch=20261029T043726Z/products_computer_monitors.json`
- Records: **208**. `specifications` is a dict in **150**, `None` in **58**.
  `description` is a str in 205, None in 3.
- **555 distinct spec keys** across the file — field naming varies heavily by manufacturer template.

### Technical-spec leaf paths (n / verbatim values)

| Path | n | Values |
|---|---:|---|
| `/specifications/Độ phân giải` | 133 | `FHD (1920x1080)` / `2560 x 1440 (WQHD)` |
| `/specifications/Tấm nền` | 126 | `Fast IPS` / `VA` / `IPS` |
| `/specifications/Thời gian phản hồi` | 126 | `0.5ms (GtG, Min.)` / `1ms (MPRT)` / `0.5 ms (GtG, nhỏ nhất)` |
| `/specifications/Tần số quét` | 120 | `48 to 300Hz` / `100Hz` / `200 Hz` |
| `/specifications/Độ sáng` | 116 | `250 Nits` / `250 cd/m²` / `SDR: 300 cd/m²` |
| `/specifications/Cổng kết nối` | 115 | `1 x DisplayPort 1.4a 2 x HDMI™ 2.0b (FHD@240Hz) 1 x Headphone-out` |
| `/specifications/Kích thước màn hình` | 108 | `24.5 inch` / `34 inch (Đường chéo)` / `23.8 inch` |
| `/specifications/Kích thước` | 73 | `27 inch` / `362.26 x 232.92 x 18.8 mm (có chân đế)14.26 x 9.17 x 0.74 mm (không tính chân đế)` |
| `/specifications/Góc nhìn` | 70 | `178° (Ngang) / 178° (Dọc)` / `178°/178°` |
| `/specifications/Trọng lượng` | 66 | `5.95Kg` / `3.5 kg / 4.65kg` |
| `/specifications/Khả năng hiển thị màu sắc` | 60 | `16.7 triệu màu (8 bit)` / `16.7M ADOBE RGB / DCI-P3 / SRGB: 80%/76%/96%` |
| `/specifications/Tỷ lệ tương phản` | 54 | `1.000:1` / `3000:1` / `1200:1` |
| `/specifications/Tỷ lệ khung hình` | 53 | `16:9` |
| `/specifications/Góc nhìn (H/V)` | 52 | `178°(H) / 178°(V)` |
| `/specifications/Tính năng đặc biệt` | 47 | `HDR Ready Anti-glare Adobe RGB / DCI-P3 / sRGB: 87% / 90% / 120% AMD FreeSync™ Premium` |
| `/specifications/Đế treo màn hình` | 28 | `Hỗ trợ treo tường chuẩn VESA: 100 x 100 mm` |
| `/specifications/Tỷ lệ màn hình` / `Tỉ lệ màn hình` / `Tỉ lệ khung hình` | 27/27/23 | `16:9` / `21:9` |
| `/specifications/HDR` | 24 | `HDR Ready` / `HDR10, HDR Effect` |
| `/specifications/Độ sâu màu` | 17 | `16.7 triệu màu` / `10 bit, 8 bit cộng FRC` |
| `/specifications/Độ phủ màu` / `Dải màu` | 15/11 | `100% DCI-P3` / `Adobe RGB 92%, DCI-P3 95%, sRGB 119%` |

### Confirmed aliases (same concept, different key — same file)

- Contrast: `Tỷ lệ tương phản`, `Tỷ lệ tương phản tĩnh`, `Tương phản tĩnh`, `Tỷ lệ tương phản động`,
  `Độ tương phản`, `Độ tương phản tĩnh`.
- Aspect ratio: `Tỷ lệ khung hình`, `Tỷ lệ màn hình`, `Tỉ lệ màn hình`, `Tỉ lệ khung hình`.
- Size: `Kích thước màn hình`, `Kích thước`.
- Response time: `Thời gian phản hồi`, `Tốc độ phản hồi`.
- Weight: `Trọng lượng`, `Trọng lượng sản phẩm`.
- Anti-glare: `Bề mặt màn hình`, `Bề mặt`, `Chống chói (Anti-glare)`.

### Non-technical / metadata keys confirmed

`Hạng mục` = `Thông số`; `Phiên bản` = `Giá bán` / `Giá tham khảo`; `Sản phẩm` = `Mức giá` / `Giá tham khảo`;
`Đặc điểm` = `Thông số`; `Tên sản phẩm` = product name; `Thiết kế`, `Phụ kiện`, `Tính năng khác`,
`Nguồn cấp điện`, `Kiểm soát của phụ huynh` — free-text / non-canonical.

### Value-shape obstacles (drive the schema-extension decision)

| Raw | Why one scalar is insufficient |
|---|---|
| `48 to 300Hz` | **range** — `display.refresh_rate_hz` is a single decimal |
| `0.5ms (GtG, Min.)` | value + **measurement basis** (GtG vs MPRT) + qualifier "Min." |
| `1ms (MPRT) / 4ms (GtG)` | **two measurements**, two bases |
| `250 Nits` / `250 cd/m²` | same quantity, **two unit spellings** |
| `SDR: 300 cd/m²` | **prefixed peak/SDR qualifier** |
| `16:9` / `21:9` | aspect ratio is **not** in the dictionary at all |
| `3000:1` | contrast ratio — **not in the dictionary** |
| `178° (Nang) / 178° (Doc)` | viewing angle — **not in the dictionary** |
| `3.5 kg / 4.65kg` | **two weights** (product + boxed) — ambiguous |

---

## A4. phongvu / pc_components

- File: `data/processed/phongvu/ingest_date=2026-11-01/batch=20261101T043726Z/products_pc_components.json`
- Records: **1503**. `specifications` is a dict in 1503/1503.
- **Every one of the 1503 records has exactly ONE specification key:**

| Path | n | Values |
|---|---:|---|
| `/specifications/parent_product_id` | 1503 | `901092` / `901092` / `901088` |

Verified identical shape for **every** Phong Vũ category file (accessories, apple, clearance_items,
components, home_appliances, laptop, mobile_devices_and_tablets, monitor, pc, pc_components).
`parent_product_id` is a numeric parent reference — **not** a technical specification.

### Confirmed: technical data lives in `description` as HTML

| Raw `description` (verbatim) |
|---|
| `<p>Kết nối: Wireless 2.4GHz / Bluetooth / Có dây<br>Cảm biến (Sensor): AIM-WL<br>DPI tối đa: 12000 DPI<br>Số nút bấm: 6 nút<br>Dung lượng pin: 500mAh</p>` |
| `<p>Kết nối chuột: 2.4 GHz Wireless, USB Type C<br>DPI tối đa: 42000DPI<br>Tên cảm biến: Corsair Marksman X<br>Số nút bấm: 6</p>` |
| `<p>Kết nối chuột: Lightspped Wireless<br>Độ phân giải: 100 - 25.600 DPI<br>Sở hữu cảm biến HERO 44K<br>Số nút có thể điều khiển: 13<br>Hệ thống đèn Lightsync RGB sống động<br>Được trang bị switch Hybrid LightForce</p>` |
| `<p>Số nút bấm: 4<br>3 mức độ điều chỉnh DPI<br>Độ dài cáp: 150cm<br>Phương thức kết nối: có dây<br>Các hệ điều hành tương thích: Windows 11/10/8/7/XP/2000, MacOS (không thể lập trình phím)<br>Các phím tắt bên cạnh chỉ khả dụng trên Windows</p>` |

Structure: `<p>` → `<br>`-separated `Label: value` lines. 1491/1503 have a non-empty description;
12 are None.

### Category-mixing problem (confirmed)

`pc_components` contains **mice, gaming chairs and other peripherals**, not just internal parts:
`Chuột không dây DAREU EM910G AIM-WL (Trắng)`,
`Ghế Gaming Corsair TC80 - Black Leatherette/Black Fabric`.

So the *source category* `pc_components` does **not** imply the canonical subcategory
`computer_components`. Per-canonical-subcategory rules are mandatory, not optional.

### Candidate values visible in Phong Vũ descriptions

- `DPI tối đa: 12000 DPI` → `mouse.sensor_dpi` (decimal, dpi) — but the category must resolve to `mice` first.
- `Độ phân giải: 100 - 25.600 DPI` → **range** of DPI.
- `Dung lượng pin: 500mAh` → no battery-mAh attribute exists (only `battery.capacity_wh`).
- `Số nút bấm: 6` → no button-count attribute exists.

---

## A5. phucanh / networking_devices

- File: `data/processed/phucanh/ingest_date=2026-10-29/batch=20261029T043726Z/products_networking_devices.json`
- Records: **408**. `specifications` is a dict in **277**, `None` in **131**. `description` str in 408/408.

### Technical-spec leaf paths (n / verbatim values)

| Path | n | Values |
|---|---:|---|
| `/specifications/Mô tả khác` | 272 | free-text marketing/spec blob (see below) |
| `/specifications/Tốc độ LAN` | 221 | `Gigabit 1000Mbps` / `10/100Mbps` |
| `/specifications/Cổng kết nối` | 216 | `8 cổng 10/100/1000Mbps RJ45 Giegabit tính năng tự động đàm phán, hỗ trợ Auto MDI/MDIX.` |
| `/specifications/Băng tần Wifi` | 151 | `AC1200Mbps` / `AX1800Mbps` / long prose |
| `/specifications/Angten` | 149 | `Ăng-ten ngầm` / `4 Ăng-ten ngoài` |
| `/specifications/Chuẩn kết nối` | 139 | `Chuẩn AC` / `Chuẩn AX (Wifi 6)` |
| `/specifications/Nhu cầu sử dụng` | 111 | `Gia đình` |
| `/specifications/Số thiết bị truy cập` | 105 | `20-30 User` / `30-40 User` |
| `/specifications/Số cổng` | 104 | `8 Cổng` / `16 Cổng` / `5 Cổng` |
| `/specifications/Switch POE` | 104 | `Không tích hợp` |
| `/specifications/Chất liệu vỏ` | 99 | `Vổ Thép` |
| `/specifications/Switch cổng quang` | 96 | `Không tích hợp` |
| `/specifications/Switch quản lý` | 96 | `Unmanaged Switch` |
| `/specifications/Kiểu Switch` | 96 | `Switch Gigabit 1000Mbps` |
| `/specifications/Công nghệ Mesh` | 92 | `EasyMesh` / `Không` |
| `/specifications/Lắp đặt` | 79 | `Để bàn` |
| `/specifications/Chuẩn cắm` | 32 | `USB` / `PCI-E` |
| `/specifications/Tính năng Bluetooth` | 25 | `Tích hợp Bluetooth` / `Không` |
| `/specifications/Cổng giao tiếp` | 23 | `3 port x Giga Lan, 1x Giga Wan, RAM 256MB, 128 Flash.` |
| `/specifications/Hỗ trợ Sim` | 13 | `Hỗ trợ sim đa mạng` |
| `/specifications/Kích thước` | 8 | `cao 350 * rộng 600 * sâu 400 mm` |
| `/specifications/Rack` | 7 | `6U` / `10U` |

### Confirmed obstacles

- **The source category mixes device types.** `networking_devices` contains routers
  (`Chuẩn kết nối`, `Công nghệ Mesh`), switches (`Switch quản lý`, `Kiểu Switch`, `Switch POE`,
  `Số cổng`), **network adapters** (`Chuẩn cắm` = USB/PCI-E), and **rack cabinets** (`Rack` = `6U`,
  `Quạt thông gió`, `Ổ cắm điện`, `Cửa mở`, `Bánh xe`). The four `network.*` attributes apply to
  only `routers, network_switches, access_points, nas_devices` — so a subtype gate is mandatory.
- `Tốc độ LAN` = `Gigabit 1000Mbps` — the canonical `network.lan_speed` is a **string**, so the
  value can be preserved verbatim; but `10/100Mbps` and `Gigabit 1000Mbps` are two different claims.
- `Băng tần Wifi` mixes **band set** (`2.4GHz và 5GHz`) with **aggregate throughput** (`AC1200Mbps`).
  `network.wifi_bands` is a string, so verbatim preservation is safe, but auto-parsing into bands
  is not derivable from the short form.
- `Số thiết bị truy cập` = `20-30 User` — a **range**, and no dictionary attribute exists.
- `Mô tả khác` is a free-text field with wildly varying length — not safely parseable.
- `Kích thước` = `cao 350 * rộng 600 * sâu 400 mm` — labelled dimensions; `physical.dimensions` is a
  string attribute, so verbatim is fine.

---

## A6. thuancomputer / motherboards

- File: `data/processed/thuancomputer/ingest_date=2026-11-01/batch=20261101T043726Z/products_motherboards.json`
- Records: **105**. `specifications` is a dict in **102**, `None` in **3**. `description` str in 97, None in 8.

### Technical-spec leaf paths (n / verbatim values)

| Path | n | Values |
|---|---:|---|
| `/specifications/Kích thước` | 97 | `ATX` / `n/a` |
| `/specifications/Socket` | 92 | `Supports Intel® Core™ Ultra Processors (Series 2) LGA 1851` / `AM5` / `AM4` |
| `/specifications/Khe cắm RAM` | 90 | `4 khe (Tối đa 256GB) DDR5` / `2 khe cắm DDR4 UDIMM` |
| `/specifications/Khe cắm ổ cứng` | 89 | `4 x M.2 slots and 4x SATA 6Gb/s ports` / `1x M.2, 4x SATA 6G` |
| `/specifications/Khe cắm mở rộng` | 81 | `3x PCI-E x16 slot ,1x PCI-E x1 slot` |
| `/specifications/Chipset` | 34 | `AMD A520` / `Intel® B760M` / `Intel B760 Chipset` |
| `/specifications/Model` | 27 | `PRO A520M-S` / `PRIME B760M-F` |
| `/specifications/Cổng xuất hình` | 23 | `1 x HDMI™` |
| `/specifications/Hỗ trợ socket` | 5 | `AMD Ryzen™ Socket AM5 cho dòng 7000, 8000 và 9000` |
| `/specifications/USB` | 5 | `2 x USB 3.2 Gen1 Type-C; 5 x USB 3.2 Gen1 Type-A; 6 x USB 2.0` |
| `/specifications/Hỗ trợ` | 5 | `1 x PCIe 5.0 x16 slot (supports x16 mode); ...` |
| `/specifications/Cổng kết nối` | 4 | `1 x VGA port; 1 x HDMI port` |
| `/specifications/Thương hiệu` | 4 | `MSI` / `Colorful` |
| `/specifications/Hỗ trợ CPU` / `CPU Hỗ trợ` / `CPU hỗ trợ` | 4/2/2 | `Intel 12th,13th,14th` / `Intel Core Ultra Processor (Series 2)` |
| `/specifications/Số khe RAM` | 4 | `4` / `2 Khe DDR4 Tối đa 64GB` / `2 (max 64GB)` |
| `/specifications/Wifi & Bluetooth` / `Kết nối không dây & Bluetooth` | 2/2 | `Wi-Fi 6E, Hỗ trợ Bluetooth ® 5.3**` |
| `/specifications/Hỗ trợ RAM` / `RAM Hỗ trợ` / `RAM hỗ trợ` | 2 each | `2 x DDR5 (Max 96GB)` |
| `/specifications/Mainboard Form Factor` / `Chuẩn mainboard` / `Form` / `Kích thước Main` | 2/1/1/1 | `mATX` / `Micro-ATX` / `ATX Form Factor: 9.6-in x 9.6-in, 24.4 cm x 24.4 cm` |
| `/specifications/Socket CPU` | 2 | `LGA AM4` / `LGA 1851` |
| `/specifications/LAN` | 2 | `2.5 Gigabit LAN 10/100/1000/2500 Mb/giây` |

### Confirmed alias clusters (same concept, many spellings)

| Concept | Confirmed spellings |
|---|---|
| Chipset | `Chipset`, `Chiipset` (typo in source) |
| Socket | `Socket`, `Socket CPU`, `Hỗ trợ socket` |
| CPU support | `Hỗ trợ CPU`, `CPU Hỗ trợ`, `CPU hỗ trợ`, `CPU` |
| RAM support | `Hỗ trợ RAM`, `RAM Hỗ trợ`, `RAM hỗ trợ`, `Loại RAM`, `Loại Ram` |
| Form factor | `Kích thước`, `Kích cỡ`, `Mainboard Form Factor`, `Chuẩn mainboard`, `Form`, `Kích thước Main` |
| Wireless | `Kết nối không dây`, `Kết nối không dây & Bluetooth`, `WIRELESS LAN & BLUETOOTH`, `LAN không dây` |

### Confirmed obstacles

- `Socket` value mixes **socket name** (`AM5`) with **CPU support prose**
  (`Supports Intel® Core™ Ultra Processors (Series 2) LGA 1851`) — one string, two facts.
- `Khe cắm RAM` = `4 khe (Tối đa 256GB) DDR5` bundles **slot count** + **max capacity** + **technology**.
  The dictionary has `memory.slot_count`, `memory.supported_maximum`, `memory.technology` — three
  separate attributes, so this field must be **decomposed**, not scalar-mapped.
- `Khe cắm ổ cứng` = `4 x M.2 slots and 4x SATA 6Gb/s ports` bundles **M.2 count** + **SATA count**.
  Neither has a dictionary attribute (no `motherboard.m2_slot_count`, no `motherboard.sata_port_count`).
- `Kích thước` = `n/a` on some records → must be treated as **absent**, not as a value.
- `Chipset` present on only 34/102 — low coverage, so chipset mapping alone gives ~32% of motherboards.
- `description` duplicates the specs (avg ~311 chars), e.g.
  `Socket: Supports Intel® Core™ Ultra Processors (Series 2) LGA 1851\r\n \tKích thước: ATX\r\n \tKhe cắm RAM: 4 khe (Tối đa 256GB) DDR5\r\n ...`
  → description adds **no new facts** for thuancomputer motherboards; specs are sufficient.

---

## A7. Sibling categories surveyed for cross-checking

| Source | Category | Key-set shape | Note |
|---|---|---|---|
| cellphones | laptop, computer_monitors, mobile_devices, tablet, camera, audio_devices, accessories, printers, televisions, recording_microphone, tech_toys | same flat dict, technical keys mixed with the same catalog metadata keys | metadata key set is source-wide, not category-wide → the exclusion list must be **source-global** |
| fptshop | 12 categories incl. computer_monitors, networking_devices, computer_components | same footer-key pollution in all | confirms a **parser** defect, source-wide |
| hoanghamobile | laptop, computer_monitors, computer_components, mobile_devices, tablet, accessories, audio_devices, smart_home | flat dict, Vietnamese labels | |
| phongvu | 10 categories | **every** category = `parent_product_id` only | confirms a **crawler** defect, source-wide |
| phucanh | 14 categories incl. networking_devices, laptop, computer_monitors, storage_devices | flat dict, Vietnamese labels, 131/408 specs None | |
| thuancomputer | 13 categories incl. motherboards, ram, cpus, power_supplies, computer_cases, cpu_coolers, graphics_cards | flat dict, mixed VN/EN labels, **key-set varies per record** (no fixed schema) | |

### thuancomputer key-set variability (important)

`products_ram.json` shows 8 distinct key-sets across 60 records; `products_cpus.json` shows 6; `products_power_supplies.json` shows 6. **There is no fixed per-category schema** — any thuancomputer normalizer must be **key-driven, not schema-driven**.

---

## A8. Confirmed observations vs candidates vs unresolved

### Confirmed observations (directly measured)

1. All six sources use a **flat** `specifications` dict of scalar leaves. No nested dicts.
2. `specifications` may be `None` (hoanghamobile 58/208, phucanh 131/408, thuancomputer 3/105).
3. cellphones mixes catalog metadata with technical fields **in the same dict**, under a **source-global** key set.
4. fptshop `specifications` contains **no technical fields at all** — only rendered page text.
5. phongvu `specifications` contains **exactly one non-technical key** (`parent_product_id`) in all categories.
6. phongvu technical data is in `description` as `<p>` + `<br>`-separated `Label: value` HTML.
7. thuancomputer has **no fixed key schema** — key sets vary per record.
8. Source categories do **not** align 1:1 with canonical subcategories (phongvu `pc_components` contains mice
   and chairs; phucanh `networking_devices` contains routers, switches, adapters and cabinets).
9. Vietnamese labels are reused with different meanings across manufacturers
   (`Kích thước` = form factor on motherboards but = screen size on monitors).

### Potential mapping candidates (evidence-backed, see matrix in B)

Listed in `_analysis/phase2_normalizer_design/B_mapping_matrix.md`.

### Unresolved cases

| Case | Sources | Reason |
|---|---|---|
| fptshop all technical attributes | fptshop | source extraction defect; no data to normalize |
| phongvu technical attributes from `specifications` | phongvu | only `parent_product_id`; would require description-derived extraction (approved separately, evidence-pinned) |
| aspect ratio, contrast ratio, viewing angle | hoanghamobile, phucanh, thuancomputer | **no dictionary attribute exists** → schema extension proposal |
| RAM slot count / max capacity / technology from one bundled string | thuancomputer, cellphones | needs safe decomposition rules; dictionary attributes exist |
| M.2 slot count, SATA port count | thuancomputer | **no dictionary attribute exists** → schema extension proposal |
| device type for a bare capacity (`256GB`) | cellphones | SSD vs HDD not stated in source |
| `physical.weight` for phongvu | phongvu | description has no weight |
| button count, battery mAh | phongvu | **no dictionary attribute exists** |

---

## A9. Files and scripts used

- `_analysis/tmp_survey/survey.py` — path counter + 3 verbatim samples per path.
- `_analysis/tmp_survey/survey_out.json` — full machine-readable output.
- `_analysis/tmp_survey/out1.txt` — human-readable dump (274 lines).
- Real records read from `data/processed/**` (read-only; nothing under `data/` was modified).
