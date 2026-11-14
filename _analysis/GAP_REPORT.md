# Spec-Key → Canonical Attribute — Coverage & Gap Report

_Seed map: `role_map.json` (literal top-level spec keys → silver v2 dictionary `attribute_id`).
Measured: `measure_coverage.py` → `coverage_report.json`. Dictionary: 73 canonical attributes
(`silver_release_candidate.json`). All 6 processed sources, 341 files, 179,270 records._

## What the map does

One **literal spec key** per source (ASCII for cellphones/fptshop; Vietnamese-with-diacritics
for hoanghamobile/phucanh/thuancomputer) → one of the 73 existing `attribute_id`s, or `UNMAPPED`
(raw preserved, never dropped). Targets were validated against the frozen dictionary — **no
invented IDs**. This is a *seed for extraction + coverage measurement*, not yet wired into the
frozen v2 config.

## Headline numbers (distinct spec keys / leaf-value occurrences)

| Source | Distinct keys | In map | Mapped value% | Nature of the bulk of "missed" |
|---|---:|---:|---:|---|
| cellphones | 1501 | 26 | 5.2% | **site-noise** (image/meta/price keys ~37k each) |
| fptshop | 4260 | 7 | 0.6% | **footer/marketing text** as keys (4564 each) |
| hoanghamobile | 2370 | 53 | 36.6% | genuine secondary technical keys |
| phongvu | 1 | 1 | 0.0% | **specs are not in `specifications` at all** |
| phucanh | 401 | 94 | 58.0% | genuine secondary technical keys |
| thuancomputer | 1260 | 60 | 34.8% | genuine secondary technical keys |

> **Why "mapped value%" is low for cellphones/fptshop:** the overwhelming share of spec
> leaf-values is *noise* (product images, meta tags, price duplicates, footer text), not
> technical attributes. Their real spec values live elsewhere (see strategy below), so a low
> % here is expected and **correctly left UNMAPPED**, not a defect in the map.

## Root-cause by source — the three distinct data shapes

1. **cellphones & fptshop — flat `specifications`, but values are mixed bag.**
   - Technical keys ARE present (`cpu`, `gpu`, `display_size`, `os_version`, `Tốc độ đọc`…)
     and are mapped. The 94.8%/99.4% "missed" is noise; nothing useful is lost by staying
     UNMAPPED.
   - FPT Shop additionally embeds specs **inside `product_name`** for several categories
     (`"…i5 12400F / RAM 16GB / SSD 512GB / 650W / RTX 3050 6GB"`). Those are only extractable
     via a **name-grammar parser**, not a key map.

2. **phongvu — no usable specs in `specifications`.**
   - The **entire** spec block is just `parent_product_id` (99,879 records, one key).
   - All technical detail (CPU/RAM/storage/OS) is embedded in **`product_name`** and in the
     parent product record. Extraction requires a **name-grammar parser** + optional
     parent-record join. A key map contributes nothing here by design.

3. **hoanghamobile / phucanh / thuancomputer — rich, clean flat `specifications`.**
   - Best key-map coverage (34–58% value, all genuinely technical). The remaining unmapped
     keys are the *long tail* (hundreds of low-frequency keys per source) plus non-dictionary
     concepts (warranty, color, features).

## Remaining unmapped, ranked by value to add next

- **phucanh** (highest ROI): `Khe cắm ổ cứng`, `Loa tích hợp`, `Đèn bàn phím`,
  `Tính năng đặc biệt`, `Mô tả khác`, `Xuất xứ`, `Kiểu dáng`, `Nhu cầu`,
  `Phụ kiện kèm theo` — mostly non-dictionary (→ stay UNMAPPED) but worth a deliberate
  `UNMAPPED_*` tag so they're accounted-for, not silently missed.
- **thuancomputer**: `Cổng cắm kết nối`, `Hỗ trợ`, `Loại case`, `Loại vòng bi`,
  `Khe cắm mở rộng`, `Bộ tản nhiệt`, `Tốc độ bơm`, `Tốc độ định mức` — cooling/PSU long
  tail; most map to `UNMAPPED` (no matching attribute), `Cổng cắm kết nối`→`connectivity.interfaces`.
- **hoanghamobile**: `Định vị`(GPS)→`connectivity.wireless`, `Góc nhìn`→`display.aspect_ratio`
  (already added), `Chất liệu`/`Âm thanh`→`UNMAPPED`.

## Recommended next step (decision needed)

The key map captures **flat `specifications`** well for the 3 VN-retail sources. The two
remaining extraction gaps are structural, not key-based:

| Gap | Source | Fix |
|---|---|---|
| Specs in `product_name` | fptshop, phongvu | add a **name-grammar parser** (regex per category) that emits the *same* attribute_ids, so raw `specifications` stays untouched |
| phongvu `parent_product_id` join | phongvu | optional join to parent record — only if a parent dataset exists; else parse the name |

I did **not** modify any frozen config, crawler, or the 73-attribute dictionary. Everything
lives in `_analysis/`. Say the word and I'll (a) finalize `UNMAPPED_*` tags for the
accounted-for non-dictionary keys, and/or (b) start the name-grammar parser for
fptshop/phongvu.
