"""Collect top-level spec keys per source with sample values, excluding obvious noise."""
import json
from collections import Counter, defaultdict
from pathlib import Path

root = Path('D:/lakehouse-pipelines/data/processed')

NOISE = {
    'parent_product_id', 'ads_base_image', 'basic', 'full_by_group', 'id', 'image',
    'msrp_display_actual_price_type', 'msrp_enabled', 'options_container', 'product_condition',
    'product_id', 'small_image', 'status', 'url_key', 'url_path', 'meta_title', 'meta_image',
    'flash_sale_price', 'product_feed_type', 'tag_sforum', 'tien_coc', 'flash_sale_from',
    'change_layout_preorder', 'title_price', 'smember_sms', 'short_description_hidden_time',
    'short_description_show_time', 'tax_vat', 'warranty_information', 'bao_hanh_1_doi_1',
    'sim_special_group', 'product_state', 'mobile_accessory_type', 'use_smd_colorswatch',
    'thumbnail_label', 'image_label', 'small_image_label', 'phone_accessory_brands',
    'key_selling_points', 'included_accessories', 'promotion_percent', 'msrp', 'gia_vo_doi',
    'related_name', 'dimensions', 'short_description', 'discount_price', 'final_sale_price',
    'best_discount_price', 'special_price', 'coupon_value', 'hc_minimum_down_payment',
    'hc_maximum_down_payment', 'fe_minimum_down_payment', 'visibility', 'allow_cart_types',
    'cost', 'special_from_date', 'op_dan_dong_iphone', 'for_product',
}

per_src = defaultdict(Counter)
sample = {}
for p in sorted(root.glob('*/*/*/products_*.json')):
    src = p.parts[4]
    for line in open(p, encoding='utf-8'):
        line = line.strip()
        if not line:
            continue
        rec = json.loads(line)
        spec = rec.get('specifications')
        if not isinstance(spec, dict):
            continue
        for k, v in spec.items():
            if k in NOISE:
                continue
            per_src[src][k] += 1
            key = (src, k)
            sv = None
            if isinstance(v, str) and v.strip() and len(v.strip()) < 80:
                sv = v.strip()
            elif isinstance(v, (int, float, bool)) or v is None:
                sv = repr(v)
            elif isinstance(v, list) and v and isinstance(v[0], str) and len(v[0]) < 80:
                sv = '[' + v[0] + ']'
            elif isinstance(v, dict) and v:
                sv = '{' + list(v.keys())[0] + ',...}'
            if key not in sample and sv is not None:
                sample[key] = sv

out = []
for src in sorted(per_src):
    out.append(f'===== {src} =====')
    for k, c in sorted(per_src[src].items(), key=lambda x: -x[1]):
        out.append(f'{c:6d}  {k!r}  e.g. {sample.get((src, k), "")!r}')
    out.append('')
Path('D:/lakehouse-pipelines/_analysis/tech_keys.txt').write_text('\n'.join(out), encoding='utf-8')
print('sources:', sorted(per_src))
for src in sorted(per_src):
    print(src, 'distinct spec keys:', len(per_src[src]))
