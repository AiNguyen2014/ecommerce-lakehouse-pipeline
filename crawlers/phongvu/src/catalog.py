"""Phong Vu public discovery contract observed in its frontend on 2026-10-16."""
from urllib.parse import urlparse

import requests

from common.catalog import api_pages
from common.category_aliases import canonical_category
from config.categories import CATEGORIES
from .mapper import map_product


def decode(data):
    if data.get('code') != 200:
        raise ValueError('Phong Vu discovery API did not return success')
    payload = data['data']
    return payload['products'], payload['total']


def parse_item(item, category):
    canonical = item['canonical']
    if not canonical or any(c in canonical for c in '/?#:'):
        raise ValueError('Unexpected Phong Vu canonical product path')
    return dict(category=canonical_category(category),
                product_id=item['sku'], sku=item['sku'], name=item['name'],
                specifications={'parent_product_id':item.get('productId')},
                brand=item.get('brandName'), product_url='https://phongvu.vn/' + canonical,
                price=int(item['latestPrice']) if item.get('latestPrice') is not None else None,
                original_price=int(item['supplierRetailPrice']) if item.get('supplierRetailPrice') is not None else None,
                discount_percent=item.get('discountPercent'), stock_quantity=item.get('totalAvailable'),
                description=item.get('shortDescription'), rating=item.get('averageRating'),
                is_pre_order=item.get('isPreOrder',False), image_url=item.get('imageUrl'))


def run(ctx):
    args = ctx.args
    slug = urlparse(CATEGORIES[args.category]['url']).path
    def request(number):
        return ('https://discovery.tekoapis.com/api/v2/search-skus-v2',
                {'terminalId':4,'smartActivationClientAppId':'be49a8bb-12dd-4f77-b6f5-6f6c845e3f2e',
                 'isNewVisitorOnly':True,'page':number,'pageSize':40,'slug':slug,'filter':{},
                 'sorting':{'sort':'SORT_BY_CREATED_AT','order':'ORDER_BY_DESCENDING'},
                 'returnFilterable':[],'isNeedFeaturedProducts':True})
    with requests.Session() as session:
        session.headers.update({'User-Agent':'Mozilla/5.0', 'Origin':'https://phongvu.vn'})
        for number, items in api_pages(ctx, session, request, decode):
            new = 0
            for item in items:
                ctx.items_seen += 1
                product = parse_item(item, args.category)
                if ctx.queue.add('seen',str(product['sku']),{}):
                    new += 1
                    ctx.emit(map_product(product))
            if not new:
                raise ValueError('Phong Vu API repeated products without progress')
            ctx.finish_page(number)
