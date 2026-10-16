"""Full FPT category via observed skipCount API and existing detail parser."""
from hashlib import sha256
from urllib.parse import urljoin, urlparse

from common.catalog import api_pages
from config.categories import CATEGORIES
from .crawler import build_session, fetch_html
from .parser import parse_product_detail_page
from .mapper import map_product


def decode(data):
    if data.get('validSlug') is False:
        raise ValueError('FPT category slug is invalid')
    return data['items'], data['totalCount']


def product_url(item):
    url = urljoin('https://fptshop.com.vn/', item['slug'])
    parsed = urlparse(url)
    if (parsed.scheme != 'https' or parsed.hostname != 'fptshop.com.vn' or
            parsed.username or parsed.password or parsed.port not in (None,443)):
        raise ValueError('FPT product URL is outside retailer')
    return url


def run(ctx):
    args = ctx.args
    slug = urlparse(CATEGORIES[args.category]['url']).path.strip('/')
    def request(number):
        return ('https://papi.fptshop.com.vn/gw/v1/public/fulltext-search-service/category',
                {'skipCount':(number-1)*24,'maxResultCount':24,'sortMethod':'noi-bat',
                 'slug':slug,'categoryType':'category','location':{}})
    with build_session() as session:
        session.headers['Origin'] = 'https://fptshop.com.vn'
        for number, items in api_pages(ctx, session, request, decode):
            new = 0
            for item in items:
                ctx.items_seen += 1
                url = product_url(item)
                if not ctx.queue.add('seen',url,{}):
                    continue
                new += 1
                path = ctx.raw_dir / 'details' / (sha256(url.encode()).hexdigest() + '.html')
                if not path.exists():
                    if args.parse_only:
                        raise FileNotFoundError(path)
                    ctx.before_request()
                    html = fetch_html(url,session=session,timeout=args.timeout,max_retries=args.max_retries)
                    if not html:
                        raise ValueError('FPT detail missing; refusing a partial catalog')
                    ctx.save_raw(path,html)
                ctx.check()
                product = parse_product_detail_page(path.read_text(encoding='utf-8'),url,args.category)
                if not product:
                    raise ValueError('FPT detail could not be parsed')
                ctx.emit(map_product(product))
                ctx.check()
            if not new:
                raise ValueError('FPT API repeated products without progress')
            ctx.finish_page(number)
