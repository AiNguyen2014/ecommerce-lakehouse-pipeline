"""Finite, read-only cohort research. Never opens or advances an incremental ledger."""
import argparse
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from common.resources import HostLock, MemoryGuard, ResourceLimitError, free_disk_gb
from config.categories import CATEGORIES
from .crawler import build_session, fetch_html
from .incremental import validate_detail
from .incremental_state import NAMESPACE, digest, file_digest, identity, listing_fingerprint, record_fingerprint
from .mapper import map_product
from .parser import normalize_url, parse_listing, parse_product_detail


def read_cohort(path):
    cohort = json.loads(Path(path).read_text(encoding='utf-8'))
    if cohort.get('namespace') != NAMESPACE or len(cohort.get('items', [])) != 3:
        raise ValueError('Observation requires the three-item Phuc Anh laptop baseline')
    observed = cohort.get('observed_at')
    if type(observed) not in (int, float) or not math.isfinite(observed) or observed < 0:
        raise ValueError('Invalid baseline timestamp')
    keys = set()
    for item in cohort['items']:
        product = item['product']
        url = product.get('product_url')
        if (not url or normalize_url(url) != url or product.get('category') != 'laptop'
                or not str(product.get('product_id', '')).isdigit()
                or identity(product) != item.get('key') or item['key'] in keys
                or record_fingerprint(map_product(product)) != item.get('record_fingerprint')
                or len(item.get('listing_fingerprint', '')) != 64):
            raise ValueError('Invalid, duplicate or inconsistent cohort identity/fingerprint')
        keys.add(item['key'])
    return cohort


def observe(baseline_path, output_root, hours, *, now=None, min_free_disk_gb=2):
    if type(hours) is not int or hours not in (24, 48, 72):
        raise ValueError('Only the three approved observation stages are supported')
    cohort = read_cohort(baseline_path)
    now = time.time() if now is None else now
    due_at = cohort['observed_at'] + hours * 3600
    if now < due_at:
        raise ValueError('Observation is not due yet; no HTTP request made')
    contract = digest({'cohort': cohort, 'hours': hours, 'policy': 'fixed-three-detail-audit-v1'})
    directory = Path(output_root) / f'{hours}h'
    report_path = directory / 'report.json'
    with HostLock():
        if report_path.exists():
            report = json.loads(report_path.read_text(encoding='utf-8'))
            if report.get('contract') != contract or report.get('status') != 'success':
                raise ValueError('Observation report belongs to a different contract')
            for relative, checksum in report['raw_sha256'].items():
                path = (directory / relative).resolve()
                if not path.is_relative_to(directory.resolve()) or file_digest(path) != checksum:
                    raise ValueError('Observation raw integrity check failed')
            return {'status': 'success', 'replay': True, 'http_requests': 0, 'report': str(report_path)}
        if free_disk_gb(directory) < min_free_disk_gb:
            raise ResourceLimitError('Insufficient disk for observation')
        guard = MemoryGuard(512)
        guard.check()
        directory.mkdir(parents=True, exist_ok=True)
        metrics = {'http_requests': 0, 'decoded_body_bytes': 0}
        raw_hashes = {}
        rows = []
        with build_session() as session:
            def count_response(response, **kwargs):
                metrics['http_requests'] += 1
                metrics['decoded_body_bytes'] += len(response.content)
            session.hooks['response'].append(count_response)

            def get(url, relative):
                guard.check()
                html = fetch_html(url, session, timeout=25, max_retries=0, delay=1.5)
                if len(html.encode('utf-8')) > 6 * 1024 * 1024:
                    raise ResourceLimitError('Observation HTML exceeds 6 MiB')
                path = directory / relative
                path.write_text(html, encoding='utf-8')
                raw_hashes[relative] = file_digest(path)
                guard.check()
                return html

            listings = parse_listing(get(CATEGORIES['laptop']['url'], 'listing.html'), 'laptop')
            if not listings:
                raise ValueError('Empty/challenge listing is not a successful observation')
            listings = {identity(p): p for p in listings}
            stamp = datetime.fromtimestamp(now, timezone.utc)
            for item in cohort['items']:
                old = item['product']
                listing = listings.get(item['key'])
                product = dict(old)
                if listing:
                    # Audit the frozen URL even when the same ID changes its listing URL.
                    product.update({k: v for k, v in listing.items() if k != 'product_url'
                                    and (v is not None or k in ('price', 'original_price'))})
                relative = item['key'].replace(':', '-') + '.html'
                html = get(old['product_url'], relative)
                validate_detail(directory / relative, old)
                product = parse_product_detail(html, product)
                if str(product.get('product_id')) != str(old['product_id']):
                    raise ValueError('Detail identity differs from frozen cohort')
                record = map_product(product, stamp)
                previous = map_product(old, stamp)
                changed_fields = [k for k in previous if k != 'crawler_at' and previous[k] != record[k]]
                rows.append({'key': item['key'], 'product_url': old['product_url'],
                             'listing_observed': listing is not None,
                             'listing_changed': listing_fingerprint(listing) != item['listing_fingerprint'] if listing else None,
                             'listing_url_changed': listing['product_url'] != old['product_url'] if listing else None,
                             'record_changed': record_fingerprint(record) != item['record_fingerprint'],
                             'changed_fields': changed_fields, 'record': record})
        report = {'status': 'success', 'contract': contract, 'namespace': NAMESPACE,
                  'baseline_at': cohort['observed_at'], 'due_at': due_at, 'observed_at': now,
                  'lateness_seconds': round(now - due_at, 3), 'hours': hours, 'items': rows,
                  'metrics': metrics | {'sampled_peak_rss_mb': round(guard.peak_rss_mb, 2)},
                  'raw_sha256': raw_hashes, 'delisting_enabled': False, 'coverage_complete': False}
        temporary = report_path.with_suffix('.tmp')
        with temporary.open('w', encoding='utf-8') as handle:
            json.dump(report, handle, ensure_ascii=False, allow_nan=False, indent=2)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, report_path)
        return {'status': 'success', 'replay': False, 'http_requests': metrics['http_requests'],
                'report': str(report_path)}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline', type=Path, required=True)
    parser.add_argument('--output-root', type=Path, required=True)
    parser.add_argument('--hours', type=int, choices=(24, 48, 72), required=True)
    args = parser.parse_args()
    print(json.dumps(observe(args.baseline, args.output_root, args.hours), ensure_ascii=True))
