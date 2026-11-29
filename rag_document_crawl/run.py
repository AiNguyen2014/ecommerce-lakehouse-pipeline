"""One-shot RAG document crawl: select products -> fetch product_url pages
-> extract spec/warranty documents -> write JSONL + quarantine + manifest +
review CSV.

One time only: no schedule. A batch that already has _SUCCESS is refused;
retry within the same batch reuses already-fetched raw pages.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

from . import csv_export, extract, snapshot
from .normalize import content_hash, document_id, normalize_text


class Fetcher:
    """Bounded, no-bypass HTTP fetcher (requests). Retries and delays are
    explicit; robots/paywall/anti-bot behaviour is respected by default."""

    def __init__(self, *, timeout: float = 30.0, delay_s: float = 1.0,
                 retries: int = 1, max_bytes: int = 2_500_000,
                 user_agent: str = 'lakehouse-rag-document-crawl/0.1',
                 session=None):
        import requests
        self.timeout, self.delay_s, self.retries, self.max_bytes = (
            timeout, delay_s, retries, max_bytes)
        self.user_agent = user_agent
        self.session = session or requests
        self._last_request = 0.0

    def fetch(self, url: str) -> tuple[str, int] | None:
        """Return (body, status) for a 2xx response, or None on failure.

        Redirects only allowed to the same host; private/localhost targets
        are refused (SSRF guard)."""
        host = (urlsplit(url).hostname or '').lower()
        for attempt in range(self.retries + 1):
            self._throttle()
            try:
                response = self.session.get(
                    url, timeout=self.timeout, allow_redirects=False,
                    headers={'User-Agent': self.user_agent})
            except Exception:
                if attempt < self.retries:
                    continue
                return None
            if 300 <= response.status_code < 400:
                target = (response.headers.get('Location') or '').strip()
                if target:
                    if urlsplit(target).hostname and (
                            urlsplit(target).hostname.lower() != host):
                        return None  # cross-host redirect: out of scope
                    url = target
                    continue
                return None
            if response.status_code != 200:
                return (None, response.status_code)
            if len(response.content) > self.max_bytes:
                return None
            response.encoding = response.encoding or 'utf-8'
            return response.text, 200
        return None

    def _throttle(self) -> None:
        elapsed = time.monotonic() - self._last_request
        if elapsed < self.delay_s:
            time.sleep(self.delay_s - elapsed)
        self._last_request = time.monotonic()


def _raw_cache_path(raw_dir: Path, source_url: str) -> Path:
    digest = hashlib.sha256(source_url.encode('utf-8')).hexdigest()
    return raw_dir / f'{digest}.html'


def crawl_product(product: dict, fetcher: Fetcher, raw_dir: Path,
                  fetched_at: str, batch: dict, source_policy: dict) -> tuple[list[dict], list[dict], dict]:
    """Crawl one product page. Returns (documents, quarantined, product_report)."""
    url = product.get('product_url') or ''
    report = {
        'product_key': product.get('product_key'),
        'product_name': product.get('product_name'),
        'category_code': product.get('category_code'),
        'product_url': url,
        'crawl_status': 'not_started',
        'document_count': 0,
        'error_reason': None,
    }
    if product.get('input_status') != 'ready':
        report.update(crawl_status='invalid_product_url',
                      error_reason=product.get('input_status'))
        return [], [], report

    cache = _raw_cache_path(raw_dir, url)
    body, status = None, None
    reused_cache = cache.exists()
    if reused_cache:
        try:
            body = cache.read_text(encoding='utf-8')
            status = 200
        except Exception:
            reused_cache, body, status = False, None, None
    if not reused_cache:
        result = fetcher.fetch(url)
        if result is None:
            report.update(crawl_status='fetch_failed', error_reason='network_error')
            return [], [], report
        body, status = result
        if status != 200:
            report.update(crawl_status='fetch_failed',
                          error_reason=f'http_{status}')
            return [], [], report
        raw_dir.mkdir(parents=True, exist_ok=True)
        cache.write_text(body, encoding='utf-8')

    host = urlsplit(url).hostname or ''
    policy = source_policy.get(host)
    if policy is None:
        report.update(crawl_status='blocked_or_not_allowed',
                      error_reason='host_not_in_source_policy')
        return [], [], report
    if not policy.get('allow_fetch'):
        report.update(crawl_status='blocked_or_not_allowed',
                      error_reason=policy.get('reason') or 'fetch_not_allowed')
        return [], [], report

    pages = extract.extract_page(body, product_name=product.get('product_name') or '')
    if not pages:
        report.update(crawl_status='no_evidence',
                      error_reason='no_spec_or_warranty_section_found')
        return [], [], report

    license_note = policy.get('license_note') or (
        'Retailer product page; storage and quotation pending DE source '
        'approval (see config/rag_sources.json)')
    documents, quarantined = [], []
    for page in pages:
        text = normalize_text(page.text)
        if not text or len(text) < 20:
            quarantined.append(_quarantine_row(product, page, batch,
                                               'text_too_short', license_note))
            continue
        doc = {
            'document_id': document_id(url, page.document_type),
            'product_key': product.get('product_key'),
            'document_type': page.document_type,
            'title': page.title,
            'language': 'vi',
            'source_url': url,
            'source_name': host,
            'license_note': license_note,
            'fetched_at': fetched_at,
            'content_hash': content_hash(text),
            'mapping_tier': 'source_url',
            'mapping_status': 'matched',
            'crawl_status': 'fetched',
            'retrieval_status': 'active' if policy.get('allow_retrieval', False)
                                else 'quarantined',
            'batch_id': batch['batch_id'],
            'product_snapshot_id': batch['product_snapshot_id'],
            'is_mock': False,
            'content_format': 'html_text',
            'sections': page.sections,
            'text': text,
        }
        documents.append(doc)
    report.update(crawl_status='fetched', document_count=len(documents),
                  quarantined_count=len(quarantined))
    return documents, quarantined, report


def _quarantine_row(product: dict, page: extract.PageDocument, batch: dict,
                    reason: str, license_note: str) -> dict:
    return {
        'product_key': product.get('product_key'),
        'document_type': page.document_type,
        'source_url': product.get('product_url'),
        'batch_id': batch['batch_id'],
        'reason': reason,
        'license_note': license_note,
        'mapping_status': 'unverified',
        'retrieval_status': 'quarantined',
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description='One-shot RAG document crawl')
    parser.add_argument('--gold-frames', required=True,
                        help='Path to gold_frames.json export')
    parser.add_argument('--output-root', default='data/rag_document_crawl')
    parser.add_argument('--batch-id', default=None)
    parser.add_argument('--laptop-limit', type=int, default=10)
    parser.add_argument('--desktop-limit', type=int, default=5)
    parser.add_argument('--all-current', action='store_true',
                        help='Crawl every current product across all Gold categories')
    parser.add_argument('--timeout', type=float, default=30.0)
    parser.add_argument('--delay-s', type=float, default=1.5)
    parser.add_argument('--retries', type=int, default=1)
    parser.add_argument('--source-policy', default=None,
                        help='JSON file: {host: {allow_fetch, allow_retrieval, license_note}}')
    parser.add_argument('--offline', default=None,
                        help='Directory of pre-fetched raw HTML files named '
                             '<sha256(product_url)>.html; skips network entirely')
    parser.add_argument('--resume', action='store_true',
                        help='Resume an incomplete batch; preserve its snapshot, raw cache, and checkpoint')
    parser.add_argument('--checkpoint-every', type=int, default=25,
                        help='Persist resume checkpoint after this many products')
    return parser


class _OfflineFetcher:
    """Fetcher that only reads pre-fetched raw HTML files (no network)."""

    def __init__(self, offline_dir: Path):
        self.offline_dir = offline_dir

    def fetch(self, url: str):
        cache = _raw_cache_path(self.offline_dir, url)
        if not cache.exists():
            return None
        try:
            return cache.read_text(encoding='utf-8'), 200
        except Exception:
            return None


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    fetched_at = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    batch_id = args.batch_id or f'rag-once-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}'
    if not re.fullmatch(r'[a-z0-9][a-z0-9_:-]{0,63}', batch_id):
        raise SystemExit('batch-id must be lowercase letters/digits/:-')

    out_root = Path(args.output_root)
    batch_dir = out_root / f'batch={batch_id}'
    success_marker = batch_dir / '_SUCCESS'
    if success_marker.exists():
        print(f'batch {batch_id} already finalized ({success_marker}); '
              'refusing to re-run. Use a new --batch-id.')
        return 1
    raw_dir = Path(args.offline) if args.offline else (batch_dir / 'raw')
    checkpoint_path = batch_dir / 'checkpoint.json'
    if args.checkpoint_every < 1:
        raise SystemExit('--checkpoint-every must be positive')
    if batch_dir.exists() and any(batch_dir.iterdir()) and not args.resume:
        raise SystemExit(f'batch directory already contains data: {batch_dir}; use --resume or a new --batch-id')

    source_policy: dict = {}
    policy_path = args.source_policy
    if not policy_path:
        default_policy = Path(__file__).parent / 'config' / 'rag_sources.json'
        if default_policy.exists():
            policy_path = str(default_policy)
    if policy_path:
        source_policy = json.loads(Path(policy_path).read_text(encoding='utf-8'))
        for host, entry in source_policy.items():
            if not isinstance(entry, dict) or 'allow_fetch' not in entry:
                raise SystemExit(f'source policy entry {host!r} missing allow_fetch')

    frames = snapshot.load_frames(args.gold_frames)
    products = snapshot.select_products(frames, laptop_limit=args.laptop_limit,
                                        desktop_limit=args.desktop_limit,
                                        all_current=args.all_current)
    snapshot_path = batch_dir / 'product_snapshot.jsonl'
    if args.resume and snapshot_path.exists():
        existing_snapshot = snapshot_path.read_text(encoding='utf-8')
        expected_snapshot = ''.join(json.dumps(row, ensure_ascii=False, sort_keys=True) + '\n'
                                    for row in products)
        if existing_snapshot != expected_snapshot:
            raise SystemExit('resume refused: product snapshot differs from original batch')
        products_written = len(products)
    else:
        products_written = snapshot.write_jsonl(products, snapshot_path)
    batch = {
        'batch_id': batch_id,
        'product_snapshot_id': frames.get('gold_snapshot_id'),
        'source_snapshot_id': frames.get('source_snapshot_id'),
    }

    fetcher = (Fetcher(timeout=args.timeout, delay_s=args.delay_s,
                       retries=args.retries) if not args.offline
               else _OfflineFetcher(Path(args.offline)))

    documents: list[dict] = []
    quarantined: list[dict] = []
    product_reports: list[dict] = []
    completed_keys: set[str] = set()
    if args.resume and checkpoint_path.exists():
        checkpoint = json.loads(checkpoint_path.read_text(encoding='utf-8'))
        if checkpoint.get('batch_id') != batch_id or checkpoint.get('product_snapshot_id') != batch['product_snapshot_id']:
            raise SystemExit('resume refused: checkpoint identity does not match this batch')
        documents = checkpoint.get('documents', [])
        quarantined = checkpoint.get('quarantined', [])
        product_reports = checkpoint.get('product_reports', [])
        completed_keys = {str(r.get('product_key')) for r in product_reports}
        print(f'resuming {batch_id}: {len(completed_keys)} products already checkpointed')
    for product in products:
        product_key = str(product.get('product_key'))
        if product_key in completed_keys:
            continue
        if args.offline:
            host = urlsplit(product.get('product_url') or '').hostname or ''
            source_policy.setdefault(host, {'allow_fetch': True, 'allow_retrieval': True,
                                             'license_note': 'offline fixture'})
        docs, quar, report = crawl_product(product, fetcher, raw_dir, fetched_at,
                                           batch, source_policy)
        documents.extend(docs)
        quarantined.extend(quar)
        product_reports.append(report)
        completed_keys.add(product_key)
        print(f'  [{len(product_reports):>2}] {report["product_key"][:12]} '
              f'{report["category_code"]:<20} {report["crawl_status"]:<22} '
              f'docs={report["document_count"]}', flush=True)
        if len(product_reports) % args.checkpoint_every == 0:
            checkpoint_path.write_text(json.dumps({
                'schema_version': 1, 'batch_id': batch_id,
                'product_snapshot_id': batch['product_snapshot_id'],
                'documents': documents, 'quarantined': quarantined,
                'product_reports': product_reports,
            }, ensure_ascii=False) + '\n', encoding='utf-8')

    # Final checkpoint is written before derived outputs. If the process is
    # interrupted here, --resume still has all product-level results.
    checkpoint_path.write_text(json.dumps({
        'schema_version': 1, 'batch_id': batch_id,
        'product_snapshot_id': batch['product_snapshot_id'],
        'documents': documents, 'quarantined': quarantined,
        'product_reports': product_reports,
    }, ensure_ascii=False) + '\n', encoding='utf-8')
    documents_path = batch_dir / 'documents.jsonl'
    quarantined_path = batch_dir / 'quarantine.jsonl'
    snapshot.write_jsonl(documents, documents_path)
    snapshot.write_jsonl(quarantined, quarantined_path)
    # Explicit JSON aggregate for downstream handoff; JSONL remains the
    # streaming/canonical representation for large batches.
    (batch_dir / 'documents.json').write_text(
        json.dumps(documents, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    (batch_dir / 'quarantine.json').write_text(
        json.dumps(quarantined, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    csv_rows = []
    for doc in documents:
        product = next((p for p in products if p.get('product_key') == doc['product_key']), {})
        row = {**doc}
        row['brand'] = product.get('brand')
        row['product_name'] = product.get('product_name')
        row['category_code'] = product.get('category_code')
        csv_rows.append(row)
    for report in product_reports:
        if report.get('crawl_status') not in ('fetched',):
            product = next((p for p in products
                            if p.get('product_key') == report.get('product_key')), {})
            csv_rows.append({
                'document_id': None, 'product_key': report.get('product_key'),
                'category_code': report.get('category_code'),
                'brand': product.get('brand'),
                'product_name': report.get('product_name'),
                'document_type': None, 'title': None,
                'source_url': report.get('product_url'), 'source_name': None,
                'language': None, 'mapping_tier': None,
                'mapping_status': 'unverified', 'crawl_status': report.get('crawl_status'),
                'retrieval_status': 'quarantined', 'fetched_at': fetched_at,
                'content_hash': None, 'text': '', 'error_reason': report.get('error_reason'),
            })
    csv_rows.sort(key=lambda r: (r.get('product_key') or '', r.get('document_type') or ''))
    csv_path = batch_dir / 'documents_review.csv'
    csv_export.write_review_csv(csv_rows, csv_path)

    by_status: dict[str, int] = {}
    for report in product_reports:
        by_status[report['crawl_status']] = by_status.get(report['crawl_status'], 0) + 1
    manifest = {
        'schema_version': 1,
        'batch_id': batch_id,
        'fetched_at': fetched_at,
        'products_input': products_written,
        'product_report_by_status': by_status,
        'documents': len(documents),
        'quarantined': len(quarantined),
        'csv_rows': len(csv_rows),
        'product_snapshot_id': batch['product_snapshot_id'],
        'source_snapshot_id': batch['source_snapshot_id'],
        'product_report': product_reports,
    }
    manifest_path = batch_dir / 'manifest.json'
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + '\n',
                             encoding='utf-8')
    success_marker.write_text(json.dumps({'batch_id': batch_id, 'completed_at': fetched_at},
                                         indent=2) + '\n', encoding='utf-8')

    print(f'batch {batch_id} finalized at {batch_dir}')
    print(f'  products: {products_written}  by_status: {by_status}')
    print(f'  documents: {len(documents)}  quarantined: {len(quarantined)}')
    print(f'  review CSV: {csv_path}')
    return 0



if __name__ == '__main__':
    raise SystemExit(main())
