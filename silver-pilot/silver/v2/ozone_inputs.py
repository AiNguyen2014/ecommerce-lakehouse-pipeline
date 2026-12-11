"""Ozone Bronze reader: discover committed transfer units, stage pinned bytes, stream observations.

The transfer DAG (lakehouse_transfer) commits one Ozone prefix per source/category:
    source={s}/ingest_date={d}/batch_id={b}/category={c}/
        products.jsonl            # the Bronze data
        transfer_manifest.json    # schema_version 2, pins file.sha256 + size_bytes
        _SUCCESS                  # commit marker

This module never trusts the data path alone: a unit is usable only when the
marker and manifest exist, the manifest fields agree with the prefix, and the
object size/hash match the manifest pin. Staging downloads the pinned bytes to
a local root and verifies them again, so the bounded streaming reader in
``file_observations`` is the single place that reads Bronze content.

Attribute mappings stay gated exactly as in the frozen config: an Ozone unit
only carries a real ``file_id`` when it matches a ``verified_local`` snapshot
descriptor (same 4-tuple + sha256). Units without a snapshot match are still
processed (products, taxonomy, quarantine, history) but no guarded mapping
fires for them - the config's "guarded on profiled snapshot" invariant is not
relaxed here.
"""
import hashlib
import json
import os
import re
from pathlib import Path
from urllib.parse import urlsplit

from . import core, inputs


class OzoneInputError(ValueError):
    pass


def env_client(*, endpoint=None, bucket=None, access_key=None, secret_key=None):
    """boto3 S3 client for Ozone S3G. Defaults follow bronze_s3_probe."""
    import boto3
    from botocore.config import Config
    endpoint = endpoint or os.getenv('OZONE_S3_ENDPOINT', 'http://ozone-s3g:9878')
    access_key = access_key or os.getenv('AWS_ACCESS_KEY_ID')
    secret_key = secret_key or os.getenv('AWS_SECRET_ACCESS_KEY')
    if not access_key or not secret_key:
        raise OzoneInputError('ozone:credentials_missing')
    parsed = urlsplit(endpoint)
    if parsed.scheme not in ('http', 'https') or not parsed.hostname:
        raise OzoneInputError('ozone:endpoint_invalid')
    return boto3.client(
        's3', endpoint_url=endpoint,
        region_name=os.getenv('OZONE_S3_REGION', 'us-east-1'),
        aws_access_key_id=access_key, aws_secret_access_key=secret_key,
        config=Config(signature_version='s3v4', s3={'addressing_style': 'path'},
                      connect_timeout=int(os.getenv('OZONE_S3_CONNECT_TIMEOUT', '30')),
                      read_timeout=int(os.getenv('OZONE_S3_READ_TIMEOUT', '180')),
                      retries={'mode': 'standard', 'total_max_attempts': 4}))


class OzoneStore:
    """Minimal committed-prefix reader over one Ozone S3 bucket."""

    def __init__(self, client, bucket):
        self.client = client
        self.bucket = bucket

    def head(self, key):
        resp = self.client.head_object(Bucket=self.bucket, Key=key)
        meta = {k.title(): v for k, v in resp.get('Metadata', {}).items()}
        return {'size': resp['ContentLength'], 'sha256': meta.get('Sha256'),
                'etag': resp.get('ETag')}

    def get_json(self, key):
        body = self.client.get_object(Bucket=self.bucket, Key=key)['Body'].read()
        return json.loads(body.decode('utf-8'))

    def get_bytes(self, key):
        return self.client.get_object(Bucket=self.bucket, Key=key)['Body'].read()

    def list_committed(self, prefix):
        """Yield transfer_manifest.json keys under ``prefix`` (bounded walk)."""
        paginator = self.client.get_paginator('list_objects_v2')
        seen = 0
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix, Delimiter=''):
            for obj in page.get('Contents', []):
                key = obj['Key']
                if key.endswith('/transfer_manifest.json'):
                    seen += 1
                    if seen > 20000:
                        raise OzoneInputError('ozone:listing_cap')
                    yield key


def unit_prefix(source, ingest_date, batch_id, category):
    return 'source=%s/ingest_date=%s/batch_id=%s/category=%s' % (
        source, ingest_date, batch_id, category)


def manifest_fields(prefix, manifest):
    """Manifest must be the transfer DAG's committed record for this prefix.

    Returns the full validated manifest; the pinned file block lives under
    ``manifest['file']`` (name, remote_key, size_bytes, sha256)."""
    m = re.fullmatch(
        r'source=(?P<source>\S+)/ingest_date=(?P<ingest_date>\S+)'
        r'/batch_id=(?P<batch_id>\S+)/category=(?P<category>\S+)/?', prefix)
    if not m:
        raise OzoneInputError('ozone:prefix_shape')
    parts = m.groupdict()
    if manifest.get('schema_version') != 2:
        raise OzoneInputError('ozone:manifest_schema')
    for key in ('source', 'category', 'ingest_date', 'batch_id'):
        if manifest.get(key) != parts[key]:
            raise OzoneInputError('ozone:manifest_mismatch:%s' % key)
    file_block = manifest.get('file')
    if not (isinstance(file_block, dict) and file_block.get('name') == 'products.jsonl'
            and file_block.get('remote_key') == prefix.rstrip('/') + '/products.jsonl'
            and type(file_block.get('size_bytes')) is int and file_block['size_bytes'] > 0
            and re.fullmatch(r'[0-9a-f]{64}', file_block.get('sha256') or '')):
        raise OzoneInputError('ozone:manifest_file_pin')
    return manifest


def _snapshot_index(config):
    by_key = {}
    for d in config['snapshot']:
        if d['eligibility'] == 'verified_local':
            by_key[(d['source'], d['category'], str(d['ingest_date']),
                    d['batch_id'], d['sha256'])] = d
    return by_key


def _crawler_categories(config):
    """Optional config key: "source/category" -> crawl controls.

    Absent on frozen configs until the config owner versions it in; the
    default is empty, which reproduces today's unit-only allowlist exactly.
    """
    raw = config.get('crawler_categories') or {}
    known = set()
    for key in raw:
        source, sep, category = key.partition('/')
        if sep and source and category:
            known.add((source, category))
    return known


def discover_units(config, store, *, max_units_per_source=2000,
                   ingest_date=None, batch_id=None):
    """Find committed Ozone units that belong to a configured (source, category).

    A unit whose category is not in the profiled ``units`` allowlist is only
    accepted when it appears in the optional ``crawler_categories`` map
    (stranger-known): it is processed with ``file_id=None`` (no guarded
    mapping may fire) and its ``crawler_controls`` block is carried through.
    Anything in neither map is still skipped as ``unit_not_configured``.
    """
    units = {(u['source'], u['category']) for u in config['units']}
    crawler_known = _crawler_categories(config)
    snapshot = _snapshot_index(config)
    found, skipped = [], []
    for source in sorted({s for s, _ in units} | {s for s, _ in crawler_known}):
        for manifest_key in store.list_committed('source=%s/' % source):
            prefix = manifest_key[:-len('/transfer_manifest.json')]
            # A bad prefix is isolated, not a discovery-wide failure: one
            # corrupted or impersonating unit must not block the others.
            try:
                m = manifest_fields(prefix, store.get_json(manifest_key))
                store.head(prefix + '/_SUCCESS')
            except OzoneInputError as e:
                skipped.append({'prefix': prefix, 'reason': str(e)})
                continue
            except Exception:
                skipped.append({'prefix': prefix, 'reason': 'commit_marker_missing'})
                continue
            pin = m['file']
            key = (m['source'], m['category'])
            if key not in units and key not in crawler_known:
                skipped.append({'prefix': prefix, 'reason': 'unit_not_configured'})
                continue
            # Batch scope filter: if ingest_date/batch_id provided, must match exactly
            if ingest_date is not None and m['ingest_date'] != ingest_date:
                skipped.append({'prefix': prefix, 'reason': 'ingest_date_mismatch'})
                continue
            if batch_id is not None and m['batch_id'] != batch_id:
                skipped.append({'prefix': prefix, 'reason': 'batch_id_mismatch'})
                continue
            obj = store.head(prefix + '/products.jsonl')
            if obj['size'] != pin['size_bytes']:
                skipped.append({'prefix': prefix, 'reason': 'object_size_mismatch'})
                continue
            if obj['sha256'] is not None and obj['sha256'].lower() != pin['sha256']:
                skipped.append({'prefix': prefix, 'reason': 'object_hash_mismatch'})
                continue
            match = snapshot.get((m['source'], m['category'], m['ingest_date'],
                                  m['batch_id'], pin['sha256']))
            descriptor = {
                'file_id': match['file_id'] if match else None,
                'source': m['source'], 'category': m['category'],
                'ingest_date': m['ingest_date'], 'batch_id': m['batch_id'],
                'path': prefix + '/products.jsonl',
                'sha256': pin['sha256'], 'bytes': pin['size_bytes'],
                'schema_version': match['schema_version'] if match else None,
                'ozone_verified_local_match': match is not None,
            }
            # Crawler controls are additive provenance: recorded when the
            # manifest carried them, absent on older committed units.
            if m.get('crawler_controls') is not None:
                descriptor['crawler_controls'] = m['crawler_controls']
            found.append(descriptor)
            if len([d for d in found if d['source'] == source]) >= max_units_per_source:
                break
    return found, skipped


def select_units(config, discovered, representative=False):
    """Apply the config limits to discovered Ozone units (pre-download)."""
    limits = config['limits']
    if representative:
        chosen = {}
        for d in sorted(discovered, key=lambda x: (x['source'], x['ingest_date'],
                                                    x['batch_id'], x['path'])):
            chosen.setdefault((d['source'], d['category'],
                               d['schema_version']), d)
        selected = sorted(chosen.values(), key=lambda x: (x['ingest_date'],
                                                           x['batch_id'], x['path']))
    else:
        selected = sorted(discovered, key=lambda x: (x['ingest_date'], x['batch_id'], x['path']))
    if sum(d['bytes'] for d in selected) > limits['total_bytes']:
        raise OzoneInputError('ozone:byte_limit')
    coverage = {'ozone_units_discovered': len(discovered),
                'ozone_units_selected': len(selected),
                'ozone_units_with_snapshot_match': sum(d['ozone_verified_local_match']
                                                       for d in selected),
                'ozone_units_snapshot_only': sum(not d['ozone_verified_local_match']
                                                  for d in selected)}
    return selected, coverage


def iter_batches(units, batch_size):
    """Yield deterministic input-unit batches without reading Bronze content."""
    if type(batch_size) is not int or batch_size < 1:
        raise ValueError('ozone:batch_size_must_be_positive_integer')
    for start in range(0, len(units), batch_size):
        batch = list(units[start:start + batch_size])
        yield {
            'batch_id': 'silver-%05d' % (start // batch_size + 1),
            'units': batch,
            'unit_count': len(batch),
            'expected_bytes': sum(d['bytes'] for d in batch),
            'expected_observations': sum(
                d.get('statistics', {}).get('product_records', 0) for d in batch
            ),
        }


def _physical_line_count(blob):
    """Physical-line count using the reader's exact semantics: a break on ``\\n``
    only (bytes readline). ``stage_files`` stores this as the descriptor pin and
    ``file_observations`` re-verifies it, so this helper is the single source of
    truth for the two. ``str.splitlines()`` is NOT equivalent - it also breaks on
    ``\\r``, ``\\f``, ``\\v``, ``\\x85`` and U+2028/U+2029, so a crawled JSONL
    carrying any of those (a raw U+2028 inside a product description is the
    observed case) would inflate the pin and trip the reader's
    ``input:changed_or_count_mismatch_abort`` reconciliation gate."""
    if not blob:
        return 0
    return blob.count(b'\n') + (0 if blob.endswith(b'\n') else 1)


def stage_files(selected, store, staged_root, config):
    """Download each selected object to ``staged_root/{remote_key}`` and verify.

    Returns custody records (driver-side evidence of pinned bytes) and fills in
    each descriptor's ``statistics`` (physical line count + record count), which
    the reconciliation gate in the pipeline needs.
    """
    staged_root = Path(staged_root).resolve()
    custody = []
    for d in selected:
        relative = d['path']
        if any(part in ('..', '') for part in relative.split('/')):
            raise OzoneInputError('ozone:unsafe_key')
        target = staged_root / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_suffix(target.suffix + '.part')
        digest = hashlib.sha256()
        size = 0
        physical = 0
        last_byte = None
        try:
            response = store.client.get_object(Bucket=store.bucket, Key=relative)
            body = response['Body']
            with tmp.open('wb') as output:
                while True:
                    chunk = body.read(1024 * 1024)
                    if not chunk:
                        break
                    output.write(chunk)
                    digest.update(chunk)
                    size += len(chunk)
                    physical += chunk.count(b'\n')
                    last_byte = chunk[-1]
            close = getattr(body, 'close', None)
            if close:
                close()
        except Exception:
            if tmp.exists():
                tmp.unlink()
            raise
        if size != d['bytes']:
            tmp.unlink(missing_ok=True)
            raise OzoneInputError('ozone:staged_size_mismatch:%s' % relative)
        digest_hex = digest.hexdigest()
        if digest_hex != d['sha256']:
            tmp.unlink(missing_ok=True)
            raise OzoneInputError('ozone:staged_hash_mismatch:%s' % relative)
        if size and last_byte != ord('\n'):
            physical += 1
        # The pipeline's reconciliation gate equates the reader's total
        # observation count with the sum of product_records, so on the Ozone
        # branch product_records is the reader's \\n-delimited line count, not
        # the semantic non-empty/valid row count the local manifest carries.
        records = physical
        if physical > config['limits']['observations']:
            tmp.unlink(missing_ok=True)
            raise OzoneInputError('ozone:line_cap:%s' % relative)
        d['statistics'] = {'physical_lines': physical, 'product_records': records}
        tmp.replace(target)
        custody.append({'file_id': d['file_id'], 'path': relative, 'sha256': digest_hex,
                        'bytes': d['bytes'], 'ozone_verified_local_match':
                          d['ozone_verified_local_match']})
    return custody


def commit_guard(store, selected):
    """Pre-publication re-check: each selected Ozone object is still committed,
    present and hash-pinned. Called at the commit boundary, mirroring the
    local pipeline's pre-publish descriptor re-validation."""
    for d in selected:
        prefix = d['path'].rsplit('/products.jsonl', 1)[0]
        m = manifest_fields(prefix, store.get_json(prefix + '/transfer_manifest.json'))
        pin = m['file']
        if pin['sha256'] != d['sha256'] or pin['size_bytes'] != d['bytes']:
            raise OzoneInputError('ozone:commit_pin_drift')
        head = store.head(d['path'])
        if head['size'] != d['bytes']:
            raise OzoneInputError('ozone:commit_object_missing')


def file_observations(descriptor, staged_root, config):
    """Bounded streaming reader over a staged Ozone file (same guarantees as
    ``inputs.file_observations``; manifest/marker checks already happened at
    discovery and staging)."""
    root = Path(staged_root).resolve()
    path = inputs.safe_path(root, descriptor['path'])
    before = path.stat()
    h = hashlib.sha256()
    n = 0
    with path.open('rb') as f:
        while raw := f.readline(config['limits']['line_bytes'] + 1):
            if len(raw) > config['limits']['line_bytes']:
                raise OzoneInputError('input:line_byte_cap')
            h.update(raw)
            n += 1
            if n > config['limits']['observations']:
                raise OzoneInputError('input:physical_line_cap')
            yield inputs.observation(raw, n, descriptor, config)
    after = path.stat()
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns) \
            or h.hexdigest() != descriptor['sha256'] \
            or n != descriptor['statistics']['physical_lines']:
        raise OzoneInputError('input:changed_or_count_mismatch_abort')
