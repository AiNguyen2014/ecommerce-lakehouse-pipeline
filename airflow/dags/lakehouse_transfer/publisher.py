
"""Independent category commits with deterministic V2 keys and remote-authoritative recovery."""

from datetime import datetime, timezone
import json
import logging
import time
import traceback

from boto3.s3.transfer import TransferConfig as S3TransferConfig
from botocore.exceptions import ClientError

from lakehouse_transfer.manifest_reader import check_local
from lakehouse_transfer.s3_client import safe_error_label


LOGGER = logging.getLogger(__name__)


class RemoteConflict(ValueError):
    """A committed prefix is inconsistent; investigation is required."""


def head(client, config, key: str) -> dict | None:
    try:
        return client.head_object(
            Bucket=config.bucket,
            Key=key
        )
    except ClientError as error:
        if error.response.get('Error', {}).get('Code') in (
            'NoSuchKey', 'NotFound', '404'
        ):
            return None
        raise


def remote_manifest(client, config, unit: dict) -> dict | None:
    key = unit['remote_prefix'] + '/transfer_manifest.json'

    metadata = head(client, config, key)

    if metadata is None:
        return None

    if metadata['ContentLength'] > 1024 * 1024:
        raise RemoteConflict('Remote category manifest exceeds size limit')

    response = client.get_object(
        Bucket=config.bucket,
        Key=key
    )

    try:
        body = response['Body'].read(1024 * 1024 + 1)
    finally:
        response['Body'].close()

    if len(body) > 1024 * 1024:
        raise RemoteConflict('Remote category manifest exceeds size limit')

    try:
        value = json.loads(body)

        if not isinstance(value, dict):
            raise ValueError()

        return value

    except (ValueError, TypeError):
        raise RemoteConflict('Malformed remote category manifest') from None


def expected_file(unit: dict) -> dict:
    return {
        'name': 'products.jsonl',
        'size_bytes': unit['local_size_bytes'],
        'sha256': unit['local_sha256'],
        'remote_key': unit['remote_key']
    }


def manifest_matches(manifest: dict | None, unit: dict) -> bool:
    matches = (
        isinstance(manifest, dict)
        and manifest.get('schema_version') == 2
        and all(
            manifest.get(key) == unit[key]
            for key in ('source', 'category', 'ingest_date', 'batch_id')
        )
        and manifest.get('file') == expected_file(unit)
        and isinstance(manifest.get('crawler'), dict)
        and manifest['crawler'].get('run_id') == unit['crawler_run_id']
        and manifest['crawler'].get('manifest_path') == unit['crawler_manifest']
        and manifest['crawler'].get('completed_at_utc')
        == unit['crawler_completed_at_utc']
    )

    if not matches:
        return False

    try:
        transfer = manifest['transfer']
        stamp = datetime.fromisoformat(
            transfer['transferred_at_utc']
        )

        return (
            transfer['dag_id'] == 'lakehouse_transfer_batch'
            and isinstance(transfer['run_id'], str)
            and bool(transfer['run_id'])
            and type(transfer['attempt']) is int
            and transfer['attempt'] >= 1
            and stamp.tzinfo is not None
        )

    except (ValueError, TypeError, KeyError):
        return False


def verify_data(client, config, unit: dict) -> None:
    value = head(
        client,
        config,
        unit['remote_key']
    )

    if value is None or value['ContentLength'] != unit['local_size_bytes']:
        raise ValueError('Remote JSONL ContentLength mismatch')

    checksum = value.get('Metadata', {}).get('sha256')

    if checksum is not None and checksum != unit['local_sha256']:
        raise ValueError('Remote SHA-256 metadata mismatch')


def verify_commit(client, config, unit: dict) -> bool:
    """Remote commit truth, including for retention; never infer it from the ledger."""

    marker = head(
        client,
        config,
        unit['remote_prefix'] + '/_SUCCESS'
    )

    if marker is None:
        return False

    if marker['ContentLength'] != 0:
        raise RemoteConflict('Invalid remote commit marker')

    if not manifest_matches(remote_manifest(client, config, unit), unit):
        raise RemoteConflict(
            'Committed category has missing/inconsistent manifest'
        )

    try:
        verify_data(client, config, unit)
    except ValueError:
        raise RemoteConflict(
            'Committed category has inconsistent remote data'
        ) from None

    return True


def publish_category(
    client,
    config,
    ledger,
    unit: dict,
    *,
    run_id: str,
    attempt: int,
    force: bool = False,
    dry_run: bool = False
) -> dict:

    started = time.monotonic()

    result = {
        'id': unit['id'],
        'status': 'planned',
        'planned_bytes': unit['local_size_bytes'],
        'uploaded_bytes': 0,
        'duration_seconds': 0.0,
        'upload_seconds': 0.0,
        'verification_seconds': 0.0
    }

    with ledger.lock(unit['id']):
        try:
            check_local(unit, config)

            LOGGER.info(
                'transfer_unit source=%s category=%s ingest_date=%s '
                'batch_id=%s local_path=%s remote_prefix=%s '
                'expected_bytes=%s sha256=%s attempt=%s dry_run=%s',
                unit['source'],
                unit['category'],
                unit['ingest_date'],
                unit['batch_id'],
                unit['local_path'],
                unit['remote_prefix'],
                unit['local_size_bytes'],
                unit['local_sha256'],
                attempt,
                dry_run
            )

            if dry_run:
                return result

            previous = ledger.get(unit['id'])

            ledger.update(
                unit['id'],
                'UPLOADING',
                start=True
            )

            client.head_bucket(Bucket=config.bucket)

            committed = verify_commit(
                client,
                config,
                unit
            )

            if not committed and previous and previous['status'] == 'COMMITTED':
                LOGGER.warning(
                    'reconciliation_issue=missing_remote_marker '
                    'unit=%s action=republish_uncommitted_prefix',
                    unit['id']
                )

            if committed and not force:
                ledger.update(
                    unit['id'],
                    'COMMITTED'
                )

                result['status'] = 'skipped'

                LOGGER.info(
                    'status=SKIP already_transferred unit=%s',
                    unit['id']
                )

            else:
                marker = unit['remote_prefix'] + '/_SUCCESS'

                if committed:
                    client.delete_object(
                        Bucket=config.bucket,
                        Key=marker
                    )

                    if head(client, config, marker) is not None:
                        raise RemoteConflict(
                            'Unable to revoke committed category marker'
                        )

                transfer_config = S3TransferConfig(
                    multipart_threshold=config.multipart_bytes,
                    multipart_chunksize=config.multipart_bytes,
                    max_concurrency=1,
                    use_threads=False,
                    preferred_transfer_client='classic'
                )

                upload_start = time.monotonic()

                client.upload_file(
                    unit['local_path'],
                    config.bucket,
                    unit['remote_key'],
                    ExtraArgs={
                        'Metadata': {
                            'sha256': unit['local_sha256']
                        }
                    },
                    Config=transfer_config
                )

                result['upload_seconds'] = (
                    time.monotonic() - upload_start
                )

                result['uploaded_bytes'] = unit['local_size_bytes']

                ledger.update(
                    unit['id'],
                    'UPLOADED'
                )

                verify_start = time.monotonic()

                verify_data(
                    client,
                    config,
                    unit
                )

                check_local(
                    unit,
                    config
                )

                ledger.update(
                    unit['id'],
                    'VERIFIED'
                )

                manifest = {
                    key: unit[key]
                    for key in (
                        'source',
                        'category',
                        'ingest_date',
                        'batch_id'
                    )
                }

                manifest.update(
                    schema_version=2,
                    file=expected_file(unit),
                    crawler={
                        'manifest_path': unit['crawler_manifest'],
                        'run_id': unit['crawler_run_id'],
                        'completed_at_utc': unit['crawler_completed_at_utc']
                    },
                    transfer={
                        'dag_id': 'lakehouse_transfer_batch',
                        'run_id': run_id,
                        'attempt': attempt,
                        'transferred_at_utc': datetime.now(
                            timezone.utc
                        ).isoformat()
                    }
                )

                # Additive crawl controls. Emitted only when the source unit
                # carried them; older committed units keep their provenance
                # shape, and manifest_matches ignores this sibling block.
                if 'crawler_controls' in unit:
                    manifest['crawler_controls'] = unit['crawler_controls']

                payload = json.dumps(
                    manifest,
                    sort_keys=True,
                    indent=2
                ).encode('utf-8')

                key = unit['remote_prefix'] + '/transfer_manifest.json'

                client.put_object(
                    Bucket=config.bucket,
                    Key=key,
                    Body=payload,
                    ContentType='application/json'
                )

                metadata = head(
                    client,
                    config,
                    key
                )

                if (
                    metadata is None
                    or metadata['ContentLength'] != len(payload)
                    or not manifest_matches(
                        remote_manifest(client, config, unit),
                        unit
                    )
                ):
                    raise ValueError(
                        'Remote category manifest verification failed'
                    )

                check_local(
                    unit,
                    config
                )

                # Final write: a task killed after this point
                # recovers from remote truth.
                client.put_object(
                    Bucket=config.bucket,
                    Key=marker,
                    Body=b''
                )

                if head(client, config, marker) is None:
                    raise ValueError(
                        'Remote category marker verification failed'
                    )

                result['verification_seconds'] = (
                    time.monotonic() - verify_start
                )

                ledger.update(
                    unit['id'],
                    'COMMITTED'
                )

                result['status'] = 'transferred'

            result['duration_seconds'] = (
                time.monotonic() - started
            )

            LOGGER.info(
                'transfer_result=%s',
                result
            )

            return result

        except Exception as error:
            result.update(
                status='failed',
                duration_seconds=time.monotonic() - started
            )

            # Log exception type and traceback frames only.
            # Do not log exception messages or credentials.
            LOGGER.error(
                'transfer_exception unit=%s error_type=%s traceback=%s',
                unit['id'],
                type(error).__name__,
                ''.join(
                    traceback.format_tb(error.__traceback__)
                )
            )

            LOGGER.error(
                'transfer_result=%s error=%s',
                result,
                safe_error_label(error)
            )

            if not dry_run:
                ledger.update(
                    unit['id'],
                    'FAILED',
                    error=safe_error_label(error)
                )

            raise
