"""Batch-level Ozone prefix lock; guards one transfer batch against a second concurrent run.

A second DAG (or a re-dispatch) that targets the same crawler batch must not
race the first: two publishers committing the same Ozone prefix would interleave
products.jsonl / transfer_manifest.json / _SUCCESS. The main transfer DAG serializes
its own runs via max_active_runs, but the new crawler DAG can run alongside it,
so it takes this explicit prefix lock around the mapped transfers.

The lock object lives as a *sibling* of the committed prefix
(``.../category=<c>_transfer.lock``), not inside ``.../category=<c>/``. That keeps
the canonical committed layout (products.jsonl + transfer_manifest.json + _SUCCESS)
untouched, and the Silver Ozone reader's committed-prefix walk only ever matches
``*/transfer_manifest.json`` keys, so the lock object is invisible to it.

Acquisition is a conditional put; on an uncertain outcome the lock is KEPT
(fail-closed) so a human reconciles from remote truth before the next run,
mirroring the Silver S3 writer-lock invariant.

No boto3 import at module level so the decision logic is unit-testable with a
fake client on the host.
"""
import json
import time
from contextlib import contextmanager

try:
    from botocore.exceptions import ClientError
except ImportError:  # Host-side tests exercise the lock logic with a fake client.
    class ClientError(Exception):
        def __init__(self, response=None, operation=''):
            super().__init__(f'{operation}: {response}')
            self.response = response or {}

# Ozone/MinIO report a refused conditional put under one of these codes.
_CONFLICT_CODES = ('PreconditionFailed', '412', '409', 'Conflict', '304')


class PrefixLocked(RuntimeError):
    """Another transfer run holds this Ozone prefix; defer and retry later."""


def lock_key(prefix: str) -> str:
    return prefix + '_transfer.lock'


def _head(client, config, key) -> dict | None:
    try:
        return client.head_object(Bucket=config.bucket, Key=key)
    except ClientError as error:
        if error.response.get('Error', {}).get('Code') in ('NoSuchKey', 'NotFound', '404'):
            return None
        raise


def _is_conflict(error) -> bool:
    response = error.response or {}
    code = response.get('Error', {}).get('Code', '')
    status = str(response.get('ResponseMetadata', {}).get('HTTPStatusCode', ''))
    return code in _CONFLICT_CODES or status in _CONFLICT_CODES


def acquire(client, config, prefix: str, owner: str, *, wait: bool = False, wait_seconds: int = 30) -> None:
    """Put the conditional lock object. Raises PrefixLocked if held by another run."""
    key = lock_key(prefix)
    if _head(client, config, key) is not None:
        raise PrefixLocked(f'Ozone prefix {prefix} is locked by another transfer run')
    body = json.dumps({'owner': owner, 'bucket': config.bucket, 'prefix': prefix}).encode()
    deadline = time.time() + (wait_seconds if wait else 0)
    while True:
        try:
            client.put_object(Bucket=config.bucket, Key=key, Body=body,
                              ContentType='application/json', IfNoneMatch='*')
            return
        except ClientError as error:
            if not _is_conflict(error):
                raise
            if time.time() >= deadline:
                raise PrefixLocked(f'Ozone prefix {prefix} is locked by another transfer run') from None
            time.sleep(1)


def release(client, config, prefix: str) -> None:
    client.delete_object(Bucket=config.bucket, Key=lock_key(prefix))


@contextmanager
def prefix_lock(client, config, prefix: str, owner: str, *, wait: bool = False, wait_seconds: int = 30):
    acquire(client, config, prefix, owner, wait=wait, wait_seconds=wait_seconds)
    try:
        yield
    except Exception:
        # Uncertain: a mapped transfer may have partially committed. Keep the
        # lock so the next run defers and a human reconciles from remote truth.
        raise
    else:
        release(client, config, prefix)
