"""Bounded authorized S3 readiness; only temporary infrastructure failures defer."""
from datetime import datetime, timezone
import logging
import socket
import time

from botocore.exceptions import (ClientError, ConnectTimeoutError, ReadTimeoutError,
                                 EndpointConnectionError, ConnectionClosedError,
                                 NoCredentialsError, PartialCredentialsError)

from lakehouse_transfer.s3_client import create_client, MissingS3Credentials

LOGGER = logging.getLogger(__name__)


def classify(error: Exception) -> tuple:
    if isinstance(error, MissingS3Credentials):
        return 'ERROR', 'MISSING_CREDENTIALS'
    if isinstance(error, socket.gaierror):
        return 'OFFLINE', 'DNS_ERROR'
    if isinstance(error, ConnectionError):
        return 'OFFLINE', 'CONNECTIVITY_ERROR'
    if isinstance(error, (ConnectTimeoutError, ReadTimeoutError, TimeoutError)):
        return 'OFFLINE', 'CONNECTION_TIMEOUT'
    if isinstance(error, EndpointConnectionError):
        # Inspect types, not exception strings which may contain signed URLs.
        cause = error.kwargs.get('error')
        return 'OFFLINE', 'DNS_ERROR' if isinstance(cause, socket.gaierror) else 'CONNECTIVITY_ERROR'
    if isinstance(error, ConnectionClosedError):
        return 'OFFLINE', 'CONNECTION_CLOSED'
    if isinstance(error, (NoCredentialsError, PartialCredentialsError)):
        return 'ERROR', 'MISSING_CREDENTIALS'
    if isinstance(error, ClientError):
        code = error.response.get('Error', {}).get('Code', '')
        status = error.response.get('ResponseMetadata', {}).get('HTTPStatusCode', 0)
        if code in ('InvalidAccessKeyId', 'SignatureDoesNotMatch', 'InvalidToken', 'ExpiredToken'):
            return 'ERROR', 'INVALID_CREDENTIALS'
        if code in ('AccessDenied', '403') or status == 403:
            return 'ERROR', 'ACCESS_DENIED'
        if code in ('NoSuchBucket', '404') or status == 404:
            return 'ERROR', 'BUCKET_MISSING'
        if code in ('RequestTimeout', 'RequestTimeoutException'):
            return 'OFFLINE', 'CONNECTION_TIMEOUT'
        if status in (429, 500, 502, 503, 504) or code in ('ServiceUnavailable', 'SlowDown', 'InternalError'):
            return 'OFFLINE', 'GATEWAY_UNAVAILABLE'
        return 'ERROR', 'UNEXPECTED_S3_ERROR'
    if isinstance(error, ValueError):
        return 'ERROR', 'INVALID_CONFIGURATION'
    if type(error).__name__ in ('AirflowNotFoundException', 'AirflowException', 'AirflowRuntimeError'):
        return 'ERROR', 'CONNECTION_CONFIGURATION_ERROR'
    return 'ERROR', 'UNEXPECTED_READINESS_ERROR'


def probe(config, *, factory=None) -> dict:
    started = time.monotonic()
    client = None
    status, reason = 'READY', None
    try:
        client = (factory or create_client)(config, readiness=True)
        client.head_bucket(Bucket=config.bucket)
    except Exception as error:
        status, reason = classify(error)
    finally:
        if client is not None:
            client.close()
    result = {'status': status, 'reason': reason, 'checked_at_utc': datetime.now(timezone.utc).isoformat(),
              'latency_seconds': time.monotonic() - started}
    LOGGER.info('OZONE_READINESS status=%s reason=%s latency_seconds=%.3f', status, reason, result['latency_seconds'])
    return result


class ReadinessConfigurationError(RuntimeError):
    """Permanent failure requiring operator intervention, never ordinary downtime."""
