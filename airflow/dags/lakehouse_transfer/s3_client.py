"""Airflow Connection boundary; never fall back to host profiles or IAM credentials."""
from urllib.parse import urlsplit


class MissingS3Credentials(ValueError):
    """The configured Airflow Connection has no explicit Ozone key pair."""


def create_client(config=None, *, readiness=False):
    import boto3
    from botocore.config import Config
    from airflow.sdk import Connection

    from lakehouse_transfer.config import TransferConfig
    settings = config or TransferConfig.from_env()
    connection = Connection.get(settings.connection_id)
    extra = connection.extra_dejson
    endpoint = extra.get('endpoint_url') or connection.host
    parsed = urlsplit(endpoint or '')
    if (parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.username
            or parsed.password or parsed.query or parsed.fragment or parsed.path not in ('', '/')):
        raise ValueError('ozone_s3 requires an HTTP(S) endpoint without credentials or a path')
    if not connection.login or not connection.password:
        raise MissingS3Credentials('ozone_s3 requires Login (access key) and Password (secret key)')
    style = extra.get('addressing_style', 'path')
    if style != 'path':
        raise ValueError('Ozone requires path-style S3 addressing')
    return boto3.client(
        's3', endpoint_url=endpoint, region_name=extra.get('region_name', 'us-east-1'),
        aws_access_key_id=connection.login, aws_secret_access_key=connection.password,
        config=Config(signature_version='s3v4', s3={'addressing_style': style},
                      connect_timeout=settings.probe_connect_timeout if readiness else settings.connect_timeout,
                      read_timeout=settings.probe_read_timeout if readiness else settings.read_timeout,
                      retries={'mode': 'standard', 'total_max_attempts': 1 if readiness else 4},
                      request_checksum_calculation='when_required',
                      response_checksum_validation='when_required'))


def safe_error_label(error: Exception) -> str:
    """Report error classes/codes, never SDK messages containing credential material."""
    from botocore.exceptions import BotoCoreError, ClientError
    if isinstance(error, ClientError):
        code = error.response.get('Error', {}).get('Code', '')
        if code in {'AccessDenied', 'InvalidAccessKeyId', 'SignatureDoesNotMatch', '403'}:
            return 'authentication/authorization error'
        if code in {'NoSuchBucket', '404'}:
            return 'bucket/object unavailable'
        return 'S3 service error'
    if isinstance(error, BotoCoreError):
        return 'endpoint/network or SDK error'
    return type(error).__name__
