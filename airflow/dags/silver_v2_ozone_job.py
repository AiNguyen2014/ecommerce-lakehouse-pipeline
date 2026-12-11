"""Pure helpers for the thin Silver-v2 Ozone DAG. No Airflow, boto3 or Spark import.

The DAG's real work is two thin boundaries:
  1. confirm a set of Ozone category prefixes are committed (_SUCCESS + a
     schema-version-2 transfer_manifest.json agreeing with the prefix);
  2. run the existing Silver job through spark-submit inside the Spark container.
Neither re-implements the Silver pipeline; this module only builds and checks
the hand-off, so it is unit-testable with a fake S3 client and no docker.
"""
import json
import shlex

# The Ozone S3G endpoint as reachable from inside the Spark container.
DEFAULT_OZONE_ENDPOINT = 'http://ozone-s3g:9878'
DEFAULT_O3FS_SPARK_MASTER = 'spark://spark-master-o3fs:7077'


class SilverOzoneNotReady(RuntimeError):
    """A required Ozone unit is not committed yet; the Silver run must not start."""


def ozone_prefix(source, ingest_date, batch_id, category):
    """Committed Ozone landing prefix (matches the transfer DAG's remote layout)."""
    return ('source=%s/ingest_date=%s/batch_id=%s/category=%s'
            % (source, ingest_date, batch_id, category))


def ozone_unit_committed(client, bucket, source, ingest_date, batch_id, category):
    """Return the validated manifest; raise SilverOzoneNotReady if the unit is
    not committed. This is the reader-side guard: Spark must consume only V2
    category prefixes that carry a _SUCCESS marker and an agreeing manifest."""
    prefix = ozone_prefix(source, ingest_date, batch_id, category)
    marker_key = prefix + '/_SUCCESS'
    manifest_key = prefix + '/transfer_manifest.json'
    try:
        client.head_object(Bucket=bucket, Key=marker_key)
    except Exception:
        raise SilverOzoneNotReady('marker_missing:%s' % marker_key) from None
    try:
        body = client.get_object(Bucket=bucket, Key=manifest_key)['Body'].read()
        manifest = json.loads(body.decode('utf-8'))
    except Exception:
        raise SilverOzoneNotReady('manifest_missing:%s' % manifest_key) from None
    if manifest.get('schema_version') != 2:
        raise SilverOzoneNotReady('manifest_schema:%s' % manifest_key)
    for key, expected in (('source', source), ('category', category),
                          ('ingest_date', ingest_date), ('batch_id', batch_id)):
        if manifest.get(key) != expected:
            raise SilverOzoneNotReady('manifest_mismatch:%s' % key)
    return manifest


def ozone_credentials(config):
    """Ozone access material for the Silver run, from the Airflow Ozone
    connection (host=endpoint, login=access key, password=secret key)."""
    from airflow.sdk import Connection
    conn = Connection.get(config.connection_id)
    extra = conn.extra_dejson
    endpoint = extra.get('endpoint_url') or conn.host
    return {'endpoint': endpoint, 'access_key_id': conn.login,
            'secret_access_key': conn.password, 'bucket': config.bucket}


def _validate_o3fs_warehouse(warehouse, namespace):
    """Require the native O3FS route and matching Silver namespace."""
    expected_prefix = 'o3fs://lakehouse-silver.s3v/'
    acceptance_prefix = 'o3fs://lakehouse-silver-acceptance.s3v/'
    if not isinstance(warehouse, str) or not (warehouse.startswith(expected_prefix)
                                             or warehouse.startswith(acceptance_prefix)):
        raise ValueError('Silver Ozone requires native O3FS warehouse; S3A/S3FileIO is unsupported')
    if not isinstance(namespace, str) or not namespace.startswith('silver_v2_'):
        raise ValueError('Silver Ozone namespace must start with silver_v2_')
    if namespace.startswith('silver_v2_prod_') and '/silver_v2_prod/' not in warehouse:
        raise ValueError('Production Silver namespace requires the production O3FS warehouse')
    if namespace.startswith('silver_v2_acceptance_') and warehouse.startswith(expected_prefix):
        raise ValueError('Acceptance Silver namespace requires the acceptance O3FS warehouse')


def build_spark_submit_command(*, master_container, repo_path, output_root, warehouse,
                               catalog, namespace, ozone_endpoint, access_key_id,
                               secret_access_key, bucket, write_iceberg=False,
                               representative=False, batch_size=4, extra_env=None,
                               ingest_date=None, batch_id=None, allowed_units=None):
    _validate_o3fs_warehouse(warehouse, namespace)
    """Return (docker_argv, env_dict) for running the Silver Ozone job in-place.

    The DAG passes no Ozone data paths or Spark logic here - only the
    spark-submit invocation and the Ozone credential/endpoint environment.
    """
    if warehouse.startswith('o3fs://') and master_container != 'asus-spark-iceberg-spark-master-o3fs-1':
        raise ValueError('O3FS warehouse requires the O3FS Spark master container')
    env = {
        'AWS_ACCESS_KEY_ID': access_key_id,
        'AWS_SECRET_ACCESS_KEY': secret_access_key,
        'OZONE_S3_ENDPOINT': ozone_endpoint,
        'OZONE_S3_BUCKET': bucket,
        'PYTHONDONTWRITEBYTECODE': '1',
        'SILVER_V2_EXPECTED_MASTER': DEFAULT_O3FS_SPARK_MASTER,
    }
    if extra_env:
        env.update(extra_env)

    argv = ['docker', 'exec']
    for name, value in env.items():
        argv += ['-e', '%s=%s' % (name, value)]
    argv += [master_container, '/opt/spark/bin/spark-submit']
    spark_master = DEFAULT_O3FS_SPARK_MASTER if warehouse.startswith('o3fs://') else 'spark://spark-master:7077'
    argv += ['--master', spark_master, '--deploy-mode', 'client',
             '--driver-memory', '1g', '--executor-memory', '1536m',
             '--executor-cores', '2', '--total-executor-cores', '2',
             '--conf', 'spark.ui.enabled=false',
             '--conf', 'spark.driver.host=asus-spark-iceberg-spark-master-o3fs-1',
             '--conf', 'spark.driver.bindAddress=0.0.0.0',
             '--conf', 'spark.executorEnv.PYTHONPATH=%s/silver-pilot/silver' % repo_path]
    argv += [str(repo_path) + '/silver-pilot/silver/jobs/silver_v2.py',
             '--spark', '--ozone',
             '--ozone-endpoint', ozone_endpoint,
             '--ozone-bucket', bucket,
             '--spark-master', spark_master,
             '--repo-root', str(repo_path),
             '--output', str(output_root),
             '--warehouse', warehouse,
             '--catalog', catalog,
             '--namespace', namespace]
    argv += ['--batch-size', str(batch_size)]
    if ingest_date:
        argv += ['--ingest-date', ingest_date]
    if batch_id:
        argv += ['--batch-id', batch_id]
    if allowed_units:
        argv += ['--allowed-units', json.dumps(allowed_units)]
    if representative:
        argv.append('--representative')
    if write_iceberg:
        argv.append('--write-iceberg')
    return argv, env


def command_string(argv):
    """Shell-quoted single line for logs, with docker ``-e`` env values masked.

    The docker command embeds Ozone credentials as ``-e AWS_SECRET_ACCESS_KEY=...``;
    those values must never reach task logs, so every ``-e`` value is replaced
    with ``***`` here. The spark-submit tail (endpoint, bucket, namespace, ...)
    is shown verbatim since it carries no secrets.
    """
    parts = []
    skip = False
    for part in argv:
        if skip:
            parts.append('***')
            skip = False
        elif part == '-e':
            parts.append('-e')
            skip = True
        else:
            parts.append(shlex.quote(part))
    return ' '.join(parts)
