"""Run a docker spark-submit command on a remote host over SSH.

The Spark stack lives on a separate machine (ASUS); Airflow runs on the Ozone
host (Lenovo) with no Docker socket there. Tasks build the same local
``docker exec ... spark-submit`` argv and ship it to the remote host over SSH,
where the remote user is in the ``docker`` group and runs it.

Security model (mirrors ``lakehouse_transfer.s3_client``):
  * credentials / secrets ride inside the argv as ``-e KEY=VALUE`` pairs and
    are masked in any log line (see :func:`remote_command_string`);
  * the private key path and host/user come from the ``remote_spark`` Airflow
    connection, never from code;
  * ``BatchMode=yes`` forbids interactive prompts so a bad key fails fast.
"""
import shlex
import subprocess


class RemoteSparkError(RuntimeError):
    """The remote Spark trigger could not be executed."""


def remote_ssh_from_connection(connection_id='remote_spark'):
    """Return an ssh dict from an Airflow connection (host/user + key path/port).

    Connection mapping: host -> ssh host, login -> user, extra.ssh_key_path ->
    private key on the Airflow host, extra.ssh_port -> port (default 22).
    """
    from airflow.sdk import Connection
    conn = Connection.get(connection_id)
    extra = conn.extra_dejson or {}
    host = conn.host
    user = conn.login
    key = extra.get('ssh_key_path')
    port = extra.get('ssh_port', 22)
    if not (host and user and key):
        raise RemoteSparkError('remote_spark requires host, login and extra.ssh_key_path')
    return {'host': host, 'user': user, 'key': key, 'port': port}


def shell_command(argv):
    """POSIX shell form of an argv list (what the remote host executes)."""
    return ' '.join(shlex.quote(part) for part in argv)


def build_ssh_argv(argv, ssh):
    """Full local argv for ssh that runs ``shell_command(argv)`` remotely."""
    remote = shell_command(argv)
    return ['ssh',
            '-i', ssh['key'],
            '-p', str(ssh['port']),
            '-o', 'BatchMode=yes',
            '-o', 'StrictHostKeyChecking=accept-new',
            '-o', 'ConnectTimeout=15',
            '%s@%s' % (ssh['user'], ssh['host']),
            remote]


def remote_command_string(argv):
    """Log-safe single line: every ``-e KEY=VALUE`` value is masked."""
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


def run_remote_spark(argv, ssh, *, timeout_seconds=9000):
    """Run the argv on the remote host; return (exit_code, stdout, stderr)."""
    full = build_ssh_argv(argv, ssh)
    process = subprocess.run(full, capture_output=True, text=True, timeout=timeout_seconds)
    return process.returncode, process.stdout, process.stderr
