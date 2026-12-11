"""Submit approved Spark jobs via docker exec against the O3FS master container."""
import json
import os
import shlex
import subprocess

DEFAULT_CONTAINER = 'asus-spark-iceberg-spark-master-o3fs-1'


def local_spark_argv(argv, container=DEFAULT_CONTAINER):
    if container != DEFAULT_CONTAINER:
        raise ValueError('Only the local O3FS Spark master is allowed')
    if not argv or argv[0] != 'docker' or container not in argv:
        raise ValueError('Expected docker exec command for local Spark')
    return list(argv)


def _split_docker_exec(argv):
    local_spark_argv(argv)
    marker = argv.index('/opt/spark/bin/spark-submit')
    env = {}
    i = 1
    while i < marker:
        if argv[i] == '-e':
            name, value = argv[i + 1].split('=', 1)
            env[name] = value
            i += 2
        else:
            i += 1
    return ['/opt/spark/bin/spark-submit', *argv[marker + 1:]], env


def local_command_string(argv):
    parts, mask = [], False
    for part in argv:
        if mask:
            parts.append('***')
            mask = False
        elif part == '-e':
            parts.append('-e')
            mask = True
        else:
            parts.append(shlex.quote(part))
    return ' '.join(parts)


def run_spark_submit(argv, *, timeout_seconds=21600):
    """Run spark-submit via docker exec inside the O3FS master container.

    This ensures the driver runs in the master container (client mode),
    so executors on workers can connect back to it via the Docker network.
    The submit service runs in a separate container and cannot be the driver host.
    """
    args, env = _split_docker_exec(argv)

    # Run via docker exec inside master container (client mode). argv is the
    # full `docker exec -e ...` command list; pass it through verbatim.
    proc = subprocess.run(list(argv), capture_output=True, text=True,
                          timeout=timeout_seconds)
    return proc.returncode, proc.stdout, proc.stderr


run_local_spark = run_spark_submit
