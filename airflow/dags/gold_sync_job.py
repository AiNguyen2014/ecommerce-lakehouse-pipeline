"""Pure helpers to run the Gold -> Neon sync job inside the DE pipeline.

The 5-file job lives in ``dags/gold_sync/`` (a verbatim copy of the AI repo's
``src/shopping_workflow/gold/``). This module only knows how to (a) source the
Neon DSN from a secret, and (b) launch ``python -m gold_sync.sync``. No Airflow
or psycopg imports here, so it stays unit-testable offline.

Ownership note (spec 3b.1): after this copy, ``gold_sync/registry.json`` in the
pipeline is the DE-owned master. The AI repo keeps a mirror. A registry bump is
a version stamp, not a silent drift.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys


DEFAULT_DSN_VARIABLE = 'gold_sync_neon_dsn'


def read_dsn(variable_name: str = DEFAULT_DSN_VARIABLE):
    """Neon DSN (role ``gold_sync``) from a secret, never hardcoded.

    Precedence: Airflow Variable ``gold_sync_neon_dsn`` (Fernet-encrypted at
    rest in this deployment), then the ``GOLD_SYNC_NEON_DSN`` / ``GOLD_PG_DSN``
    environment variables. Returns None if no source is set.

    Note: on Airflow 3, ``airflow.sdk.Variable.get`` outside a task context
    returns the default; the ORM path (``airflow.models.variable.Variable``)
    reads the DB directly and works from the scheduler too.
    """
    for getter in _variable_getters():
        try:
            value = getter(variable_name)
        except Exception:
            continue
        if value:
            return value
    return os.environ.get('GOLD_SYNC_NEON_DSN') or os.environ.get('GOLD_PG_DSN') or None


def _variable_getters():
    """Yield Variable.get resolvers, best-fit first (no Airflow import at module load)."""
    def _orm(name):
        from airflow.models.variable import Variable
        return Variable.get(name)

    def _sdk(name):
        from airflow.sdk import Variable
        try:
            return Variable.get(name, default='')
        except TypeError:
            return Variable.get(name, default_var='')

    def _legacy(name):
        from airflow import Variable
        return Variable.get(name, default_var='')

    yield _orm
    yield _sdk
    yield _legacy


def build_sync_argv(export_path, python: str = sys.executable,
                    no_schema: bool = True):
    """argv for the sync job.

    The serving DB is pre-migrated (4 tables exist; the ``gold_sync`` role has
    no schema CREATE privilege), so the job runs with ``--no-schema``: the
    reference DDL in the package is documentation, not a migration step.
    The DSN is NOT placed on the command line; it is delivered to the
    subprocess via the ``GOLD_PG_DSN`` env var (``sync.main`` uses it as the
    ``--dsn`` default), so the credential never appears in a log line.
    """
    argv = [python, '-m', 'gold_sync.sync', str(export_path)]
    if no_schema:
        argv.append('--no-schema')
    return argv, {}


def run_sync(export_path, dsn, *, dags_dir, timeout_seconds=3600,
             python: str = sys.executable, no_schema: bool = True) -> dict:
    """Run the 5-file sync job; return its JSON report.

    The ``gold_sync`` package is put on ``PYTHONPATH`` from ``dags_dir``. The
    DSN rides in the subprocess env, not the argv. Returns the parsed report
    ``{run_id, row_counts, parse_report}`` (what DE reports back to the AI team).
    """
    if not dsn:
        raise RuntimeError(
            'gold_sync_neon_dsn is not set: create the Airflow Variable '
            f'"{DEFAULT_DSN_VARIABLE}" or set env GOLD_SYNC_NEON_DSN before running the sync task')
    argv, _ = build_sync_argv(export_path, python=python, no_schema=no_schema)
    env = dict(os.environ)
    env['GOLD_PG_DSN'] = dsn
    env['PYTHONPATH'] = (dags_dir + (os.pathsep + env['PYTHONPATH']
                                     if env.get('PYTHONPATH') else ''))
    proc = subprocess.run(argv, capture_output=True, text=True, env=env,
                          cwd=dags_dir, timeout=timeout_seconds)
    if proc.returncode:
        # DSN is in env, not argv, so stderr is safe to surface.
        raise RuntimeError(f'gold_sync.sync failed rc={proc.returncode}: '
                           f'{proc.stderr[-4000:]}')
    return _extract_report(proc.stdout)


def _extract_report(stdout: str) -> dict:
    """sync.main prints the JSON report; pull it from the end of stdout.

    Handles both the pretty-printed block (a lone ``{`` line followed by the
    indented body) and a compact single-line object.
    """
    text = stdout.strip()
    try:
        whole = json.loads(text)
        if isinstance(whole, dict) and 'row_counts' in whole:
            return whole
    except json.JSONDecodeError:
        pass
    lines = stdout.splitlines()
    for i in range(len(lines) - 1, -1, -1):
        stripped = lines[i].strip()
        if stripped == '{':
            return json.loads('\n'.join(lines[i:]))
        if stripped.startswith('{') and stripped.endswith('}'):
            try:
                obj = json.loads(stripped)
            except json.JSONDecodeError:
                continue
            if isinstance(obj, dict) and 'row_counts' in obj:
                return obj
    raise RuntimeError('gold_sync.sync produced no JSON report on stdout')
