"""Internal Spark submit service.

Runs inside the Spark/O3FS Docker network so it can act as a Spark *client*
without any Docker daemon access and without SSH. It accepts a job spec over
HTTP from Airflow, runs ``spark-submit`` against the O3FS master, and returns
the result.

Security model:
  * requests must carry the shared token in ``X-Spark-Submit-Token``;
  * the request body may only contain a spark-submit argument list and an
    environment mapping; the service never runs a shell;
  * the job script must live under an allowed root (/lakehouse);
  * secrets are never echoed back in the response (only tail of stdout).
"""
from __future__ import annotations

import json
import os
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SPARK_SUBMIT = '/opt/spark/bin/spark-submit'
ALLOWED_ROOTS = ('/lakehouse',)
MAX_BODY_BYTES = 256 * 1024
DEFAULT_TIMEOUT = 21600


class SubmitError(RuntimeError):
    """The submit request was rejected."""


def _token() -> str:
    token = os.environ.get('SPARK_SUBMIT_TOKEN', '')
    if not token:
        raise SubmitError('SPARK_SUBMIT_TOKEN is not configured')
    return token


def validate_job(spec: dict) -> tuple[list[str], dict]:
    if not isinstance(spec, dict):
        raise SubmitError('Request body must be an object')
    args = spec.get('args')
    env = spec.get('env') or {}
    if not isinstance(args, list) or not args:
        raise SubmitError('Request body requires a non-empty args list')
    if not all(isinstance(item, str) for item in args):
        raise SubmitError('args must contain strings only')
    if not isinstance(env, dict) or not all(isinstance(k, str) and isinstance(v, str)
                                            for k, v in env.items()):
        raise SubmitError('env must map strings to strings')
    if args[0] != SPARK_SUBMIT:
        raise SubmitError('args must start with the spark-submit binary')
    scripts = [item for item in args if item.endswith('.py')]
    if not scripts:
        raise SubmitError('a python job script is required')
    for script in scripts:
        if not any(script.startswith(root) for root in ALLOWED_ROOTS):
            raise SubmitError('job script must live under an allowed root')
    return list(args), dict(env)


def run_job(args: list[str], env: dict, timeout: int = DEFAULT_TIMEOUT):
    process = subprocess.run(args, capture_output=True, text=True, timeout=timeout,
                             env={**os.environ, **env})
    return process.returncode, process.stdout, process.stderr


class Handler(BaseHTTPRequestHandler):
    server_version = 'spark-submit/1.0'

    def log_message(self, fmt, *args):  # keep task logs free of job noise
        pass

    def _reply(self, code: int, payload: dict):
        body = json.dumps(payload).encode('utf-8')
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == '/health':
            self._reply(200, {'status': 'ok'})
            return
        self._reply(404, {'error': 'not_found'})

    def do_POST(self):
        if self.path != '/submit':
            self._reply(404, {'error': 'not_found'})
            return
        if self.headers.get('X-Spark-Submit-Token', '') != _token():
            self._reply(401, {'error': 'unauthorized'})
            return
        length = int(self.headers.get('Content-Length') or 0)
        if length <= 0 or length > MAX_BODY_BYTES:
            self._reply(400, {'error': 'invalid_body_size'})
            return
        try:
            spec = json.loads(self.rfile.read(length).decode('utf-8'))
            args, env = validate_job(spec)
        except SubmitError as error:
            self._reply(400, {'error': str(error)})
            return
        except ValueError:
            self._reply(400, {'error': 'invalid_json'})
            return
        try:
            code, out, err = run_job(args, env)
        except subprocess.TimeoutExpired:
            self._reply(504, {'error': 'timeout'})
            return
        def excerpt(value, limit):
            if len(value) <= limit:
                return value
            head = min(4000, limit // 3)
            return value[:head] + '\n...[truncated]...\n' + value[-(limit - head - 24):]
        self._reply(200, {'exit_code': code, 'stdout': excerpt(out, 24000),
                          'stderr': excerpt(err, 16000)})


def main():
    port = int(os.environ.get('SPARK_SUBMIT_PORT', '8081'))
    server = ThreadingHTTPServer(('0.0.0.0', port), Handler)
    server.serve_forever()


if __name__ == '__main__':
    main()
