"""End-to-end smoke check of the documented HTTP path.

Starts the real uvicorn server on a free loopback port, drives the public API
with the standard library only, and exits non-zero if any check fails.

    pip install -e '.[test]'
    python scripts/api_smoke.py

This exercises the served application, not the in-process test client: the
factory command from the README, the API-key dependency and the request body
limit all run for real.
"""
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def free_port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def call(url, method='GET', body=None, key=None, timeout=10):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        request.add_header('content-type', 'application/json')
    if key is not None:
        request.add_header('X-API-Key', key)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def main():
    key = 'smoke-' + os.urandom(8).hex()
    port = free_port()
    base = f'http://127.0.0.1:{port}'
    checks = []

    with tempfile.TemporaryDirectory() as tmp:
        env = dict(
            os.environ,
            NILEFLOW_API_KEY=key,
            NILEFLOW_DB=str(Path(tmp) / 'smoke.db'),
            PYTHONPATH=str(ROOT),
        )
        server = subprocess.Popen(
            [sys.executable, '-m', 'uvicorn', 'nileflow.api:create_app',
             '--factory', '--host', '127.0.0.1', '--port', str(port),
             '--log-level', 'warning'],
            cwd=ROOT, env=env,
        )
        try:
            deadline = time.time() + 30
            while True:
                if server.poll() is not None:
                    print(json.dumps({'ok': False, 'error': 'server exited before readiness',
                                      'returncode': server.returncode}, indent=2))
                    return 1
                try:
                    if call(base + '/metrics', key=key, timeout=2)[0] == 200:
                        break
                except Exception:
                    pass
                if time.time() > deadline:
                    print(json.dumps({'ok': False, 'error': 'server not ready within 30s'}, indent=2))
                    return 1
                time.sleep(0.2)

            def check(name, got, want):
                checks.append({'check': name, 'got': got, 'expected': want, 'ok': got == want})

            check('metrics without api key', call(base + '/metrics')[0], 401)
            check('metrics with api key', call(base + '/metrics', key=key)[0], 200)

            dag = {
                'idempotency_key': 'smoke-' + os.urandom(4).hex(),
                'tasks': [
                    {'name': 'extract', 'handler': 'extract', 'payload': {'values': [1, 2, 3, 4]}},
                    {'name': 'sum', 'handler': 'sum', 'depends_on': ['extract']},
                    {'name': 'mean', 'handler': 'mean', 'depends_on': ['sum']},
                ],
            }
            status, text = call(base + '/workflows', method='POST', body=dag, key=key)
            check('submit workflow', status, 201)
            workflow_id = json.loads(text)['id'] if status == 201 else ''

            status, text = call(base + f'/workflows/{workflow_id}', key=key)
            check('read workflow', status, 200)
            tasks = json.loads(text)['tasks'] if status == 200 else []
            check('task count', len(tasks), 3)
            check('tasks start pending', all(t['state'] == 'pending' for t in tasks), True)
            check('unknown workflow', call(base + '/workflows/no-such-workflow', key=key)[0], 404)

            status, text = call(base + f'/workflows/{workflow_id}/cancel', method='POST', key=key)
            check('cancel workflow', status, 200)
            check('cancelled task count', json.loads(text)['cancelled'] if status == 200 else None, 3)
            check('events readable', call(base + f'/workflows/{workflow_id}/events', key=key)[0], 200)
        finally:
            server.terminate()
            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server.kill()

    ok = all(item['ok'] for item in checks)
    print(json.dumps({'ok': ok, 'checks': checks}, indent=2))
    return 0 if ok else 1


if __name__ == '__main__':
    sys.exit(main())
