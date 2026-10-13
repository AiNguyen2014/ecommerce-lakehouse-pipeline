"""Isolated local Airflow UI inspection; credentials arrive on stdin, never in argv.

Requires the scheduler browser image. Writes only sanitized DOM descriptions and
screenshots after login under ignored airflow/data. Never stores browser auth state.
"""
import json
from pathlib import Path
import sys
from datetime import datetime, timezone
from urllib.parse import urlparse
import time
import select
import socket
import socketserver
import threading

from playwright.sync_api import sync_playwright

BASE = 'http://localhost:8080'
DAG_ID = 'lakehouse_crawlers_daily_batch'
ACTION = sys.argv[1] if len(sys.argv) > 1 else 'inspect'
PROFILE = sys.argv[2] if len(sys.argv) > 2 else 'ui_' + datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')
TARGET_RUN = sys.argv[3] if len(sys.argv) > 3 else None
OUT = Path('/opt/airflow/data/ui-incremental-pilot') / datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
OUT.mkdir(parents=True, exist_ok=False)
print('Waiting for credentials on stdin', flush=True)
credentials = json.loads(sys.stdin.readline())


class LocalRelay(socketserver.BaseRequestHandler):
    def handle(self):
        with socket.create_connection(('airflow-api-server', 8080), timeout=30) as upstream:
            peers = [self.request, upstream]
            while True:
                readable, _, _ = select.select(peers, [], [], 30)
                if not readable:
                    return
                for current in readable:
                    try:
                        data = current.recv(65536)
                    except ConnectionResetError:
                        return
                    if not data:
                        return
                    try:
                        (upstream if current is self.request else self.request).sendall(data)
                    except (BrokenPipeError, ConnectionResetError):
                        return


relay = socketserver.ThreadingTCPServer(('127.0.0.1', 8080), LocalRelay)
relay.daemon_threads = True
threading.Thread(target=relay.serve_forever, daemon=True).start()


def describe(page, label):
    # Form values, cookies, localStorage and request headers are never captured.
    data = {'url': page.url, 'text': page.locator('body').inner_text()[:14000],
            'controls': page.locator('input,textarea,button,[role="combobox"]').evaluate_all(
                "nodes => nodes.map(n => ({tag:n.tagName,type:n.type,name:n.name,id:n.id,role:n.getAttribute('role'),label:n.getAttribute('aria-label'),text:n.tagName==='BUTTON'?n.innerText:null}))"),
            'editors': page.locator('[contenteditable],.cm-content,.ace_editor').evaluate_all(
                "nodes => nodes.map(n => ({tag:n.tagName,editable:n.contentEditable,class:n.className,role:n.getAttribute('role'),label:n.getAttribute('aria-label'),text:n.innerText}))"),
            }
    (OUT / (label + '.json')).write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding='utf-8')
    page.screenshot(path=str(OUT / (label + '.png')), full_page=True)
    print(json.dumps({'label': label, 'artifact_dir': str(OUT), 'description': data if ACTION.startswith('inspect') else {'url':data['url'],'text':data['text']}}, ensure_ascii=True), flush=True)


with sync_playwright() as p:
    browser = p.chromium.launch(headless=True, args=['--disable-dev-shm-usage'])
    context = browser.new_context(viewport={'width': 1440, 'height': 1000})
    context.grant_permissions(['clipboard-read', 'clipboard-write'], origin=BASE)
    run_meta = {}
    expected = {'units': [{'source': 'phucanh', 'category': 'laptop'}], 'enable_scheduled': False,
                'mode': 'incremental', 'state_profile': PROFILE, 'detail_refresh_hours': 168,
                'max_pages': 1, 'max_products': 3, 'memory_mb': 512, 'min_free_disk_gb': 2,
                'request_timeout': 25, 'request_retries': 0, 'delay_ms': 1500, 'min_records': 1}
    def route(request):
        if urlparse(request.request.url).hostname == 'localhost':
            if request.request.method == 'POST' and urlparse(request.request.url).path.rstrip('/').endswith('/dagRuns'):
                payload = request.request.post_data_json
                if payload.get('conf') != expected:
                    request.abort()
                    return
            request.continue_()
        else:
            request.abort()
    context.route('**/*', route)
    page = context.new_page()
    page.goto(BASE, wait_until='domcontentloaded', timeout=30000)
    page.locator('input[name="username"]').fill(credentials['username'])
    page.locator('input[name="password"]').fill(credentials['password'])
    page.locator('input[type="submit"],button[type="submit"]').click()
    credentials.clear()
    page.wait_for_url(lambda url: '/auth/login' not in url, timeout=30000)
    page.goto(BASE + '/dags/' + DAG_ID, wait_until='domcontentloaded', timeout=30000)
    page.wait_for_timeout(3000)
    if ACTION in ('inspect-run', 'inspect-clear', 'replay'):
        if not TARGET_RUN or not TARGET_RUN.startswith('manual__incremental_ui_'):
            raise RuntimeError('Only this test\'s run may be inspected')
        page.goto(BASE + '/dags/' + DAG_ID + '/runs/' + TARGET_RUN, wait_until='domcontentloaded')
        page.wait_for_timeout(3000)
        describe(page, 'replay-controls')
        if ACTION in ('inspect-clear', 'replay'):
            row = page.get_by_role('row').filter(has=page.get_by_role('link', name='crawl_unit', exact=True))
            if row.count() != 1:
                # Airflow may render task IDs as buttons or plain text.
                row = page.get_by_role('row').filter(has_text='phucanh__laptop')
            if row.count() != 1:
                raise RuntimeError('Pilot mapped task row not uniquely identified')
            row.get_by_role('button', name='Clear Task Instance', exact=True).click()
            page.wait_for_timeout(500)
            describe(page, 'clear-confirmation')
            if ACTION == 'replay':
                dialog = page.get_by_role('dialog')
                if 'Affected Tasks: 1' not in dialog.inner_text() or TARGET_RUN not in dialog.inner_text():
                    raise RuntimeError('Clear scope must contain exactly this pilot task')
                with page.expect_response(lambda r: r.request.method in ('POST', 'PATCH') and 'clear' in urlparse(r.url).path.lower(), timeout=15000) as response:
                    dialog.get_by_role('button', name='Confirm', exact=True).click()
                result = response.value
                if result.status not in (200, 201, 204):
                    raise RuntimeError('Clear API status ' + str(result.status))
                deadline = time.monotonic() + 180
                while time.monotonic() < deadline:
                    page.wait_for_timeout(3000)
                    page.reload(wait_until='domcontentloaded')
                    page.wait_for_timeout(1000)
                    row = page.get_by_role('row').filter(has_text='phucanh__laptop')
                    if row.count() == 1 and 'Success' in row.inner_text() and '\t2\t' in row.inner_text():
                        break
                else:
                    describe(page, 'replay-timeout')
                    raise RuntimeError('Cleared task did not succeed on try 2')
                describe(page, 'replay-result')
                (OUT / 'replay.json').write_text(json.dumps({'dag_id': DAG_ID, 'dag_run_id': TARGET_RUN,
                    'task_id': 'crawl_unit', 'map_index': 0, 'try_number': 2, 'state': 'success'}, indent=2), encoding='utf-8')
        browser.close()
        relay.shutdown()
        relay.server_close()
        raise SystemExit(0)
    describe(page, 'dag')
    page.get_by_role('button', name='Trigger Dag', exact=True).click()
    page.wait_for_timeout(1000)
    describe(page, 'trigger-form')
    page.get_by_role('button', name='Advanced Options', exact=True).click()
    page.wait_for_timeout(300)
    describe(page, 'advanced-options')
    if ACTION == 'run':
        run_id = 'manual__incremental_ui_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
        page.locator('input[name="dagRunId"]').fill(run_id)
        page.locator('input[name="logicalDate"]').fill(datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S'))
        editor = page.locator('.monaco-editor:visible')
        if editor.count() != 1:
            raise RuntimeError('Configuration JSON editor not uniquely identified')
        editor.click()
        page.keyboard.press('Control+Home')
        page.keyboard.press('Control+Shift+End')
        # Paste public run configuration atomically, as in the manual UI workflow.
        # No auth state is read by this script or placed in the isolated clipboard.
        page.evaluate('(text) => navigator.clipboard.writeText(text)', json.dumps(expected, indent=2))
        page.keyboard.press('Control+V')
        page.locator('input[name="dagRunId"]').click()
        page.wait_for_timeout(300)
        describe(page, 'before-trigger')
        try:
            with page.expect_response(lambda r: r.request.method == 'POST' and urlparse(r.url).path.rstrip('/').endswith('/dagRuns'), timeout=15000) as response:
                page.get_by_role('button', name='Trigger', exact=True).click()
        except Exception:
            describe(page, 'trigger-failure')
            raise
        result = response.value
        if result.status not in (200, 201):
            raise RuntimeError('Trigger API status ' + str(result.status))
        payload = result.json()
        run_meta = {k: payload.get(k) for k in ('dag_id', 'dag_run_id', 'state', 'logical_date', 'run_after')}
        run_meta['conf'] = expected
        (OUT / 'run.json').write_text(json.dumps(run_meta, indent=2), encoding='utf-8')
        print(json.dumps({'triggered': run_meta, 'artifact_dir': str(OUT)}), flush=True)
        def observe(response):
            if response.request.method == 'GET' and '/dagRuns/' in urlparse(response.url).path and response.status == 200:
                try:
                    body = response.json()
                    if body.get('dag_run_id') == run_id:
                        run_meta['state'] = body.get('state')
                except (ValueError, TypeError):
                    pass
        page.on('response', observe)
        deadline = time.monotonic() + 180
        while run_meta.get('state') not in ('success', 'failed') and time.monotonic() < deadline:
            page.wait_for_timeout(3000)
            page.reload(wait_until='domcontentloaded')
        page.wait_for_timeout(1500)
        describe(page, 'run-result')
        (OUT / 'run.json').write_text(json.dumps(run_meta, indent=2), encoding='utf-8')
        print(json.dumps({'completed': run_meta, 'artifact_dir': str(OUT)}), flush=True)
        if run_meta.get('state') != 'success':
            raise RuntimeError('UI pilot did not reach success within deadline')
    browser.close()
relay.shutdown()
relay.server_close()
