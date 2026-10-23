# Ozone-aware deferred transfer: deployment and operations

## What changes and what stays intact

Crawler schedule remains every three days, anchored at **09:00 Asia/Ho_Chi_Minh**.
No crawler adapter, JSONL format, local paths, remote layout, Connection, pool,
retention policy, PostgreSQL or FAB configuration changes. The inspected deployment
has **87 COMMITTED category units** in the five backfilled batches. They are not
requeued, rehashed, HEAD-checked or uploaded by normal dispatch.

The prior event immediately triggered a transfer, and the prior 06:00 reconcile
mapped categories directly. Both now use a small shared dispatcher. This is
deferred work through a durable outbox and periodic short tasks, **not** a long
sensor or a task waiting from morning to evening. No triggerer/Redis/Celery or
other service is introduced.

```text
Crawler -> finalize report (success or partial)
        -> prepare exact event
        -> register durable batch + eligible READY units
        -> check window, active runs, authorized S3 readiness
        -> zero or one exact transfer request

Evening reconcile -> discover recent manifest roots + older ledger pending batches
                  -> check window, active runs, authorized S3 readiness
                  -> zero or one exact transfer request

Transfer batch -> window/readiness gate before creating category maps
               -> mapped categories check policy again at their start
               -> existing V2 publisher, verification and _SUCCESS protocol
```

Daytime events register local work without contacting Ozone. During the window,
an event can dispatch immediately. A missed event is recovered by reconciliation.
Failed crawler units are excluded, while successful partial-batch units remain
eligible. The existing `validate_ingest` failure branch still prevents a partial
crawl from being reported as a successful crawler DagRun.

## Window and readiness

Default start window is **[19:00, 23:00)** Vietnam time, every day. Reconcile cron
is `*/15 19-22 * * *`, `catchup=False`, one active dispatcher run. Delayed/manual
runs also check actual wall-clock time, so a run queued until after 23:00 cannot
start uploads. Crawler completion at 23:30 stays pending until a later window.

Each probe uses the existing `ozone_s3` Connection/client factory, path style,
SigV4 and `HeadBucket(lakehouse-landing)`: 3-second connect/read timeouts and **one
total S3 attempt**. It uploads nothing. Structured results contain status, UTC
timestamp, latency and sanitized reason, never keys, passwords or SDK exception
strings. Network/connectivity, DNS, timeouts, closed connections and temporary
5xx/429 responses defer work. Missing/invalid credentials, access denied, missing
bucket, invalid configuration and unexpected errors are visible errors; they
do not create transfer runs and are not disguised as VM downtime. There are no
Airflow retries on readiness dispatch tasks; the next scheduled check is bounded.

An offline check finishes `DEFERRED_OFFLINE` and creates **no category maps**.
Outside-window checks record `OUTSIDE_WINDOW`; occupied capacity records
`ALREADY_RUNNING`. Category tasks independently defer without uploads if the
window closes or the VM disappears before they start. Permanent category probe
errors use `AirflowFailException`, avoiding futile task retries. Network failures
inside an actual upload retain existing bounded API/task retries and ledger
failure reporting. A later retry checks readiness/window before uploading again.

Uploads already started are allowed to finish past 23:00; there is no wall-clock
kill. If the VM shuts down, verification/commit may fail and the unfinished unit
remains recoverable. Set a conservative latest start, such as 22:30, to reduce
that exposure. This cannot guarantee that a large upload finishes before shutdown.

## Configuration and deployment files

Non-secret overrides are forwarded by the common Airflow environment in
`airflow/compose.yaml`. Examples are in `airflow/.env.ozone-transfer.example`.
Append selected settings to the existing `airflow/.env`; **do not replace that
file**, which contains unrelated secrets.

| Setting | Default |
|---|---|
| `OZONE_TRANSFER_WINDOW_START` | `19:00` |
| `OZONE_TRANSFER_WINDOW_END` | `23:00` |
| `OZONE_TRANSFER_LATEST_START` | Empty: use WINDOW_END |
| `OZONE_READINESS_CHECK_INTERVAL_MINUTES` | `15` |
| `OZONE_READINESS_CONNECT_TIMEOUT` | `3` seconds |
| `OZONE_READINESS_READ_TIMEOUT` | `3` seconds |
| `OZONE_DISPATCH_BATCH_LIMIT` | `16` candidate batches per check; at most one dispatch |
| `OZONE_TRANSFER_MAX_ACTIVE_RUNS` | `1` |

Window configuration is same-day `HH:MM`; require START < LATEST_START <= END.
The interval must divide an hour. Partial-hour windows are filtered at runtime.
Changing these environment values requires recreating the three Airflow services
so parser and worker configurations agree. Code-only bind-mounted changes need
no image rebuild. The existing `LAKEHOUSE_TRANSFER_*` data/state/lookback settings
continue to apply; default discovery lookback is 14 days.

`CRAWLER_START_TIME` is not added: the existing timezone/start_date/three-day
schedule remains its source of truth. Pool slots are managed through Airflow,
not a new `OZONE_TRANSFER_POOL_SLOTS` variable. Keep `ozone_transfer` at **1**.
Global parallelism remains **1**. Consequently a probe/transfer may wait for a
running crawler category to release the sole worker; 15 minutes is the intended
schedule, not a guarantee while that worker is occupied. No resource limits were
raised to hide this constraint.

## Additive migration and recovery protocol

Two tables are created idempotently in the existing transfer SQLite DB on first
use: `transfer_dispatch_batches` and `transfer_dispatch_health`. **No columns,
statuses, category rows or commit timestamps in `transfer_units` are changed by
this migration.** WAL and short transactions remain in use. No transaction is
held during S3 calls.

The batch table has one row per exact manifest root/date/batch, a metadata token,
pending/complete state, stable dispatch run ID, generation, decision and timestamps.
The health singleton records last probe, last READY timestamp and last decision.
Repeated probes do not append events or multiply category rows.

An OS dispatch lock serializes the immediate event and periodic dispatcher. It
is separate from category upload locks. Claiming writes the run ID **before**
triggering. A crash before or after trigger creation resends that same ID with
`skip_when_already_exists=True`; no reset/replacement of a DagRun occurs.
Public Task SDK `ti.get_dr_count()`/`ti.get_dagrun_state()` inspect the target
run, including queued/manual work, without reading metadata DB from task code.
A queued/running transfer prevents new dispatch. When a run is terminal, the
claim is released and remaining valid pending units can receive a new generation.
This also recovers a run which failed before producing any XCom or summary.

Exactly-once delivery is not assumed. Stable trigger IDs, `max_active_runs=1`,
category OS locks, deterministic keys and verified remote commits provide safe
at-least-once behavior. External manual submissions can race with a dispatcher
claim, but the DAG run cap and category commit reconciliation remain authoritative.
Normal dispatch filters ledger COMMITTED units before reading their product files;
an explicit manual committed replay still verifies remote evidence before SKIP.

Discovery uses bounded date directories and manifest metadata, plus pending ledger
identities **without a lookback cutoff**. A pending outbox row itself also survives
the window. Local artifacts must remain available. Invalid local units stay failed
and are not dispatched; other valid units can proceed. Invalid batch candidates
back off for one hour so they do not permanently starve later batches. An atomic
crawler manifest-directory/report change reactivates a completed/backed-off row.
Manually repaired local files without a metadata change may wait for the backoff,
or be replayed through an exact main-DAG run.

Queued/manual main runs have their own pre-map gate. Automatic replay never
propagates `force_reupload=true`. If a manual forced/subset run is deferred, the
outbox represents normal eligible work for that batch, not an instruction to
force later; reissue any deliberate force inside the permitted window.

## Logging and backlog inspection

Look for `OZONE_READINESS`, `TRANSFER_DISPATCH`, `TRANSFER_UNIT` and existing
`transfer_result`/`transfer_summary` records. Distinguish CLAIMED (durable request)
from TRIGGERED (Airflow confirms run existence), offline/window defer, already
running, invalid local data and permanent readiness errors.

Backlog includes pending batch count, known pending category count/age, committed
count, last successful readiness and last successful transfer. After a missed
event, a newly discovered batch may have no category rows until an online planning
pass; it still appears as a pending batch. Category deferrals are counted separately
from actual failed uploads. Existing all-success guards remain in place so an
all-done summary never hides real mapped failures.

```powershell
Set-Location D:\lakehouse-pipelines
docker compose -f airflow/compose.yaml exec -T airflow-scheduler python -B -c "import sys; sys.path.insert(0,'/opt/airflow/dags'); from lakehouse_transfer.config import TransferConfig; from lakehouse_transfer.dispatch_store import DispatchStore; print(DispatchStore(TransferConfig.from_env()).backlog())"
```

This command initializes only the additive outbox tables if they do not exist.
Reconcile retains `dry_run=true` compatibility: readiness/planning can be previewed,
but it creates no dispatch claim or transfer run. It may update control-plane
metadata. The old `audit_committed=true` option now fails explicitly: use exact
main-DAG replay for an intentional committed-category audit. It is not silently
ignored or converted into a historical retransfer.

## Safe Windows rollout checklist

1. Inspect current runs, pause new main submissions if deployment will overlap
   active work, and let uploads finish. Do not clear or delete queued/running
   DagRuns. A queued run using older conf is accepted by the new main window gate.
   Do not replace task graphs in a running reconcile/crawler run; wait for it.
2. Back up the ledger through SQLite backup API or while all writers are stopped;
   never copy just an active WAL database file. Preserve crawler manifests.
3. Deploy the changed bind-mounted files. Keep reconcile paused and retention's
   file/pause state unchanged. No automatic production activation is performed.
4. Validate configuration and imports without dumping expanded secrets:

```powershell
docker compose -f airflow/compose.yaml config --quiet
docker compose -f airflow/compose.yaml exec -T -e AIRFLOW__LOGGING__LOGGING_LEVEL=CRITICAL airflow-scheduler python -B -m unittest discover -s /opt/airflow/orchestration-tests -q
docker compose -f airflow/compose.yaml exec -T airflow-dag-processor airflow dags list-import-errors --local --bundle-name dags-folder --output json
docker compose -f airflow/compose.yaml exec -T airflow-scheduler airflow dags list --local --bundle-name dags-folder --output table
docker compose -f airflow/compose.yaml exec -T airflow-scheduler airflow pools list
```

5. If environment overrides were added, recreate only Airflow components after
   active tasks finish; leave PostgreSQL and its volume alone:

```powershell
docker compose -f airflow/compose.yaml up -d --no-build airflow-api-server airflow-dag-processor airflow-scheduler
```

6. In the FAB Connection UI verify `ozone_s3`: Generic, Host
   `http://192.168.194.19:9878`, Login=Ozone Access Key, Password=Secret Key,
   Extra `{"region_name":"us-east-1","addressing_style":"path"}`. Never print
   connection listings, secret values or full SDK diagnostics. No SSH/kinit needed.
7. Verify crawler still shows its unchanged three-day/09:00 schedule. Reconcile
   must show `*/15 19-22 * * *`, timezone Asia/Ho_Chi_Minh; main remains unscheduled.
8. Run the offline fixture tests below. For a manual production offline check,
   leave main paused and trigger reconcile while the VM is known offline in the
   window; expect `DEFERRED_OFFLINE`, no transfer runs, no category map fan-out.
   Outside the window expect OUTSIDE_WINDOW without even an S3 probe. Do not change
   the real Connection to a deliberately broken endpoint as an outage test.
9. During an allowed online window, perform one **idempotent committed replay**:

```powershell
docker compose -f airflow/compose.yaml exec -T airflow-scheduler python -B -c "import json,subprocess,sys; conf={'ingest_date':'2026-10-17','batch_id':'20261017T020000Z','units':[{'source':'phongvu','category':'pc'}],'dry_run':False,'force_reupload':False}; sys.exit(subprocess.call(['airflow','dags','trigger','lakehouse_transfer_batch','--run-id','manual__ozone_window_audit_pc','--conf',json.dumps(conf)]))"
```

Unpause main only when ready to execute queued work. Verify SKIP, zero uploaded
bytes, unchanged Ozone objects and the existing three-object V2 category prefix.
This intentional audit may update that category's local attempt/verification
timestamps; it is **not** part of the additive migration or automated tests.
10. Only after validation, activate the evening dispatcher:

```powershell
docker compose -f airflow/compose.yaml exec -T airflow-scheduler airflow dags unpause lakehouse_transfer_reconcile
```

Do not unpause local retention. Observe the next real crawler event: midday READY/
OUTSIDE_WINDOW, then evening readiness/claim/trigger and independent category commits.

## Tests, limitations and rollback

Validation performed on 2026-10-18:

- All **102 relevant automated tests passed**.
- Airflow's `dags list-import-errors --output json` returned `[]`.
- Compose configuration validation, Python syntax checks and `git diff --check`
  passed (Git reported line-ending warnings only).
- An outside-window fixture DagRun completed successfully with the mapped trigger
  skipped and no transfer requests or remote operations.
- Additive migration on a SQLite backup preserved every column of all **87**
  category records. The real ledger's category-row fingerprint was unchanged:
  `a2427330f86881aad6e6b6c1109bb5e72692a5383ebb6edd5ff35372d9cf9682`.
- Production reconcile and retention remained paused. No live Ozone upload,
  deletion, service restart or dispatcher activation was performed.

Automated tests cover midday defer, 19:15 recovery, offline evening, immediate
20:00 event, 23:30 defer, restart/claim reuse, concurrent dispatch, old pending
work, partial crawls, permanent errors, remote replay and interrupted uploads.
They use fake S3 or disposable fixtures, never mutate the real bucket. A complete
outside-window dispatcher DagRun was validated with a temporary ledger/manifest
root. Live VM startup/shutdown, real post-crawl event delivery and remote metadata
preservation still require operator integration validation.

Rollback: pause reconcile, stop new crawler submissions and let active uploads
finish; never kill solely for the clock boundary. Restore the previous immediate
event/reconcile/main/orchestration/client/config source versions together. Leave
the added outbox tables, category ledger and manifests intact: old code ignores
the new tables. Keep pool, storage layout and Connection unchanged. Restore
previous non-secret environment settings if changed and recreate only Airflow
services. Inspect queued runs and do not reset/replay successful categories to
clean up the queue. Retention is outside this rollback.

The working tree already contains uncommitted and untracked V2 files. Take a
source snapshot including those files before rollout; `git restore` alone cannot
reconstruct that prior implementation.

Files added: `window.py`, `readiness.py`, `dispatch_store.py`, `dispatcher.py`,
`test_transfer_deferred.py`, `.env.ozone-transfer.example`, and this runbook.
Files modified: `config.py`, `s3_client.py`, `orchestration.py`, the crawler/main/
reconcile DAGs, `compose.yaml`, Connection/DAG tests, and existing transfer/README
documentation. `publisher.py`, `ledger.py`, retention code and crawler adapters
are unchanged by this hardening task.

Public interface references: [Airflow 3 Task Context methods](https://airflow.apache.org/docs/apache-airflow/3.3.1/public-airflow-interface.html),
[TriggerDagRunOperator](https://airflow.apache.org/docs/apache-airflow-providers-standard/stable/_api/airflow/providers/standard/operators/trigger_dagrun/index.html).
