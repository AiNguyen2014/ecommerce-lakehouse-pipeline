# Ozone transfer V2 operations

> Current dispatch policy: [Ozone-aware deferred transfer rollout](ozone_deferred_transfer_runbook.md).
> Events now register durable pending batches; evening reconciliation dispatches
> exact main-DAG runs only when window/readiness permit. Earlier immediate-event
> and 06:00 direct-reconciliation descriptions below document the original V2 rollout.

## Architecture and ownership

The crawler runs every three days, unchanged. After all its mapped crawlers finish,
`publish_batch` finalizes `report.json`, including on partial failure. The new
`prepare_transfer_event` runs after that collector with `all_done`, and
`TriggerDagRunOperator` queues `lakehouse_transfer_batch` with an exact date,
batch ID and manifest root. It never waits for uploads. A deterministic crawler
trigger run ID and `skip_when_already_exists=True` make delivery retries safe.
The existing `validate_ingest` failure branch remains a leaf, so partial crawler
failure is never hidden by a successful transfer trigger.

Successful unit manifests are independently eligible. The inspected real batch
`20261017T020000Z` has **39 successes, 33 failures**, a partial `report.json` and
no batch `manifest.json`. Requiring global batch success would lose useful units.
Pending/failed/missing unit manifests are ignored until they become successful.
If there are no successful units, event preparation skips. If report finalization
itself fails, no event is sent; reconciliation later recovers published unit metadata.

```mermaid
flowchart TD
    C[Crawler mapped units] --> P[Finalize report: success or partial]
    P --> E[Prepare exact event and trigger V2]
    E --> L[load_batch_context]
    L --> B[build_transfer_units]
    B --> D[persist_or_update_ledger]
    D --> T[transfer_category mapped in ozone_transfer pool]
    T --> S[transfer_summary: all_done]
    T --> G[transfer_complete: all_success guard]
    S --> G
    R[Daily bounded reconciliation] --> T
```

`lakehouse_transfer_batch` has `schedule=None`, `catchup=False`, one active run,
and room for two active tasks. All category publishers share `ozone_transfer`.
The pool starts at **1**. Each upload uses one classic boto3 transfer worker,
threads disabled, and a 64 MiB multipart threshold/chunk. The main and repair DAG
use the same publisher and ledger. Kernel file locks keyed by category identity
prevent simultaneous publication/retention of the same prefix across those DAGs;
different categories have independent prefixes and locks.

New DAGs start paused for rollout. The crawler can enqueue a transfer while it is
paused; it does not fail solely because the target is paused. Unpause the main
DAG only after Connection and dry-run validation. Unpause reconciliation after
reviewing the backlog: its scheduled default performs **real transfers**.
Retention remains dry-run by default even when unpaused.

## Input and metadata contracts

Main DAG input:

```json
{
  "ingest_date": "2026-10-17",
  "batch_id": "20261017T020000Z",
  "manifest_root": "/opt/airflow/data/processed/_manifests/ingest_date=2026-10-17/batch=20261017T020000Z",
  "units": [{"source": "phongvu", "category": "pc"}],
  "dry_run": true,
  "force_reupload": false
}
```

`manifest_root` is optional but, when supplied, must match the exact configured
batch path. Empty `units` selects all successful categories in that exact plan;
the optional array supports manual replay of a single category. Source inventory
comes from `crawler_orchestration.SOURCES`; categories come from `plan.json`.
There is no processed-tree glob or historical scan on the main path.

The reader verifies plan identity/uniqueness, the unit's frozen-job contract digest,
success/schema state, source/date/batch/category and exact canonical paths. It
reuses existing `jsonl.path`, `bytes`, `sha256`, unit `run_id` and local marker.
Crawler unit finalization now adds `jsonl.mtime_ns`, optional historical `csv.mtime_ns` and top-level
`completed_at_utc`, preserving old schema versions and old consumer fields.
Existing finalizer validation still accepts manifests without these extensions.

The crawler block is **additive** metadata, not an ingestion gate. Each unit
entry carries a `crawler` object (how the batch was crawled: `mode`,
`crawl_scope`, `max_pages`, `max_products`, `min_records`, `delisting_enabled`,
plus incremental/catalog fields when present), frozen from the plan job so the
transfer and Silver sides know exactly how the data was produced. The transfer
reader copies it onto the unit as `crawler_controls` only when it is present;
older committed units keep their shape and never fail because it is absent.
It is emitted into the remote manifest as the `crawler_controls` sibling of the
`crawler` provenance block (which stays unchanged so old commits still
reconcile), and read back by Silver to classify a unit as *familiar* (matches a
profiled snapshot, keeps its `file_id`) or *stranger-known* (accepted only when
the category appears in the optional `crawler_categories` config, processed
with `file_id=None`).

Transfer unit metadata persisted in the ledger looks like:

```text
id: phongvu/2026-10-17/20261017T020000Z/pc
source, category, ingest_date, batch_id
local_path, local_size_bytes, local_sha256, local_mtime_ns
remote_prefix, remote_key
crawler_manifest, crawler_run_id, crawler_completed_at_utc
```

Only this compact metadata and mapped `{id}` references enter XCom; no product
contents do. A malformed individual unit becomes a failed placeholder/ref which
its own mapped task reloads on retry. It cannot be published until valid metadata
replaces the placeholder. Invalid/duplicate **batch plan identity** fails the
planning task, since safe category identities cannot then be established.

For old unit manifests without mtime, the first explicit planning pass streams
SHA-256 once, compares the crawler digest and persists the observed mtime. Later
plans reuse that identity. New manifests require no transfer-side hashing. Every
actual upload checks local size/mtime/marker before and after upload. This assumes
finalized files remain immutable; size/mtime is not an adversarial tamper-proof
substitute for hashing. Deliberate source replacement needs a new crawler batch.

Only full catalog/bounded snapshot output is accepted. Incremental profile paths
are rejected until they have a separate namespace contract; mixing their profiles
into the same source/date/batch/category prefix would collide. Since 2026-10-18,
active crawler CLI runs produce JSONL only, including incremental Phuc Anh.
Markers follow JSONL finalization; new crawler manifests omit CSV descriptors.
Historical paired manifests still require and verify their declared CSV.
Existing CSV artifacts are not deleted by this change. **V2 uploads JSONL only.**

## Canonical Landing and commit protocol

```text
s3://lakehouse-bronze/source=phongvu/ingest_date=2026-10-17/
  batch_id=20261017T020000Z/category=pc/
    products.jsonl
    transfer_manifest.json
    _SUCCESS
```

The `.json` local JSON Lines file is uploaded unchanged as `products.jsonl`.
No CSV, work database, catalog report, raw cache or state file is uploaded.
`warehouse` is prohibited as the configured Landing bucket.

Per-category manifest example (hash abbreviated only for documentation):

```json
{
  "schema_version": 2,
  "source": "phongvu", "category": "pc",
  "ingest_date": "2026-10-17", "batch_id": "20261017T020000Z",
  "file": {
    "name": "products.jsonl", "size_bytes": 176520,
    "sha256": "<64 lowercase hex characters>",
    "remote_key": "source=phongvu/ingest_date=2026-10-17/batch_id=20261017T020000Z/category=pc/products.jsonl"
  },
  "crawler": {
    "manifest_path": "/opt/airflow/data/processed/_manifests/ingest_date=2026-10-17/batch=20261017T020000Z/units/phongvu__pc.json",
    "run_id": "scheduled__2026-10-17T02:00:00+00:00",
    "completed_at_utc": "2026-10-17T03:00:00+00:00"
  },
  "transfer": {
    "dag_id": "lakehouse_transfer_batch", "run_id": "manual__v2_pc",
    "attempt": 1, "transferred_at_utc": "2026-10-17T15:00:00+00:00"
  }
}
```

Commit order is local validation -> JSONL upload -> remote HEAD verification ->
manifest PUT -> manifest size/content verification -> local stat recheck ->
`_SUCCESS` PUT **last** -> marker HEAD -> ledger COMMITTED. Spark must consume
only V2 category prefixes with `_SUCCESS`; a manifest by itself is uncommitted.
There is no shared batch manifest to rewrite or lock.

Remote ContentLength must match. SHA-256 is stored as custom metadata and compared
if Ozone returns it; absent custom metadata still permits size-based verification.
No ETag interpretation, optional checksum API or full remote download is used.
End-to-end remote rehash is a future explicit integrity audit, not a hot-path task.

On an exact replay, valid marker + matching manifest + verified data means
`SKIP already_transferred`, no writes. Objects without a marker are uncommitted
and may be overwritten deterministically. A committed prefix with missing/bad
manifest, bad size or mismatched SHA metadata **fails**, including under force:
there is no automatic corruption repair. Explicit `force_reupload=true` can
republish a **verified matching** category: revoke marker, verify absence, replace
data/manifest, then republish. Pause downstream readers first; consumers that
cached an old marker are outside this commit protocol. Force does not permit
changing the immutable crawler identity or repairing a corrupt committed prefix.

## Crawler transfer and prefix lock

`lakehouse_transfer_crawler` is the thin DAG that moves finalized crawler batches
to Ozone with a per-category prefix lock. It reuses the shared
`lakehouse_transfer` planning/ledger/publication modules and adds two guards:

- **Crawler-batch validation** — the batch's `report.json` must exist and be
  finalized (`status` success/partial, matching `batch_id`) with at least one
  successful unit before any category is transferred.
- **Per-category Ozone prefix lock** — each mapped transfer runs under a
  conditional-put lock object at `<remote_prefix>_transfer.lock` (a sibling of
  the committed prefix, so the canonical `products.jsonl` + `transfer_manifest.json`
  + `_SUCCESS` layout is untouched and invisible to the Silver committed-prefix
  walk). A category whose lock is held by a concurrent run returns
  `deferred / PREFIX_LOCKED` instead of racing on the committed prefix. The lock
  is released only on a clean success; an uncertain commit keeps it so a human
  reconciles from remote truth before the next run.

## Connection and secrets

In FAB UI **Admin -> Connections**, create Generic Connection `ozone_s3`:

| Field | Value |
|---|---|
| Host | `http://s3g:9878` |
| Login | Ozone-issued Access Key |
| Password | Ozone-issued Secret Key |
| Extra | `{"region_name":"us-east-1","addressing_style":"path"}` |

An Extra `endpoint_url` may override Host. Credentials are fetched only at task
runtime with `airflow.sdk.Connection.get`, explicitly passed to boto3, using
path-style access and SigV4. No Windows profile, IAM fallback, aws.exe or AWS
provider is required. Keep the existing Fernet key and Airflow access controls.
Do not put credentials in code, DAG params, CLI history, documentation or logs.
SDK exception messages/signatures are suppressed; keep SDK debug logging disabled.

Credentials were issued on the secure Ozone master via
`kinit project_de@LAKEHOUSE.LOCAL` and `ozone s3 getsecret`. **Airflow never runs
these commands** and does not change Ozone/Kerberos configuration. The supplied
HTTP endpoint runs over the existing ZeroTier connection.

The principal needs bucket HEAD, object HEAD/GET/PUT and multipart permissions;
DeleteObject is only needed for explicit force revocation. No `warehouse` access
or Ozone service administration is needed.

## Pool, deployment and future concurrency

PowerShell, repository root:

```powershell
Set-Location D:\lakehouse-pipelines
docker compose -f airflow/compose.yaml exec -T airflow-scheduler airflow pools set ozone_transfer 1 'One Ozone category transfer at a time'
```

The pool was created with one slot during this implementation; DAG code never
creates or changes pools. UI alternative: **Admin -> Pools**, `ozone_transfer`,
Slots **1**. Keep `crawler_serial` at one slot.

Later, after measuring RAM/network pressure:

```powershell
docker compose -f airflow/compose.yaml exec -T airflow-scheduler airflow pools set ozone_transfer 2 'Two independent Ozone categories'
```

No DAG code change is needed. The existing Compose global parallelism is **1**;
to actually run two tasks simultaneously, set `AIRFLOW__CORE__PARALLELISM` to `2`
in the common environment and recreate Airflow services. This was **not changed**
here. Per-DAG transfer caps already allow two tasks. Account for crawler plus
transfer memory within the existing scheduler container limit. This is a single
Docker-host LocalExecutor design, not a distributed multi-host lock service.

No dependencies or mounts changed: Airflow's Python already has boto3/botocore
1.43.56 and the standard TriggerDagRunOperator provider. The scheduler mounts
`D:\lakehouse-pipelines\data` as `/opt/airflow/data`; DAGs/tests use existing
bind mounts. No rebuild or restart is required for these source changes.

## Ledger, retry and backlog

Persistent DB: `/opt/airflow/data/state/transfer/transfer.sqlite3`, equivalent to
`D:\lakehouse-pipelines\data\state\transfer\transfer.sqlite3`.
It is outside Airflow's PostgreSQL metadata schema and outside retained datasets.
`Ledger` owns its SQL; DAG business logic uses methods so a future dedicated
PostgreSQL implementation can replace that boundary.

`transfer_units` has a unique `(source, ingest_date, batch_id, category)` key, plus:

- `id`, the four identity columns, `local_path`, `local_size_bytes`,
  `local_sha256`, `local_mtime_ns`, `remote_prefix`, `remote_key`, `unit_json`.
- `status`, `attempt_count`, `last_error_code`.
- `discovered_at_utc`, `started_at_utc`, `uploaded_at_utc`, `verified_at_utc`,
  `committed_at_utc`, `updated_at_utc`.
- `retention_started_at_utc`, `local_deleted_at_utc` for restart-safe local cleanup.

States cover READY, UPLOADING, UPLOADED, VERIFIED, COMMITTED and FAILED;
DISCOVERED is reserved. WAL, 30-second busy timeout, explicit transactions and
prompt connection closure support two writers. No transaction remains open
during upload. Category OS locks are automatically released on process death;
the lock files themselves remain. Do not delete live lock files.

Each mapped category retries three times, five minutes apart, with a configurable
three-hour attempt timeout. Botocore is bounded to four API attempts, 10-second
connect and 60-second read timeouts. Completed categories are not re-uploaded
because a sibling fails. A killed task after remote marker PUT but before ledger
update verifies remote truth and restores COMMITTED on retry. A ledger COMMITTED
row with a missing marker is logged as a reconciliation issue and safely
republished as an uncommitted prefix; corrupt marked prefixes fail instead.

The ledger never authorizes deletion or skipping without the relevant remote
checks. A dry run creates/updates control-plane planning/cache records but does
not call S3 or modify product files; READY records are eligible for later repair.
The `all_done` summary aggregates small task results, including failed map indexes.
A separate `all_success` leaf guard preserves failed DagRun state.

Inspect backlog without printing credentials:

```powershell
docker compose -f airflow/compose.yaml exec -T airflow-scheduler python -B -c "import sys; sys.path.insert(0,'/opt/airflow/dags'); from lakehouse_transfer.config import TransferConfig; from lakehouse_transfer.ledger import Ledger; ledger=Ledger(TransferConfig.from_env().state_path); print(ledger.backlog()); print([(r['id'],r['status'],r['attempt_count'],r['last_error_code']) for r in ledger.rows(pending_only=True,limit=100)])"
```

Logs include source/category/date/batch, path/prefix, size/SHA, attempt, upload and
verification duration and final status. Summaries include planned/transferred/
skipped/failed units, planned/uploaded bytes, duration, throughput, backlog count
and oldest pending age. Dry-run byte counts are plans, not evidence of upload.
Aggregate uploaded bytes count successful mapped task results, not bytes spent
on failed attempts or SDK/multipart retries; failed-attempt phase timings and
completed file uploads are available in the per-category failure log.

## Reconciliation

`lakehouse_transfer_reconcile` runs daily at **06:00 Asia/Ho_Chi_Minh**, catchup off.
It queries durable non-COMMITTED rows and inspects exact manifest date directories
for today and the previous 13 days. It never traverses historical product data.
Existing pending units outside the window remain retryable from indexed ledger
state. Default mode excludes known COMMITTED units before local metadata/data
checks; it does not HEAD old committed objects every day.

`audit_committed=true` explicitly includes recent committed categories for remote
verification. For an older category use exact manual main replay. Remote truth
corrections and partial uploads use the same publisher as normal events.
Each reconciliation run maps at most 512 units by default, with pending work
prioritized; subsequent runs continue backlog. Keep this below Airflow's mapping
limit (normally 1024), or adjust both intentionally. No force is enabled here.

## Local retention

`lakehouse_local_retention` runs daily at **07:00 Asia/Ho_Chi_Minh**, initially
paused and `dry_run=true`. It holds **crawler_serial**, excluding crawler tasks
and raw retries, plus the relevant category locks to exclude transfer/force.
Processed retention is **14 days**, raw retention **7 days**. Age uses the latest
of ingest date, crawler completion and product mtime, so late outputs are protected.

For processed cleanup, each candidate must have a valid remote manifest/data/
marker matching the recorded source identity; remaining local artifacts must
still match their crawler metadata. Only exact category JSONL/CSV and local marker
are removed. The marker is revoked first. Receipts allow cleanup to resume after
an interrupted deletion, with fresh remote verification. Unit/batch manifests,
catalog proofs, work files, state DB and lock files are retained. No broad
processed-directory deletion is performed.

Raw is shared by categories, so an exact raw batch directory is eligible only
when its terminal report exists, every planned category of that source is in
the ledger and still has a successful unit manifest and valid remote commit,
the raw ownership `state/orchestration/<source>/<batch>/run.json` matches the
frozen crawler run, and every remaining raw entry is old enough. Partial/failed categories keep
their shared retry cache. Only that resolved, verified raw batch directory can
be removed; symlinks/junctions or recent files block removal. No old raw batches
without known manifest/ledger ownership are guessed or deleted.

Ozone unavailable, metadata conflict, lost marker or validation error means
**keep local data** and log the reason. Retention does not delete merely because
the ledger says COMMITTED. Review dry-run logs before manually running with
`dry_run=false`; no real-data deletion was executed during implementation.

Ozone Landing retention is not implemented. A future 30-90 day policy should
require verified Bronze Iceberg ingestion before removing Landing snapshots.

## Configuration

Defaults live in `lakehouse_transfer/config.py`:

| Environment override | Default |
|---|---|
| `LAKEHOUSE_DATA_ROOT` / `LAKEHOUSE_OUTPUT_ROOT` | `/opt/airflow/data` / its `processed` directory |
| `LAKEHOUSE_TRANSFER_STATE_DB` | `<data>/state/transfer/transfer_ozone_docker.sqlite3` |
| `LAKEHOUSE_TRANSFER_EXCLUDED_INGEST_DATES` | `2026-11-11` |
| `LAKEHOUSE_TRANSFER_BUCKET` / `LAKEHOUSE_TRANSFER_CONNECTION` | `lakehouse-bronze` / `ozone_s3` |
| `LAKEHOUSE_TRANSFER_POOL` | `ozone_transfer` |
| `LAKEHOUSE_TRANSFER_MULTIPART_MIB` | `64` |
| `LAKEHOUSE_TRANSFER_LOOKBACK_DAYS` / `LAKEHOUSE_TRANSFER_RECONCILE_LIMIT` | `14` / `512` |
| `LAKEHOUSE_RAW_RETENTION_DAYS` / `LAKEHOUSE_PROCESSED_RETENTION_DAYS` | `7` / `14` |
| `LAKEHOUSE_TRANSFER_TIMEOUT_HOURS` | `3` |
| `LAKEHOUSE_TRANSFER_CONNECT_TIMEOUT` / `LAKEHOUSE_TRANSFER_READ_TIMEOUT` | `10` / `60` seconds |

Pool and task-timeout overrides must be available to the DAG processor as well
as the scheduler; put them in the common Compose environment. State cannot be
located inside raw or processed datasets. Keep configuration consistent across
the main, reconcile and retention tasks.

## Manual validation, replay and remote inspection

Run tests/import checks first:

```powershell
docker compose -f airflow/compose.yaml exec -T -e AIRFLOW__LOGGING__LOGGING_LEVEL=ERROR airflow-scheduler python -B -m unittest discover -s /opt/airflow/orchestration-tests -q
docker compose -f airflow/compose.yaml exec -T airflow-dag-processor airflow dags list-import-errors --local --bundle-name dags-folder --output json
docker compose -f airflow/compose.yaml exec -T airflow-scheduler airflow tasks list lakehouse_transfer_batch
```

This command avoids PowerShell JSON argument escaping and exercises a whole
dry-run DAG while paused, using the known real PC category:

```powershell
docker compose -f airflow/compose.yaml exec -T airflow-scheduler python -B -c "import json,subprocess,sys; conf={'ingest_date':'2026-10-17','batch_id':'20261017T020000Z','units':[{'source':'phongvu','category':'pc'}],'dry_run':True}; sys.exit(subprocess.call(['airflow','dags','test','lakehouse_transfer_batch','--conf',json.dumps(conf)]))"
```

Configure the Connection, unpause only the main V2 DAG, then trigger a real
single-category replay. Unpausing can release already queued crawler events;
inspect pending runs first. UI **Trigger DAG** accepts the input JSON above with
`dry_run=false`, or use:

```powershell
docker compose -f airflow/compose.yaml exec -T airflow-scheduler python -B -c "import json,subprocess,sys; conf={'ingest_date':'2026-10-17','batch_id':'20261017T020000Z','units':[{'source':'phongvu','category':'pc'}],'dry_run':False,'force_reupload':False}; sys.exit(subprocess.call(['airflow','dags','trigger','lakehouse_transfer_batch','--run-id','manual__v2_pc','--conf',json.dumps(conf)]))"
```

Inspect the mapped `transfer_category` log by category identity, summary and
`transfer_complete` state. Task logs bind under `airflow/logs/`. Re-run with
another run ID and identical conf; expect a verified SKIP and no new writes.
To retry one failed map index, clear only that mapped task instance and the
downstream summary/guard in Airflow. Do not clear successful siblings to fix one.

Operator-only Windows AWS CLI checks (never called by DAG code):

```powershell
$endpoint = 'http://s3g:9878'
$prefix = 'source=phongvu/ingest_date=2026-10-17/batch_id=20261017T020000Z/category=pc'
aws s3api list-objects-v2 --profile ozone --endpoint-url $endpoint --bucket lakehouse-bronze --prefix "$prefix/"
aws s3api head-object --profile ozone --endpoint-url $endpoint --bucket lakehouse-bronze --key "$prefix/products.jsonl"
aws s3api get-object --profile ozone --endpoint-url $endpoint --bucket lakehouse-bronze --key "$prefix/transfer_manifest.json" "$env:TEMP\v2-transfer-manifest.json"
Get-Content -LiteralPath "$env:TEMP\v2-transfer-manifest.json"
aws s3api head-object --profile ozone --endpoint-url $endpoint --bucket lakehouse-bronze --key "$prefix/_SUCCESS"
Get-FileHash -Algorithm SHA256 -LiteralPath 'D:\lakehouse-pipelines\data\processed\phongvu\ingest_date=2026-10-17\batch=20261017T020000Z\products_pc.json'
```

PC JSONL is 176520 bytes in the inspected fixture. Compare its SHA with the
crawler/transfer manifests, and metadata if returned. Confirm exactly the three
canonical objects and no CSV. Test reconcile/retention manually from UI with
`dry_run=true` before activating their daily schedules. Retention dry-run still
requires read-only S3 access, since eligibility must be remotely verified.

## Migration, rollback and disaster recovery

V1 keys such as `phongvu/ingest_date=.../batch=.../products_pc.json` are legacy.
V2 keys start `source=...` and partition category separately. V1 markers never
count as V2 commits. Existing V1 data is not moved, renamed or deleted. Spark
should use V2 for new data; historical V1 migration is a separate explicit job.

Files added: `lakehouse_transfer_batch.py`, `lakehouse_transfer_reconcile.py`,
`lakehouse_local_retention.py`; package modules `config.py`, `manifest_reader.py`,
`planner.py`, `ledger.py`, `publisher.py`, `orchestration.py`, `reconciliation.py`,
`retention.py`; three `test_transfer_v2_*.py` test files. Files modified:
`daily_crawl.py`, `lakehouse_crawlers_batch.py`, `s3_client.py`, `__init__.py`,
`test_transfer_dag.py`, `test_daily_crawl.py`, `airflow/README.md` and this runbook. V1
`lakehouse_transfer_daily.py` is retained as a paused, unscheduled deprecation
stub with no upload capability. V1 `discovery.py`, `publish.py` and their two
tests were replaced; existing Connection tests remain.

Rollout: keep V1 paused -> inspect tests/imports -> configure Connection/pool ->
dry-run exact category -> real category/skip replay -> enable main -> review
bounded repair plan -> enable reconcile -> review retention dry-run. No two
uncoordinated V1/V2 publishers can publish new batches through these DAG files.

Rollback: pause all three V2 DAGs and wait for active tasks to finish. Pausing
does not stop a running task. Remove/disable only the new `prepare_transfer_event`
and `trigger_transfer` branch from the crawler DAG if event delivery must stop;
leave crawl/finalization/validation and its three-day schedule intact. Keep
ledger/manifests/local retry sources and already committed remote objects. Do
not reactivate a historical V1 writer alongside V2. No PostgreSQL schema rollback,
Docker rebuild or Ozone changes are needed; never delete PostgreSQL volumes.

Back up SQLite using its backup API or after all writers stop, including recovery
of any WAL state; copying only a live `.sqlite3` file is unsafe. Back up crawler
manifests and keep the existing persistent mounts. If ledger is lost, recent
reconciliation can reconstruct source identities from available manifests/files
and reconcile existing remote commits without re-upload. Historical batches
outside the window require exact manual replay. If local products were already
retained away, restore the ledger backup/source backup before replay; missing
files are never fabricated. A corrupt remote committed prefix needs operator
investigation and explicit recovery, not deletion of markers as a shortcut.

## Validation boundary

Local evidence on 2026-10-17:

- 80 orchestration tests passed, including existing crawler regression tests,
  category publisher failures/retries, legacy manifest compatibility and retention safety.
- 34 common crawler/writer tests passed. The 8 maintenance tests also passed
  focused checks for failed-category raw preservation, recent files and symlinks.
- Two-process SQLite writes passed on the actual Windows bind mount using a
  disposable fixture; the real `ozone_transfer` pool was verified at 1 slot.
- Syntax parsing passed for all 22 relevant Python files; `git diff --check` passed.
- DAG processor import errors were `[]`; crawler remains unpaused and the three
  V2 DAGs plus the V1 deprecation stub remain paused.
- Full main-DAG dry runs succeeded on actual Phong Vu `pc` and `monitor` units:
  `manual__2026-10-17T15:24:45.663884+00:00` and
  `manual__2026-10-17T15:37:37.605036+00:00`, both including mapped tasks and summary/guard.
- Full reconcile-DAG dry run succeeded with a disposable exact-manifest fixture:
  `manual__2026-10-17T15:36:42.584769+00:00`.
- Cached replay planning for the two actual units succeeded with hashing disabled
  by a test guard. Sizes/mtimes of all 55 files in their source batch were unchanged.
- No `ozone_s3` Connection row was present in the metadata DB when inspected.
  Alternative secrets-backend availability was not verified; configure/verify
  runtime credentials before rollout. No secret values were inspected or printed.

Unit tests use fake S3 and disposable files. Real uploads, Ozone custom-metadata
preservation, a real crawler-to-transfer event delivery and destructive retention
require operator integration validation. No Ozone objects or real local products
were modified/deleted during implementation. New DAGs remain paused. Resource
limits/global parallelism remain unchanged.

Official interfaces: [TriggerDagRunOperator](https://airflow.apache.org/docs/apache-airflow-providers-standard/stable/_api/airflow/providers/standard/operators/trigger_dagrun/index.html),
[Airflow 3 public interface](https://airflow.apache.org/docs/apache-airflow/3.3.1/public-airflow-interface.html),
[boto3 uploads](https://docs.aws.amazon.com/boto3/latest/guide/s3-uploading-files.html).
