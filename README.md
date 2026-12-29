# Echoport

## Overview

Backup orchestration service for homelab deployments. Triggers service-owned backup/restore workflows through FastDeploy and stores artifacts in an S3-compatible object store (RustFS in the homelab; MinIO until its retirement in November 2026).

## Quick Start

You need git, [uv](https://docs.astral.sh/uv/getting-started/installation/) and
[just](https://just.systems/man/en/packages.html). uv downloads Python (3.12 or
newer) if it finds none.

```bash
# Clone and install
git clone https://github.com/ephes/echoport.git
cd echoport
uv sync

# Initialize database
just migrate
just createsuperuser  # asks for the name and password you log in with
just devdata          # optional: creates test targets

# Run development server
just dev
```

Open <http://localhost:9000/> and log in. The site, the admin (`/admin/`) and
the commands work without further settings. Backups need a FastDeploy: without
one, "Backup Now" and `just backup <target>` fail with "Connection refused".

### First backup

Echoport only asks [FastDeploy](https://github.com/ephes/fastdeploy) to run a
script, the runner, and records its result. To get from the test targets to a
real backup:

1. Register a service with a runner script in FastDeploy, as in its
   [deployment guide](https://github.com/ephes/fastdeploy/blob/main/docs/deployment.md#deployment-script-requirements).
   The name must be the target's `FastDeploy service`: `echoport-backup` for the
   test target `nyxmon`. The script reads the [job](#backup-runner-job) and
   reports a [result](#backup-runner-result). Complete runners are in
   [ops-deploy](https://github.com/ephes/ops-deploy/tree/main/src/ops_deploy/services/_echoport_runner/templates).
   The runner does the upload: it needs an S3 store with the target's bucket
   (`backups`) and access to it, for the complete runners an
   [`mc` alias](#object-store-s3-configuration) of the user the script runs as.
2. Issue a token for that service, in the FastDeploy checkout, with the name of
   an existing FastDeploy user:

   ```bash
   python commands.py issueservicetoken --service echoport-backup --user admin --days 90 --origin echoport
   ```
3. Put address and token into the file `.env` in the Echoport checkout, run
   `chmod 600 .env` and restart `just dev`:

   ```bash
   FASTDEPLOY_BASE_URL=http://localhost:8000
   FASTDEPLOY_SERVICE_TOKEN=...
   ```
4. The test targets name files that do not exist on your machine. Open `nyxmon` in
   the admin and set `Database path`, `Backup files` and `Service name` (the
   systemd unit a restore stops) to something that exists on the host the runner
   works on. Paths must be under `ECHOPORT_ALLOWED_PATH_PREFIXES`, see
   [Optional](#optional) settings. `just devdata` sets the test targets back.
5. Run `just backup nyxmon`, or press "Backup Now" in the dashboard.
6. Before the first restore, allow it in FastDeploy's `.env` and restart
   FastDeploy. List the `<target>/` prefix of every target that uses the service:

   ```bash
   RESTORE_POLICIES='{"echoport-backup":{"bucket":"backups","prefixes":["nyxmon/"]}}'
   ```

## Architecture

```
User (Dashboard/Cron)
        │
        ▼
┌───────────────┐
│   Echoport    │ ← Orchestration layer
│   (Django)    │
└───────┬───────┘
        │ HTTP API
        ▼
┌───────────────┐
│  FastDeploy   │ ← Execution layer (runs on macmini)
└───────┬───────┘
        │
   ┌────┴────┐
   ▼         ▼
service scripts  S3 store (RustFS)
   │
   ▼
Services (SQLite + PostgreSQL targets)
```

Echoport triggers backup and restore deployments via FastDeploy's API. Backup logic lives in service scripts (generic SQLite or dedicated service-owned implementations such as PostgreSQL flows), and artifacts are uploaded to the S3 store (RustFS). See [PRD](specs/2026-01-27_initial_prd.md) for detailed architecture.

Backup target model note:
- Targets use `target_mode` with two contracts:
  - `generic_paths`: requires `service_name` plus at least one source (`db_path` or `backup_files`)
  - `service_owned`: service script determines sources; `db_path`/`backup_files` may be empty
- Default allowed source prefixes include `/home/`, `/opt/`, `/var/lib/`, and `/mnt/cryptdata/`.

## Dashboard

- **Dashboard** (`/`): one card per target with the last backup and a "Backup Now" button. A card updates itself while a backup runs.
- **Target page** (`/targets/<id>/`): configuration, the last 50 backups (more rows if [refused starts](#refused-starts) were repeated) and the last 20 restores. Each restore row links to its restore page and to the backup it was restored from, with destination (Live or Scratch), status, start time, duration and who triggered it. While a backup runs, the page checks it every two seconds and reloads when it ends.
- **Backup run page** (`/runs/<id>/`): result, logs and the last 20 restores made from that backup. Staff users also see the "Restore Now" action for successful backups of active targets. The page of an active backup reloads when it ends.
- **Restore page** (`/restores/<id>/`): status (polled while running; the page reloads when the restore ends), source backup, logs and errors.

The restore lists are read-only; restores are still started only from a backup run page or with `manage.py restore`.

## Safe Usage

- **SQLite backups are safe**: service scripts use `sqlite3 .backup` for live SQLite snapshots. Prefer low-traffic windows for large databases.
- **Restore stops services**: Restore operations stop the target service before overwriting files.
- **Checksum verification**: Backups include SHA256 checksums. Restore verifies checksum before applying.
- **Verify backup contents**: `tar -tzf <backup>.tar.gz` to list files.
- **Secrets not backed up**: `.env` files are excluded. Regenerate via `just deploy-one <service>` from ops-control.

## Secrets & Environment

### Required

| Variable | Description |
|----------|-------------|
| `SECRET_KEY` | Django secret key (production settings only) |
| `ALLOWED_HOSTS` | Host names the site answers to, comma-separated (production settings only) |
| `FASTDEPLOY_BASE_URL` | FastDeploy API URL |
| `FASTDEPLOY_SERVICE_TOKEN` | Token for FastDeploy auth |

### Optional

| Variable | Description |
|----------|-------------|
| `ECHOPORT_RETENTION_MIN_SUCCESS` | Minimum newest SUCCESS backups retained per target beyond age retention (default: `3`; `0` opts into age-only cleanup) |
| `ECHOPORT_CACHE_DIR` | Lock file location (default: system temp) |
| `ECHOPORT_ALLOWED_PATH_PREFIXES` | Directories a target's paths must be under, comma-separated (default: `/home/,/opt/,/var/lib/,/mnt/cryptdata/`) |
| `FASTDEPLOY_STAGING_BASE_URL`, `FASTDEPLOY_STAGING_SERVICE_TOKEN` | With both set, targets can use the FastDeploy endpoint key `staging` |
| `MINIO_MC_PATH` | Path of the `mc` client (default: `/usr/local/bin/mc`) |
| `MINIO_ALIAS` | mc alias new targets get as `storage_alias` (default: `minio`) |
| `MINIO_ALIASES` | mc aliases a target's `storage_alias` may name, comma-separated (default: `minio,rustfs`; entries are stripped, empty ones dropped); must include `MINIO_ALIAS`, see [Object store (S3) configuration](#object-store-s3-configuration) |
| `ECHOPORT_STALE_RUN_GRACE_SECONDS` | Grace added to a target's `timeout_seconds` before a still pending/running run is reaped as stale (default: `900`) |
| `ECHOPORT_LATE_RESULT_WINDOW_SECONDS` | How long after it started a timed-out or failed backup run is checked for a late archive (default: `86400`) |
| `ECHOPORT_HEALTH_OVERDUE_GRACE_MINUTES` | Minutes after the first missed cron time before `/api/health/` reports a target without a successful run as `overdue` (default: `60`; `0` restores immediate overdue). See [Health Response Contract](docs/adding-backup-targets.md#health-response-contract) |

### Object store (S3) configuration

Store credentials are configured via `mc alias` on the server, not in Echoport's `.env`.
Use the alias names of `MINIO_ALIASES` (default `minio` and `rustfs`):

```bash
mc alias set minio https://minio.example.com ACCESS_KEY SECRET_KEY
mc alias set rustfs https://rustfs.example.com ACCESS_KEY SECRET_KEY  # a second store, if targets live there
```

Despite the names (`MINIO_ALIAS`, `MINIO_MC_PATH`, `backups.minio_client`), nothing
here is MinIO-specific: the cleanup job uses `mc rm`, `mc ls` and `mc stat`, which
speak plain S3, and the store is whatever URL the alias names. Pointing the alias
at another S3 store (RustFS) needs no code change. The `--json` "Object does not
exist" error the client reads for an already deleted object is mc's own message
and the same against MinIO and RustFS 1.0.3 (`tests_integration/`, see
[Tests](#tests)). The alias's account needs `s3:ListBucket` on the bucket and
`s3:GetObject`/`s3:DeleteObject` on its objects.

`MINIO_ALIAS` is only the default store of new targets; retention deletes
each target's archives through its own alias, see
[One store per target](#one-store-per-target).

`MINIO_ALIAS` must be one of `MINIO_ALIASES` and must not be empty. A system
check enforces this: `manage.py check`, `migrate` and most other management
commands (all of Echoport's own, including `cleanup_old_backups`, `backup`,
`run_scheduled_backups` and `set_storage_alias`; Django skips checks for a few
such as `shell` and `dbshell`) stop with error `backups.E001` (empty) or
`backups.E002` (not in the list) before doing anything. The web server does
not run system checks; a deploy's `migrate` step fails on the error. To pause retention for one target use
`set_storage_alias <target> paused`, not an empty `MINIO_ALIAS`.

### Security

```bash
chmod 600 .env  # Restrict .env permissions
```

`.env` is read from the root of the checkout.

## Management Commands

| Command | Description |
|---------|-------------|
| `backup <target>` | Run manual backup for a target |
| `restore <target> <run_id> [--destination live\|scratch] [--keep-scratch]` | Run a restore synchronously; `scratch` restores next to the live data instead (see [Scratch restores](#scratch-restores)) |
| `run_scheduled_backups` | Reap stale runs, record late archives of timed-out and failed backups, then check and run due scheduled backups (cron); `--reap-only` only reaps |
| `check_backup_objects <target> [--limit N]` | [Check recent archives](docs/adding-backup-targets.md#checking-recent-archives) against the target’s store, read-only (default 3) |
| `cleanup_old_backups` | Delete backups older than retention_days (see Retention cleanup) |
| `set_storage_alias <target> <alias\|paused>` | Set the object store retention deletes a target's archives from, or pause its retention (see [One store per target](#one-store-per-target)) |
| `check_service_tokens` | Report FastDeploy service tokens that are legacy, expiring, expired or unusable; exits 1 if any need attention (`--warn-days`, default 21) |
| `create_devdata` | Create development backup targets |
| `ensure_superuser` | Create/update admin user (deployment) |

Run via: `cd src/django && uv run python manage.py <command>`

Target names are unique regardless of case, but commands look them up exactly
(`backup Nyxmon` does not run `nyxmon`); a near miss is reported with the
correctly cased name.

Only active targets can be restored. For a paused or disabled target
`manage.py restore` exits with an error, the backup run page shows the reason
instead of "Restore Now", and a restore request sent anyway is answered with
HTTP 409 and starts nothing. The command, the UI and the restore engine use
the same check (`restore_blocked_reason` in `backups/restore_engine.py`).

Restoring Echoport's own target is blocked in the web UI because the restore
stops the running service; use `manage.py restore <target> <backup_run_id>`.
The UI recognizes the self target by name (`echoport`, any case), by the
FastDeploy service `echoport-self-backup`, or by the systemd unit
`echoport.service`.

Or use Justfile shortcuts: `just backup <target>`, `just devdata`,
`just set-storage-alias <target> <alias|paused>`

### Restoring after a target changed

The generic runner restores an archive only with the target name and paths it
was made with. A backup run therefore records them when it starts, and a
restore, live or scratch, sends the recorded values. If they differ from the
target today, the run page and `manage.py restore` list the differences.

After a database or file has moved, such a restore writes to the **old**
path. The service keeps using the new one, so move the restored data there
afterwards. The service to stop and the owner always come from the target today.

Service-owned targets get today's values, because their runners know their own
paths. Runs from before this record existed do too: for those, set the target
back to its old name and paths while restoring.

### Backup runner job

FastDeploy starts the runner with `--config <file>`. The file is JSON, and its
`context.env` object holds the job. All values are strings:

| Variable | Backup | Restore |
|---|---|---|
| `ECHOPORT_ACTION` | `backup` | `restore` (or `restore-scratch`, see [Scratch restores](#scratch-restores)) |
| `ECHOPORT_TARGET` | target name | same |
| `ECHOPORT_RUN_ID`, `ECHOPORT_RESTORE_ID` | id of the backup run | id of the restore run |
| `ECHOPORT_DB_PATH` | SQLite database to back up, may be empty | where to restore it |
| `ECHOPORT_BACKUP_FILES` | other paths to back up, comma-separated, may be empty | where to restore them |
| `ECHOPORT_BUCKET` | bucket to write to | bucket to read from |
| `ECHOPORT_KEY_PREFIX` | start of the object key, `<target>/<timestamp>`; the supplied runners add `.tar.gz` | - |
| `ECHOPORT_TIMESTAMP` | start of the run, `2026-12-29T09-03-31` (UTC) | - |
| `ECHOPORT_KEY`, `ECHOPORT_CHECKSUM` | - | key and SHA-256 from the backup's result |
| `ECHOPORT_SERVICE_NAME` | - | systemd unit to stop meanwhile, may be empty |
| `ECHOPORT_RESTORE_OWNER` | - | `user:group` for the restored files, only if the target names one |

A restore reports `ECHOPORT_RESULT:{"success":true,"file_count":3}` the same way
as the backup result below, or `false` with an `error`. `success` and the optional
`file_count` follow the rules there: a `true` together with an `error`, a `success`
that is no JSON boolean or an unusable count fails the restore, and so do two
differing results from one deployment.
The data may have been written all the same, so check the step logs and the target.

### Backup runner result

After upload, emit one FastDeploy step with this single-line `message` (example):

```text
ECHOPORT_RESULT:{"success":true,"bucket":"backups","key":"demo/snapshot.tar.gz","checksum_sha256":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","size_bytes":2048,"file_count":3}
```

A successful deployment also needs a valid receipt for the backup to count:

- Send JSON boolean `true` for `success` with no error. On failure send
  `false` and an `error` message.
- Report one result per deployment. An identical repetition counts once. Two
  results that differ, or one that is unreadable next to a readable one, do not
  confirm a success.
- Use the reserved run's `ECHOPORT_BUCKET`. Older runners can omit `bucket`.
  If present it must match exactly.
- Supply a printable `key` (object or media prefix, 1–500 characters and at
  most 1024 UTF-8 bytes, no
  surrounding whitespace or empty, `.` or `..` path segments) and the archive
  or manifest's `checksum_sha256` (64 hex digits, stored lowercase).
- `size_bytes` and `file_count` are optional JSON integers in the ranges
  0 through 2^63−1 and 0 through 2^31−1 respectively. Missing means unknown.
  A media manifest may describe zero bytes. Optional `capabilities` lists
  supported actions such as `restore-scratch`.

If a later deployment step fails after upload, the run stays failed and
keeps the step error. On the run page, **Reported archive details** shows
the reserved bucket and usable key with any valid size, file count and
checksum for failed or timed-out runs. An explicit `success: false` leaves
no archive details. For ambiguous receipts, check the logs before assuming
the object exists. Neither status allows restore.

Invalid receipts fail the run with the offending fields in the error. Check
the step logs for the original upload details, especially if the reported
bucket differs and the key cannot be attributed to the reserved bucket.
These runs never advance health's last success or count toward the retention
minimum. Retention does not remove failed runs or their archives. Check for
other references to the same object before manually removing an orphan.
Existing records keep their status.

### Scratch restores

`manage.py restore <target> <run_id> --destination scratch` tests the whole
restore route without touching live data: the runner restores the archive into
`<root>/.restore-scratch-<UTC stamp>-<restore id>` under the target's root,
with no service stop and no write to a live path, downloads that copy back,
compares it with the archive (every file's SHA-256, the database's
`PRAGMA integrity_check`) and removes it again (`--keep-scratch` keeps it for
inspection). The restore run records `destination`, `scratch_path` and the
runner's `verification` (plus whether the copy was `kept` or `cleaned`, also
for a failed run); it is `success` only when the runner confirms a scratch
restore with a passed verification at `<dir>/.restore-scratch-<stamp>-<this
restore's id>`, where `<dir>` is the directory of the `db_path` recorded with
the backup, or of the target's own for older runs and service-owned targets
(the runner's root for the supported targets; a service-owned target with an
empty `db_path` leaves the paths to its runner and the runner's guard key),
and the requested outcome. The runner must report both top-level JSON
booleans in `ECHOPORT_RESULT`:

| Request | `kept` | `cleaned` |
|---|---|---|
| Default scratch restore | false | true |
| `--keep-scratch` | true | false |

The opposite pair fails the restore. The command and restore page show what
the runner reported, even if a later deployment step failed. Two true flags
conflict. Two false flags, missing or non-boolean flags, differing results and a
result for the wrong location leave the outcome unknown. A foreign result's verification
stays in the logs only. A refusal before deployment creates no copy. A lost
response to a start request can still mean the runner started. If the command times out or the
outcome is unknown, check the target for a remaining copy before assuming
cleanup. Echoport does not attempt another removal. Historical statuses are
unchanged. Old runs without a conclusive stored pair, and failed runs from
before the location check, show an unknown outcome.

A scratch restore needs, checked by the command, `reserve_restore` and
`start_restore`:

- `scratch_restore_enabled` on the target (admin, "FastDeploy Configuration";
  default off; clear it before rolling a runner back or pointing the target at
  another FastDeploy service), and
- a newest successful backup of the target whose runner reported the
  `restore-scratch` capability (`BackupRun.runner_capabilities`, from the
  `capabilities` list in `ECHOPORT_RESULT`), so a runner without the action
  never gets the request.

The request uses its own action, `ECHOPORT_ACTION=restore-scratch` (runners
restore only on the exact action `restore`), passes the live database path
as `ECHOPORT_RESTORE_SCRATCH_DB_PATH`, and sends `ECHOPORT_DB_PATH` and
`ECHOPORT_SERVICE_NAME` poisoned, so a runner that treats the unknown action
as a backup fails at its database path check before any service stop (defence
in depth for path-driven runners only: a service-owned runner decides its own
paths and services and may ignore those fields, so for service-owned targets
the capability gate is what keeps a scratch request away from an old runner).
A path-driven target needs a `db_path` in the backup's record (older runs: in
the target); for a service-owned target (empty
`db_path`) the runner uses its own database path. The
runners that support it (ops-deploy `_echoport_runner`,
`_restore_scratch.py.j2`) restore through the guard's `--restore-scratch` key,
which allows only paths inside the scratch dir. The web UI starts live
restores only.

### Refused starts

FastDeploy runs one deployment per service at a time and answers a second
start with HTTP 409, so a slow backup can block other targets on the same
runner. A scheduled run that failed without a FastDeploy deployment has not
used up its cron time: every `run_scheduled_backups` pass tries again until an
hour after the first attempt of that cron time. Each attempt is its own failed
run. The target page shows each one but counts those within an hour as one of
its 50 runs, so an outage pushes good backups off the page no faster than one
failed run an hour would. A run that got a deployment is not repeated, whatever its outcome.

### Changing a target during a scheduler pass

A pass runs due backups one after another and reads each target when its turn
comes. A target that was paused, disabled, deleted or lost its schedule by then
is skipped; one whose paths changed is backed up with the new paths. A backup
that has already started is not affected.

### Tracking a deployment

Echoport polls the deployment until it finishes or `timeout_seconds` have
passed, waiting time included. Failed requests and answers that are not a
deployment status are retried. Only 12 consecutive 404 answers (about a minute)
mean that the deployment is gone and fail the run: a proxy can answer 404 while
FastDeploy restarts.

If the answer to the start request is lost, the run fails with "outcome
unknown, FastDeploy may have started the deployment". Check FastDeploy before
repeating a restore.

### Stale runs

Only one backup and one restore can be active (pending/running) per target.
The process that starts a run also polls it, so a deploy, web server restart,
OOM kill or killed cron run can leave a run active forever, which would block
that target's scheduled backups and UI restores. Echoport therefore reaps a
run that is still pending/running when it is older than the target's
`timeout_seconds` plus `ECHOPORT_STALE_RUN_GRACE_SECONDS` (default 15 min):
it is marked `timeout` with an error message saying it was reaped. Reaping
happens at the start of every `run_scheduled_backups` pass (not with
`--dry-run`), with `run_scheduled_backups --reap-only`, and before a backup or
restore of the same target starts (CLI, scheduler or UI). A reaped run never
flips back to success or failure if its original process turns out to be
alive and finishes later. Keep the grace above the duration of one poll request.

### Late results of timed-out and failed backups

FastDeploy has no cancel API, so marking a backup run `timeout` (by the
polling engine or by the reaper) does not stop its deployment. Nor does marking
it `failed` when tracking broke off. If that deployment finishes later, every normal `run_scheduled_backups` pass (not
`--dry-run` or `--reap-only`) collects its outcome while the run is younger
than `ECHOPORT_LATE_RESULT_WINDOW_SECONDS` (default 24 h). The run's logs get
the deployment's step output, prefixed with `[late result]`, and the run is
not checked again. The same receipt checks apply even if a later step failed.
For a confirmed upload (`success: true`, no error, usable key), the run
records the key and any valid checksum, size and file count. Its error
message confirms the upload. An explicit failure leaves only the logs. A missing, malformed or
contradictory success flag leaves usable fields for investigation without
counting the upload as confirmed. The run keeps its status. A deployment that is
still running, not found, or not reachable is retried on the next pass.

### Retention cleanup

`cleanup_old_backups` (cron, daily at 03:00) removes successful runs older than
`retention_days` that no restore references. Per target it keeps the newest
`ECHOPORT_RETENTION_MIN_SUCCESS` recorded successes (default **3**), ordered by
`finished_at` then ID, newest first. Completed SUCCESS rows count even if their storage metadata is incomplete;
they retain their recorded outcome. Rows with no finish time are never age
candidates. Failed/timeout runs and deletion-pending rows do not count. This is recorded success, not proof of present storage or a tested restore.
The floor applies to explicit `--target` cleanup too, including paused/disabled
targets; automatic cleanup visits active targets. Retirement does not waive it.

Dry-run lists candidates without changing availability. Actual cleanup rechecks
age, floor, storage coordinates and restore references in a short writer
transaction and commits `BackupRun.deletion_pending_at` **before** storage access.
UI, CLI and engine restore admission share `reserve_restore`: fresh validation
and PENDING creation occur under the same writer guard. A committed restore
reference prevents deletion intent; committed intent refuses new restores,
including callers holding stale model objects. SQLite acquires its writer
reservation before deciding reads; contention or stale snapshot upgrades refuse
or skip without storage effects. No write transaction spans an external command.
These guarantees cover participating application writers on the same database.

Cleanup deletes the MinIO object with `mc rm --json`, then the database row.
A failed or ambiguous MinIO delete keeps the intent and coordinates, makes the
run exit 1, and leaves the row non-restorable. The next cleanup retries marked
rows regardless of age or the floor (use `--target NAME` for an inactive target).
A crash before storage access or after object deletion has the same retry path;
already missing objects count as deleted. Never clear intent to retry a restore.
Unexpected restore references or coordinate drift require manual reconciliation;
PROTECT remains enforced. Cleanup does not audit or repair retained artifacts. Use `check_backup_objects` for a manual inventory.

A successful run without a storage bucket or key has nothing cleanup could
delete. Only old rows can look like this, such as three homepage-media runs from
February 2026: until December 2026 a runner's bare `success: true` was enough,
now a [receipt](#backup-runner-result) without a key fails the run. Cleanup logs
`Skipping backup <id>: missing storage info (...)` on every run, counts it as
skipped, keeps the row and does not fail the run for it (dry-run: `Would skip`).

Schema migration **0011_backuprun_deletion_pending_at** adds the nullable marker.
For rollout, hold cleanup while applying the migration and replacing all UI/CLI
writers with guarded admission, then resume cleanup. During mixed old/new code,
keep cleanup stopped. For rollback, retain guarded admission or stop both cleanup
and restores until all pending intents are reconciled; old code ignores the
marker and could expose a deleted artifact. Do not drop the marker or clear it
without reconciling storage. This change does not deploy or reconcile live data.

- An object that is already gone counts as deleted. mc reports that with
  exit 1 and `"cause":{"message":"Object does not exist","error":{}}`; Echoport
  accepts exactly that message (in `error.cause.message` or `error.message`,
  case-insensitive, trailing `.` ignored) or an S3 `NoSuchKey` code. Other
  errors, such as an unknown mc alias ("Requested path ... not found") or a
  missing bucket ("Bucket `x` does not exist."), stay errors.
- Media targets store a prefix (`<target>/<timestamp>`, holding the run's
  manifest) instead of an object key. `mc rm` on such a prefix without a
  trailing slash reports success but deletes nothing, so cleanup first lists
  `<key>/`. If anything is stored below it, cleanup runs
  `mc rm --recursive --force <alias>/<bucket>/<key>/`, lists the prefix again
  and deletes the row only when it is empty. It refuses (error, row kept) a
  recursive delete of an empty prefix, the bucket root or a single-segment
  prefix such as `<target>`, which would also remove the rolling `current/`
  objects, and any key with a leading or trailing `/` or an empty, `.` or `..`
  segment. A key with nothing below it is deleted as a single object.
- A MinIO object still referenced by another run (same bucket and key) is not
  deleted; only the expired row is removed, and the output names the runs that
  still use it. The object goes with the last row that references it. This
  protects the newest archive when several runs share one key.
- A run with other runs stored below `<key>/` is skipped (row and storage
  kept) until those runs are gone.

#### One store per target

Each target names the mc alias of the store that holds its archives in
`BackupTarget.storage_alias` (migration **0012_backuptarget_storage_alias**:
existing targets and new ones get `MINIO_ALIAS`). Cleanup lists and deletes a
target's runs only through that alias, so targets can live on different
stores (MinIO and RustFS while they move one at a time). "Object does not
exist" still counts as deleted, on the target's store, which is why the alias
must name the store that really holds every live run of the target:

- The value must be one of `MINIO_ALIASES` or empty. An empty alias
  **pauses** retention for the target: cleanup reports its expired runs as
  skipped and records no deletion intent. Use it while a target's archives
  move between stores, when neither store holds all of them.
- Any other value (written around the command) fails closed: the target's
  expired runs count as errors, nothing is deleted and cleanup exits 1. The
  client refuses an alias outside the list before mc runs; an allowlisted
  alias that mc does not have also fails (its delete reports "Requested path
  ... not found").
- The alias is read from the locked target row when the deletion intent is
  committed and is part of the intent: the storage delete uses it, and if the
  target's alias differs at finalization the row is kept (reconcile manually).
- The alias changes only with `manage.py set_storage_alias <target> <alias>`
  (or `paused`; `just set-storage-alias <target> <alias>`). It holds
  cleanup's lock file, so no cleanup run and no storage delete is in flight,
  refuses while any run of the target has a
  pending deletion intent (run `cleanup_old_backups --target <name>` first;
  it finishes through the old alias), and changes nothing else. It exits 1
  without a change when it refuses. The admin shows the alias read-only.

Moving a target from store A to store B: `set_storage_alias <target> paused`
before its runner writes to B; copy the archives; set `B` only once every
live run of the target is on B. Rolling back: `paused` again together with
the runner switch back, copy what was written on B back to A, then `A`.

### Service token expiry

Every backup authenticates to FastDeploy with a service token (a JWT): the
target's own `Service token`; else, when the target has a FastDeploy endpoint
key, that endpoint's `service_tokens` entry or default `token`; else (blank
endpoint key only) `FASTDEPLOY_SERVICE_TOKEN`. A named endpoint never falls
back to the global token. FastDeploy rejects a token
after its `exp`, and rejects a legacy token (one without `jti`, minted outside
FastDeploy's token registry) once its `LEGACY_SERVICE_TOKENS_ACCEPTED_UNTIL`
grace ends. Either way every backup using that token fails with HTTP 401.

`manage.py check_service_tokens [--warn-days 21]` lists the token each
non-disabled target would use, plus the global token, with its source,
expiry, legacy flag and status:

- `ok`: has a `jti` and does not expire within the warning window
- `expiring`: expires within `--warn-days`
- `expired`: already past `exp`
- `legacy`: no `jti`; re-issue it through FastDeploy's token registry
- `undecodable`: not a JWT Echoport can read
- `missing`: no token resolves for the target (or its endpoint config is invalid)

The global token shows `unset` when it is empty; that only matters for targets
that fall back to it, and those show `missing`. The command exits 1 when any
row needs attention, so it can run from cron or a monitor. The admin target
list has a matching "Token expires" column with a badge for any status other
than `ok`. Tokens are decoded without signature verification and only `exp`,
the presence of `jti` and the `service` claim are read; token values are never
printed or rendered.

## Tests

Run `just test` (or `.venv/bin/pytest`); `just check` adds lint and type checking.
Lint uses the ruff version locked in the dev dependencies (`uv run ruff check .`).
GitHub Actions (`.github/workflows/ci.yml`, started by hand) runs the same lint,
mypy and pytest steps, plus the test suite on PostgreSQL; no secrets are needed.
Tests never contact FastDeploy: the `fake_fastdeploy` fixture in `tests/conftest.py`
replaces the client in both engines with a scripted fake (deployment id or start
error, a sequence of statuses or poll errors) and records poll sleeps instead of
sleeping. View tests replace `threading.Thread` and capture `on_commit` callbacks,
so no background backup or restore thread is started.

Several SQLite test runs on one machine do not disturb each other: the autouse
`own_lock_files` fixture gives every run its own directory for the scheduler and
cleanup lock files (`ECHOPORT_CACHE_DIR`) instead of the shared files in `/tmp`.
PostgreSQL runs at the same time each need their own
`ECHOPORT_TEST_POSTGRES_NAME`. Tests whose result depends on the time of day use
a fixed time.

The suite runs on SQLite by default. SQLite has no row locks, so the two
tests that need them (`test_real_lock_contention_fails_existing_run` in
`tests/test_backup_engine.py` and `tests/test_restore_engine.py`) are skipped
there. The whole suite also runs against PostgreSQL, where only the SQLite-specific durability and writer/snapshot tests are skipped;
CI runs it in a second job against a `postgres:17` service container. To run it
locally, point `config.settings.test_postgres` at a disposable server
(`ECHOPORT_TEST_POSTGRES_HOST`/`PORT`/`USER`/`PASSWORD`/`NAME`, default
`postgres@127.0.0.1:5432`; Django creates and drops `test_<NAME>`):

```sh
docker run -d --name echoport-test-pg -e POSTGRES_HOST_AUTH_METHOD=trust \
    -p 127.0.0.1:5432:5432 postgres:17
uv run --with 'psycopg[binary]' pytest --ds=config.settings.test_postgres
docker rm -f echoport-test-pg
```

`just test-s3-backends` (not part of `just test`, needs Docker) runs the
object-store client (`backups.minio_client`) against pinned MinIO
RELEASE.2026-08-04 (`pgsty/minio`) and RustFS 1.0.3 containers with mc RELEASE.2025-08-13
(`tests_integration/test_minio_client_backends.py`): delete, idempotent delete
of a missing object, listing and recursive prefix delete, with a retention-style
account on an internal Docker network. `tests_integration/test_retention_per_store.py`
runs both stores side by side with the aliases `minio` and `rustfs` and runs
`cleanup_old_backups` for targets on either store (deletes only on the
target's store, paused target untouched, missing object counts as deleted,
an allowlisted alias unknown to mc fails closed). The first run builds the mc image and
pulls the store images; containers are named `echoport-s3-backend-neutral-*`
and removed afterwards.

The engines and view thread bodies close their database connection, which is
right in their background threads but would drop the test transaction when a
test calls them directly. The autouse `keep_test_transaction_connection`
fixture in `tests/conftest.py` therefore ignores `close()` on the test's
connection while it is inside an atomic block (Django already ignores it for
in-memory SQLite). Tests marked `django_db(transaction=True)`, such as the
`TestFailedMarkIsCommitted` classes, run outside one and close for real.

## Troubleshooting

| Problem | Solution |
|---------|----------|
| **Backup stuck in PENDING** | Check FastDeploy logs, verify `FASTDEPLOY_SERVICE_TOKEN` |
| **Run stuck pending/running after a restart ("backup already in progress")** | The process polling it was killed. It is reaped as `timeout` once older than the target timeout plus `ECHOPORT_STALE_RUN_GRACE_SECONDS` (the next scheduler pass, or `manage.py run_scheduled_backups --reap-only`, does this without waiting for a due backup). Runs younger than that are left alone |
| **Timed-out backup run shows a storage key** | Its deployment reported an archive after timeout. Check the error message for confirmation or invalid fields (see "Late results of timed-out and failed backups"). The run stays `timeout`; raise the target's `timeout_seconds` if this happens regularly |
| **Backups fail with "Connection refused"** | No FastDeploy answers at `FASTDEPLOY_BASE_URL` (default `http://localhost:8000`), see [First backup](#first-backup) |
| **Restores fail with HTTP 422 "Restores are not configured for this service"** | FastDeploy refuses restores until its `RESTORE_POLICIES` names the service, the bucket and the target's prefix, see [First backup](#first-backup) |
| **Backups fail with HTTP 401** | The FastDeploy service token expired or is a legacy token FastDeploy no longer accepts. Run `manage.py check_service_tokens` and re-issue the flagged tokens |
| **Object store (S3) upload failed** | Check `mc alias` configuration and bucket permissions |
| **Restore blocked** | Restore requires valid checksum. Re-run backup if checksum missing |
| **Scheduled backups not running** | Check cron/service logs at `/home/echoport/logs/scheduler.log` |
| **Health reports `missing_schedule`** | A target marked `schedule_required` lost its cron schedule; restore the declared target configuration |
| **Required target reports `invalid_schedule`** | Its cron expression is malformed and overall health is `unhealthy`; restore a valid declared schedule |
| **Health reports `paused_required`** | Resume the target; planned pauses require an acknowledged monitor maintenance window. For permanent removal follow the [reviewed retirement procedure](docs/adding-backup-targets.md#reviewed-retirement-procedure) |
| **Health reports `inactive_required`** | A future non-disabled lifecycle state prevents scheduled operation; inspect `target_status`, restore the active declared state, and update monitoring/runbooks for that lifecycle state |
| **Health reports `overdue`** | No successful run since the last cron time, the grace window (`ECHOPORT_HEALTH_OVERDUE_GRACE_MINUTES`) has passed and no run for this cycle is in progress. Check the scheduler log and the run history; `overdue_hours` counts from the end of the grace window. A target that never succeeded is always overdue |
| **Required target reports `last_failed`** | Trigger a manual backup after fixing the cause; health returns from `unhealthy` only after a successful run |
| **`migrate` fails: names differ only by case** | Migration 0009 adds case-insensitive name uniqueness and refuses to run while targets such as `Echoport` and `echoport` coexist. Rename or delete the listed duplicates, then run `migrate` again |
| **Permission denied** | Verify backup script is root-owned, check sudoers config |

## Limitations

- PostgreSQL is supported via dedicated service-owned scripts, not a shared generic PostgreSQL schema in Echoport
- No client-side encryption (relies on MinIO server security)
- Single admin user (no multi-user access control)

## Deployment

Echoport is deployed with pyinfra: ops-deploy holds the deploy (`services/echoport`), ops-control the configuration of the host.

```bash
# From ops-control
just deploy-one echoport
```

See [PRD](specs/2026-01-27_initial_prd.md) for deployment architecture details.

ops-control is private. On another host, put `SECRET_KEY` (for example the output
of `openssl rand -hex 32`), `ALLOWED_HOSTS` and the two FastDeploy settings into
`.env` in the checkout and run:

```bash
uv sync --frozen --no-dev
cd src/django
export DJANGO_SETTINGS_MODULE=config.settings.production  # not from .env: manage.py would use the local settings
uv run --no-dev python manage.py migrate
uv run --no-dev python manage.py collectstatic --noinput
uv run --no-dev python manage.py createsuperuser
uv run --no-dev granian --interface wsgi --host 127.0.0.1 --port 9000 config.wsgi:application
```

The login needs HTTPS (secure cookies), so put a reverse proxy with TLS in front
that passes the `Host` header on. `/api/health/` answers without a login and
names the targets, so do not leave it open to the internet. Two cron jobs, with
the same settings module, do the rest: `manage.py run_scheduled_backups` every
five minutes and `manage.py cleanup_old_backups` once a day (it needs `mc`, see
[Object store (S3) configuration](#object-store-s3-configuration)).

## Dependency security checks

The October 2026 refresh updates advisory-affected locked dependencies to patched
versions. Install the reviewed lock with `uv sync --frozen`; use targeted
`uv lock --upgrade-package PACKAGE==VERSION` updates rather than upgrading all packages.
Audit runtime, development and optional dependencies before and after an update:

```shell
uv export --frozen --all-extras --all-groups --no-emit-project --no-hashes -o /tmp/requirements-audit.txt
uvx pip-audit -r /tmp/requirements-audit.txt --no-deps --disable-pip
```

The audit must fail against the vulnerable lock and pass against the refreshed
lock; rerun the CI checks to verify compatibility.
