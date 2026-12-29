# Changelog

## Unreleased

- A restore or backup whose deployment reports two differing results (success with
  three files, then a copy error) fails instead of taking the first one. The same
  result sent twice still counts once. A backup keeps the reported archive
  details, a scratch restore shows the fate of its copy as unknown.

- A restore counts as successful only if its runner reports JSON `true` for
  `success`, no `error` and, if present, a valid `file_count`, as backups already
  require. A contradictory result (`"false"` as text, or `true` with an error)
  used to be recorded as success without a message; the restore now fails as
  "not confirmed". See [Backup runner job](README.md#backup-runner-job).

- A target card whose backup ended while the card was being built keeps
  updating. It used to show "Running" until a manual reload.

- The README's Quick Start works when followed word for word. It had a
  placeholder as clone address, no step that creates a login and no address to
  open. `just createsuperuser` is new. `just dev` listens on 127.0.0.1 only: the
  address it used to print, `http://0.0.0.0:9000/`, was answered with HTTP 400.

- New in the README: [First backup](README.md#first-backup) with a FastDeploy of
  your own, the [job a runner gets](README.md#backup-runner-job), and starting
  the production settings without ops-control.

- `docs/adding-backup-targets.md` names FastDeploy's real address and fields for
  issuing a service token, and the `RESTORE_POLICIES` that restores need.

- The admin form labels its fields "Database path", "FastDeploy service" and
  "FastDeploy endpoint key", as the documentation and the error messages do.

- `just test-cov` works again; it needed a plugin that was not installed.

- The target page and the page of an active backup update themselves when the
  backup ends. "Backup in progress" used to stay until a manual reload.
  "Backup Now" on the target page stays there instead of leading to the
  dashboard.

- After the session has ended, a click or a status request reloads the page and
  leads to the login. The login form used to appear inside a target card, and
  logging in after "Backup Now" or "Restore Now" ended on an empty 405 page.

- A click that Echoport did not confirm (no connection, or an error answer) says
  so. Messages stay in view on a scrolled page. Two simultaneous starts of a
  backup no longer report a database error although the backup runs.

- Status labels, buttons and links have enough contrast in the light and dark
  theme. Long target names and paths wrap instead of widening the page or
  pushing the status off its card. "Backup Now" buttons name their target for
  screen readers.

- Backups of 0 bytes or 0 seconds show these values instead of "-". The
  dashboard and `/api/health/` no longer load the logs of all runs.

- The restore page reloads when a live restore ends and then shows its error,
  logs and result; before, only the status changed ("Failed" without a reason).
  It also keeps polling after a request that failed.

- "Backup Now" and "Restore Now" say why nothing was started when a restore of
  the target is running or the reservation is refused.

- README and `docs/adding-backup-targets.md` name the settings production reads
  (`SECRET_KEY`, `ALLOWED_HOSTS`, the `mc` settings) and the pyinfra
  registrations that replaced the playbooks.

- Django 6.0.11 and sqlparse 0.6.1: security and bug fix releases. The suite
  also passes on Python 3.15.3, which production runs.

- The scheduler reads each target again when its turn comes. A target paused,
  deleted or changed while the same pass was still backing up other targets was
  backed up with its old settings. See
  [Changing a target during a scheduler pass](README.md#changing-a-target-during-a-scheduler-pass).

- Repeated refused starts of a scheduled backup no longer push the last good
  backups off the target page within hours: those within an hour count as one
  of its 50 runs. See [Refused starts](README.md#refused-starts).

- Backups made before a path-driven target was renamed or its paths changed
  can be restored. New runs record the name and paths they archived
  (`BackupRun.source`, migration `0014_backuprun_source`), and a restore sends
  those, also for scratch restores. The run page and `manage.py restore` list what has changed. Older
  runs have no record and restore as before. See
  [Restoring after a target changed](README.md#restoring-after-a-target-changed).

- A scheduled backup that FastDeploy does not accept (its runner is busy, or
  FastDeploy is unreachable) no longer waits for the next cron time. The
  following scheduler passes try it again for up to an hour. See
  [Refused starts](README.md#refused-starts).

- One wrong answer from FastDeploy (a 404 or a page that is not JSON) no
  longer ends the tracking of a running backup or restore. Late archives are
  now also recorded on failed runs whose tracking broke off. A start whose
  answer was lost says "outcome unknown". See
  [Tracking a deployment](README.md#tracking-a-deployment).

- `timeout_seconds` now includes the time spent waiting for FastDeploy's
  answers. A FastDeploy that accepted connections without answering could
  hold the scheduler for seven times the limit.

- Keep reported archive details when a deployment step fails after upload.
  The run page now shows the location on failed and timed-out runs without
  enabling restore.

- Add [`check_backup_objects`](docs/adding-backup-targets.md#checking-recent-archives)
  to compare recent successes with stored archive sizes on demand. Store
  errors stay distinct from confirmed missing objects.

- Test runs in two checkouts at the same time no longer fail at random: they
  shared the lock files in `/tmp`. Three tests no longer fail at certain times
  of the night, and the limits of 10 to 60 seconds that a busy machine could
  exceed are gone from the SQLite suite.

- The object-store integration tests use the `pgsty/minio` image. The former
  `minio/minio` image can no longer be pulled.

- Validate backup runner receipts before recording success. Invalid fields
  now fail the run without displacing an older recovery point in health or
  retention. Keep usable upload details for investigation, including late
  receipts after timeout. See the
  [runner contract](README.md#backup-runner-result).

- Scratch restores now require confirmation of the requested retention or
  removal. The CLI and restore page show the reported outcome even on failure
  and warn when a copy may remain. Both restore histories show Live or Scratch.

- granian 2.8.10, the first line with CPython 3.15 wheels: production runs
  Python 3.15.3. granian 2.8 needs `net.ipv4.tcp_migrate_req` only with more
  than one worker; the unit runs one. Django stays on 6.0, which does not list
  Python 3.15 (Django 6.1.3 is the first that does); the suite passes on
  3.15.3, and Django sites on 5.2 and 6.0 run on 3.15.2 since November.

- README: artifacts go to an S3-compatible store (RustFS in the homelab since
  MinIO's retirement in November 2026), not to MinIO; the configuration
  section is now "Object store (S3) configuration". The `MINIO_*` setting
  names are unchanged.

- `cleanup_old_backups` logs and skips a successful run without a storage
  bucket or key (row kept, counted as skipped) instead of counting it as a
  failure, so such rows no longer make every nightly cleanup exit 1. Dry-run
  reports them as `Would skip`.
- Removed `minio_client.object_exists` and the setting
  `FASTDEPLOY_DEFAULT_TIMEOUT`, which nothing used.
- Restores into a scratch destination: `manage.py restore <target> <run_id>
  --destination scratch [--keep-scratch]` sends `ECHOPORT_ACTION=restore-scratch`
  (the live database path as `ECHOPORT_RESTORE_SCRATCH_DB_PATH`,
  `ECHOPORT_DB_PATH`/`ECHOPORT_SERVICE_NAME` poisoned for runners without the
  action) and marks the run `success` only when the runner confirms a verified
  scratch copy under the target's root (and its removal, unless kept). It
  needs the new target flag `scratch_restore_enabled` and a newest successful
  backup whose runner reported the `restore-scratch` capability. Migration
  `0013_scratch_restore`: `BackupTarget.scratch_restore_enabled`,
  `BackupRun.runner_capabilities` (from `ECHOPORT_RESULT` `capabilities`),
  `RestoreRun.destination`, `keep_scratch`, `scratch_path`, `verification`,
  all with defaults that keep existing behaviour. Live restores and the web UI
  are unchanged. See the README, "Scratch restores". A service-owned target
  (empty `db_path`, such as villakunterbunt-staging) gets
  `ECHOPORT_RESTORE_SCRATCH_DB_PATH=''` and its runner uses its own database
  path; Echoport then cannot check the scratch dir's root (the guard key is the
  boundary). A path-driven target without a `db_path` is refused.
- New system check: `MINIO_ALIAS` must be a non-empty entry of
  `MINIO_ALIASES` (errors `backups.E001` empty, `backups.E002` not in the
  list), so `manage.py check`, `migrate` and Echoport's management commands
  stop on that misconfiguration instead of creating targets whose retention
  fails closed or is paused. `MINIO_ALIASES` entries are stripped and empty ones
  dropped (`minio, rustfs` names `rustfs`). New `just set-storage-alias
  <target> <alias|paused>`. The README's `mc alias set` example uses the
  allowlisted `minio` (and `rustfs`) instead of `myminio`.
- Retention chooses the object store per target: `BackupTarget.storage_alias`
  (migration `0012_backuptarget_storage_alias`, default `MINIO_ALIAS`) names
  the mc alias `cleanup_old_backups` lists and deletes that target's runs
  through; it must be one of the new `MINIO_ALIASES` setting (default
  `minio,rustfs`), and empty pauses retention for the target. The alias is
  read from the locked target row and is part of the deletion intent (a
  change before finalization keeps the row). `backups.minio_client`'s
  `list_prefix`, `delete_object` and `delete_prefix` take the alias
  explicitly and refuse one outside the allowlist. New
  `manage.py set_storage_alias <target> <alias|paused>` is the only way to
  change it: it holds cleanup's lock and refuses while a deletion of the
  target is pending. "Object does not exist" on the target's store still
  counts as deleted. `just test-s3-backends` adds MinIO and RustFS side by
  side (`tests_integration/test_retention_per_store.py`).
- The object-store client works unchanged against RustFS as well as MinIO:
  new `just test-s3-backends` (`tests_integration/`, Docker) runs
  `backups.minio_client` against pinned MinIO and RustFS 1.0.3 containers with
  mc RELEASE.2025-08-13. No code change was needed; the README notes that the
  `MINIO_*` settings name an mc alias for any S3 store.
- Update the locked certifi CA bundle to 2026.10.19 for the eMudhra/emSign
  CA compromise
  ([GHSA-6q48-6c7w-9gw2](https://github.com/certifi/python-certifi/security/advisories/GHSA-6q48-6c7w-9gw2)).
  Lock-only change. Re-sync deployed environments and restart long-running
  processes so they load the new bundle.
- Retain at least the newest three completed recorded SUCCESS backups per target
  beyond age retention. Configure with `ECHOPORT_RETENTION_MIN_SUCCESS` (default
  `3`); failures and deletion-pending records do not displace retained successes.
- Commit durable deletion intent before removing storage, share atomic restore
  reservation across UI and CLI, and retry interrupted/ambiguous deletes without
  making the backup restorable again. Deletion-pending backups no longer count as
  the last successful backup in the dashboard or `/api/health`. Storage remains deleted before metadata;
  restore references still exclude cleanup. Adds migration
  `0011_backuprun_deletion_pending_at`; stop cleanup during mixed-version rollout
  and retain guarded restore admission until intents are reconciled on rollback.
