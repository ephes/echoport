"""
Restore orchestration engine for Echoport.

Coordinates restore execution through FastDeploy.

This module is fully synchronous to avoid Django's SynchronousOnlyOperation
errors when mixing async code with ORM operations.
"""

import logging
import posixpath
import re

from django.db import IntegrityError, OperationalError, close_old_connections, connection, transaction
from django.utils import timezone

from .fastdeploy_client import (
    BackupResult,
    DeploymentNotFoundError,
    DeploymentStartError,
    EndpointConfigError,
    FastDeployClient,
    get_fastdeploy_config,
    wait_for_deployment,
)
from .models import (
    BackupRun,
    BackupRunStatus,
    BackupStatus,
    BackupTarget,
    BackupTargetMode,
    RestoreDestination,
    RestoreRun,
    RestoreRunStatus,
    RestoreTrigger,
    scratch_copy_state,
)

from .run_reaper import reap_stale, save_if_still_active

ACTIVE_RESTORE_STATUSES = [RestoreRunStatus.PENDING, RestoreRunStatus.RUNNING]

# Restore into a scratch destination (ops-deploy _echoport_runner,
# _restore_scratch.py.j2). A runner that does not know the action never
# restores for it: every runner restores only on the exact action "restore".
SCRATCH_ACTION = "restore-scratch"
SCRATCH_CAPABILITY = "restore-scratch"
# Sent instead of the live database path and service with a scratch request:
# a runner without the action runs its backup path for it, which then fails at
# its database path check before any service stop. The scratch runner reads
# the live path from ECHOPORT_RESTORE_SCRATCH_DB_PATH and needs no service.
SCRATCH_POISON_DB_PATH = "/nonexistent/echoport-restore-scratch-needs-a-scratch-runner/db.sqlite3"
SCRATCH_POISON_SERVICE = "echoport-restore-scratch-needs-a-scratch-runner!"
_SCRATCH_PATH_RE = re.compile(r"^(/[A-Za-z0-9._/-]+)/\.restore-scratch-[0-9]{8}T[0-9]{6}Z-([0-9]{1,12})$")


# Import lazily to avoid circular imports
def _get_active_backup(target: BackupTarget):
    """Check if a backup is running for this target."""
    from .backup_engine import get_active_run
    return get_active_run(target)


def _reap_stale_backups(target: BackupTarget) -> list[int]:
    """Reap stale backup runs for this target (they would block the restore)."""
    from .backup_engine import reap_stale_runs as reap_stale_backup_runs
    return reap_stale_backup_runs(target=target)

logger = logging.getLogger(__name__)


class RestoreError(Exception):
    """Base exception for restore errors."""

    deployment_requested = True


class ConcurrentRestoreError(RestoreError):
    """A restore is already running for this target."""

    pass


class ConcurrentBackupError(RestoreError):
    """A backup is running for this target, cannot restore."""

    pass


class RestoreTimeoutError(RestoreError):
    """Restore exceeded timeout."""

    pass


class MissingChecksumError(RestoreError):
    """Backup has no checksum, cannot safely restore."""

    pass


def restore_blocked_reason(target: BackupTarget) -> str | None:
    """
    Why no restore may be started for ``target``, or None if one may.

    The single rule shared by the restore command, the web UI and
    ``start_restore``: only active targets can be restored; paused and
    disabled targets cannot.
    """
    if target.status != BackupStatus.ACTIVE:
        return f"Backup target '{target.name}' is not active (status: {target.status})"
    return None


def restore_source(backup_run: BackupRun) -> dict:
    """
    Name and paths to restore ``backup_run`` with (see ``BackupTarget.backup_source``).

    The generic runner refuses an archive whose name or paths differ from the
    request, so it gets those recorded with the backup. Service-owned runners
    know their own name and paths; they, and runs without a record, get the
    target's current ones.
    """
    target = backup_run.target
    if backup_run.source and target.target_mode != BackupTargetMode.SERVICE_OWNED:
        return backup_run.source
    return target.backup_source()


def restore_source_changes(backup_run: BackupRun) -> list[str]:
    """How what a restore of ``backup_run`` writes differs from the target today."""
    archived, current = restore_source(backup_run), backup_run.target.backup_source()
    changes = []
    for key, label in (("name", "target name"), ("db_path", "database")):
        if archived[key] != current[key]:
            changes.append(f"{label}: '{archived[key]}' in the archive, '{current[key]}' today")
    old_files, new_files = set(archived["backup_files"]), set(current["backup_files"])
    changes += [f"only in the archive: {path}" for path in sorted(old_files - new_files)]
    changes += [f"not in the archive: {path}" for path in sorted(new_files - old_files)]
    return changes


def scratch_restore_blocked_reason(target: BackupTarget, backup_run: BackupRun | None = None) -> str | None:
    """
    Why no scratch restore may be started for ``target``, or None if one may.

    Two gates besides ``restore_blocked_reason``: the operator enabled it on
    the target, and the runner that made the target's newest successful
    backup reported the restore-scratch capability (so a runner rolled back to
    a revision without the action loses it with its next backup).

    The database path that must exist is the one ``backup_run`` would be
    restored with, or the target's own without a ``backup_run``.
    """
    if not target.scratch_restore_enabled:
        return f"Scratch restores are not enabled for target '{target.name}'"
    db_path = restore_source(backup_run)["db_path"] if backup_run else target.db_path
    if target.target_mode != BackupTargetMode.SERVICE_OWNED and not db_path:
        subject = f"Backup run {backup_run.pk}" if backup_run else f"Target '{target.name}'"
        return (
            f"{subject} has no db_path: a scratch restore needs the database path, "
            f"or a service-owned target whose runner owns its paths"
        )
    newest = (
        BackupRun.objects.filter(target=target, status=BackupRunStatus.SUCCESS)
        .order_by("-started_at", "-pk")
        .only("pk", "runner_capabilities")
        .first()
    )
    if newest is None:
        return f"Target '{target.name}' has no successful backup that proves a scratch-capable runner"
    if SCRATCH_CAPABILITY not in (newest.runner_capabilities or []):
        return (
            f"The newest successful backup of '{target.name}' (run {newest.pk}) came from a runner "
            f"without the {SCRATCH_CAPABILITY} capability; run a backup with the current runner first"
        )
    return None


def reserve_restore(
    backup_id: int,
    triggered_by: str = "",
    existing_run: RestoreRun | None = None,
    destination: str = RestoreDestination.LIVE,
    keep_scratch: bool = False,
) -> RestoreRun:
    """Validate fresh state and reserve PENDING under the cleanup writer guard."""
    from .reservations import lock_target

    try:
        # This lookup only identifies the lock; all decisions use fresh rows below.
        target_id = BackupRun.objects.values_list("target_id", flat=True).get(pk=backup_id)
        with transaction.atomic():
            lock_target(target_id)
            backup = BackupRun.objects.select_related("target").get(pk=backup_id)
            target = backup.target
            if target.pk != target_id:
                raise RestoreError("Backup target changed; retry restore")
            reason = restore_blocked_reason(target)
            if reason:
                raise RestoreError(reason)
            if destination not in RestoreDestination.values:
                raise RestoreError(f"Unknown restore destination '{destination}'")
            if keep_scratch and destination != RestoreDestination.SCRATCH:
                raise RestoreError("keep_scratch is only for scratch restores")
            if destination == RestoreDestination.SCRATCH:
                reason = scratch_restore_blocked_reason(target, backup)
                if reason:
                    raise RestoreError(reason)
            if backup.deletion_pending_at:
                raise RestoreError(f"Backup {backup_id} is pending deletion and cannot be restored")
            if backup.status != BackupRunStatus.SUCCESS:
                raise RestoreError(f"Cannot restore from backup run {backup_id} with status '{backup.status}'")
            if not backup.checksum_sha256:
                raise MissingChecksumError(f"Cannot restore from backup run {backup_id}: missing checksum for integrity verification")
            if not backup.storage_bucket or not backup.storage_key:
                raise RestoreError("Backup has missing storage coordinates")
            active_backup = _get_active_backup(target)
            if active_backup:
                raise ConcurrentBackupError(f"Cannot restore while backup {active_backup.id} is running for target '{target.name}'")
            if existing_run:
                current = RestoreRun.objects.get(pk=existing_run.pk)
                if current.backup_run_id != backup_id:
                    raise RestoreError(f"existing_run {current.id} is for backup {current.backup_run_id}, not {backup_id}")
                if current.target_id != target_id:
                    raise RestoreError(f"existing_run {current.id} target mismatch")
                if current.status != RestoreRunStatus.PENDING:
                    raise RestoreError(f"existing_run {current.id} has status '{current.status}', expected 'pending'; no longer pending")
                if (current.destination, current.keep_scratch) != (destination, keep_scratch):
                    raise RestoreError(f"existing_run {current.id} is a {current.destination} restore, not {destination}")
                current.backup_run = backup
                return current
            if get_active_restore(target):
                raise ConcurrentRestoreError(f"A restore is already running for target '{target.name}'")
            return RestoreRun.objects.create(
                backup_run=backup, target=target, status=RestoreRunStatus.PENDING,
                trigger=RestoreTrigger.MANUAL, triggered_by=triggered_by,
                destination=destination, keep_scratch=keep_scratch,
            )
    except (BackupRun.DoesNotExist, RestoreRun.DoesNotExist) as error:
        raise RestoreError("Backup or restore reservation no longer exists") from error
    except OperationalError as error:
        raise ConcurrentBackupError(f"Cannot acquire lock for restore: {error}") from error
    except IntegrityError as error:
        raise ConcurrentRestoreError("A restore is already running for this target") from error


def start_restore(
    backup_run: BackupRun,
    triggered_by: str = "",
    existing_run: RestoreRun | None = None,
    destination: str = RestoreDestination.LIVE,
    keep_scratch: bool = False,
) -> RestoreRun:
    """
    Start a restore from the given backup run (synchronous).

    This function:
    1. Creates a RestoreRun record (or uses existing_run if provided)
    2. Starts a FastDeploy deployment with restore context
    3. Polls deployment status until complete or timeout
    4. Parses ECHOPORT_RESULT from step messages
    5. Updates RestoreRun with results

    Args:
        backup_run: BackupRun to restore from
        triggered_by: User or system that triggered the restore
        existing_run: Optional pre-created RestoreRun to continue (for UI race avoidance)
        destination: "live" (in place, the default) or "scratch" (into a
            scratch directory under the target's root, verified and removed
            again; needs scratch_restore_blocked_reason() to be None)
        keep_scratch: scratch only: keep the verified copy for inspection

    Returns:
        RestoreRun with final status

    Raises:
        ConcurrentRestoreError: If a restore is already running for this target
        RestoreError: For other restore failures
    """
    # Ensure fresh DB connection when called from background thread
    close_old_connections()

    target = backup_run.target

    # Runs left active by a killed process would block this target forever;
    # reap them before checking for concurrent operations.
    reap_stale_runs(target=target, exclude_ids=[existing_run.pk] if existing_run else ())
    _reap_stale_backups(target)

    # A failed precondition must leave a pre-created run FAILED, not PENDING.
    # The mark is written here, after the atomic block below has rolled back:
    # written inside it, it would be rolled back together with the error.
    try:
        run = reserve_restore(backup_run.pk, triggered_by, existing_run, destination, keep_scratch)
        backup_run = run.backup_run
        target = backup_run.target
    except RestoreError as error:
        error.deployment_requested = False
        if existing_run:
            # Only a reservation that is still PENDING failed here; a duplicate
            # continuation must not fail a restore another worker is running.
            existing_run.status = RestoreRunStatus.FAILED
            existing_run.error_message = str(error)
            existing_run.finished_at = timezone.now()
            fields = ["status", "error_message", "finished_at"]
            if existing_run.destination == RestoreDestination.SCRATCH:
                existing_run.verification = {"deployment_requested": False}
                fields.append("verification")
            save_if_still_active(
                existing_run,
                (RestoreRunStatus.PENDING,),
                fields,
                insert_if_missing=False,
            )
        raise

    deployment_requested = False
    try:
        # Build context for FastDeploy
        context = _build_restore_context(backup_run, run)

        # Get FastDeploy endpoint config for this target
        # Pass service_name to select the correct service-specific token
        fd_config = get_fastdeploy_config(
            target.fastdeploy_endpoint_key,
            target.fastdeploy_service,
            token_override=target.service_token,
        )

        # Start the deployment using sync client
        with FastDeployClient(
            base_url=fd_config.get("base_url"),
            service_token=fd_config.get("token"),
        ) as client:
            # Claim the run (PENDING -> RUNNING) before launching anything.
            # If it was reaped as stale meanwhile (e.g. this worker was paused),
            # another operation may already own the target: do not deploy.
            run.status = RestoreRunStatus.RUNNING
            if not save_if_still_active(
                run, [RestoreRunStatus.PENDING], ["status"], insert_if_missing=False
            ):
                raise RestoreError(
                    f"Restore run {run.id} is no longer pending (status '{run.status}'); "
                    f"not starting a deployment"
                )

            try:
                deployment_requested = True
                deployment_id = client.start_deployment(
                    target.fastdeploy_service,
                    context,
                )
                run.fastdeploy_deployment_id = deployment_id
                if not save_if_still_active(run, ACTIVE_RESTORE_STATUSES, ["fastdeploy_deployment_id"]):
                    raise RestoreError(
                        f"Restore run {run.id} was finalized (status '{run.status}') while "
                        f"deployment {deployment_id} was starting; not tracking it"
                    )

            except DeploymentStartError as e:
                logger.error(f"Failed to start deployment: {e}")
                _mark_run_failed(run, str(e))
                raise RestoreError(f"Failed to start restore deployment: {e}") from e

            timeout = target.timeout_seconds
            try:
                status = wait_for_deployment(client, deployment_id, timeout)
            except DeploymentNotFoundError:
                logger.error(f"Deployment {deployment_id} disappeared")
                _mark_run_failed(run, "Deployment not found")
                raise RestoreError("Deployment disappeared during execution")
            if status is not None:
                return _handle_deployment_finished(run, status, client)

            # Timeout reached
            logger.error(f"Restore {run.id} timed out after {timeout}s")
            _mark_run_timeout(run)
            raise RestoreTimeoutError(
                f"Restore timed out after {timeout} seconds"
            )

    except RestoreError as error:
        error.deployment_requested = deployment_requested
        raise
    except Exception as e:
        if isinstance(e, EndpointConfigError):
            logger.error(f"FastDeploy configuration error: {e}")
            error_message = f"FastDeploy configuration error: {e}"
        else:
            logger.exception(f"Unexpected error during restore: {e}")
            error_message = f"Unexpected error: {e}"
        _mark_run_failed(run, str(e), deployment_requested=deployment_requested)
        failure = RestoreError(error_message)
        failure.deployment_requested = deployment_requested
        raise failure from e
    finally:
        # Clean up DB connections when done
        close_old_connections()


def _build_restore_context(backup_run: BackupRun, run: RestoreRun) -> dict:
    """Build the context dictionary to pass to FastDeploy for restore."""
    target = backup_run.target
    source = restore_source(backup_run)

    context = {
        "ECHOPORT_ACTION": "restore",
        "ECHOPORT_TARGET": source["name"],
        "ECHOPORT_RESTORE_ID": str(run.id),
        "ECHOPORT_DB_PATH": source["db_path"],
        "ECHOPORT_BACKUP_FILES": ",".join(source["backup_files"]),
        "ECHOPORT_BUCKET": backup_run.storage_bucket,
        "ECHOPORT_KEY": backup_run.storage_key,
        "ECHOPORT_CHECKSUM": backup_run.checksum_sha256,
        "ECHOPORT_SERVICE_NAME": target.service_name,
    }

    # Add restore_owner if configured (for automatic chown after restore)
    if target.restore_owner:
        context["ECHOPORT_RESTORE_OWNER"] = target.restore_owner

    if run.destination == RestoreDestination.SCRATCH:
        context.update(
            {
                "ECHOPORT_ACTION": SCRATCH_ACTION,
                "ECHOPORT_RESTORE_DESTINATION": RestoreDestination.SCRATCH,
                "ECHOPORT_RESTORE_KEEP_SCRATCH": "1" if run.keep_scratch else "0",
                "ECHOPORT_RESTORE_SCRATCH_DB_PATH": source["db_path"],
                "ECHOPORT_DB_PATH": SCRATCH_POISON_DB_PATH,
                "ECHOPORT_SERVICE_NAME": SCRATCH_POISON_SERVICE,
                "ECHOPORT_BACKUP_FILES": "",
            }
        )

    return context


def _scratch_location_problem(run: RestoreRun, raw: dict) -> str | None:
    if raw.get("destination") != RestoreDestination.SCRATCH:
        return "runner did not confirm a scratch restore (no destination 'scratch' in its result)"
    scratch_path = raw.get("scratch_path")
    if not isinstance(scratch_path, str):
        return f"runner reported no valid scratch path ({scratch_path!r})"
    match = _SCRATCH_PATH_RE.match(scratch_path)
    if match is None or any(part in ("", ".", "..") for part in scratch_path.split("/")[1:]):
        return f"runner reported no valid scratch path ({scratch_path!r})"
    root, restore_id = match.groups()
    if restore_id != str(run.pk):
        return f"runner reported the scratch path of another restore ({scratch_path})"
    # The scratch dir sits next to the requested database path, in the directory
    # that holds it (the runners' root for these targets). A service-owned target
    # (e.g. villakunterbunt-staging, empty db_path) leaves its paths to the
    # runner, whose guard key allows only scratch dirs of its policy roots.
    # A path-driven target without a db_path never gets here (blocked reason).
    runner_owns_paths = run.target.target_mode == BackupTargetMode.SERVICE_OWNED and not run.target.db_path
    if not runner_owns_paths and root != posixpath.dirname(restore_source(run.backup_run)["db_path"] or ""):
        return f"runner reported a scratch path outside the target's root ({scratch_path})"
    return None


def _scratch_result_problem(run: RestoreRun, raw: dict) -> str | None:
    problem = _scratch_location_problem(run, raw)
    if problem:
        return problem
    verification = raw.get("verification")
    if not isinstance(verification, dict) or verification.get("ok") is not True:
        return "runner did not report a passed verification of the scratch copy"
    expected = "kept" if run.keep_scratch else "removed"
    state = scratch_copy_state(raw)
    if state != expected:
        return f"runner did not confirm that {raw['scratch_path']} was {expected} (reported: {state})"
    return None


def _result_problem(run: RestoreRun, result: BackupResult) -> str | None:
    """Why a result that claims success does not confirm the restore."""
    errors = result.contradictions()
    count = result.file_count
    if type(count) is not int or not 0 <= count < 2**31:
        errors.append(f"file_count must be an integer between 0 and {2**31 - 1}")
    if errors:
        return "invalid ECHOPORT_RESULT: " + "; ".join(errors)
    if run.destination == RestoreDestination.SCRATCH:
        return _scratch_result_problem(run, result.raw)
    return None


def _handle_deployment_finished(
    run: RestoreRun,
    status,
    client: FastDeployClient,
) -> RestoreRun:
    """Handle a finished deployment and update the run record."""

    # Collect logs from steps
    logs = _collect_step_logs(status.steps)
    run.logs = logs

    scratch = run.destination == RestoreDestination.SCRATCH
    # A later deployment step can fail after the runner reported the copy.
    result = client.parse_echoport_result(status.steps) if status.is_successful or scratch else None
    located = bool(scratch and result and not _scratch_location_problem(run, result.raw))
    if result and located:
        run.scratch_path = result.raw["scratch_path"][:512]
        # Differing results leave open what happened to the copy.
        raw = {} if result.conflicting else result.raw
        verification = raw.get("verification")
        run.verification = dict(verification) if isinstance(verification, dict) else {}
        # Only the top-level flags describe retention.
        for key in ("kept", "cleaned"):
            value = raw.get(key)
            run.verification[key] = value if isinstance(value, bool) else None
        run.verification["location_checked"] = True

    if status.is_successful:
        problem = _result_problem(run, result) if result and result.success else None

        if result and result.success and problem:
            run.status = RestoreRunStatus.FAILED
            run.error_message = f"{'Scratch restore' if scratch else 'Restore'} not confirmed: {problem}"
            logger.error(f"Restore {run.id}: {run.error_message}")
        elif result and result.success:
            run.status = RestoreRunStatus.SUCCESS
            run.files_restored = result.file_count
            logger.info(
                f"Restore {run.id} completed successfully: "
                f"{result.file_count} files restored"
            )
        elif result and not result.success:
            run.status = RestoreRunStatus.FAILED
            run.error_message = result.error or "Restore reported failure"
            logger.error(f"Restore {run.id} reported failure: {result.error}")
        else:
            # High: No ECHOPORT_RESULT found - treat as failure to avoid hiding partial restores
            run.status = RestoreRunStatus.FAILED
            run.error_message = "Restore completed but no result was reported - status unknown"
            logger.error(
                f"Restore {run.id} deployment succeeded but no ECHOPORT_RESULT found - marking as failed"
            )
    else:
        # Deployment failed
        failed_step = status.failed_step
        error_msg = failed_step.get("message", "Unknown error") if failed_step else "Deployment failed"
        if scratch and error_msg and "ECHOPORT_RESULT:" in error_msg:
            # The payload may describe another restore. It stays in the logs.
            reported = str(result.error or "") if result and located else ""
            texts = (text.split("ECHOPORT_RESULT:", 1)[0].strip() for text in (reported, error_msg))
            error_msg = next(filter(None, texts), "Deployment failed, see the logs")
        run.status = RestoreRunStatus.FAILED
        run.error_message = error_msg
        logger.error(f"Restore {run.id} deployment failed: {error_msg}")

    run.finished_at = timezone.now()

    # Best-effort DB connection refresh before final save.
    # For self-restore scenarios (e.g., echoport restoring its own DB),
    # the underlying SQLite file may have been replaced during restore.
    # close_old_connections() only closes connections past their max age;
    # connection.close() forces the active connection closed so Django
    # re-opens against the new file on next access.
    try:
        connection.close()
    except Exception:
        pass

    # Never overwrite a run that was reaped as stale meanwhile.
    save_if_still_active(run, ACTIVE_RESTORE_STATUSES, _FINAL_FIELDS)
    return run


# Fields written when a restore run reaches a final state.
_FINAL_FIELDS = [
    "status", "logs", "files_restored", "error_message", "finished_at", "scratch_path", "verification",
]


def _collect_step_logs(steps: list[dict]) -> str:
    """Collect log messages from all steps."""
    log_parts = []
    for step in steps:
        name = step.get("name", "unknown")
        state = step.get("state", "unknown")
        message = step.get("message", "")
        log_parts.append(f"[{name}] ({state})")
        if message:
            log_parts.append(message)
    return "\n".join(log_parts)


def _mark_run_failed(run: RestoreRun, error_message: str, *, deployment_requested: bool = True) -> None:
    """Mark a restore run as failed."""
    run.status = RestoreRunStatus.FAILED
    run.error_message = error_message
    run.finished_at = timezone.now()
    fields = ["status", "error_message", "finished_at"]
    if not deployment_requested and run.destination == RestoreDestination.SCRATCH:
        run.verification = {"deployment_requested": False}
        fields.append("verification")
    save_if_still_active(run, ACTIVE_RESTORE_STATUSES, fields)


def _mark_run_timeout(run: RestoreRun) -> None:
    """Mark a restore run as timed out."""
    run.status = RestoreRunStatus.TIMEOUT
    run.error_message = f"Restore timed out after {run.target.timeout_seconds} seconds"
    run.finished_at = timezone.now()
    save_if_still_active(run, ACTIVE_RESTORE_STATUSES, ["status", "error_message", "finished_at"])


def get_active_restore(target: BackupTarget) -> RestoreRun | None:
    """Get the currently active restore run for a target, if any."""
    return target.restore_runs.filter(status__in=ACTIVE_RESTORE_STATUSES).first()


def reap_stale_runs(target: BackupTarget | None = None, now=None, exclude_ids=()) -> list[int]:
    """
    Mark restore runs left PENDING/RUNNING by a killed process as TIMEOUT.

    See ``backups.run_reaper`` for the staleness rule. Returns reaped run ids.
    """
    return reap_stale(
        RestoreRun,
        ACTIVE_RESTORE_STATUSES,
        RestoreRunStatus.TIMEOUT,
        "restore",
        target=target,
        now=now,
        exclude_ids=exclude_ids,
    )
