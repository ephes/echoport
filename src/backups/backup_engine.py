"""
Backup orchestration engine for Echoport.

Coordinates backup execution through FastDeploy.

This module is fully synchronous to avoid Django's SynchronousOnlyOperation
errors when mixing async code with ORM operations.
"""

import logging
import re
import time
from datetime import datetime, timedelta, timezone as dt_timezone

from django.conf import settings
from django.db import IntegrityError, OperationalError, close_old_connections, connection, transaction
from django.utils import timezone

from .fastdeploy_client import (
    BackupResult,
    DeploymentNotFoundError,
    DeploymentStartError,
    EndpointConfigError,
    FastDeployClient,
    FastDeployError,
    get_fastdeploy_config,
)
from .minio_client import _is_clean_key
from .models import BackupRun, BackupRunStatus, BackupTarget, BackupTrigger
from .run_reaper import reap_stale, save_if_still_active

logger = logging.getLogger(__name__)

ACTIVE_BACKUP_STATUSES = [BackupRunStatus.PENDING, BackupRunStatus.RUNNING]


class BackupError(Exception):
    """Base exception for backup errors."""

    pass


class ConcurrentBackupError(BackupError):
    """A backup is already running for this target."""

    pass


class ConcurrentRestoreError(BackupError):
    """A restore is running for this target, cannot backup."""

    pass


class BackupTimeoutError(BackupError):
    """Backup exceeded timeout."""

    pass


def _get_active_restore(target: BackupTarget):
    """Check if a restore is running for this target."""
    from .restore_engine import get_active_restore
    return get_active_restore(target)


def _reap_stale_restores(target: BackupTarget) -> list[int]:
    """Reap stale restore runs for this target (they would block the backup)."""
    from .restore_engine import reap_stale_runs as reap_stale_restore_runs
    return reap_stale_restore_runs(target=target)


def start_backup(
    target: BackupTarget,
    trigger: str = BackupTrigger.MANUAL,
    triggered_by: str = "",
    existing_run: BackupRun | None = None,
) -> BackupRun:
    """
    Start a backup for the given target (synchronous).

    This function:
    1. Creates a BackupRun record (or uses existing_run if provided)
    2. Starts a FastDeploy deployment with backup context
    3. Polls deployment status until complete or timeout
    4. Parses ECHOPORT_RESULT from step messages
    5. Updates BackupRun with results

    Args:
        target: BackupTarget to back up
        trigger: What triggered this backup (manual, scheduled, api)
        triggered_by: User or system that triggered the backup
        existing_run: Optional pre-created BackupRun to continue (for UI race avoidance)

    Returns:
        BackupRun with final status

    Raises:
        ConcurrentBackupError: If a backup is already running for this target
        BackupError: For other backup failures
    """
    # Ensure fresh DB connection when called from background thread
    close_old_connections()

    # Runs left active by a killed process would block this target forever;
    # reap them before checking for concurrent operations.
    reap_stale_runs(target=target, exclude_ids=[existing_run.pk] if existing_run else ())
    _reap_stale_restores(target)

    # A failed precondition must leave a pre-created run FAILED, not PENDING.
    # The mark is written here, after the atomic block below has rolled back:
    # written inside it, it would be rolled back together with the error.
    try:
        # High: Cross-lock check and run creation must be atomic to prevent races.
        # Use select_for_update within a transaction to serialize backup/restore operations.
        # Fall back to simple check on SQLite which doesn't support select_for_update.
        def _get_or_create_run_with_lock() -> BackupRun:
            """Validate/create run while holding the lock."""
            # Check for concurrent restore
            active_restore = _get_active_restore(target)
            if active_restore:
                raise ConcurrentRestoreError(
                    f"Cannot backup while restore {active_restore.id} is running for target '{target.name}'"
                )

            if existing_run:
                # Validate the existing run is usable
                if existing_run.target_id != target.id:
                    raise BackupError(
                        f"existing_run {existing_run.id} belongs to target '{existing_run.target.name}', "
                        f"not '{target.name}'"
                    )
                if existing_run.status != BackupRunStatus.PENDING:
                    raise BackupError(
                        f"existing_run {existing_run.id} has status '{existing_run.status}', "
                        f"expected '{BackupRunStatus.PENDING}'"
                    )
                logger.info(f"Continuing backup run {existing_run.id} for target '{target.name}'")
                return existing_run
            else:
                # Create the backup run record
                try:
                    new_run = BackupRun.objects.create(
                        target=target,
                        status=BackupRunStatus.PENDING,
                        trigger=trigger,
                        triggered_by=triggered_by,
                        storage_bucket=target.storage_bucket,
                    )
                    logger.info(f"Created backup run {new_run.id} for target '{target.name}'")
                    return new_run
                except IntegrityError as e:
                    logger.warning(f"Concurrent backup prevented for target '{target.name}': {e}")
                    raise ConcurrentBackupError(
                        f"A backup is already running for target '{target.name}'"
                    ) from e

        if connection.features.has_select_for_update:
            with transaction.atomic():
                # Lock the target row to serialize backup/restore operations
                # Narrow exception handling to only the lock acquisition
                try:
                    BackupTarget.objects.select_for_update(nowait=True).get(id=target.id)
                except OperationalError as e:
                    # select_for_update(nowait=True) raises OperationalError on lock contention
                    raise ConcurrentRestoreError(
                        f"Cannot acquire lock on target '{target.name}' - another operation may be in progress: {e}"
                    ) from e
                # Run creation happens inside atomic block but outside lock try/except
                # so other DB errors bubble up naturally
                run = _get_or_create_run_with_lock()
        else:
            # SQLite fallback: no row locking, but unique constraints still prevent concurrent same-type ops
            run = _get_or_create_run_with_lock()
    except BackupError as error:
        if existing_run:
            _mark_run_failed(existing_run, str(error))
        raise

    try:
        # Build context for FastDeploy
        context = _build_backup_context(target, run)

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
            run.status = BackupRunStatus.RUNNING
            if not save_if_still_active(
                run, [BackupRunStatus.PENDING], ["status"], insert_if_missing=False
            ):
                raise BackupError(
                    f"Backup run {run.id} is no longer pending (status '{run.status}'); "
                    f"not starting a deployment"
                )

            try:
                deployment_id = client.start_deployment(
                    target.fastdeploy_service,
                    context,
                )
                run.fastdeploy_deployment_id = deployment_id
                if not save_if_still_active(run, ACTIVE_BACKUP_STATUSES, ["fastdeploy_deployment_id"]):
                    raise BackupError(
                        f"Backup run {run.id} was finalized (status '{run.status}') while "
                        f"deployment {deployment_id} was starting; not tracking it"
                    )

            except DeploymentStartError as e:
                logger.error(f"Failed to start deployment: {e}")
                _mark_run_failed(run, str(e))
                raise BackupError(f"Failed to start backup deployment: {e}") from e

            # Poll for completion
            poll_interval = getattr(settings, "FASTDEPLOY_POLL_INTERVAL", 5)
            timeout = target.timeout_seconds
            elapsed = 0

            while elapsed < timeout:
                time.sleep(poll_interval)
                elapsed += poll_interval

                try:
                    status = client.get_deployment_status(deployment_id)
                except DeploymentNotFoundError:
                    logger.error(f"Deployment {deployment_id} disappeared")
                    _mark_run_failed(run, "Deployment not found")
                    raise BackupError("Deployment disappeared during execution")
                except FastDeployError as e:
                    logger.warning(f"Error polling deployment status: {e}")
                    continue  # Retry on transient errors

                if status.is_finished:
                    return _handle_deployment_finished(run, status, client)

                logger.debug(
                    f"Backup {run.id} still running (elapsed: {elapsed}s, timeout: {timeout}s)"
                )

            # Timeout reached
            logger.error(f"Backup {run.id} timed out after {timeout}s")
            _mark_run_timeout(run)
            raise BackupTimeoutError(
                f"Backup timed out after {timeout} seconds"
            )

    except (BackupError, BackupTimeoutError):
        raise
    except EndpointConfigError as e:
        logger.error(f"FastDeploy configuration error: {e}")
        _mark_run_failed(run, str(e))
        raise BackupError(f"FastDeploy configuration error: {e}") from e
    except Exception as e:
        logger.exception(f"Unexpected error during backup: {e}")
        _mark_run_failed(run, str(e))
        raise BackupError(f"Unexpected error: {e}") from e
    finally:
        # Clean up DB connections when done
        close_old_connections()


def _build_backup_context(target: BackupTarget, run: BackupRun) -> dict:
    """Build the context dictionary to pass to FastDeploy."""
    timestamp = datetime.now(dt_timezone.utc).strftime("%Y-%m-%dT%H-%M-%S")

    return {
        "ECHOPORT_ACTION": "backup",
        "ECHOPORT_TARGET": target.name,
        "ECHOPORT_RUN_ID": str(run.id),
        "ECHOPORT_DB_PATH": target.db_path,
        "ECHOPORT_BACKUP_FILES": ",".join(target.backup_files) if target.backup_files else "",
        "ECHOPORT_BUCKET": run.storage_bucket,
        "ECHOPORT_KEY_PREFIX": f"{target.name}/{timestamp}",
        "ECHOPORT_TIMESTAMP": timestamp,
    }


def _upload_evidence(bucket: str, result: BackupResult) -> tuple[dict, list[str]]:
    """Validate individual fields without deciding the run's final status."""
    values: dict = {}
    errors = []
    if result.success is not True:
        errors.append("success must be true")

    if result.error not in (None, ""):
        errors.append("error contradicts success")

    bucket_ok = bool(bucket.strip()) and (
        "bucket" not in result.raw or result.bucket == bucket
    )
    if not bucket_ok:
        errors.append("bucket must match the reserved storage bucket")

    key = result.key
    if not (
        isinstance(key, str) and key == key.strip() and key.isprintable()
        and len(key) <= 500 and len(key.encode()) <= 1024 and _is_clean_key(key)
    ):
        errors.append("key must be a non-empty, clean object key of at most 500 characters and 1024 bytes")
    elif bucket_ok:
        # A mismatched key would point at the wrong object. The logs keep the reported pair.
        values["storage_key"] = key

    checksum = result.checksum_sha256
    if isinstance(checksum, str) and re.fullmatch(r"[0-9a-fA-F]{64}", checksum):
        values["checksum_sha256"] = checksum.lower()
    else:
        errors.append("checksum_sha256 must contain 64 hexadecimal digits")

    # Older runners may omit counts. A media manifest can cover zero bytes.
    for field, limit in (("size_bytes", 2**63), ("file_count", 2**31)):
        if field in result.raw:
            value = result.raw[field]
            if type(value) is int and 0 <= value < limit:
                values[field] = value
            else:
                errors.append(f"{field} must be an integer between 0 and {limit - 1}")

    return values, errors


def _record_backup_result(run: BackupRun, result: BackupResult) -> None:
    """Keep usable upload evidence even if another field invalidates the receipt."""
    # The shared parser supplies defaults for absent fields, including success=False.
    if result.raw.get("success") is False:
        run.status = BackupRunStatus.FAILED
        run.error_message = result.error or "Backup reported failure"
        logger.error("Backup %s reported failure: %s", run.id, run.error_message)
        return

    values, errors = _upload_evidence(run.storage_bucket, result)
    for field, value in values.items():
        setattr(run, field, value)
    if errors:
        run.status = BackupRunStatus.FAILED
        run.error_message = "Invalid ECHOPORT_RESULT: " + "; ".join(errors)
        logger.error("Backup %s: %s", run.id, run.error_message)
        return

    run.status = BackupRunStatus.SUCCESS
    run.runner_capabilities = result.capabilities
    logger.info(
        "Backup %s completed successfully: %s (%s bytes, %s files)",
        run.id, run.storage_key, run.size_bytes, run.file_count,
    )


def _handle_deployment_finished(
    run: BackupRun,
    status,
    client: FastDeployClient,
) -> BackupRun:
    """Handle a finished deployment and update the run record."""

    # Collect logs from steps
    logs = _collect_step_logs(status.steps)
    run.logs = logs

    if status.is_successful:
        result = client.parse_echoport_result(status.steps)
        if result:
            _record_backup_result(run, result)
        else:
            # No ECHOPORT_RESULT found - treat as failure to avoid unknown backup state.
            run.status = BackupRunStatus.FAILED
            run.error_message = "Backup completed but no result was reported - status unknown"
            logger.error(
                f"Backup {run.id} deployment succeeded but no ECHOPORT_RESULT found - marking as failed"
            )
    else:
        # An upload may have finished before a later step failed. Even a
        # receipt exceeding JSON integer or nesting limits must leave the step error intact.
        try:
            result = client.parse_echoport_result(status.steps)
        except (ValueError, RecursionError):
            logger.warning("Cannot decode backup result for run %s", run.id)
            result = None
        if result and result.raw.get("success") is not False:
            evidence, _ = _upload_evidence(run.storage_bucket, result)
            for field, value in evidence.items():
                setattr(run, field, value)
        failed_step = status.failed_step
        error_msg = failed_step.get("message", "Unknown error") if failed_step else "Deployment failed"
        run.status = BackupRunStatus.FAILED
        run.error_message = error_msg
        logger.error(f"Backup {run.id} deployment failed: {error_msg}")

    run.finished_at = timezone.now()
    # Never overwrite a run that was reaped as stale meanwhile.
    save_if_still_active(run, ACTIVE_BACKUP_STATUSES, _FINAL_FIELDS)
    return run


# Fields written when a backup run reaches a final state.
_FINAL_FIELDS = [
    "status",
    "logs",
    "storage_key",
    "size_bytes",
    "checksum_sha256",
    "file_count",
    "runner_capabilities",
    "error_message",
    "finished_at",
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


def _mark_run_failed(run: BackupRun, error_message: str) -> None:
    """Mark a backup run as failed."""
    run.status = BackupRunStatus.FAILED
    run.error_message = error_message
    run.finished_at = timezone.now()
    save_if_still_active(run, ACTIVE_BACKUP_STATUSES, ["status", "error_message", "finished_at"])


def _mark_run_timeout(run: BackupRun) -> None:
    """Mark a backup run as timed out."""
    run.status = BackupRunStatus.TIMEOUT
    run.error_message = f"Backup timed out after {run.target.timeout_seconds} seconds"
    run.finished_at = timezone.now()
    save_if_still_active(run, ACTIVE_BACKUP_STATUSES, ["status", "error_message", "finished_at"])


def get_active_run(target: BackupTarget) -> BackupRun | None:
    """Get the currently active backup run for a target, if any."""
    return target.runs.filter(status__in=ACTIVE_BACKUP_STATUSES).first()


DEFAULT_LATE_RESULT_WINDOW_SECONDS = 24 * 60 * 60

LATE_RESULT_LOG_HEADER = "[late result]"


def get_late_result_window_seconds() -> int:
    """How long (seconds) after it started a timed-out run is checked for a late result."""
    window = getattr(
        settings, "ECHOPORT_LATE_RESULT_WINDOW_SECONDS", DEFAULT_LATE_RESULT_WINDOW_SECONDS
    )
    try:
        window = int(window)
    except (TypeError, ValueError):
        logger.warning(
            f"Invalid ECHOPORT_LATE_RESULT_WINDOW_SECONDS {window!r}; "
            f"using {DEFAULT_LATE_RESULT_WINDOW_SECONDS}"
        )
        return DEFAULT_LATE_RESULT_WINDOW_SECONDS
    return max(window, 0)


def reconcile_timed_out_runs(now=None) -> list[int]:
    """
    Collect the late outcome of backup runs that timed out.

    FastDeploy has no cancel API, so a deployment keeps running after its
    run was marked TIMEOUT (by the polling engine or by the stale run
    reaper). If it later succeeds, it has uploaded an archive that no run
    references. This looks up recent TIMEOUT runs that still have a
    deployment id and no collected outcome (empty ``logs``), and once the
    deployment has finished:

    - stores its step logs (prefixed with ``[late result]``) so the run is
      not checked again, and
    - records usable upload evidence and notes invalid receipt fields.
      Only an uncontradicted success with a usable key counts as an upload.

    The run stays TIMEOUT. Deployments that are still running, or that
    cannot be polled right now, are retried on the next call until the run
    is older than ``ECHOPORT_LATE_RESULT_WINDOW_SECONDS``.

    Returns the ids of runs that got a late archive recorded.
    """
    now = now or timezone.now()
    cutoff = now - timedelta(seconds=get_late_result_window_seconds())
    candidates = (
        BackupRun.objects.filter(
            status=BackupRunStatus.TIMEOUT,
            fastdeploy_deployment_id__isnull=False,
            storage_key="",
            logs="",
            started_at__gte=cutoff,
        )
        .select_related("target")
        .order_by("started_at")
    )

    recorded: list[int] = []
    for run in candidates:
        try:
            if _reconcile_timed_out_run(run):
                recorded.append(run.pk)
        except Exception:
            logger.exception(f"Could not check backup run {run.pk} for a late result")
    return recorded


def _reconcile_timed_out_run(run: BackupRun) -> bool:
    """Collect one timed-out run's late outcome. Returns True if an archive was recorded."""
    target = run.target
    deployment_id = run.fastdeploy_deployment_id
    assert deployment_id is not None

    fd_config = get_fastdeploy_config(
        target.fastdeploy_endpoint_key,
        target.fastdeploy_service,
        token_override=target.service_token,
    )
    with FastDeployClient(
        base_url=fd_config.get("base_url"),
        service_token=fd_config.get("token"),
    ) as client:
        try:
            status = client.get_deployment_status(deployment_id)
        except DeploymentNotFoundError:
            # Nothing left to collect; stop checking this run.
            _store_late_outcome(
                run,
                {"logs": f"{LATE_RESULT_LOG_HEADER} deployment {deployment_id} no longer exists"},
            )
            return False
        if not status.is_finished:
            return False
        # Any reported upload counts, even if a later step (e.g. cleanup)
        # failed: the archive exists either way and must not stay orphaned.
        result = client.parse_echoport_result(status.steps)

    logs = f"{LATE_RESULT_LOG_HEADER} deployment {deployment_id} finished after the run timed out"
    step_logs = _collect_step_logs(status.steps)
    if step_logs:
        logs = f"{logs}\n{step_logs}"
    values: dict = {"logs": logs}

    archived = False
    if result and result.raw.get("success") is not False:
        evidence, errors = _upload_evidence(run.storage_bucket, result)
        values.update(evidence)
        message = run.error_message
        key = evidence.get("storage_key")
        if key and result.success is True and result.error in (None, ""):
            archived = True
            message += (
                f" Deployment {deployment_id} finished later and uploaded "
                f"{key}; the archive is recorded on this run."
            )
        elif key:
            message += f" Deployment {deployment_id} reported key {key} without confirming upload."
        if errors:
            message += " Invalid ECHOPORT_RESULT: " + "; ".join(errors)
        else:
            values["runner_capabilities"] = result.capabilities
        values["error_message"] = message.strip()
    stored = _store_late_outcome(run, values)
    if stored and archived:
        logger.warning(
            f"Backup run {run.pk} for target '{target.name}' timed out, but deployment "
            f"{deployment_id} later uploaded {values['storage_key']}; recorded it on the run"
        )
    return stored and archived


def _store_late_outcome(run: BackupRun, values: dict) -> bool:
    """Write ``values`` only while the run is still an unreconciled TIMEOUT run."""
    return bool(
        BackupRun.objects.filter(
            pk=run.pk,
            status=BackupRunStatus.TIMEOUT,
            storage_key="",
            logs="",
        ).update(**values)
    )


def reap_stale_runs(target: BackupTarget | None = None, now=None, exclude_ids=()) -> list[int]:
    """
    Mark backup runs left PENDING/RUNNING by a killed process as TIMEOUT.

    See ``backups.run_reaper`` for the staleness rule. Returns reaped run ids.
    """
    return reap_stale(
        BackupRun,
        ACTIVE_BACKUP_STATUSES,
        BackupRunStatus.TIMEOUT,
        "backup",
        target=target,
        now=now,
        exclude_ids=exclude_ids,
    )
