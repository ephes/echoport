"""
Views for Echoport backup dashboard.
"""

import logging
import shlex
import threading
from datetime import datetime, timedelta
from functools import wraps

from croniter import CroniterBadCronError, CroniterBadDateError, croniter
from django.contrib.admin.views.decorators import staff_member_required
from django.conf import settings
from django.contrib.auth.decorators import login_required
from django.db import IntegrityError, close_old_connections, transaction
from django.db.models import Prefetch, Q
from django.http import HttpResponse, JsonResponse
from django.shortcuts import get_object_or_404, redirect, render
from django.utils import timezone

from django.contrib import messages

from .backup_engine import get_active_run, start_backup, _mark_run_failed
from .restore_engine import (
    get_active_restore,
    restore_blocked_reason,
    restore_source,
    restore_source_changes,
    reserve_restore,
    start_restore,
    _mark_run_failed as _mark_restore_failed,
)
from .run_reaper import reap_all_stale_runs
from .models import (
    BackupRun,
    BackupRunStatus,
    BackupStatus,
    BackupTarget,
    BackupTrigger,
    RestoreRun,
)

logger = logging.getLogger(__name__)

# Number of backup runs listed on the target page (repeated refused starts count once).
BACKUP_HISTORY_LIMIT = 50

# Number of restores listed on the target and backup run pages.
RESTORE_HISTORY_LIMIT = 20

# Run columns the overview and the health endpoint do not show. They read every
# run, and the logs are nearly all of the data.
UNLISTED_RUN_FIELDS = ("logs", "error_message", "source")


def htmx_login_required(view):
    """
    ``login_required`` for views that htmx requests.

    htmx would follow the redirect and put the login page into the element it
    updates, so an ended session reloads the whole page instead.
    """
    protected = login_required(view)

    @wraps(view)
    def wrapper(request, *args, **kwargs):
        if request.htmx and not request.user.is_authenticated:
            return HttpResponse(headers={"HX-Refresh": "true"})
        return protected(request, *args, **kwargs)

    return wrapper


def _nothing_started(request, view_name, object_id):
    """Answer a GET of a start URL, where a login that interrupted the click leads."""
    messages.warning(request, "Nothing was started. Please press the button again.")
    return redirect(view_name, object_id)


def _run_backup_in_thread(run_id: int) -> None:
    """
    Run backup in a background thread for an existing run record.

    Takes run_id instead of objects to avoid Django ORM issues
    with objects crossing thread boundaries.
    """
    try:
        # Get fresh DB connection for this thread
        close_old_connections()

        # Fetch run and target fresh in this thread
        # Medium: Handle DoesNotExist in case transaction wasn't committed
        try:
            run = BackupRun.objects.select_related("target").get(id=run_id)
        except BackupRun.DoesNotExist:
            logger.error(f"Backup run {run_id} not found - transaction may not have committed")
            return

        target = run.target

        # Run the backup, passing the existing run to avoid re-creation
        start_backup(target, existing_run=run)

    except Exception as e:
        logger.error(f"Background backup failed for run {run_id}: {e}")
    finally:
        # Always close connections when thread exits
        close_old_connections()


@login_required
def dashboard(request):
    """
    Main dashboard showing all backup targets with their status.
    """
    # Use Prefetch with ordered queryset to enable efficient in-memory filtering
    # This avoids N+1 queries that would occur when calling get_last_run() etc.
    targets = BackupTarget.objects.prefetch_related(
        Prefetch(
            "runs",
            queryset=BackupRun.objects.order_by("-started_at").defer(*UNLISTED_RUN_FIELDS),
        )
    ).all()

    # Enrich targets with computed data using prefetched runs
    for target in targets:
        runs = list(target.runs.all())  # Uses prefetched data, no new query
        target.last_run = runs[0] if runs else None
        target.last_success = next(
            (
                r
                for r in runs
                if r.status == BackupRunStatus.SUCCESS and r.deletion_pending_at is None
            ),
            None,
        )
        target.active_run = next(
            (r for r in runs if r.status in [BackupRunStatus.PENDING, BackupRunStatus.RUNNING]),
            None,
        )

    return render(request, "backups/dashboard.html", {"targets": targets})


@login_required
def target_detail(request, target_id):
    """
    Show details for a specific backup target including backup and restore history.
    """
    target = get_object_or_404(BackupTarget, id=target_id)
    runs = target.get_recent_runs(BACKUP_HISTORY_LIMIT)
    # Read-only history; the template only needs backup_run_id, so no join.
    restores = target.restore_runs.order_by("-started_at", "-id")[:RESTORE_HISTORY_LIMIT]

    context = {
        "target": target,
        "runs": runs,
        "restores": restores,
        "restore_history_limit": RESTORE_HISTORY_LIMIT,
        "active_run": get_active_run(target),
    }

    return render(request, "backups/target_detail.html", context)


@login_required
def run_detail(request, run_id):
    """
    Show details for a specific backup run.
    """
    run = get_object_or_404(BackupRun.objects.select_related("target"), id=run_id)
    return _render_run_detail(request, run)


def _render_run_detail(request, run, status=200):
    """Render the backup run page (also used to refuse a restore in place)."""
    target = run.target
    restores = run.restores.order_by("-started_at", "-id")[:RESTORE_HISTORY_LIMIT]

    context = {
        "run": run,
        "target": target,
        "restores": restores,
        "restore_history_limit": RESTORE_HISTORY_LIMIT,
        "active_backup": get_active_run(target),
        "active_restore": get_active_restore(target),
        "restore_blocked_reason": restore_blocked_reason(target),
        "restore_source": restore_source(run),
        "restore_source_changes": restore_source_changes(run),
    }

    return render(request, "backups/run_detail.html", context, status=status)


def _add_card_runs(target):
    """Read the runs for target_card.html."""
    target.last_run = target.get_last_run()
    target.last_success = target.get_last_successful_run()
    # The run may end between two queries. A last run shown as active counts as
    # the active one, or the card would show it running and stop polling.
    if target.last_run and target.last_run.is_active:
        target.active_run = target.last_run
    else:
        target.active_run = get_active_run(target)


@htmx_login_required
def trigger_backup(request, target_id):
    """
    Trigger a manual backup for the specified target; it runs in background.
    Returns immediately: the updated card for the dashboard (htmx), otherwise
    a redirect to the target page.

    To avoid UI race conditions, we create a PENDING run record synchronously
    before starting the background thread. This ensures the UI immediately
    shows the backup as running.
    """
    if request.method != "POST":
        return _nothing_started(request, "backups:target_detail", target_id)

    target = get_object_or_404(BackupTarget, id=target_id)
    triggered_by = request.user.username
    refusal = ""

    # Runs left active by a killed process would block this target forever.
    reap_all_stale_runs(target=target)

    # Check if target is active
    if target.status != BackupStatus.ACTIVE:
        logger.warning(f"Cannot backup inactive target '{target.name}' (status: {target.status})")
        # Still render the card, which will show the target's current state
    # Check if backup is already running
    elif get_active_run(target):
        logger.warning(f"Concurrent backup attempt blocked for target '{target.name}'")
    # Check if restore is running (don't create run that will fail precondition check)
    elif get_active_restore(target):
        logger.warning(f"Cannot backup while restore is running for target '{target.name}'")
        refusal = f"A restore of '{target.name}' is running."
    else:
        run = None
        try:
            # Create PENDING run synchronously so UI shows it immediately
            # This avoids the race condition where the background thread
            # hasn't created the run yet when we query for active_run
            run = BackupRun.objects.create(
                target=target,
                status=BackupRunStatus.PENDING,
                trigger=BackupTrigger.MANUAL,
                triggered_by=triggered_by,
                storage_bucket=target.storage_bucket,
            )
            logger.info(f"Created backup run {run.id} for target '{target.name}'")

            # Medium: Use transaction.on_commit to ensure the run is visible
            # to the background thread before it starts
            def start_thread():
                thread = threading.Thread(
                    target=_run_backup_in_thread,
                    args=(run.id,),
                    daemon=True,
                )
                thread.start()

            transaction.on_commit(start_thread)

        except IntegrityError:
            # Another request (a double click) started one since the check above.
            logger.warning(f"Concurrent backup attempt blocked for target '{target.name}'")
        except Exception as e:
            logger.error(f"Error triggering backup for '{target.name}': {e}")
            refusal = str(e)
            # If we created the run but thread failed, mark it as failed
            if run:
                _mark_run_failed(run, f"Failed to start backup thread: {e}")

    if refusal:
        messages.error(request, f"Backup not started. {refusal}")
        if request.htmx:
            # The card cannot show the reason; the reloaded page does.
            return HttpResponse(headers={"HX-Refresh": "true"})

    # Refresh target data for response
    _add_card_runs(target)

    # Check if this is an HTMX request
    if request.htmx:
        return render(
            request,
            "backups/partials/target_card.html",
            {"target": target},
        )

    return redirect("backups:target_detail", target_id=target.id)


@htmx_login_required
def backup_status(request, target_id):
    """
    HTMX endpoint to poll backup status.
    Returns the updated target card partial, which polls while a run is active.
    """
    target = get_object_or_404(BackupTarget, id=target_id)

    _add_card_runs(target)

    return render(request, "backups/partials/target_card.html", {"target": target})


@htmx_login_required
def run_status(request, run_id):
    """
    HTMX endpoint the target and run pages poll while a backup is active.
    Reloads the page once the backup has ended.
    """
    run = get_object_or_404(BackupRun.objects.only("status"), id=run_id)
    if run.is_active:
        return HttpResponse(status=204)
    return HttpResponse(headers={"HX-Refresh": "true"})


def _run_restore_in_thread(restore_id: int) -> None:
    """
    Run restore in a background thread for an existing restore record.

    Takes restore_id instead of objects to avoid Django ORM issues
    with objects crossing thread boundaries.
    """
    try:
        # Get fresh DB connection for this thread
        close_old_connections()

        # Medium: Handle DoesNotExist in case transaction wasn't committed
        try:
            restore_run = RestoreRun.objects.select_related("backup_run", "target").get(id=restore_id)
        except RestoreRun.DoesNotExist:
            logger.error(f"Restore run {restore_id} not found - transaction may not have committed")
            return

        backup_run = restore_run.backup_run

        # Run the restore, passing the existing run to avoid re-creation
        start_restore(backup_run, existing_run=restore_run)

    except Exception as e:
        logger.error(f"Background restore failed for run {restore_id}: {e}")
    finally:
        # Always close connections when thread exits
        close_old_connections()


@staff_member_required
def trigger_restore(request, run_id):
    """
    Trigger a restore from the specified backup run.
    Returns immediately; restore runs in background.

    Medium: Requires staff permission since restore is a destructive operation.

    To avoid UI race conditions, we create a PENDING restore record synchronously
    before starting the background thread.
    """
    if request.method != "POST":
        return _nothing_started(request, "backups:run_detail", run_id)

    backup_run = get_object_or_404(
        BackupRun.objects.select_related("target"),
        id=run_id,
        status=BackupRunStatus.SUCCESS,
    )
    target = backup_run.target
    triggered_by = request.user.username

    # Same rule as the restore command: paused and disabled targets cannot be
    # restored. 409: the request is valid but conflicts with the target's state.
    blocked_reason = restore_blocked_reason(target)
    if blocked_reason:
        logger.warning(f"Restore from backup {run_id} refused: {blocked_reason}")
        messages.error(request, f"Restore not started. {blocked_reason}")
        return _render_run_detail(request, backup_run, status=409)

    # Block UI self-restore for Echoport's own target — must use CLI command instead.
    # Self-restore stops the echoport service, which would kill this web process
    # and the in-flight restore thread. The target is recognized by normalized
    # name, FastDeploy service and systemd unit (see BackupTarget.is_self_target).
    if target.is_self_target:
        cli_command = f"manage.py restore {shlex.quote(target.name)} {run_id}"
        logger.warning(
            f"UI self-restore blocked for target '{target.name}' (backup {run_id}). "
            f"Use CLI: {cli_command}"
        )
        messages.warning(
            request,
            f"Self-restore cannot run from the UI. Use CLI: {cli_command}",
        )
        return redirect("backups:run_detail", run_id=run_id)

    # Runs left active by a killed process would block this target forever.
    reap_all_stale_runs(target=target)

    # Check preconditions before creating run (to avoid stuck PENDING runs)
    if not backup_run.checksum_sha256:
        logger.warning(f"Cannot restore from backup {run_id}: missing checksum")
        return redirect("backups:run_detail", run_id=run_id)

    if get_active_run(target):
        logger.warning(f"Cannot restore while backup is running for target '{target.name}'")
        return redirect("backups:run_detail", run_id=run_id)

    if get_active_restore(target):
        logger.warning(f"Concurrent restore attempt blocked for target '{target.name}'")
        return redirect("backups:run_detail", run_id=run_id)

    restore_run = None
    try:
        # Create PENDING restore run synchronously so UI shows it immediately
        restore_run = reserve_restore(backup_run.pk, triggered_by)
        logger.info(f"Created restore run {restore_run.id} from backup {backup_run.id}")

        # Medium: Use transaction.on_commit to ensure the run is visible
        # to the background thread before it starts
        def start_thread():
            thread = threading.Thread(
                target=_run_restore_in_thread,
                args=(restore_run.id,),
                daemon=True,
            )
            thread.start()

        transaction.on_commit(start_thread)

        # Redirect to restore detail page
        return redirect("backups:restore_detail", restore_id=restore_run.id)

    except Exception as e:
        logger.error(f"Error triggering restore from backup {run_id}: {e}")
        messages.error(request, f"Restore not started. {e}")
        # If we created the run but thread failed, mark it as failed
        if restore_run:
            _mark_restore_failed(restore_run, f"Failed to start restore thread: {e}")

        return redirect("backups:run_detail", run_id=run_id)


@login_required
def restore_detail(request, restore_id):
    """
    Show details for a specific restore run.
    """
    restore_run = get_object_or_404(
        RestoreRun.objects.select_related("backup_run", "target"),
        id=restore_id,
    )

    context = {
        "restore": restore_run,
        "backup_run": restore_run.backup_run,
        "target": restore_run.target,
    }

    return render(request, "backups/restore_detail.html", context)


@htmx_login_required
def restore_status(request, restore_id):
    """
    HTMX endpoint to poll restore status.
    Returns the updated restore status partial.
    """
    restore_run = get_object_or_404(
        RestoreRun.objects.select_related("backup_run", "target"),
        id=restore_id,
    )

    response = render(
        request,
        "backups/partials/restore_status.html",
        {"restore": restore_run},
    )
    if not restore_run.is_active:
        # Error, logs, result and any cleanup warning are outside this partial.
        response["HX-Refresh"] = "true"
    return response


def _health_overdue_grace_minutes() -> int:
    """Grace window after a cron time before a missing run counts as overdue."""
    try:
        minutes = int(getattr(settings, "ECHOPORT_HEALTH_OVERDUE_GRACE_MINUTES", 60))
    except (TypeError, ValueError):
        minutes = 60
    return max(0, minutes)


def _run_in_progress_for_cycle(
    active_run: BackupRun | None,
    target: BackupTarget,
    prev_scheduled: datetime,
    now: datetime,
    grace: timedelta,
) -> bool:
    """
    Whether a pending/running run is covering the current scheduled cycle.

    Only a run that started at or after the previous cron time counts, and only
    for a bounded time (the target's run timeout plus the grace window) so a
    stuck run row cannot hide a real miss indefinitely.
    """
    if active_run is None or active_run.started_at < prev_scheduled:
        return False
    limit = timedelta(seconds=target.timeout_seconds) + grace
    return now < active_run.started_at + limit


def health_status(request):
    """
    Public JSON endpoint for monitoring systems (e.g., NyxMon).

    Returns overall health status and per-target backup status.
    No authentication required so external monitoring can poll it.

    Security: Does not expose error messages (may contain paths/tokens).
    """
    now = timezone.now()
    overdue_grace = timedelta(minutes=_health_overdue_grace_minutes())
    # Prefetch runs newest-first so per-target lookups below are in-memory
    # (same pattern as the dashboard) instead of several queries per target.
    targets = BackupTarget.objects.filter(
        Q(status=BackupStatus.ACTIVE)
        | Q(
            status__in=BackupStatus.schedule_contract_observed_values(),
            schedule_required=True,
        )
    ).prefetch_related(
        Prefetch(
            "runs",
            queryset=BackupRun.objects.order_by("-started_at").defer(*UNLISTED_RUN_FIELDS),
        )
    )

    target_statuses = []
    recent_failures = []
    any_overdue = False
    any_failures = False
    any_invalid_schedule = False
    any_invalid_required_schedule = False
    any_missing_required_schedule = False
    any_required_lifecycle_violation = False
    any_required_last_failure = False

    for target in targets:
        runs = list(target.runs.all())  # Prefetched, newest first
        last_run = runs[0] if runs else None
        last_success = next(
            (
                r
                for r in runs
                if r.status == BackupRunStatus.SUCCESS and r.deletion_pending_at is None
            ),
            None,
        )
        active_run = next(
            (
                r
                for r in runs
                if r.status in (BackupRunStatus.PENDING, BackupRunStatus.RUNNING)
            ),
            None,
        )

        # Calculate next scheduled time and overdue status
        next_scheduled = None
        overdue = False
        overdue_hours = None
        grace_until = None
        invalid_schedule = False
        inactive_required = (
            target.status != BackupStatus.ACTIVE and target.schedule_required
        )
        missing_required_schedule = (
            target.schedule_required
            and not target.schedule
            and not inactive_required
        )

        if inactive_required:
            any_required_lifecycle_violation = True
        if missing_required_schedule:
            any_missing_required_schedule = True
        if not inactive_required and target.schedule:
            try:
                cron = croniter(target.schedule, now)
                next_scheduled_dt = cron.get_next(datetime)
                # Ensure timezone-aware for consistent ISO output
                if timezone.is_naive(next_scheduled_dt):
                    next_scheduled_dt = timezone.make_aware(next_scheduled_dt)
                next_scheduled = next_scheduled_dt

                # Check if overdue: last success should be after the previous scheduled time
                prev_scheduled = croniter(target.schedule, now).get_prev(datetime)
                # Ensure timezone-aware for comparison
                if timezone.is_naive(prev_scheduled):
                    prev_scheduled = timezone.make_aware(prev_scheduled)

                # The latest scheduled run is satisfied by a success that
                # started at or after the previous cron time. Otherwise the
                # deadline is the first cron time after the last success plus
                # the grace window; the scheduler runs due targets one after
                # another, so a run may legitimately start (or finish) well
                # after the cron minute. Anchoring on the first missed cycle
                # (not the latest one) keeps grace from being renewed at every
                # cron tick for frequent schedules. A target that never
                # succeeded stays overdue, as before.
                if last_success is None:
                    overdue = True
                    any_overdue = True
                elif last_success.started_at < prev_scheduled:
                    first_missed = croniter(
                        target.schedule, last_success.started_at
                    ).get_next(datetime)
                    if timezone.is_naive(first_missed):
                        first_missed = timezone.make_aware(first_missed)
                    deadline = first_missed + overdue_grace
                    # An in-progress run covers only the current cycle; if an
                    # earlier cycle was already missed it does not help.
                    in_progress = (
                        first_missed >= prev_scheduled
                        and _run_in_progress_for_cycle(
                            active_run, target, prev_scheduled, now, overdue_grace
                        )
                    )
                    if now < deadline:
                        grace_until = deadline
                    elif not in_progress:
                        overdue = True
                        any_overdue = True
                        overdue_hours = round(
                            (now - deadline).total_seconds() / 3600, 1
                        )
            except (KeyError, ValueError, CroniterBadCronError, CroniterBadDateError):
                # Invalid cron expression - surface this to operators
                invalid_schedule = True
                any_invalid_schedule = True
                if target.schedule_required:
                    any_invalid_required_schedule = True

        # Determine target status (order matters: contract > overdue > invalid > failure > ok)
        if inactive_required:
            status = (
                "paused_required"
                if target.status == BackupStatus.PAUSED
                else "inactive_required"
            )
        elif missing_required_schedule:
            status = "missing_schedule"
        elif overdue:
            status = "overdue"
        elif invalid_schedule:
            status = "invalid_schedule"
        elif last_run and last_run.status in [BackupRunStatus.FAILED, BackupRunStatus.TIMEOUT]:
            status = "last_failed"
            any_failures = True
            if target.schedule_required:
                any_required_last_failure = True
        else:
            status = "ok"

        target_info = {
            "name": target.name,
            "status": status,
            "target_status": target.status,
            "last_successful_backup": (
                last_success.started_at.isoformat() if last_success else None
            ),
            "next_scheduled": next_scheduled.isoformat() if next_scheduled else None,
            "overdue": overdue,
            "active_run": active_run is not None,
            "grace_until": grace_until.isoformat() if grace_until else None,
            "schedule": target.schedule,
            "schedule_required": target.schedule_required,
        }
        if overdue_hours is not None:
            target_info["overdue_hours"] = overdue_hours

        target_statuses.append(target_info)

        # Collect recent failures (last 7 days)
        # Security: Only expose status and timestamp, not error messages
        if inactive_required:
            failed_runs = []
        else:
            failure_cutoff = now - timedelta(days=7)
            failed_runs = [
                r
                for r in runs
                if r.status in (BackupRunStatus.FAILED, BackupRunStatus.TIMEOUT)
                and r.started_at >= failure_cutoff
            ][:5]

        for run in failed_runs:
            any_failures = True
            recent_failures.append({
                "target": target.name,
                "timestamp": run.started_at.isoformat(),
                "status": run.status,
            })

    # Determine overall status
    # unhealthy = required target contract/failure or overdue backups (data at risk)
    # degraded = recent failures or invalid schedules (needs attention)
    # healthy = all good
    if (
        any_missing_required_schedule
        or any_required_lifecycle_violation
        or any_invalid_required_schedule
        or any_required_last_failure
        or any_overdue
    ):
        overall_status = "unhealthy"
    elif any_failures or any_invalid_schedule:
        overall_status = "degraded"
    else:
        overall_status = "healthy"

    # Sort failures by timestamp (newest first)
    recent_failures.sort(key=lambda x: x["timestamp"], reverse=True)

    # Convenience map for monitoring systems that need stable, name-based lookup
    # without relying on array order in "targets".
    targets_by_name = {
        target_info["name"]: target_info
        for target_info in target_statuses
    }

    return JsonResponse({
        "status": overall_status,
        "checked_at": now.isoformat(),
        "targets": target_statuses,
        "targets_by_name": targets_by_name,
        "recent_failures": recent_failures[:10],  # Limit to 10 most recent
    })
