"""
Tests for scheduled backup functionality.
"""

from datetime import datetime, timedelta, timezone as dt_timezone
from unittest.mock import MagicMock, patch

import pytest
from django.utils import timezone

from backups.backup_engine import BackupError
from backups.fastdeploy_client import DeploymentStartError
from backups.management.commands.run_scheduled_backups import Command
from backups.models import BackupRun, BackupRunStatus, BackupStatus, BackupTarget, BackupTrigger
from backups.templatetags.backup_tags import next_scheduled_run
from tests.conftest import finished_status, result_step


@pytest.fixture
def scheduled_target(db):
    """Create a test backup target with a schedule."""
    return BackupTarget.objects.create(
        name="scheduled-test",
        description="Test target with schedule",
        fastdeploy_service="echoport-backup",
        service_name="scheduled-test.service",
        db_path="/tmp/test.db",
        schedule="0 2 * * *",  # Daily at 2am
        status=BackupStatus.ACTIVE,
    )


@pytest.fixture
def unscheduled_target(db):
    """Create a test backup target without a schedule."""
    return BackupTarget.objects.create(
        name="unscheduled-test",
        description="Test target without schedule",
        fastdeploy_service="echoport-backup",
        service_name="unscheduled-test.service",
        db_path="/tmp/test.db",
        schedule="",
        status=BackupStatus.ACTIVE,
    )


@pytest.fixture
def paused_target(db):
    """Create a paused backup target with a schedule."""
    return BackupTarget.objects.create(
        name="paused-test",
        description="Paused target",
        fastdeploy_service="echoport-backup",
        service_name="paused-test.service",
        db_path="/tmp/test.db",
        schedule="0 2 * * *",
        status=BackupStatus.PAUSED,
    )


@pytest.fixture
def invalid_schedule_target(db):
    """Create a target with an invalid cron schedule.

    Since model validation now rejects invalid schedules at save(),
    we create with a valid schedule then use update() to bypass validation.
    This simulates invalid data that might exist from before validation was added.
    """
    target = BackupTarget.objects.create(
        name="invalid-schedule-test",
        description="Target with invalid schedule",
        fastdeploy_service="echoport-backup",
        service_name="invalid-schedule-test.service",
        db_path="/tmp/test.db",
        schedule="0 2 * * *",  # Valid schedule for initial creation
        status=BackupStatus.ACTIVE,
    )
    # Bypass model validation to set invalid schedule
    BackupTarget.objects.filter(pk=target.pk).update(schedule="not a valid cron expression")
    target.refresh_from_db()
    return target


class TestIsDueForBackup:
    """Tests for the _is_due_for_backup logic."""

    def test_is_due_no_previous_run(self, scheduled_target):
        """Target with no previous scheduled run should be due."""
        command = Command()
        now = timezone.now()

        assert command._is_due_for_backup(scheduled_target, now) is True

    def test_is_due_after_scheduled_time(self, scheduled_target):
        """Target is due if last run was before the scheduled time."""
        # Create a run from 2 days ago
        old_run = BackupRun.objects.create(
            target=scheduled_target,
            status=BackupRunStatus.SUCCESS,
            trigger=BackupTrigger.SCHEDULED,
            triggered_by="scheduler",
        )
        old_run.started_at = timezone.now() - timedelta(days=2)
        old_run.save()

        command = Command()
        now = timezone.now()

        # The last scheduled time (2am today or yesterday) is after the old run
        assert command._is_due_for_backup(scheduled_target, now) is True

    def test_not_due_before_scheduled_time(self, scheduled_target):
        """Target is not due if last run was after the most recent scheduled time."""
        # A run at noon, long after the 02:00 cron time. With the real clock the
        # test failed whenever 02:00 fell between the run and the check.
        started = datetime(2026, 12, 21, 12, 0, tzinfo=dt_timezone.utc)
        recent_run = BackupRun.objects.create(
            target=scheduled_target,
            status=BackupRunStatus.SUCCESS,
            trigger=BackupTrigger.SCHEDULED,
            triggered_by="scheduler",
        )
        recent_run.started_at = started
        recent_run.save()

        command = Command()
        # Check at a time shortly after the run
        check_time = started + timedelta(minutes=5)

        # The run is more recent than the last scheduled 2am, so not due
        assert command._is_due_for_backup(scheduled_target, check_time) is False

    def test_not_due_empty_schedule(self, unscheduled_target):
        """Target without schedule should never be due."""
        command = Command()
        now = timezone.now()

        assert command._is_due_for_backup(unscheduled_target, now) is False

    def test_manual_runs_do_not_affect_schedule(self, scheduled_target):
        """Manual runs should not count as scheduled runs."""
        # Create a recent manual run
        manual_run = BackupRun.objects.create(
            target=scheduled_target,
            status=BackupRunStatus.SUCCESS,
            trigger=BackupTrigger.MANUAL,  # Manual, not scheduled
            triggered_by="user",
        )
        manual_run.started_at = timezone.now() - timedelta(minutes=30)
        manual_run.save()

        command = Command()
        now = timezone.now()

        # Should still be due because there are no scheduled runs
        assert command._is_due_for_backup(scheduled_target, now) is True

    def test_invalid_cron_returns_false(self, invalid_schedule_target):
        """Invalid cron expressions should return False, not raise."""
        command = Command()
        command.stderr = MagicMock()  # Suppress output
        now = timezone.now()

        # Should not raise, should return False
        assert command._is_due_for_backup(invalid_schedule_target, now) is False


class TestRefusedStart:
    """A run FastDeploy never accepted does not use up its cron time."""

    # The schedule is daily at 02:00.
    CYCLE = datetime(2026, 12, 21, 2, 0, tzinfo=dt_timezone.utc)

    def attempt(self, target, minutes, **fields):
        return BackupRun.objects.create(
            target=target,
            trigger=BackupTrigger.SCHEDULED,
            started_at=self.CYCLE + timedelta(minutes=minutes),
            **{"status": BackupRunStatus.FAILED, "error_message": "HTTP 409", **fields},
        )

    def due(self, target, minutes):
        return Command()._is_due_for_backup(target, self.CYCLE + timedelta(minutes=minutes))

    def test_is_retried_for_an_hour_after_the_first_attempt(self, scheduled_target):
        self.attempt(scheduled_target, -1440, status=BackupRunStatus.SUCCESS)
        self.attempt(scheduled_target, 10)
        self.attempt(scheduled_target, 60)

        assert self.due(scheduled_target, 65) is True
        assert self.due(scheduled_target, 70) is False
        assert self.due(scheduled_target, 1441) is True  # the next day

    @pytest.mark.parametrize("fields", [
        {"fastdeploy_deployment_id": 7},
        {"status": BackupRunStatus.SUCCESS},
        {"status": BackupRunStatus.TIMEOUT},
    ])
    def test_other_outcomes_use_up_the_cron_time(self, scheduled_target, fields):
        self.attempt(scheduled_target, 1)
        self.attempt(scheduled_target, 6, **fields)

        assert self.due(scheduled_target, 11) is False

    def test_busy_runner_is_retried_on_the_next_pass(self, scheduled_target, fake_fastdeploy):
        fake_fastdeploy.start_error = DeploymentStartError("HTTP 409: still running")
        with pytest.raises(SystemExit):
            Command().handle(dry_run=False)
        fake_fastdeploy.start_error = None
        fake_fastdeploy.statuses = [finished_status([result_step({
            "success": True, "key": "scheduled-test/x.tar.gz", "checksum_sha256": "a" * 64,
        })])]
        with pytest.raises(SystemExit):
            Command().handle(dry_run=False)

        assert [run.status for run in BackupRun.objects.order_by("pk")] == ["failed", "success"]


class TestTargetChangesDuringPass:
    """A pass takes minutes: each target counts as it is when its turn comes."""

    def test_later_targets_are_read_again(self, scheduled_target, fake_fastdeploy):
        def later(name):
            return BackupTarget.objects.create(
                name=name,
                fastdeploy_service="echoport-backup",
                service_name=f"{name}.service",
                db_path=f"/tmp/{name}.db",
                schedule="0 2 * * *",
            )

        moved, paused, deleted = later("t-moved"), later("t-paused"), later("t-removed")
        unscheduled = later("t-unscheduled")
        poll = fake_fastdeploy.get_deployment_status

        def change_targets_during_first_backup(deployment_id):
            if len(fake_fastdeploy.started) == 1:
                BackupTarget.objects.filter(pk=moved.pk).update(db_path="/tmp/new.db")
                BackupTarget.objects.filter(pk=paused.pk).update(status=BackupStatus.PAUSED)
                BackupTarget.objects.filter(pk=unscheduled.pk).update(schedule="")
                BackupTarget.objects.filter(pk=deleted.pk).delete()
            return poll(deployment_id)

        fake_fastdeploy.get_deployment_status = change_targets_during_first_backup
        fake_fastdeploy.statuses = [finished_status([result_step({
            "success": True, "key": "x/1.tar.gz", "checksum_sha256": "a" * 64,
        })])]

        with pytest.raises(SystemExit) as exit_info:
            Command().handle(dry_run=False)

        assert exit_info.value.code == 0
        assert [
            (context["ECHOPORT_TARGET"], context["ECHOPORT_DB_PATH"])
            for _, context in fake_fastdeploy.started
        ] == [("scheduled-test", "/tmp/test.db"), ("t-moved", "/tmp/new.db")]


class TestGetLastScheduledRun:
    """Tests for the get_last_scheduled_run model method."""

    def test_returns_none_when_no_scheduled_runs(self, scheduled_target):
        """Should return None if there are no scheduled runs."""
        assert scheduled_target.get_last_scheduled_run() is None

    def test_returns_latest_scheduled_run(self, scheduled_target):
        """Should return the most recent scheduled run."""
        # Create multiple runs
        old_run = BackupRun.objects.create(
            target=scheduled_target,
            status=BackupRunStatus.SUCCESS,
            trigger=BackupTrigger.SCHEDULED,
        )
        old_run.started_at = timezone.now() - timedelta(days=2)
        old_run.save()

        new_run = BackupRun.objects.create(
            target=scheduled_target,
            status=BackupRunStatus.SUCCESS,
            trigger=BackupTrigger.SCHEDULED,
        )
        new_run.started_at = timezone.now() - timedelta(hours=1)
        new_run.save()

        # Also create a manual run that should be ignored
        BackupRun.objects.create(
            target=scheduled_target,
            status=BackupRunStatus.SUCCESS,
            trigger=BackupTrigger.MANUAL,
        )

        last_scheduled = scheduled_target.get_last_scheduled_run()
        assert last_scheduled == new_run

    def test_includes_failed_runs(self, scheduled_target):
        """Should include failed scheduled runs in consideration."""
        failed_run = BackupRun.objects.create(
            target=scheduled_target,
            status=BackupRunStatus.FAILED,
            trigger=BackupTrigger.SCHEDULED,
            error_message="Test failure",
        )

        last_scheduled = scheduled_target.get_last_scheduled_run()
        assert last_scheduled == failed_run


class TestNextScheduledRun:
    """Tests for the next_scheduled_run template tag."""

    def test_returns_next_time(self, scheduled_target):
        """Should return the next scheduled time."""
        result = next_scheduled_run(scheduled_target)

        assert result is not None
        # The next run should be in the future
        assert result > timezone.now()

    def test_returns_none_for_no_schedule(self, unscheduled_target):
        """Should return None for targets without a schedule."""
        result = next_scheduled_run(unscheduled_target)
        assert result is None

    def test_returns_none_for_invalid_schedule(self, invalid_schedule_target):
        """Should return None for invalid cron expressions."""
        result = next_scheduled_run(invalid_schedule_target)
        assert result is None


@pytest.mark.django_db
class TestRunScheduledBackupsCommand:
    """Integration tests for the management command."""

    def test_command_skips_inactive_targets(self, paused_target, capsys):
        """Paused/disabled targets should be skipped."""
        command = Command()
        with pytest.raises(SystemExit) as exc_info:
            command.handle(dry_run=True)
        assert exc_info.value.code == 0

        captured = capsys.readouterr()
        assert "paused-test" not in captured.out

    def test_command_skips_targets_without_schedule(self, unscheduled_target, capsys):
        """Targets without schedule should be skipped."""
        command = Command()
        with pytest.raises(SystemExit) as exc_info:
            command.handle(dry_run=True)
        assert exc_info.value.code == 0

        captured = capsys.readouterr()
        assert "unscheduled-test" not in captured.out

    def test_dry_run_does_not_trigger_backups(self, scheduled_target, capsys):
        """Dry run should show what would run but not actually trigger."""
        command = Command()
        with pytest.raises(SystemExit) as exc_info:
            command.handle(dry_run=True)
        assert exc_info.value.code == 0

        captured = capsys.readouterr()
        assert "DRY RUN" in captured.out
        assert "Would trigger backup" in captured.out
        assert scheduled_target.name in captured.out

        # No backup should have been created
        assert BackupRun.objects.filter(target=scheduled_target).count() == 0

    @patch("backups.management.commands.run_scheduled_backups.start_backup")
    def test_command_triggers_due_backups(self, mock_start_backup, scheduled_target, capsys):
        """Command should trigger backups for due targets."""
        # Mock successful backup
        mock_run = BackupRun(
            target=scheduled_target,
            status=BackupRunStatus.SUCCESS,
            trigger=BackupTrigger.SCHEDULED,
            storage_key="test/backup.tar.gz",
            size_bytes=12345,
        )
        mock_start_backup.return_value = mock_run

        command = Command()
        with pytest.raises(SystemExit) as exc_info:
            command.handle(dry_run=False)
        assert exc_info.value.code == 0

        # Verify backup was triggered
        mock_start_backup.assert_called_once()
        call_kwargs = mock_start_backup.call_args
        assert call_kwargs[0][0] == scheduled_target
        assert call_kwargs[1]["trigger"] == BackupTrigger.SCHEDULED
        assert call_kwargs[1]["triggered_by"] == "scheduler"

    @patch("backups.management.commands.run_scheduled_backups.start_backup")
    @patch("backups.management.commands.run_scheduled_backups.get_active_run")
    def test_command_skips_active_backup(
        self, mock_get_active_run, mock_start_backup, scheduled_target, capsys
    ):
        """Command should skip targets with active backups."""
        mock_get_active_run.return_value = BackupRun(
            target=scheduled_target,
            status=BackupRunStatus.RUNNING,
        )

        command = Command()
        with pytest.raises(SystemExit) as exc_info:
            command.handle(dry_run=False)
        assert exc_info.value.code == 0

        # Backup should not have been started
        mock_start_backup.assert_not_called()

        captured = capsys.readouterr()
        assert "backup already in progress" in captured.out

    @patch("backups.management.commands.run_scheduled_backups.start_backup")
    def test_command_exits_nonzero_on_backup_failure(
        self, mock_start_backup, scheduled_target, capsys
    ):
        """Command should exit with code 1 when backups fail."""
        # Mock failed backup
        mock_run = BackupRun(
            target=scheduled_target,
            status=BackupRunStatus.FAILED,
            trigger=BackupTrigger.SCHEDULED,
            error_message="Backup failed for testing",
        )
        mock_start_backup.return_value = mock_run

        command = Command()
        with pytest.raises(SystemExit) as exc_info:
            command.handle(dry_run=False)
        assert exc_info.value.code == 1

        captured = capsys.readouterr()
        assert "Failed" in captured.err
        assert "errors" in captured.err

    @patch("backups.management.commands.run_scheduled_backups.start_backup")
    def test_command_exits_nonzero_on_backup_error(
        self, mock_start_backup, scheduled_target, capsys
    ):
        """Command should exit with code 1 when BackupError is raised."""
        mock_start_backup.side_effect = BackupError("Test backup error")

        command = Command()
        with pytest.raises(SystemExit) as exc_info:
            command.handle(dry_run=False)
        assert exc_info.value.code == 1

        captured = capsys.readouterr()
        assert "Test backup error" in captured.err

    @patch("backups.management.commands.run_scheduled_backups.start_backup")
    def test_command_handles_success_without_size_bytes(
        self, mock_start_backup, scheduled_target, capsys
    ):
        """Successful backups with unknown size should not crash output formatting."""
        mock_run = BackupRun(
            target=scheduled_target,
            status=BackupRunStatus.SUCCESS,
            trigger=BackupTrigger.SCHEDULED,
            storage_key="test/backup.tar.gz",
            size_bytes=None,
        )
        mock_start_backup.return_value = mock_run

        command = Command()
        with pytest.raises(SystemExit) as exc_info:
            command.handle(dry_run=False)
        assert exc_info.value.code == 0

        captured = capsys.readouterr()
        assert "unknown" in captured.out

    def test_command_handles_invalid_schedule(self, invalid_schedule_target, capsys):
        """Command should skip targets with invalid schedules gracefully."""
        command = Command()
        with pytest.raises(SystemExit) as exc_info:
            command.handle(dry_run=False)
        # Should still complete successfully (no backups to run = no errors)
        assert exc_info.value.code == 0

        captured = capsys.readouterr()
        assert "invalid schedule" in captured.err
