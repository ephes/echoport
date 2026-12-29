"""
Restores into a scratch destination (``--destination scratch``).

- the gates: the target flag and a newest successful backup whose runner
  reported the ``restore-scratch`` capability;
- the context: action ``restore-scratch``, the live database path in its own
  variable, the live fields a runner without the action would read poisoned;
- the result: success only with a confirmed, verified (and accounted for) scratch copy;
- the CLI options, and capabilities stored from backup results.
"""

from datetime import timedelta
from unittest.mock import patch

import pytest
from django.core.management import call_command
from django.core.management.base import CommandError
from django.utils import timezone

from backups.backup_engine import start_backup
from backups.fastdeploy_client import FastDeployClient
from backups.models import (
    BackupRun,
    BackupRunStatus,
    BackupTarget,
    RestoreDestination,
    RestoreRun,
    RestoreRunStatus,
)
from backups.restore_engine import (
    SCRATCH_POISON_DB_PATH,
    SCRATCH_POISON_SERVICE,
    RestoreError,
    scratch_restore_blocked_reason,
    start_restore,
)
from tests.conftest import finished_status, result_step

CHECKSUM = "b" * 64
SCRATCH_DIR = "/home/marina/site/.restore-scratch-20261111T120000Z"
VERIFIED = {"ok": True, "archive_sha256": CHECKSUM, "db_sha256": "c" * 64, "integrity": "ok", "tables": 65,
            "entries": 12, "inventory_sha256": "d" * 64, "differences": []}


@pytest.fixture
def target(db):
    return BackupTarget.objects.create(
        name="marina-staging",
        fastdeploy_service="marina-staging-backup",
        service_name="marina.service",
        db_path="/home/marina/site/db.sqlite3",
        backup_files=["/home/marina/site/media"],
        restore_owner="marina:marina",
        timeout_seconds=3,
        status="active",
        scratch_restore_enabled=True,
    )


def make_backup(target, capabilities=("restore-scratch",), status=BackupRunStatus.SUCCESS, age_minutes=0):
    run = BackupRun.objects.create(
        target=target,
        status=status,
        storage_bucket="backups",
        storage_key=f"marina-staging/run-{BackupRun.objects.count()}.tar.gz",
        checksum_sha256=CHECKSUM,
        size_bytes=100,
        file_count=2,
        runner_capabilities=list(capabilities),
    )
    BackupRun.objects.filter(pk=run.pk).update(started_at=timezone.now() - timedelta(minutes=age_minutes))
    run.refresh_from_db()
    return run


def scratch_result(**overrides):
    payload = {
        "success": True, "destination": "scratch", "scratch_path": "<run>", "kept": False, "cleaned": True,
        "file_count": 2, "verification": VERIFIED,
    }
    payload.update(overrides)
    return [result_step(payload)]


def answer_scratch(fake, **overrides):
    """The deployment finishes with a scratch result; scratch_path "<run>" is
    the scratch dir of the restore run being polled."""

    def status(deployment_id):
        fake.polled.append(deployment_id)
        run = RestoreRun.objects.latest("pk")
        path = overrides.get("scratch_path", "<run>")
        path = path.replace("<run>", f"{SCRATCH_DIR}-{run.pk}").replace("<id>", str(run.pk))
        return finished_status(scratch_result(**{**overrides, "scratch_path": path}))

    fake.get_deployment_status = status


@pytest.mark.django_db
class TestGates:
    def test_ready_target(self, target):
        make_backup(target)
        assert scratch_restore_blocked_reason(target) is None

    def test_flag_off(self, target):
        make_backup(target)
        target.scratch_restore_enabled = False
        assert "not enabled" in scratch_restore_blocked_reason(target)

    def test_no_successful_backup(self, target):
        make_backup(target, status=BackupRunStatus.FAILED)
        assert "no successful backup" in scratch_restore_blocked_reason(target)

    def test_newest_backup_decides(self, target):
        make_backup(target, age_minutes=60)
        newest = make_backup(target, capabilities=(), age_minutes=1)
        reason = scratch_restore_blocked_reason(target)
        assert f"run {newest.pk}" in reason and "restore-scratch" in reason
        # An older failed run does not matter, a newer failed one neither.
        make_backup(target, capabilities=(), status=BackupRunStatus.FAILED)
        make_backup(target, age_minutes=0)
        assert scratch_restore_blocked_reason(target) is None

    def test_start_restore_refuses_and_starts_nothing(self, target, fake_fastdeploy):
        backup = make_backup(target, capabilities=())
        with pytest.raises(RestoreError, match="without the restore-scratch capability"):
            start_restore(backup, destination=RestoreDestination.SCRATCH)
        assert fake_fastdeploy.started == []
        assert RestoreRun.objects.count() == 0

    def test_keep_scratch_only_with_scratch(self, target, fake_fastdeploy):
        backup = make_backup(target)
        with pytest.raises(RestoreError, match="only for scratch"):
            start_restore(backup, keep_scratch=True)
        assert fake_fastdeploy.started == []

    def test_existing_run_must_have_the_same_destination(self, target, fake_fastdeploy):
        backup = make_backup(target)
        pending = RestoreRun.objects.create(backup_run=backup, target=target, status=RestoreRunStatus.PENDING)
        with pytest.raises(RestoreError, match="is a live restore"):
            start_restore(backup, existing_run=pending, destination=RestoreDestination.SCRATCH)
        assert fake_fastdeploy.started == []


@pytest.mark.django_db
class TestScratchRestore:
    def test_context_and_success(self, target, fake_fastdeploy):
        backup = make_backup(target)
        answer_scratch(fake_fastdeploy)

        run = start_restore(backup, triggered_by="drill", destination=RestoreDestination.SCRATCH)

        run.refresh_from_db()
        assert run.status == RestoreRunStatus.SUCCESS, run.error_message
        assert (run.destination, run.keep_scratch, run.scratch_path) == ("scratch", False, f"{SCRATCH_DIR}-{run.pk}")
        assert run.verification == {**VERIFIED, "kept": False, "cleaned": True, "location_checked": True}
        assert run.files_restored == 2
        service, context = fake_fastdeploy.started[0]
        assert service == "marina-staging-backup"
        assert context == {
            "ECHOPORT_ACTION": "restore-scratch",
            "ECHOPORT_TARGET": "marina-staging",
            "ECHOPORT_RESTORE_ID": str(run.id),
            "ECHOPORT_RESTORE_DESTINATION": "scratch",
            "ECHOPORT_RESTORE_KEEP_SCRATCH": "0",
            "ECHOPORT_RESTORE_SCRATCH_DB_PATH": "/home/marina/site/db.sqlite3",
            "ECHOPORT_DB_PATH": SCRATCH_POISON_DB_PATH,
            "ECHOPORT_SERVICE_NAME": SCRATCH_POISON_SERVICE,
            "ECHOPORT_BACKUP_FILES": "",
            "ECHOPORT_BUCKET": "backups",
            "ECHOPORT_KEY": backup.storage_key,
            "ECHOPORT_CHECKSUM": CHECKSUM,
            "ECHOPORT_RESTORE_OWNER": "marina:marina",
        }

    def test_service_owned_target_with_empty_db_path(self, target, fake_fastdeploy):
        # As villakunterbunt-staging's registration writes it.
        BackupTarget.objects.filter(pk=target.pk).update(
            target_mode="service_owned", db_path="", backup_files=[], restore_owner="", service_name=""
        )
        target.refresh_from_db()
        backup = make_backup(target)
        answer_scratch(fake_fastdeploy, scratch_path="/home/villakunterbunt/data/.restore-scratch-20261111T120000Z-<id>")
        run = start_restore(backup, destination=RestoreDestination.SCRATCH)
        run.refresh_from_db()
        assert run.status == RestoreRunStatus.SUCCESS, run.error_message
        context = fake_fastdeploy.started[0][1]
        assert context["ECHOPORT_RESTORE_SCRATCH_DB_PATH"] == ""
        assert context["ECHOPORT_DB_PATH"] == SCRATCH_POISON_DB_PATH
        assert "ECHOPORT_RESTORE_OWNER" not in context

    def test_service_owned_target_with_db_path_keeps_the_root_check(self, target, fake_fastdeploy):
        BackupTarget.objects.filter(pk=target.pk).update(target_mode="service_owned")
        target.refresh_from_db()
        backup = make_backup(target)
        answer_scratch(fake_fastdeploy, scratch_path="/srv/other/.restore-scratch-20261111T120000Z-<id>")
        run = start_restore(backup, destination=RestoreDestination.SCRATCH)
        run.refresh_from_db()
        assert run.status == RestoreRunStatus.FAILED
        assert "outside the target's root" in run.error_message
        assert "may remain" in run.scratch_outcome

    def test_path_driven_target_without_db_path_fails_closed(self, target, fake_fastdeploy):
        BackupTarget.objects.filter(pk=target.pk).update(db_path="")
        target.refresh_from_db()
        assert "has no db_path" in scratch_restore_blocked_reason(target)
        backup = make_backup(target)
        with pytest.raises(RestoreError, match="has no db_path"):
            start_restore(backup, destination=RestoreDestination.SCRATCH)
        assert fake_fastdeploy.started == []
        # And a result for such a target would not pass the root check either.
        from backups.restore_engine import _scratch_result_problem

        run = RestoreRun(pk=5, target=target, backup_run=backup, destination="scratch")
        problem = _scratch_result_problem(run, {
            "destination": "scratch", "scratch_path": "/srv/x/.restore-scratch-20261111T120000Z-5",
            "verification": {"ok": True}, "cleaned": True,
        })
        assert "outside the target's root" in problem

    @pytest.mark.parametrize("current", ["/srv/new/db.sqlite3", ""])
    def test_moved_database_uses_the_recorded_path(self, target, fake_fastdeploy, current):
        backup = make_backup(target)
        BackupRun.objects.filter(pk=backup.pk).update(source=target.backup_source())
        BackupTarget.objects.filter(pk=target.pk).update(db_path=current)
        backup = BackupRun.objects.get(pk=backup.pk)
        answer_scratch(fake_fastdeploy)

        run = start_restore(backup, destination=RestoreDestination.SCRATCH)

        assert run.status == RestoreRunStatus.SUCCESS, run.error_message
        context = fake_fastdeploy.started[0][1]
        assert context["ECHOPORT_RESTORE_SCRATCH_DB_PATH"] == "/home/marina/site/db.sqlite3"

    def test_backup_without_a_database_is_refused(self, target, fake_fastdeploy):
        backup = make_backup(target)
        BackupRun.objects.filter(pk=backup.pk).update(source={**target.backup_source(), "db_path": ""})
        with pytest.raises(RestoreError, match="has no db_path"):
            start_restore(backup, destination=RestoreDestination.SCRATCH)
        assert fake_fastdeploy.started == []

    def test_keep_scratch(self, target, fake_fastdeploy):
        backup = make_backup(target)
        answer_scratch(fake_fastdeploy, kept=True, cleaned=False)
        run = start_restore(backup, destination=RestoreDestination.SCRATCH, keep_scratch=True)
        run.refresh_from_db()
        assert run.status == RestoreRunStatus.SUCCESS, run.error_message
        assert fake_fastdeploy.started[0][1]["ECHOPORT_RESTORE_KEEP_SCRATCH"] == "1"

    @pytest.mark.parametrize(
        "overrides, reason",
        [
            ({"destination": None}, "did not confirm a scratch restore"),
            ({"destination": "live"}, "did not confirm a scratch restore"),
            ({"scratch_path": "/home/marina/site"}, "no valid scratch path"),
            ({"scratch_path": "/home/marina/site/.restore-scratch-x"}, "no valid scratch path"),
            ({"scratch_path": SCRATCH_DIR}, "no valid scratch path"),
            ({"scratch_path": f"{SCRATCH_DIR}-999999"}, "of another restore"),
            ({"scratch_path": "/etc/.restore-scratch-20261111T120000Z-<id>"}, "outside the target's root"),
            ({"scratch_path": "/home/marina/site/../../../etc/.restore-scratch-20261111T120000Z-<id>"},
             "no valid scratch path"),
            ({"scratch_path": "/home/marina/site/media/.restore-scratch-20261111T120000Z-<id>"},
             "outside the target's root"),
            ({"scratch_path": "/home/marina/.restore-scratch-20261111T120000Z-<id>"},
             "outside the target's root"),
            ({"scratch_path": "/home/.restore-scratch-20261111T120000Z-<id>"},
             "outside the target's root"),
            ({"verification": {"ok": False}}, "passed verification"),
            ({"verification": None}, "passed verification"),
            ({"verification": {"ok": "true"}}, "passed verification"),
            ({"cleaned": False}, "was removed"),
        ],
    )
    def test_success_needs_a_confirmed_verified_copy(self, target, fake_fastdeploy, overrides, reason):
        backup = make_backup(target)
        answer_scratch(fake_fastdeploy, **overrides)
        run = start_restore(backup, destination=RestoreDestination.SCRATCH)
        run.refresh_from_db()
        assert run.status == RestoreRunStatus.FAILED
        assert reason in run.error_message

    @pytest.mark.parametrize("keep", [True, False])
    @pytest.mark.parametrize("flags, outcome", [
        ({}, "unknown"),
        ({"kept": True}, "unknown"),
        ({"cleaned": True}, "unknown"),
        ({"kept": False, "cleaned": False}, "unknown"),
        ({"kept": True, "cleaned": True}, "conflicting report"),
        ({"kept": 1, "cleaned": False}, "unknown"),
        ({"kept": "false", "cleaned": True}, "unknown"),
        ({"kept": False, "cleaned": 1}, "unknown"),
    ])
    def test_unproven_copy(self, target, fake_fastdeploy, keep, flags, outcome):
        backup = make_backup(target)
        def status(deployment_id):
            run = RestoreRun.objects.latest("pk")
            return finished_status([result_step({
                "success": True, "destination": "scratch", "scratch_path": f"{SCRATCH_DIR}-{run.pk}",
                "verification": {**VERIFIED, "kept": keep, "cleaned": not keep}, **flags,
            })])
        fake_fastdeploy.get_deployment_status = status
        run = start_restore(backup, destination="scratch", keep_scratch=keep)
        run.refresh_from_db()
        assert run.status == "failed"
        assert outcome in run.error_message
        assert "may remain" in run.scratch_outcome

    @pytest.mark.parametrize("keep", [True, False])
    def test_opposite_result(self, target, fake_fastdeploy, keep):
        answer_scratch(fake_fastdeploy, kept=not keep, cleaned=keep)
        run = start_restore(make_backup(target), destination="scratch", keep_scratch=keep)
        run.refresh_from_db()
        assert run.status == "failed"
        assert run.scratch_outcome.startswith("removed" if keep else "kept")

    def test_later_step_failure(self, target, fake_fastdeploy):
        def status(deployment_id):
            run = RestoreRun.objects.latest("pk")
            return finished_status([
                *scratch_result(scratch_path=f"{SCRATCH_DIR}-{run.pk}", kept=True, cleaned=False),
                {"state": "failure", "message": "later failure"},
            ])
        fake_fastdeploy.get_deployment_status = status
        run = start_restore(make_backup(target), destination="scratch", keep_scratch=True)
        run.refresh_from_db()
        assert run.status == "failed" and run.error_message == "later failure"
        assert run.scratch_path == f"{SCRATCH_DIR}-{run.pk}"
        assert run.scratch_outcome.startswith("kept")

    def test_differing_results_leave_the_outcome_unknown(self, target, fake_fastdeploy):
        def status(deployment_id):
            path = f"{SCRATCH_DIR}-{RestoreRun.objects.latest('pk').pk}"
            return finished_status([
                *scratch_result(scratch_path=path),
                *scratch_result(scratch_path=path, kept=True, cleaned=False),
            ])
        fake_fastdeploy.get_deployment_status = status
        run = start_restore(make_backup(target), destination="scratch")
        run.refresh_from_db()
        assert run.status == "failed" and "differing results" in run.error_message
        assert run.scratch_path == f"{SCRATCH_DIR}-{run.pk}"
        assert "may remain" in run.scratch_outcome
        assert "ok" not in run.verification

    def test_failed_step_with_a_foreign_result(self, target, fake_fastdeploy):
        step = scratch_result(scratch_path="/srv/other/.restore-scratch-20261111T120000Z-1")[0]
        fake_fastdeploy.statuses = [finished_status([{**step, "state": "failure"}])]
        run = start_restore(make_backup(target), destination="scratch")
        run.refresh_from_db()
        assert run.status == "failed" and run.verification is None
        assert run.error_message == "Deployment failed, see the logs"
        assert "/srv/other/" in run.logs

    @pytest.mark.parametrize("error, expected", [
        ("verification failed", "verification failed"),
        ('tool said ECHOPORT_RESULT:{"x": 1}', "tool said"),
        (None, "Deployment failed, see the logs"),
    ])
    def test_failed_step_with_its_own_result(self, target, fake_fastdeploy, error, expected):
        def status(deployment_id):
            run = RestoreRun.objects.latest("pk")
            step = scratch_result(scratch_path=f"{SCRATCH_DIR}-{run.pk}", success=False, error=error)[0]
            return finished_status([{**step, "state": "failure"}])
        fake_fastdeploy.get_deployment_status = status
        run = start_restore(make_backup(target), destination="scratch")
        assert (run.status, run.error_message) == ("failed", expected)

    def test_legacy_failed_row_proves_nothing(self):
        assert "may remain" in RestoreRun(destination="scratch", status="failed", verification=["x"]).scratch_outcome
        flags = {"kept": False, "cleaned": True}
        assert "may remain" in RestoreRun(destination="scratch", status="failed", verification=flags).scratch_outcome
        assert RestoreRun(destination="scratch", status="success", verification=flags).scratch_outcome == "removed"

    def test_an_old_runner_answering_with_a_plain_success_fails(self, target, fake_fastdeploy):
        """A runner without the action ran its backup and reported success."""
        backup = make_backup(target)
        fake_fastdeploy.statuses = [finished_status([result_step({"success": True, "key": "x", "file_count": 2})])]
        run = start_restore(backup, destination=RestoreDestination.SCRATCH)
        run.refresh_from_db()
        assert run.status == RestoreRunStatus.FAILED
        assert "did not confirm a scratch restore" in run.error_message

    def test_reported_failure_keeps_the_runner_details(self, target, fake_fastdeploy):
        backup = make_backup(target)
        failed = {"ok": False, "differences": ["media/x"]}
        answer_scratch(fake_fastdeploy, success=False, error="verification failed", verification=failed,
                       cleaned=False)
        run = start_restore(backup, destination=RestoreDestination.SCRATCH)
        run.refresh_from_db()
        assert run.status == RestoreRunStatus.FAILED
        assert run.error_message == "verification failed"
        assert run.scratch_path == f"{SCRATCH_DIR}-{run.pk}"
        # The operator can see that the copy is still on the host.
        assert run.verification == {**failed, "kept": False, "cleaned": False, "location_checked": True}

    def test_live_restore_is_unchanged(self, target, fake_fastdeploy):
        backup = make_backup(target)
        fake_fastdeploy.statuses = [finished_status([result_step({"success": True, "file_count": 2})])]
        run = start_restore(backup)
        run.refresh_from_db()
        assert run.status == RestoreRunStatus.SUCCESS
        assert run.destination == "live" and run.scratch_path == "" and run.verification is None
        context = fake_fastdeploy.started[0][1]
        assert context["ECHOPORT_ACTION"] == "restore"
        assert context["ECHOPORT_DB_PATH"] == "/home/marina/site/db.sqlite3"
        assert not any(key.startswith("ECHOPORT_RESTORE_") and key != "ECHOPORT_RESTORE_ID"
                       and key != "ECHOPORT_RESTORE_OWNER" for key in context)


@pytest.mark.django_db
class TestCapabilitiesFromBackups:
    def test_parser_keeps_only_short_strings(self):
        steps = [result_step({"success": True, "capabilities": ["restore-scratch", 3, "", "x" * 65]})]
        assert FastDeployClient.parse_echoport_result(steps).capabilities == ["restore-scratch"]
        steps = [result_step({"success": True, "capabilities": "restore-scratch"})]
        assert FastDeployClient.parse_echoport_result(steps).capabilities == []

    def test_backup_stores_them(self, target, fake_fastdeploy):
        fake_fastdeploy.statuses = [finished_status([result_step({
            "success": True, "key": "marina-staging/a.tar.gz", "size_bytes": 5,
            "checksum_sha256": CHECKSUM, "file_count": 2, "capabilities": ["restore-scratch"],
        })])]
        run = start_backup(target)
        run.refresh_from_db()
        assert run.status == BackupRunStatus.SUCCESS
        assert run.runner_capabilities == ["restore-scratch"]
        assert scratch_restore_blocked_reason(target) is None


@pytest.mark.django_db
class TestCommand:
    def test_scratch_destination_is_passed(self, target, capsys):
        backup = make_backup(target)
        done = RestoreRun(
            id=9, backup_run=backup, target=target, status=RestoreRunStatus.SUCCESS,
            destination="scratch", scratch_path=f"{SCRATCH_DIR}-9", verification=VERIFIED, files_restored=2,
        )
        with patch("backups.management.commands.restore.start_restore", return_value=done) as start:
            call_command("restore", "marina-staging", str(backup.id), "--destination", "scratch", "--keep-scratch")
        assert start.call_args.kwargs == {"triggered_by": "cli", "destination": "scratch", "keep_scratch": True}
        out = capsys.readouterr().out
        assert f"Scratch dir: {SCRATCH_DIR}-9" in out and "integrity ok" in out

    @pytest.mark.parametrize("overrides", [{"destination": "live"}, {"scratch_path": f"{SCRATCH_DIR}-999999"}])
    def test_foreign_verification_is_not_displayed(self, target, fake_fastdeploy, capsys, overrides):
        backup = make_backup(target)
        answer_scratch(fake_fastdeploy, **overrides)
        with pytest.raises(CommandError, match="Restore failed"):
            call_command("restore", target.name, str(backup.pk), "--destination", "scratch")
        run = RestoreRun.objects.get()
        assert run.verification is None and not run.scratch_path
        output = capsys.readouterr().out
        assert "may remain" in output and "Verification:" not in output

    def test_config_error_before_launch(self, target, fake_fastdeploy):
        backup = make_backup(target)
        BackupTarget.objects.filter(pk=target.pk).update(fastdeploy_endpoint_key="gone")
        with pytest.raises(CommandError, match="configuration error.*no scratch copy created"):
            call_command("restore", target.name, str(backup.pk), "--destination", "scratch")
        assert not fake_fastdeploy.started
        assert "no scratch copy created" in RestoreRun.objects.get().scratch_outcome

    def test_ambiguous_start_failure(self, target, fake_fastdeploy):
        from backups.fastdeploy_client import DeploymentStartError

        backup = make_backup(target)
        fake_fastdeploy.start_error = DeploymentStartError("lost response")
        with pytest.raises(CommandError, match="lost response.*may remain"):
            call_command("restore", target.name, str(backup.pk), "--destination", "scratch")
        assert "may remain" in RestoreRun.objects.get().scratch_outcome

    def test_keep_scratch_needs_scratch(self, target):
        backup = make_backup(target)
        with pytest.raises(CommandError, match="--keep-scratch needs --destination scratch"):
            call_command("restore", "marina-staging", str(backup.id), "--keep-scratch")

    def test_gates_refuse_before_starting(self, target):
        backup = make_backup(target, capabilities=())
        with patch("backups.management.commands.restore.start_restore") as start:
            with pytest.raises(CommandError, match="restore-scratch capability"):
                call_command("restore", "marina-staging", str(backup.id), "--destination", "scratch")
        start.assert_not_called()

    def test_default_is_live(self, target):
        backup = make_backup(target)
        done = RestoreRun(id=9, backup_run=backup, target=target, status=RestoreRunStatus.SUCCESS)
        with patch("backups.management.commands.restore.start_restore", return_value=done) as start:
            call_command("restore", "marina-staging", str(backup.id))
        assert start.call_args.kwargs["destination"] == "live"


@pytest.mark.django_db(transaction=True)
class TestMigration:
    def test_existing_rows_get_the_safe_defaults(self):
        from django.db import connection
        from django.db.migrations.executor import MigrationExecutor

        before = ("backups", "0012_backuptarget_storage_alias")
        executor = MigrationExecutor(connection)
        executor.migrate([before])
        old = executor.loader.project_state(before).apps
        old_target = old.get_model("backups", "BackupTarget").objects.create(
            name="legacy", fastdeploy_service="echoport-backup", db_path="/tmp/legacy.db"
        )
        old_backup = old.get_model("backups", "BackupRun").objects.create(
            target=old_target, status="success", checksum_sha256=CHECKSUM
        )
        old.get_model("backups", "RestoreRun").objects.create(
            backup_run=old_backup, target=old_target, status="success"
        )
        try:
            leaf = MigrationExecutor(connection).loader.graph.leaf_nodes("backups")
            MigrationExecutor(connection).migrate(leaf)
            target = BackupTarget.objects.get(name="legacy")
            assert target.scratch_restore_enabled is False
            assert BackupRun.objects.get(target=target).runner_capabilities == []
            restore = RestoreRun.objects.get(target=target)
            assert (restore.destination, restore.keep_scratch, restore.scratch_path, restore.verification) == (
                "live", False, "", None)
            assert "not enabled" in scratch_restore_blocked_reason(target)
            target.scratch_restore_enabled = True
            assert "without the restore-scratch capability" in scratch_restore_blocked_reason(target)
        finally:
            RestoreRun.objects.all().delete()
            BackupRun.objects.all().delete()
            BackupTarget.objects.all().delete()
