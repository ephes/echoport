"""
Tests for the dashboard backup/restore views: access control, method
restrictions, preconditions and the background-thread hand-off.

Background threads are never started: threading.Thread in backups.views is
replaced, and on_commit callbacks are captured explicitly.
"""

from datetime import timedelta
from unittest.mock import MagicMock, patch

import pytest
from django.contrib.auth.models import User
from django.db import IntegrityError
from django.urls import reverse
from pytest_django.asserts import assertContains, assertNotContains
from django.utils import timezone

from backups import views
from backups.models import (
    BackupRun,
    BackupRunStatus,
    BackupTarget,
    BackupTrigger,
    RestoreRun,
    RestoreRunStatus,
)

CHECKSUM = "e" * 64
LOGIN_URL = "/accounts/login/"
ADMIN_LOGIN_URL = "/admin/login/"


@pytest.fixture
def target(db):
    return BackupTarget.objects.create(
        name="view-target",
        fastdeploy_service="echoport-backup",
        service_name="view-target.service",
        db_path="/tmp/view.db",
        status="active",
    )


@pytest.fixture
def backup_run(target):
    return BackupRun.objects.create(
        target=target,
        status=BackupRunStatus.SUCCESS,
        storage_bucket="backups",
        storage_key="view-target/2026-01-01T00-00-00.tar.gz",
        checksum_sha256=CHECKSUM,
    )


@pytest.fixture
def user(db):
    return User.objects.create_user("viewer", "viewer@test.com", "pw")


@pytest.fixture
def staff(db):
    return User.objects.create_user("operator", "operator@test.com", "pw", is_staff=True)


@pytest.fixture
def user_client(client, user):
    client.force_login(user)
    return client


@pytest.fixture
def staff_client(client, staff):
    client.force_login(staff)
    return client


@pytest.fixture
def fake_thread():
    with patch("backups.views.threading.Thread") as thread_cls:
        yield thread_cls


def _messages(response):
    return [str(message) for message in response.context["messages"]]


def _restore(backup_run, status=RestoreRunStatus.PENDING):
    return RestoreRun.objects.create(
        backup_run=backup_run, target=backup_run.target, status=status
    )


# ---------------------------------------------------------------------------
# Access control and method restrictions
# ---------------------------------------------------------------------------


@pytest.mark.django_db
class TestAnonymousAccess:
    @pytest.mark.parametrize(
        "method,name,kwarg",
        [
            ("post", "trigger_backup", "target_id"),
            ("get", "backup_status", "target_id"),
            ("get", "run_status", "run_id"),
            ("get", "restore_detail", "restore_id"),
            ("get", "restore_status", "restore_id"),
        ],
    )
    def test_login_required_views_redirect_to_login(self, client, backup_run, method, name, kwarg):
        obj_id = {
            "target_id": backup_run.target_id,
            "run_id": backup_run.id,
            "restore_id": _restore(backup_run).id,
        }[kwarg]
        url = reverse(f"backups:{name}", kwargs={kwarg: obj_id})

        response = getattr(client, method)(url)

        assert response.status_code == 302
        assert response["Location"].startswith(f"{LOGIN_URL}?next=")
        assert BackupRun.objects.filter(status=BackupRunStatus.PENDING).count() == 0

        if name != "restore_detail":
            # htmx would put the login page into the card or badge.
            response = getattr(client, method)(url, headers={"HX-Request": "true"})
            assert response.status_code == 200
            assert response["HX-Refresh"] == "true"
            assert response.content == b""

    def test_trigger_restore_redirects_to_admin_login(self, client, backup_run, fake_thread):
        url = reverse("backups:trigger_restore", kwargs={"run_id": backup_run.id})

        response = client.post(url)

        assert response.status_code == 302
        assert response["Location"].startswith(f"{ADMIN_LOGIN_URL}?next=")
        assert RestoreRun.objects.count() == 0
        fake_thread.assert_not_called()


@pytest.mark.django_db
class TestMethodRestrictions:
    """A login that interrupted a click leads to the start URL with GET."""

    def test_trigger_backup_get_leads_to_the_target(self, user_client, target):
        response = user_client.get(reverse("backups:trigger_backup", args=[target.id]), follow=True)

        assert response.redirect_chain == [(reverse("backups:target_detail", args=[target.id]), 302)]
        assert _messages(response) == ["Nothing was started. Please press the button again."]
        assert BackupRun.objects.count() == 0

    def test_trigger_restore_get_leads_to_the_run(self, staff_client, backup_run):
        response = staff_client.get(reverse("backups:trigger_restore", args=[backup_run.id]), follow=True)

        assert response.redirect_chain == [(reverse("backups:run_detail", args=[backup_run.id]), 302)]
        assert _messages(response) == ["Nothing was started. Please press the button again."]
        assert RestoreRun.objects.count() == 0


@pytest.mark.django_db
class TestNotFound:
    def test_trigger_backup_unknown_target(self, user_client):
        assert user_client.post(reverse("backups:trigger_backup", args=[999])).status_code == 404

    def test_backup_status_unknown_target(self, user_client):
        assert user_client.get(reverse("backups:backup_status", args=[999])).status_code == 404

    def test_trigger_restore_unknown_run(self, staff_client):
        assert staff_client.post(reverse("backups:trigger_restore", args=[999])).status_code == 404

    @pytest.mark.parametrize(
        "status", [BackupRunStatus.FAILED, BackupRunStatus.RUNNING, BackupRunStatus.TIMEOUT]
    )
    def test_trigger_restore_requires_successful_backup(self, staff_client, target, status):
        run = BackupRun.objects.create(target=target, status=status, checksum_sha256=CHECKSUM)

        response = staff_client.post(reverse("backups:trigger_restore", args=[run.id]))

        assert response.status_code == 404
        assert RestoreRun.objects.count() == 0

    def test_restore_detail_unknown(self, user_client):
        assert user_client.get(reverse("backups:restore_detail", args=[999])).status_code == 404

    def test_restore_status_unknown(self, user_client):
        assert user_client.get(reverse("backups:restore_status", args=[999])).status_code == 404


# ---------------------------------------------------------------------------
# trigger_backup / backup_status
# ---------------------------------------------------------------------------


@pytest.mark.django_db
class TestTriggerBackup:
    def test_creates_pending_run_and_starts_thread_on_commit(
        self, user_client, user, target, fake_thread, django_capture_on_commit_callbacks
    ):
        with django_capture_on_commit_callbacks(execute=True) as callbacks:
            response = user_client.post(reverse("backups:trigger_backup", args=[target.id]))

        assert response.status_code == 302
        # The button for this is on the target page; the dashboard uses htmx.
        assert response["Location"] == reverse("backups:target_detail", args=[target.id])
        run = BackupRun.objects.get()
        assert run.status == BackupRunStatus.PENDING
        assert run.triggered_by == user.username
        assert run.trigger == "manual"
        assert run.storage_bucket == target.storage_bucket
        assert len(callbacks) == 1
        fake_thread.assert_called_once_with(
            target=views._run_backup_in_thread, args=(run.id,), daemon=True
        )
        fake_thread.return_value.start.assert_called_once_with()

    def test_htmx_request_renders_target_card(self, user_client, target, fake_thread):
        response = user_client.post(
            reverse("backups:trigger_backup", args=[target.id]), HTTP_HX_REQUEST="true"
        )

        assert response.status_code == 200
        assert response.templates[0].name == "backups/partials/target_card.html"
        assert response.context["target"].active_run == BackupRun.objects.get()

    @pytest.mark.parametrize("status", ["paused", "disabled"])
    def test_inactive_target_creates_no_run(self, user_client, target, fake_thread, status):
        BackupTarget.objects.filter(pk=target.pk).update(status=status)

        response = user_client.post(reverse("backups:trigger_backup", args=[target.id]))

        assert response.status_code == 302
        assert BackupRun.objects.count() == 0
        fake_thread.assert_not_called()

    def test_running_backup_blocks_second_backup(self, user_client, target, fake_thread):
        active = BackupRun.objects.create(target=target, status=BackupRunStatus.RUNNING)

        user_client.post(reverse("backups:trigger_backup", args=[target.id]))

        assert list(BackupRun.objects.all()) == [active]
        fake_thread.assert_not_called()

    def test_running_restore_blocks_backup(self, user_client, backup_run, fake_thread):
        _restore(backup_run, status=RestoreRunStatus.RUNNING)

        url = reverse("backups:trigger_backup", args=[backup_run.target_id])
        # The card on the dashboard has no place for a reason, so it reloads the page.
        assert user_client.post(url, headers={"HX-Request": "true"})["HX-Refresh"] == "true"
        dashboard = user_client.get(reverse("backups:dashboard"))
        assert _messages(dashboard) == ["Backup not started. A restore of 'view-target' is running."]

        assert list(BackupRun.objects.all()) == [backup_run]
        fake_thread.assert_not_called()

    def test_simultaneous_start_is_no_refusal(self, user_client, target):
        """The other request of a double click started the backup; the page shows it running."""
        with patch("backups.views.BackupRun.objects.create", side_effect=IntegrityError("UNIQUE constraint failed")):
            response = user_client.post(reverse("backups:trigger_backup", args=[target.id]), follow=True)

        assert _messages(response) == []

    def test_scheduling_failure_marks_run_failed(self, user_client, target):
        with patch("backups.views.transaction.on_commit", side_effect=RuntimeError("no hook")):
            response = user_client.post(reverse("backups:trigger_backup", args=[target.id]), follow=True)

        assert _messages(response) == ["Backup not started. no hook"]
        run = BackupRun.objects.get()
        assert run.status == BackupRunStatus.FAILED
        assert "Failed to start backup thread: no hook" in run.error_message


@pytest.mark.django_db
class TestRunStatus:
    """The target and run pages poll an active backup and reload when it ends."""

    @pytest.mark.parametrize("status", [BackupRunStatus.PENDING, BackupRunStatus.RUNNING])
    def test_active_run_is_polled(self, user_client, target, status):
        run = BackupRun.objects.create(target=target, status=status)
        url = reverse("backups:run_status", args=[run.id])

        for page in (("target_detail", target.id), ("run_detail", run.id)):
            html = user_client.get(reverse(f"backups:{page[0]}", args=[page[1]])).content.decode()
            assert f'hx-get="{url}"' in html
        response = user_client.get(url)

        assert response.status_code == 204
        assert "HX-Refresh" not in response

    @pytest.mark.parametrize(
        "status", [BackupRunStatus.SUCCESS, BackupRunStatus.FAILED, BackupRunStatus.TIMEOUT]
    )
    def test_ended_run_reloads_the_page(self, user_client, target, status):
        run = BackupRun.objects.create(target=target, status=status)

        assert user_client.get(reverse("backups:run_status", args=[run.id]))["HX-Refresh"] == "true"
        for page in (("target_detail", target.id), ("run_detail", run.id)):
            html = user_client.get(reverse(f"backups:{page[0]}", args=[page[1]])).content.decode()
            assert "hx-trigger" not in html


@pytest.mark.django_db
class TestTargetCard:
    def _card(self, client, target):
        return client.get(
            reverse("backups:backup_status", args=[target.id]), headers={"HX-Request": "true"}
        ).content.decode()

    def test_run_that_ends_while_the_card_is_built_is_still_polled(self, user_client, target):
        """A card that shows "Running" must keep asking, or it shows that forever."""
        run = BackupRun.objects.create(target=target, status=BackupRunStatus.RUNNING)
        read_last_run = BackupTarget.get_last_run

        def run_ends_after_the_read(self):
            last_run = read_last_run(self)
            BackupRun.objects.filter(pk=run.pk).update(status=BackupRunStatus.FAILED)
            return last_run

        with patch.object(BackupTarget, "get_last_run", run_ends_after_the_read):
            card = self._card(user_client, target)
        assert "Backup in progress" in card
        assert "hx-get" in card

        card = self._card(user_client, target)
        assert "status-failed" in card
        assert "hx-get" not in card

    def test_active_run_older_than_the_last_run_is_polled(self, user_client, target):
        now = timezone.now()
        BackupRun.objects.create(target=target, status=BackupRunStatus.RUNNING, started_at=now - timedelta(minutes=1))
        BackupRun.objects.create(target=target, status=BackupRunStatus.FAILED, started_at=now)

        assert "hx-get" in self._card(user_client, target)


@pytest.mark.django_db
class TestPages:
    def test_zero_size_and_duration_are_shown(self, user_client, target):
        now = timezone.now()
        BackupRun.objects.create(
            target=target, status=BackupRunStatus.SUCCESS, size_bytes=0, started_at=now, finished_at=now
        )

        page = user_client.get(reverse("backups:target_detail", args=[target.id]))
        assertContains(page, "<td>0.0s</td>", html=True)
        assertContains(page, "<td>0\xa0bytes</td>", html=True)
        assertContains(user_client.get(reverse("backups:dashboard")), "0\xa0bytes")

    @pytest.mark.parametrize("name", ["dashboard", "health_status"])
    def test_overview_does_not_load_logs(
        self, user_client, backup_run, name, django_assert_max_num_queries
    ):
        with django_assert_max_num_queries(10) as queries:
            user_client.get(reverse(f"backups:{name}"))

        runs = [q["sql"] for q in queries.captured_queries if 'FROM "backup_run"' in q["sql"]]
        assert len(runs) == 1
        for field in views.UNLISTED_RUN_FIELDS:
            assert f'"{field}"' not in runs[0]

    def test_controls_have_their_own_names(self, staff_client, backup_run):
        assertContains(
            staff_client.get(reverse("backups:dashboard")), 'aria-label="Backup Now: view-target"'
        )
        run_page = staff_client.get(reverse("backups:run_detail", args=[backup_run.id]))
        assertContains(run_page, 'aria-labelledby="restore-dialog-title"')
        assertContains(run_page, '<h4 id="restore-dialog-title">')

    def test_failed_click_has_a_place_for_its_message(self, user_client, target):
        page = user_client.get(reverse("backups:dashboard")).content.decode()

        assert '<div class="messages" role="alert">' in page
        assert "htmx:responseError" in page and "htmx:sendError" in page


@pytest.mark.django_db
class TestBackupStatus:
    def test_active_run_keeps_polling(self, user_client, target):
        BackupRun.objects.create(target=target, status=BackupRunStatus.RUNNING)

        response = user_client.get(reverse("backups:backup_status", args=[target.id]))

        assert response.status_code == 200
        assert 'hx-trigger="every 2s"' in response.content.decode()

    def test_idle_target_stops_polling(self, user_client, backup_run):
        response = user_client.get(reverse("backups:backup_status", args=[backup_run.target_id]))

        assert response.status_code == 200
        assert "hx-trigger" not in response.content.decode()
        assert response.context["target"].last_success == backup_run


# ---------------------------------------------------------------------------
# trigger_restore / restore_detail / restore_status
# ---------------------------------------------------------------------------


@pytest.mark.django_db
class TestTriggerRestore:
    def test_non_staff_user_is_refused(self, user_client, backup_run, fake_thread):
        response = user_client.post(reverse("backups:trigger_restore", args=[backup_run.id]))

        assert response.status_code == 302
        assert response["Location"].startswith(f"{ADMIN_LOGIN_URL}?next=")
        assert RestoreRun.objects.count() == 0
        fake_thread.assert_not_called()

    def test_staff_creates_pending_restore_and_starts_thread_on_commit(
        self, staff_client, staff, backup_run, fake_thread, django_capture_on_commit_callbacks
    ):
        with django_capture_on_commit_callbacks(execute=True) as callbacks:
            response = staff_client.post(reverse("backups:trigger_restore", args=[backup_run.id]))

        restore = RestoreRun.objects.get()
        assert response.status_code == 302
        assert response["Location"] == reverse("backups:restore_detail", args=[restore.id])
        assert restore.status == RestoreRunStatus.PENDING
        assert restore.backup_run == backup_run
        assert restore.target == backup_run.target
        assert restore.triggered_by == staff.username
        assert len(callbacks) == 1
        fake_thread.assert_called_once_with(
            target=views._run_restore_in_thread, args=(restore.id,), daemon=True
        )
        fake_thread.return_value.start.assert_called_once_with()

    @pytest.mark.parametrize("status", ["paused", "disabled"])
    def test_inactive_target_is_refused_with_conflict(
        self, staff_client, backup_run, fake_thread, status
    ):
        BackupTarget.objects.filter(pk=backup_run.target_id).update(status=status)

        response = staff_client.post(reverse("backups:trigger_restore", args=[backup_run.id]))

        assert response.status_code == 409
        assert response.templates[0].name == "backups/run_detail.html"
        reason = f"Backup target 'view-target' is not active (status: {status})"
        assert [str(m) for m in response.context["messages"]] == [f"Restore not started. {reason}"]
        assert RestoreRun.objects.count() == 0
        fake_thread.assert_not_called()

    def test_refusal_uses_the_rule_of_the_restore_command(
        self, staff_client, backup_run, fake_thread
    ):
        # The view has no status check of its own: it asks the shared function.
        with patch("backups.views.restore_blocked_reason", return_value="nope") as rule:
            response = staff_client.post(reverse("backups:trigger_restore", args=[backup_run.id]))

        assert rule.call_args_list[0].args == (backup_run.target,)
        assert response.status_code == 409
        assert RestoreRun.objects.count() == 0
        fake_thread.assert_not_called()

    @pytest.mark.parametrize("status", ["paused", "disabled"])
    def test_run_detail_offers_no_restore_for_inactive_target(
        self, staff_client, backup_run, status
    ):
        BackupTarget.objects.filter(pk=backup_run.target_id).update(status=status)

        response = staff_client.get(reverse("backups:run_detail", args=[backup_run.id]))

        assert response.status_code == 200
        assertNotContains(response, "Restore Now")
        assertNotContains(response, reverse("backups:trigger_restore", args=[backup_run.id]))
        assertContains(response, f"is not active (status: {status})")

    def test_run_detail_names_changes_of_the_target(self, staff_client, backup_run):
        url = reverse("backups:run_detail", args=[backup_run.id])
        backup_run.source = backup_run.target.backup_source()
        backup_run.save()
        assertNotContains(staff_client.get(url), "has changed since this backup")

        backup_run.source["db_path"] = "/tmp/old.db"
        backup_run.save()
        response = staff_client.get(url)
        assertContains(response, "has changed since this backup")
        assertContains(response, "/tmp/old.db")
        assertContains(response, "Restore Now")

    @pytest.mark.parametrize("status", [BackupRunStatus.FAILED, BackupRunStatus.TIMEOUT])
    @pytest.mark.parametrize("has_key", [True, False])
    def test_unsuccessful_run_archive_details(self, staff_client, backup_run, status, has_key):
        backup_run.status = status
        backup_run.error_message = "Original error"
        backup_run.size_bytes = 42
        if not has_key:
            backup_run.storage_key = ""
        backup_run.save()

        response = staff_client.get(reverse("backups:run_detail", args=[backup_run.id]))
        assertContains(response, "Original error")
        assertNotContains(response, "Restore Now")
        assertNotContains(response, "Backup Result")
        if has_key:
            assertContains(response, f"backups/{backup_run.storage_key}")
            assertContains(response, "42 bytes")
            assertContains(response, CHECKSUM)
        else:
            assertNotContains(response, "Storage Location")
            assertNotContains(response, CHECKSUM)

    def test_run_detail_offers_restore_for_active_target(self, staff_client, backup_run):
        response = staff_client.get(reverse("backups:run_detail", args=[backup_run.id]))

        assertContains(response, reverse("backups:trigger_restore", args=[backup_run.id]))

    def test_missing_checksum_creates_no_restore(self, staff_client, backup_run, fake_thread):
        BackupRun.objects.filter(pk=backup_run.pk).update(checksum_sha256="")

        response = staff_client.post(reverse("backups:trigger_restore", args=[backup_run.id]))

        assert response["Location"] == reverse("backups:run_detail", args=[backup_run.id])
        assert RestoreRun.objects.count() == 0
        fake_thread.assert_not_called()

    def test_running_backup_blocks_restore(self, staff_client, backup_run, fake_thread):
        BackupRun.objects.create(target=backup_run.target, status=BackupRunStatus.RUNNING)

        response = staff_client.post(reverse("backups:trigger_restore", args=[backup_run.id]))

        assert response["Location"] == reverse("backups:run_detail", args=[backup_run.id])
        assert RestoreRun.objects.count() == 0
        fake_thread.assert_not_called()

    def test_running_restore_blocks_second_restore(self, staff_client, backup_run, fake_thread):
        active = _restore(backup_run, status=RestoreRunStatus.RUNNING)

        response = staff_client.post(reverse("backups:trigger_restore", args=[backup_run.id]))

        assert response["Location"] == reverse("backups:run_detail", args=[backup_run.id])
        assert list(RestoreRun.objects.all()) == [active]
        fake_thread.assert_not_called()

    def test_scheduling_failure_marks_restore_failed(self, staff_client, backup_run):
        with patch("backups.views.transaction.on_commit", side_effect=RuntimeError("no hook")):
            response = staff_client.post(reverse("backups:trigger_restore", args=[backup_run.id]))

        assert response["Location"] == reverse("backups:run_detail", args=[backup_run.id])
        restore = RestoreRun.objects.get()
        assert restore.status == RestoreRunStatus.FAILED
        assert "Failed to start restore thread: no hook" in restore.error_message

    def test_refused_reservation_is_explained(self, staff_client, backup_run, fake_thread):
        """Nothing on the run page itself shows this reason."""
        BackupRun.objects.filter(pk=backup_run.pk).update(storage_key="")

        response = staff_client.post(
            reverse("backups:trigger_restore", args=[backup_run.id]), follow=True
        )

        assert _messages(response) == ["Restore not started. Backup has missing storage coordinates"]
        assert RestoreRun.objects.count() == 0
        fake_thread.assert_not_called()


@pytest.mark.django_db
class TestRestoreDetailAndStatus:
    @pytest.mark.parametrize("status, keep, report, expected", [
        ("success", True, {"kept": False, "cleaned": True}, "(removed)"),
        ("success", False, {"kept": True, "cleaned": False}, "(kept)"),
        ("success", True, None, "may remain"),
        ("success", False, {"ok": True}, "may remain"),
        ("failed", True, {"kept": True, "cleaned": True, "location_checked": True}, "conflicting report"),
        ("failed", False, {"kept": False, "cleaned": False}, "may remain"),
        ("failed", False, {"kept": True, "cleaned": False, "location_checked": True}, "kept — check"),
        ("failed", False, {"kept": False, "cleaned": True}, "may remain"),
        ("timeout", False, None, "may remain"),
    ])
    def test_scratch_detail(self, user_client, backup_run, status, keep, report, expected):
        run = _restore_at(backup_run, timezone.now(), status=status, destination="scratch",
                          keep_scratch=keep, scratch_path="/tmp/copy", verification=report)
        html = user_client.get(reverse("backups:restore_detail", args=[run.id])).content.decode()
        assert expected in html and "/tmp/copy" in html
        assert "removed again" not in html
        response = user_client.get(reverse("backups:restore_status", args=[run.id]))
        assert response["HX-Refresh"] == "true"

    def test_restore_detail_renders(self, user_client, backup_run):
        restore = _restore(backup_run)

        response = user_client.get(reverse("backups:restore_detail", args=[restore.id]))

        assert response.status_code == 200
        assert response.context["restore"] == restore
        assert response.context["backup_run"] == backup_run
        assert response.context["target"] == backup_run.target

    def test_active_restore_keeps_polling(self, user_client, backup_run):
        restore = _restore(backup_run, status=RestoreRunStatus.RUNNING)

        page = user_client.get(reverse("backups:restore_detail", args=[restore.id])).content.decode()
        response = user_client.get(reverse("backups:restore_status", args=[restore.id]))

        # A plain interval goes on after a failed poll, unlike a poll that the
        # previous answer has to ask for.
        assert 'hx-trigger="every 2s"' in page
        assert response.status_code == 200
        assert "HX-Refresh" not in response

    @pytest.mark.parametrize(
        "status", [RestoreRunStatus.SUCCESS, RestoreRunStatus.FAILED, RestoreRunStatus.TIMEOUT]
    )
    def test_finished_restore_reloads_the_page_and_stops_polling(self, user_client, backup_run, status):
        restore = _restore(backup_run, status=status)

        response = user_client.get(reverse("backups:restore_status", args=[restore.id]))
        page = user_client.get(reverse("backups:restore_detail", args=[restore.id])).content.decode()

        # Error, logs and result are outside the polled status badge.
        assert response.status_code == 200
        assert response["HX-Refresh"] == "true"
        assert "hx-trigger" not in page


# ---------------------------------------------------------------------------
# Read-only restore history on target and backup run pages
# ---------------------------------------------------------------------------


def _restore_at(backup_run, started_at, status=RestoreRunStatus.SUCCESS, **fields):
    return RestoreRun.objects.create(
        backup_run=backup_run,
        target=backup_run.target,
        status=status,
        started_at=started_at,
        **fields,
    )


def _successful_backup(target, key):
    return BackupRun.objects.create(
        target=target,
        status=BackupRunStatus.SUCCESS,
        storage_bucket="backups",
        storage_key=key,
        checksum_sha256=CHECKSUM,
    )


@pytest.mark.django_db
class TestRestoreHistory:
    def test_destinations(self, user_client, backup_run):
        _restore_at(backup_run, timezone.now(), destination="scratch")
        _restore_at(backup_run, timezone.now())
        for view, pk in [("run_detail", backup_run.pk), ("target_detail", backup_run.target_id)]:
            html = user_client.get(reverse("backups:" + view, args=[pk])).content.decode()
            assert "<td>Live</td>" in html and "<td>Scratch</td>" in html

    @pytest.fixture
    def other_target(self, db):
        return BackupTarget.objects.create(
            name="other-target",
            fastdeploy_service="echoport-backup",
            service_name="other-target.service",
            db_path="/tmp/other.db",
            status="active",
        )

    def test_target_detail_lists_own_restores_newest_first(
        self, user_client, target, backup_run, other_target
    ):
        now = timezone.now()
        second_backup = _successful_backup(target, "view-target/second.tar.gz")
        older = _restore_at(
            backup_run,
            now - timedelta(days=2),
            status=RestoreRunStatus.FAILED,
            triggered_by="operator",
        )
        newer = _restore_at(
            second_backup,
            now - timedelta(hours=1),
            finished_at=now - timedelta(minutes=58),
        )
        foreign = _restore_at(
            _successful_backup(other_target, "other-target/x.tar.gz"),
            now,
        )

        response = user_client.get(reverse("backups:target_detail", args=[target.id]))

        assert response.status_code == 200
        assert list(response.context["restores"]) == [newer, older]
        html = response.content.decode()
        assert "Restore History" in html
        newer_link = reverse("backups:restore_detail", args=[newer.id])
        older_link = reverse("backups:restore_detail", args=[older.id])
        assert newer_link in html and older_link in html
        assert html.index(newer_link) < html.index(older_link)
        assert reverse("backups:restore_detail", args=[foreign.id]) not in html
        # Source backup links, status, trigger user and duration are shown.
        assert reverse("backups:run_detail", args=[second_backup.id]) in html
        assert "Failed" in html
        assert "(operator)" in html
        assert "120.0s" in html

    def test_target_detail_without_restores_shows_empty_state(self, user_client, target):
        response = user_client.get(reverse("backups:target_detail", args=[target.id]))

        assert response.status_code == 200
        assert "No restores yet." in response.content.decode()

    def test_target_detail_offers_no_restore_action(self, staff_client, backup_run):
        _restore_at(backup_run, timezone.now())

        response = staff_client.get(reverse("backups:target_detail", args=[backup_run.target.id]))

        html = response.content.decode()
        assert reverse("backups:trigger_restore", args=[backup_run.id]) not in html

    def test_target_detail_caps_restore_list(self, user_client, backup_run):
        now = timezone.now()
        limit = views.RESTORE_HISTORY_LIMIT
        for i in range(limit + 3):
            _restore_at(backup_run, now - timedelta(minutes=i))

        response = user_client.get(reverse("backups:target_detail", args=[backup_run.target.id]))

        assert len(response.context["restores"]) == limit
        assert f"Showing the {limit} most recent restores." in response.content.decode()

    def test_target_detail_counts_repeated_refused_starts_once(self, user_client, target):
        """An outage of FastDeploy must not push the last backups off the page."""
        now = timezone.now()

        def run(started_at, status=BackupRunStatus.FAILED, trigger=BackupTrigger.SCHEDULED, **fields):
            return BackupRun.objects.create(
                target=target, status=status, trigger=trigger, started_at=started_at, **fields
            )

        # 10 hours without FastDeploy: every hourly backup is tried 12 times.
        for minutes in range(0, 600, 5):
            run(now - timedelta(minutes=minutes))
        successes = [
            run(now - timedelta(hours=hours), BackupRunStatus.SUCCESS)
            for hours in range(11, 71)
        ]

        response = user_client.get(reverse("backups:target_detail", args=[target.id]))

        shown = list(response.context["runs"])
        assert len(shown) == 120 + views.BACKUP_HISTORY_LIMIT - 10
        assert shown[120:] == successes[:views.BACKUP_HISTORY_LIMIT - 10]

    @pytest.mark.parametrize("fields", [
        {"trigger": BackupTrigger.MANUAL},
        {"fastdeploy_deployment_id": 7},
        {"status": BackupRunStatus.SUCCESS},
    ])
    def test_target_detail_counts_other_runs_one_by_one(self, user_client, target, fields):
        now = timezone.now()
        for seconds in range(views.BACKUP_HISTORY_LIMIT + 3):
            BackupRun.objects.create(
                target=target,
                started_at=now - timedelta(seconds=seconds),
                **{
                    "status": BackupRunStatus.FAILED,
                    "trigger": BackupTrigger.SCHEDULED,
                    **fields,
                },
            )

        response = user_client.get(reverse("backups:target_detail", args=[target.id]))

        assert len(response.context["runs"]) == views.BACKUP_HISTORY_LIMIT

    def test_target_detail_query_count_is_bounded(
        self, user_client, backup_run, django_assert_max_num_queries
    ):
        now = timezone.now()
        for i in range(10):
            backup = _successful_backup(backup_run.target, f"view-target/{i}.tar.gz")
            _restore_at(backup, now - timedelta(minutes=i))
        url = reverse("backups:target_detail", args=[backup_run.target.id])

        with django_assert_max_num_queries(10):
            response = user_client.get(url)

        assert len(response.context["restores"]) == 10

    def test_run_detail_lists_only_restores_of_that_backup(
        self, user_client, target, backup_run
    ):
        now = timezone.now()
        other_backup = _successful_backup(target, "view-target/other.tar.gz")
        older = _restore_at(backup_run, now - timedelta(days=1))
        newer = _restore_at(backup_run, now, status=RestoreRunStatus.RUNNING)
        unrelated = _restore_at(other_backup, now - timedelta(hours=2))

        response = user_client.get(reverse("backups:run_detail", args=[backup_run.id]))

        assert response.status_code == 200
        assert list(response.context["restores"]) == [newer, older]
        html = response.content.decode()
        assert "Restores from this Backup" in html
        assert reverse("backups:restore_detail", args=[newer.id]) in html
        assert reverse("backups:restore_detail", args=[unrelated.id]) not in html

    def test_run_detail_without_restores_shows_empty_state(self, user_client, backup_run):
        response = user_client.get(reverse("backups:run_detail", args=[backup_run.id]))

        assert "No restores from this backup." in response.content.decode()

    def test_failed_backup_run_hides_empty_restore_section(self, user_client, target):
        failed = BackupRun.objects.create(target=target, status=BackupRunStatus.FAILED)

        response = user_client.get(reverse("backups:run_detail", args=[failed.id]))

        assert response.status_code == 200
        assert "Restores from this Backup" not in response.content.decode()

    def test_run_detail_query_count_is_bounded(
        self, user_client, backup_run, django_assert_max_num_queries
    ):
        now = timezone.now()
        for i in range(10):
            _restore_at(backup_run, now - timedelta(minutes=i))
        url = reverse("backups:run_detail", args=[backup_run.id])

        with django_assert_max_num_queries(10):
            response = user_client.get(url)

        assert len(response.context["restores"]) == 10

    def test_history_pages_require_login(self, client, backup_run):
        for url in (
            reverse("backups:target_detail", args=[backup_run.target.id]),
            reverse("backups:run_detail", args=[backup_run.id]),
        ):
            response = client.get(url)
            assert response.status_code == 302
            assert response["Location"].startswith(LOGIN_URL)


# ---------------------------------------------------------------------------
# Background thread bodies
# ---------------------------------------------------------------------------


@pytest.mark.django_db
class TestThreadBodies:
    def test_backup_thread_continues_existing_run(self, target):
        run = BackupRun.objects.create(target=target, status=BackupRunStatus.PENDING)

        with patch("backups.views.start_backup") as start:
            views._run_backup_in_thread(run.id)

        start.assert_called_once()
        assert start.call_args.args == (target,)
        assert start.call_args.kwargs == {"existing_run": run}

    def test_backup_thread_missing_run_is_a_noop(self, db):
        with patch("backups.views.start_backup") as start:
            views._run_backup_in_thread(999)

        start.assert_not_called()

    def test_backup_thread_swallows_engine_errors(self, target):
        run = BackupRun.objects.create(target=target, status=BackupRunStatus.PENDING)

        with patch("backups.views.start_backup", side_effect=RuntimeError("engine down")):
            views._run_backup_in_thread(run.id)  # must not raise

    def test_restore_thread_continues_existing_run(self, backup_run):
        restore = _restore(backup_run)

        with patch("backups.views.start_restore") as start:
            views._run_restore_in_thread(restore.id)

        start.assert_called_once()
        assert start.call_args.args == (backup_run,)
        assert start.call_args.kwargs == {"existing_run": restore}

    def test_restore_thread_missing_run_is_a_noop(self, db):
        with patch("backups.views.start_restore") as start:
            views._run_restore_in_thread(999)

        start.assert_not_called()

    def test_restore_thread_swallows_engine_errors(self, backup_run):
        restore = _restore(backup_run)
        failing = MagicMock(side_effect=RuntimeError("engine down"))

        with patch("backups.views.start_restore", failing):
            views._run_restore_in_thread(restore.id)  # must not raise

        failing.assert_called_once()
