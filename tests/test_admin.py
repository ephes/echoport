"""
Tests for the Django admin configuration.
"""

import re
from pathlib import Path

import pytest
from django import forms
from django.contrib.admin.sites import AdminSite
from django.contrib.auth.models import User
from django.test import RequestFactory, override_settings

from backups.admin import BackupTargetAdmin, BackupTargetAdminForm
from backups.models import BackupTarget

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture
def admin_site():
    return AdminSite()


@pytest.fixture
def admin_user(db):
    return User.objects.create_superuser("admin", "admin@example.com", "password")


@pytest.mark.django_db
class TestBackupTargetAdminForm:
    """Tests for the BackupTargetAdminForm."""

    def test_labels_match_the_documented_field_names(self, admin_user):
        """docs/adding-backup-targets.md names the fields by their admin labels."""
        table = (ROOT / "docs/adding-backup-targets.md").read_text().split("## Field Reference", 1)[1]
        documented = re.findall(r"^\| ([^|]+?) \|", table.split("\n## ", 1)[0], re.M)
        documented = {name for name in documented if not name.startswith(("Field", "---"))}
        request = RequestFactory().get("/")
        request.user = admin_user
        model_admin = BackupTargetAdmin(BackupTarget, AdminSite())
        labels = {str(field.label) for field in model_admin.get_form(request)().fields.values()}
        # Shown read-only, so not part of the form
        labels |= {"Created at", "Updated at"}

        assert "Database path" in documented
        assert documented <= labels

    def test_form_converts_list_to_textarea(self):
        """Valid list should be converted to newline-separated text."""
        target = BackupTarget.objects.create(
            name="test",
            fastdeploy_service="test-service",
            service_name="test.service",
            db_path="/home/test/db.sqlite3",
            backup_files=["/home/test/a.txt", "/home/test/b.txt"],
        )
        form = BackupTargetAdminForm(instance=target)
        assert form.fields["backup_files_text"].initial == "/home/test/a.txt\n/home/test/b.txt"

    def test_form_handles_empty_list(self):
        """Empty list should result in empty textarea."""
        target = BackupTarget.objects.create(
            name="test",
            fastdeploy_service="test-service",
            service_name="test.service",
            db_path="/home/test/db.sqlite3",
            backup_files=[],
        )
        form = BackupTargetAdminForm(instance=target)
        # Initial is not set for empty, so it's None or empty
        assert not form.fields["backup_files_text"].initial

    def test_form_handles_falsy_backup_files(self):
        """Falsy values (empty list) should result in empty textarea."""
        target = BackupTarget.objects.create(
            name="test",
            fastdeploy_service="test-service",
            service_name="test.service",
            db_path="/home/test/db.sqlite3",
            backup_files=[],  # Empty list is falsy
        )

        form = BackupTargetAdminForm(instance=target)
        # Empty list should result in no initial value
        assert not form.fields["backup_files_text"].initial

    def test_form_handles_non_list_legacy_data(self):
        """Non-list value (legacy/corrupt data) should be coerced to string."""
        target = BackupTarget.objects.create(
            name="test",
            fastdeploy_service="test-service",
            service_name="test.service",
            db_path="/home/test/db.sqlite3",
        )
        # Set invalid data via update to bypass validation
        BackupTarget.objects.filter(pk=target.pk).update(backup_files="a string value")
        target.refresh_from_db()

        # Form should not crash
        form = BackupTargetAdminForm(instance=target)
        # Should coerce to string for remediation
        assert form.fields["backup_files_text"].initial == "a string value"

    def test_form_handles_list_with_non_string_items(self):
        """List with non-string items should be coerced to strings."""
        target = BackupTarget.objects.create(
            name="test",
            fastdeploy_service="test-service",
            service_name="test.service",
            db_path="/home/test/db.sqlite3",
        )
        # Set invalid data via raw SQL or update
        # JSONField stores [1, 2, 3] as valid JSON
        BackupTarget.objects.filter(pk=target.pk).update(backup_files=[1, "/home/test/b.txt", None])
        target.refresh_from_db()

        # Form should not crash
        form = BackupTargetAdminForm(instance=target)
        # Non-strings coerced
        assert "1" in form.fields["backup_files_text"].initial
        assert "/home/test/b.txt" in form.fields["backup_files_text"].initial
        assert "None" in form.fields["backup_files_text"].initial

    def test_form_textarea_to_list_conversion(self):
        """Textarea input should be converted to list on clean."""
        form = BackupTargetAdminForm(data={
            "name": "test",
            "fastdeploy_service": "test-service",
            "target_mode": "generic_paths",
            "service_name": "test.service",
            "db_path": "/home/test/db.sqlite3",
            "backup_files_text": "/home/test/a.txt\n/home/test/b.txt",
            "backup_files": "[]",  # Hidden field
            "status": "active",
            "retention_days": 30,
            "timeout_seconds": 600,
            "storage_bucket": "backups",
        })
        assert form.is_valid(), form.errors
        assert form.cleaned_data["backup_files"] == ["/home/test/a.txt", "/home/test/b.txt"]

    def test_form_textarea_strips_empty_lines(self):
        """Empty lines in textarea should be ignored."""
        form = BackupTargetAdminForm(data={
            "name": "test",
            "fastdeploy_service": "test-service",
            "target_mode": "generic_paths",
            "service_name": "test.service",
            "db_path": "/home/test/db.sqlite3",
            "backup_files_text": "/home/test/a.txt\n\n/home/test/b.txt\n",
            "backup_files": "[]",
            "status": "active",
            "retention_days": 30,
            "timeout_seconds": 600,
            "storage_bucket": "backups",
        })
        assert form.is_valid(), form.errors
        assert form.cleaned_data["backup_files"] == ["/home/test/a.txt", "/home/test/b.txt"]

    def test_form_validates_paths_in_textarea(self):
        """Invalid paths in textarea should cause validation error."""
        form = BackupTargetAdminForm(data={
            "name": "test",
            "fastdeploy_service": "test-service",
            "target_mode": "generic_paths",
            "service_name": "test.service",
            "db_path": "/home/test/db.sqlite3",
            "backup_files_text": "/home/test/a.txt\n/etc/passwd",  # /etc not allowed
            "backup_files": "[]",
            "status": "active",
            "retention_days": 30,
            "timeout_seconds": 600,
            "storage_bucket": "backups",
        })
        assert not form.is_valid()
        assert "backup_files_text" in form.errors

    def test_form_requires_backup_source(self):
        """Form should require at least one of db_path or backup_files."""
        form = BackupTargetAdminForm(data={
            "name": "test",
            "fastdeploy_service": "test-service",
            "target_mode": "generic_paths",
            "service_name": "test.service",
            "db_path": "",
            "backup_files_text": "",
            "backup_files": "[]",
            "status": "active",
            "retention_days": 30,
            "timeout_seconds": 600,
            "storage_bucket": "backups",
        })
        assert not form.is_valid()
        assert "__all__" in form.errors or "at least one" in str(form.errors).lower()


@pytest.mark.django_db
class TestServiceTokenField:
    """Tests for service_token field in admin form."""

    def test_service_token_renders_as_password_input(self):
        """service_token should use PasswordInput widget."""
        form = BackupTargetAdminForm()
        widget = form.fields["service_token"].widget
        assert isinstance(widget, forms.PasswordInput)

    def test_service_token_renders_existing_value(self):
        """PasswordInput with render_value=True should include existing value."""
        target = BackupTarget.objects.create(
            name="test",
            fastdeploy_service="test-service",
            service_name="test.service",
            db_path="/home/test/db.sqlite3",
            service_token="my-secret-token",
        )
        form = BackupTargetAdminForm(instance=target)
        html = str(form["service_token"])
        assert 'type="password"' in html
        assert "my-secret-token" in html

    def test_has_service_token_display(self, admin_site):
        """has_service_token should return True when token is set."""
        admin = BackupTargetAdmin(BackupTarget, admin_site)
        target = BackupTarget(service_token="some-token")
        assert admin.has_service_token(target) is True

        target_empty = BackupTarget(service_token="")
        assert admin.has_service_token(target_empty) is False

    @override_settings(FASTDEPLOY_ENDPOINTS={
        "staging": {"base_url": "https://staging.example.com"},
    })
    def test_form_accepts_endpoint_without_token_when_service_token_set(self):
        """Endpoint with no token should be accepted when service_token is provided."""
        form = BackupTargetAdminForm(data={
            "name": "test",
            "fastdeploy_service": "test-service",
            "target_mode": "generic_paths",
            "fastdeploy_endpoint_key": "staging",
            "service_token": "my-jwt-token",
            "service_name": "test.service",
            "db_path": "/home/test/db.sqlite3",
            "backup_files_text": "",
            "backup_files": "[]",
            "status": "active",
            "retention_days": 30,
            "timeout_seconds": 600,
            "storage_bucket": "backups",
        })
        assert form.is_valid(), form.errors


@pytest.mark.django_db
class TestBackupTargetAdmin:
    """Tests for BackupTargetAdmin."""

    def test_delete_permission_blocked(self, admin_site, admin_user):
        """Delete permission should be blocked."""
        from django.test import RequestFactory

        admin = BackupTargetAdmin(BackupTarget, admin_site)
        request = RequestFactory().get("/")
        request.user = admin_user

        assert admin.has_delete_permission(request) is False

        # Also test with an object
        target = BackupTarget.objects.create(
            name="test",
            fastdeploy_service="test-service",
            service_name="test.service",
            db_path="/home/test/db.sqlite3",
        )
        assert admin.has_delete_permission(request, target) is False

    def test_form_service_owned_allows_empty_sources(self):
        """service_owned mode should allow empty db_path and backup_files."""
        form = BackupTargetAdminForm(data={
            "name": "test-owned",
            "fastdeploy_service": "test-service",
            "target_mode": "service_owned",
            "service_name": "",
            "db_path": "",
            "backup_files_text": "",
            "backup_files": "[]",
            "status": "active",
            "retention_days": 30,
            "timeout_seconds": 600,
            "storage_bucket": "backups",
        })
        assert form.is_valid(), form.errors


@pytest.mark.django_db
class TestBackupRunAdmin:
    """Tests for BackupRunAdmin (read-only)."""

    def test_add_permission_blocked(self, admin_site, admin_user):
        """Add permission should be blocked."""
        from django.test import RequestFactory
        from backups.admin import BackupRunAdmin
        from backups.models import BackupRun

        admin = BackupRunAdmin(BackupRun, admin_site)
        request = RequestFactory().get("/")
        request.user = admin_user

        assert admin.has_add_permission(request) is False

    def test_change_permission_blocked(self, admin_site, admin_user):
        """Change permission should be blocked."""
        from django.test import RequestFactory
        from backups.admin import BackupRunAdmin
        from backups.models import BackupRun

        admin = BackupRunAdmin(BackupRun, admin_site)
        request = RequestFactory().get("/")
        request.user = admin_user

        assert admin.has_change_permission(request) is False

    def test_delete_permission_blocked(self, admin_site, admin_user):
        """Delete permission should be blocked."""
        from django.test import RequestFactory
        from backups.admin import BackupRunAdmin
        from backups.models import BackupRun

        admin = BackupRunAdmin(BackupRun, admin_site)
        request = RequestFactory().get("/")
        request.user = admin_user

        assert admin.has_delete_permission(request) is False


@pytest.mark.django_db
class TestRestoreRunAdmin:
    """Tests for RestoreRunAdmin (read-only)."""

    def test_scratch_destination(self, client, admin_user):
        from django.urls import reverse
        from backups.models import BackupRun, RestoreRun

        target = BackupTarget.objects.create(name="test", fastdeploy_service="test", service_name="test.service", db_path="/home/test/db")
        backup = BackupRun.objects.create(target=target, status="success")
        run = RestoreRun.objects.create(
            target=target, backup_run=backup, destination="scratch", status="success",
            verification={"kept": True, "cleaned": False},
        )
        client.force_login(admin_user)
        html = client.get(reverse("admin:backups_restorerun_change", args=[run.pk])).content.decode()
        assert "Scratch (kept)" in html
        assert "removed again" not in html

    def test_all_permissions_blocked(self, admin_site, admin_user):
        """All modification permissions should be blocked."""
        from django.test import RequestFactory
        from backups.admin import RestoreRunAdmin
        from backups.models import RestoreRun

        admin = RestoreRunAdmin(RestoreRun, admin_site)
        request = RequestFactory().get("/")
        request.user = admin_user

        assert admin.has_add_permission(request) is False
        assert admin.has_change_permission(request) is False
        assert admin.has_delete_permission(request) is False
