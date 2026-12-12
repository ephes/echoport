import json
import subprocess
from io import StringIO
from unittest.mock import Mock

import pytest
from django.core.management import call_command
from django.core.management.base import CommandError
from django.utils import timezone

from backups.models import BackupRun, BackupTarget


def archive(target, **changes):
    values = dict(
        status="success",
        finished_at=timezone.now(),
        storage_bucket="old",
        storage_key="demo/run.tar",
        size_bytes=42,
        checksum_sha256="a" * 64,
    )
    return BackupRun.objects.create(target=target, **(values | changes))


def success(**changes):
    data = dict(status="success", type="file", name="run.tar", size=42, etag="abc")
    return subprocess.CompletedProcess([], 0, json.dumps(data | changes, indent=1), "")


def failure(message, code=None, *, stderr=False):
    cause = {"message": message, "error": {"Code": code} if code else {}}
    raw = json.dumps({"status": "error", "error": {"cause": cause}})
    return subprocess.CompletedProcess(
        [], 1, "" if stderr else raw, raw if stderr else ""
    )


def listing(*keys, returncode=0):
    lines = [json.dumps({"status": "success", "key": key}) for key in keys]
    return subprocess.CompletedProcess([], returncode, "\n".join(lines), "")


@pytest.fixture
def mc(monkeypatch, settings):
    settings.MINIO_ALIAS = "minio"
    settings.MINIO_ALIASES = ["minio", "rustfs"]
    settings.MINIO_MC_PATH = "/bin/mock-mc"
    process = Mock(return_value=success())
    monkeypatch.setattr("backups.minio_client.subprocess.run", process)
    return process


def check(target, limit=1, *, green=False):
    output = StringIO()
    if green:
        call_command("check_backup_objects", target.name, limit=limit, stdout=output)
    else:
        with pytest.raises(CommandError):
            call_command(
                "check_backup_objects", target.name, limit=limit, stdout=output
            )
    return output.getvalue()


def test_selection_and_store(backup_target, mc):
    now = timezone.now()
    archive(backup_target, finished_at=now, storage_key="older")
    latest = archive(backup_target, finished_at=now, size_bytes=0)
    archive(backup_target, status="failed")
    archive(backup_target, deletion_pending_at=now)
    archive(backup_target, finished_at=None)
    other = BackupTarget.objects.create(
        name="other",
        service_name="other",
        db_path="/tmp/other.db",
        fastdeploy_service="other",
    )
    archive(other)
    mc.return_value = success(size=0)
    for alias in ("minio", "rustfs"):
        BackupTarget.objects.filter(pk=backup_target.pk).update(storage_alias=alias)
        out = check(backup_target, green=True)
        assert f"run={latest.pk} ok" in out and "ok=1" in out
        mc.assert_called_once_with(
            [
                "/bin/mock-mc",
                "stat",
                "--no-list",
                "--json",
                f"{alias}/old/demo/run.tar",
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )
        mc.reset_mock()


def test_counts_and_continue(backup_target, mc):
    for _ in range(5):
        archive(backup_target)
    archive(backup_target, storage_key="")
    mc.side_effect = [
        failure("Object does not exist."),
        listing(),
        failure("", "NoSuchKey", stderr=True),
        listing(),
        failure("Bucket `old` does not exist."),
        success(size=43),
        success(),
    ]
    out = check(backup_target, 6)
    assert "ok=1 missing=2 mismatch=1 unknown=1 incomplete=1" in out
    assert "expected=42 actual=43" in out
    assert mc.call_count == 7


@pytest.mark.parametrize(
    "response",
    [
        failure("Requested path not found"),
        failure("Access denied", "AccessDenied"),
        failure("Object does not exist", "NoSuchBucket"),
        subprocess.TimeoutExpired("mc", 30),
        FileNotFoundError(),
        success(size=True),
        success(size=-1),
        success(size="42"),
        success(name="run.tar.old"),
        success(type="folder"),
        success(etag=""),
        success(deleteMarker=True),
        success(status="error"),
        subprocess.CompletedProcess([], 0, "{}", ""),
        subprocess.CompletedProcess([], 0, success().stdout * 2, ""),
        subprocess.CompletedProcess([], 1, "private diagnostic", ""),
        subprocess.CompletedProcess(
            [], 1, failure("Object does not exist").stdout, "another error"
        ),
    ],
)
def test_ambiguous_is_never_missing(backup_target, mc, response):
    archive(backup_target)
    mc.side_effect = [response]
    out = check(backup_target)
    assert "missing=0 mismatch=0 unknown=1" in out
    assert "private diagnostic" not in out


@pytest.mark.parametrize(
    "below", [listing("manifest.json"), listing(returncode=1)], ids=["folder", "error"]
)
def test_missing_needs_an_empty_prefix(backup_target, mc, below):
    archive(backup_target)
    mc.side_effect = [failure("Object does not exist"), below]
    assert "missing=0 mismatch=0 unknown=1" in check(backup_target)


def test_runs_sharing_an_archive_count_once(backup_target, mc):
    archive(backup_target)
    archive(backup_target)
    assert "selected=2 ok=2" in check(backup_target, 2)
    archive(backup_target, storage_bucket="new")
    assert "selected=2 ok=2" in check(backup_target, 2, green=True)


@pytest.mark.parametrize(
    "changes",
    [
        {"storage_bucket": ""},
        {"storage_bucket": "../old"},
        {"storage_key": "demo/../bad"},
        {"size_bytes": None},
        {"size_bytes": -1},
    ],
)
def test_incomplete(backup_target, mc, changes):
    archive(backup_target, **changes)
    assert "incomplete=1" in check(backup_target)
    mc.assert_not_called()


@pytest.mark.parametrize("alias", ["", "other"])
def test_no_fallback(backup_target, mc, alias):
    BackupTarget.objects.filter(pk=backup_target.pk).update(storage_alias=alias)
    archive(backup_target)
    assert ("paused" if not alias else "unknown=1") in check(backup_target)
    mc.assert_not_called()


def test_alias_change_invalidates_batch(backup_target, mc):
    archive(backup_target)
    archive(backup_target)

    def switch(*args, **kwargs):
        BackupTarget.objects.filter(pk=backup_target.pk).update(storage_alias="rustfs")
        return failure("Object does not exist")

    mc.side_effect = switch
    out = check(backup_target, 2)
    assert "missing=0 mismatch=0 unknown=2" in out
    assert mc.call_count == 2  # stat and listing of the first run only


def test_short_inventory_and_invalid_limit(backup_target, mc):
    assert "selected=0" in check(backup_target)
    check(backup_target, 0)
    mc.assert_not_called()
    archive(backup_target)
    assert "selected=1" in check(backup_target, 2)


def test_paused_schedule_reports_inventory_without_writes(backup_target, mc):
    from django.db import connection
    from django.test.utils import CaptureQueriesContext

    BackupTarget.objects.filter(pk=backup_target.pk).update(status="paused")
    archive(backup_target)
    with CaptureQueriesContext(connection) as queries:
        assert "status=paused" in check(backup_target, green=True)
    assert all(query["sql"].startswith("SELECT") for query in queries)
