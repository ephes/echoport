"""Read-only inventory of recent successful single-object backups."""

from collections import Counter

from django.core.management.base import BaseCommand, CommandError, CommandParser

from backups.minio_client import _is_clean_key, stat_object
from backups.models import BackupRun, BackupRunStatus, BackupTarget, exact_name_hint


def _check(run: BackupRun, alias: str) -> tuple[str, str]:
    bucket, key = run.storage_bucket, run.storage_key
    if not (
        _is_clean_key(bucket)
        and "/" not in bucket
        and bucket.isprintable()
        and bucket == bucket.strip()
    ):
        return "incomplete", "invalid storage_bucket"
    if not (
        _is_clean_key(key)
        and key.isprintable()
        and key == key.strip()
        and len(key) <= 500
        and len(key.encode()) <= 1024
    ):
        return "incomplete", "invalid storage_key"
    if run.size_bytes is None or run.size_bytes < 0:
        return "incomplete", "invalid size_bytes"

    status, size = stat_object(bucket, key, alias=alias)
    if status != "ok":
        return status, ""
    if size != run.size_bytes:
        return "mismatch", f"expected={run.size_bytes} actual={size}"
    return "ok", f"bytes={size}"


class Command(BaseCommand):
    help = (
        "Check that the latest N successful backups exist as files of the recorded size"
    )

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument("target", help="Exact backup target name")
        parser.add_argument(
            "--limit",
            type=int,
            default=3,
            help="Number of successes required (default 3)",
        )

    def handle(self, *args, **options) -> None:
        name, limit = options["target"], options["limit"]
        if limit < 1:
            raise CommandError("--limit must be positive")
        try:
            target = BackupTarget.objects.get(name=name)
        except BackupTarget.DoesNotExist:
            raise CommandError(f"Target not found: {name}.{exact_name_hint(name)}")
        alias = target.storage_alias
        self.stdout.write(
            f"target={name} status={target.status} alias={alias or 'paused'} requested={limit}"
        )
        if not alias:
            raise CommandError(
                "Storage checks paused for this target (empty storage alias)."
            )

        runs = list(
            target.runs.filter(
                status=BackupRunStatus.SUCCESS,
                finished_at__isnull=False,
                deletion_pending_at__isnull=True,
            ).order_by("-finished_at", "-pk")[:limit]
        )

        # Buffer until we know no store switch invalidated the observations.
        # Never hold a database transaction or block cleanup across mc calls.
        results = []
        current = BackupTarget.objects.filter(
            pk=target.pk, storage_alias=alias, updated_at=target.updated_at
        )
        for run in runs:
            if not current.exists():
                break
            results.append(_check(run, alias))
        if len(results) != len(runs) or not current.exists():
            results = [("unknown", "target changed; retry")] * len(runs)

        counts: Counter[str] = Counter()
        confirmed = set()  # Runs sharing an archive are one recovery point.
        for run, (status, detail) in zip(runs, results, strict=True):
            counts[status] += 1
            if status == "ok":
                confirmed.add((run.storage_bucket, run.storage_key))
            self.stdout.write(f"run={run.pk} {status} {detail}".rstrip())
        summary = " ".join(
            f"{key}={counts[key]}"
            for key in ("ok", "missing", "mismatch", "unknown", "incomplete")
        )
        self.stdout.write(f"selected={len(runs)} {summary}")
        if len(confirmed) != limit:
            raise CommandError("Could not confirm all requested backup objects.")
