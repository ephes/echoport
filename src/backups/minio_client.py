"""
MinIO client wrapper using the mc CLI tool.

This module provides a thin wrapper around the MinIO mc CLI for operations
needed by the retention cleanup system. It matches the approach used in
the backup.py script which also shells out to mc for uploads.
"""

import json
import logging
import subprocess

from django.conf import settings

logger = logging.getLogger(__name__)


def _get_mc_path() -> str:
    """Get the path to the mc CLI tool."""
    return getattr(settings, "MINIO_MC_PATH", "/usr/local/bin/mc")


def _allowed_alias(alias: str) -> bool:
    """
    True for one of MINIO_ALIASES (a target's store).

    Retention names the alias per target. An alias mc does not have lists as
    empty and fails a delete with "Requested path ... not found", so a name
    outside the allowlist is refused before mc runs.
    """
    from backups.validation import get_storage_aliases

    if alias in get_storage_aliases():
        return True
    logger.error(f"Refusing mc alias {alias!r}: not one of MINIO_ALIASES")
    return False


_OBJECT_NOT_FOUND_MESSAGE = "object does not exist"


def _is_object_not_found_message(message: object) -> bool:
    """Exact, case-insensitive match on mc's "Object does not exist" text."""
    if not isinstance(message, str):
        return False
    return message.strip().rstrip(".").strip().lower() == _OBJECT_NOT_FOUND_MESSAGE


def _is_object_not_found_error(output: str) -> bool:
    """
    Check if mc --json output indicates an object-not-found error.

    Uses structured JSON parsing to accurately detect when deletion failed
    because the object was already deleted, without false positives for
    bucket/alias/host errors.

    Real mc (verified for releases from 2025-01 to 2026-09, including the
    production mc 2025-08-13) prints, with exit code 1:
    {"status":"error","error":{"message":"Failed to remove `minio/b/k`.",
     "cause":{"message":"Object does not exist","error":{}},"type":"error"}}

    An S3-style ``cause.error.Code == "NoSuchKey"`` is accepted as well.
    The message must equal "Object does not exist" (case-insensitive, a
    trailing "." ignored); a substring match is not enough, so an unknown
    alias ("Requested path ... not found") or a missing bucket
    ("Bucket `x` does not exist.") stays an error.

    Note: mc may emit non-JSON lines (warnings, progress) mixed with JSON.
    We parse each line separately and continue scanning on decode errors.
    """
    for line in output.strip().split("\n"):
        if not line:
            continue

        try:
            data = json.loads(line)
        except json.JSONDecodeError:
            # Non-JSON line (warning, progress, etc.) - skip and continue
            continue

        try:
            if data.get("status") == "error":
                error = data.get("error") or {}
                cause = error.get("cause") or {}
                cause_error = cause.get("error") or {}

                # S3 NoSuchKey error code
                if cause_error.get("Code") == "NoSuchKey":
                    return True

                if _is_object_not_found_message(cause.get("message")) or (
                    _is_object_not_found_message(error.get("message"))
                ):
                    return True
        except (KeyError, TypeError, AttributeError):
            # Malformed JSON structure - skip and continue
            continue

    return False


def delete_object(bucket: str, key: str, *, alias: str) -> bool:
    """
    Delete an object from MinIO.

    Args:
        bucket: The bucket name (e.g., "backups")
        key: The object key (e.g., "nyxmon/2026-01-28T02-00-00.tar.gz")
        alias: The mc alias of the target's store (one of MINIO_ALIASES)

    Returns:
        True if deletion succeeded or object already doesn't exist on that
        store, False otherwise
    """
    if not _allowed_alias(alias):
        return False
    mc_path = _get_mc_path()
    object_path = f"{alias}/{bucket}/{key}"

    try:
        result = subprocess.run(
            [mc_path, "rm", "--json", object_path],
            capture_output=True,
            text=True,
            timeout=60,
        )

        if result.returncode == 0:
            logger.info(f"Deleted object from MinIO: {object_path}")
            return True

        # Check for object-not-found using structured JSON output
        # This is idempotent - previous run may have deleted MinIO object
        # but failed to delete DB record
        #
        # Note: mc --json may emit to stdout or stderr depending on version,
        # so we check both streams for the NoSuchKey error
        if _is_object_not_found_error(result.stdout) or _is_object_not_found_error(result.stderr):
            logger.info(
                f"Object already deleted from MinIO (idempotent): {object_path}"
            )
            return True

        # Log the actual error for debugging
        logger.error(
            f"Failed to delete object from MinIO: {object_path} - "
            f"stdout: {result.stdout.strip()}, stderr: {result.stderr.strip()}"
        )
        return False

    except subprocess.TimeoutExpired:
        logger.error(f"Timeout deleting object from MinIO: {object_path}")
        return False
    except FileNotFoundError:
        logger.error(f"mc CLI not found at {mc_path}")
        return False
    except Exception as e:
        logger.error(f"Error deleting object from MinIO: {object_path} - {e}")
        return False


def list_prefix(bucket: str, prefix: str, *, alias: str) -> list[str] | None:
    """
    List object keys below ``<prefix>/`` (recursively) through ``alias``.

    Returns the keys (relative to the prefix), an empty list when nothing is
    stored below it, or None when mc fails or ``alias`` is not one of
    MINIO_ALIASES. mc also prints nothing and exits 0 when the alias is
    unknown to mc and the path is taken as a missing local directory, so an
    empty list alone does not prove the alias works.
    """
    if not _is_clean_key(prefix):
        logger.error(f"Refusing to list MinIO prefix {bucket}/{prefix!r}")
        return None
    if not _allowed_alias(alias):
        return None

    mc_path = _get_mc_path()
    folder = f"{alias}/{bucket}/{prefix}/"

    try:
        result = subprocess.run(
            [mc_path, "ls", "--recursive", "--json", folder],
            capture_output=True,
            text=True,
            timeout=120,
        )
    except subprocess.TimeoutExpired:
        logger.error(f"Timeout listing MinIO prefix: {folder}")
        return None
    except FileNotFoundError:
        logger.error(f"mc CLI not found at {mc_path}")
        return None
    except Exception as e:
        logger.error(f"Error listing MinIO prefix: {folder} - {e}")
        return None

    if result.returncode != 0:
        logger.error(
            f"Failed to list MinIO prefix: {folder} - "
            f"stdout: {result.stdout.strip()}, stderr: {result.stderr.strip()}"
        )
        return None

    keys = []
    for line in result.stdout.splitlines():
        if not line.strip():
            continue
        try:
            data = json.loads(line)
        except json.JSONDecodeError:
            logger.error(f"Unexpected mc ls output for {folder}: {line}")
            return None
        if not isinstance(data, dict) or data.get("status") != "success":
            logger.error(f"mc ls reported an error for {folder}: {line}")
            return None
        keys.append(str(data.get("key", "")))
    return keys


def _is_clean_key(key: str) -> bool:
    """
    True for a key without leading/trailing slash or empty, "." or ".." segments.

    Prefix operations act on exactly ``<key>/``; odd spellings such as
    ``a/b/`` are refused instead of normalized, so the shared-key check in
    cleanup and the mc path always mean the same prefix.
    """
    return bool(key) and all(seg not in ("", ".", "..") for seg in key.split("/"))


def delete_prefix(bucket: str, prefix: str, *, alias: str) -> bool:
    """
    Delete everything below ``<prefix>/`` through ``alias`` and verify the prefix is empty.

    ``mc rm`` on a prefix without a trailing slash and without ``--recursive``
    reports success but deletes nothing, so this runs
    ``mc rm --recursive --force <alias>/<bucket>/<prefix>/`` and then lists
    the prefix again. Returns True only when the listing is empty.
    """
    # At least <target>/<run>: an empty prefix would empty the bucket and a
    # single segment would remove every run of a target (and its rolling
    # current/ objects).
    if not _is_clean_key(prefix) or len(prefix.split("/")) < 2:
        logger.error(f"Refusing recursive delete of MinIO prefix {bucket}/{prefix!r}")
        return False
    if not _allowed_alias(alias):
        return False

    mc_path = _get_mc_path()
    folder = f"{alias}/{bucket}/{prefix}/"

    try:
        result = subprocess.run(
            [mc_path, "rm", "--recursive", "--force", "--json", folder],
            capture_output=True,
            text=True,
            timeout=600,
        )
    except subprocess.TimeoutExpired:
        logger.error(f"Timeout deleting MinIO prefix: {folder}")
        return False
    except FileNotFoundError:
        logger.error(f"mc CLI not found at {mc_path}")
        return False
    except Exception as e:
        logger.error(f"Error deleting MinIO prefix: {folder} - {e}")
        return False

    if result.returncode != 0:
        logger.error(
            f"Failed to delete MinIO prefix: {folder} - "
            f"stdout: {result.stdout.strip()}, stderr: {result.stderr.strip()}"
        )
        return False

    remaining = list_prefix(bucket, prefix, alias=alias)
    if remaining is None:
        return False
    if remaining:
        logger.error(
            f"MinIO prefix not empty after delete: {folder} "
            f"({len(remaining)} object(s) left, e.g. {remaining[0]})"
        )
        return False

    logger.info(f"Deleted prefix from MinIO: {folder}")
    return True


def object_exists(bucket: str, key: str, *, alias: str) -> bool:
    """
    Check if an object exists on the target's store (``mc stat``).

    Args:
        bucket: The bucket name (e.g., "backups")
        key: The object key (e.g., "nyxmon/2026-01-28T02-00-00.tar.gz")
        alias: The mc alias of the target's store (``BackupTarget.storage_alias``,
            one of MINIO_ALIASES); there is no default, so a check never falls
            back to MINIO_ALIAS for a target on another store

    Returns:
        True if the object exists, False otherwise (also for a refused alias)
    """
    if not _allowed_alias(alias):
        return False
    mc_path = _get_mc_path()
    object_path = f"{alias}/{bucket}/{key}"

    try:
        result = subprocess.run(
            [mc_path, "stat", "--json", object_path],
            capture_output=True,
            text=True,
            timeout=30,
        )

        # mc stat --json returns 0 if object exists, non-zero otherwise
        return result.returncode == 0

    except subprocess.TimeoutExpired:
        logger.error(f"Timeout checking object in MinIO: {object_path}")
        return False
    except FileNotFoundError:
        logger.error(f"mc CLI not found at {mc_path}")
        return False
    except Exception as e:
        logger.error(f"Error checking object in MinIO: {object_path} - {e}")
        return False


def stat_object(bucket: str, key: str, *, alias: str) -> tuple[str, int | None]:
    """Return file status and size. Unlike object_exists, preserve uncertainty."""
    if not _allowed_alias(alias):
        return "unknown", None
    try:
        result = subprocess.run(
            # --no-list: the default also returns objects that merely start with
            # the key, and reports an alias unknown to mc as a missing object.
            [_get_mc_path(), "stat", "--no-list", "--json", f"{alias}/{bucket}/{key}"],
            capture_output=True,
            text=True,
            timeout=30,
        )
        # Accept exactly one response. mc may pretty-print it or send errors
        # to stderr. Mixed diagnostics are ambiguous.
        data = json.loads(result.stdout + "\n" + result.stderr)
    except (OSError, subprocess.TimeoutExpired, ValueError, RecursionError):
        return "unknown", None

    if not isinstance(data, dict):
        return "unknown", None
    if result.returncode == 1 and data.get("status") == "error":
        if _stat_reports_missing(data.get("error")):
            # A media key is a prefix: no object, but the backup may be there.
            below = list_prefix(bucket, key, alias=alias)
            return ("missing" if below == [] else "unknown"), None

    size = data.get("size")
    if (
        result.returncode == 0
        and data.get("status") == "success"
        and data.get("type") == "file"
        and data.get("name") == key.rsplit("/", 1)[-1]
        # mc may interpret an unknown alias as a local path.
        and isinstance(data.get("etag"), str)
        and data["etag"].strip()
        and not data.get("deleteMarker")
        and type(size) is int
        and size >= 0
    ):
        return "ok", size
    return "unknown", None


def _stat_reports_missing(error: object) -> bool:
    if not isinstance(error, dict):
        return False
    cause = error.get("cause", {})
    if not isinstance(cause, dict):
        return False
    details = cause.get("error", {})
    if not isinstance(details, dict):
        return False
    if "Code" in details:
        return details["Code"] == "NoSuchKey"
    return _is_object_not_found_message(cause.get("message", error.get("message")))
