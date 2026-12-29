import json
from types import SimpleNamespace

import pytest


@pytest.fixture(scope="session")
def lock_dir(tmp_path_factory):
    return tmp_path_factory.mktemp("locks")


@pytest.fixture(autouse=True)
def own_lock_files(settings, lock_dir):
    """
    Keep the scheduler and cleanup lock files out of /tmp.

    Without ECHOPORT_CACHE_DIR every process on the machine shares them, so
    test runs in two checkouts found each other's lock and skipped the work
    under test.
    """
    settings.ECHOPORT_CACHE_DIR = str(lock_dir)


@pytest.fixture
def backup_target(db):
    """Create a test backup target."""
    from backups.models import BackupTarget

    return BackupTarget.objects.create(
        name="test-target",
        description="Test backup target",
        fastdeploy_service="echoport-backup",
        service_name="test-target.service",
        db_path="/tmp/test.db",
        backup_files=["/tmp/test.txt"],
        schedule="0 2 * * *",
        status="active",
    )


def running_status(deployment_id: int = 7):
    """A FastDeploy deployment that has not finished yet."""
    from backups.fastdeploy_client import DeploymentStatus

    return DeploymentStatus(
        id=deployment_id,
        service_id=1,
        started="2026-01-01T00:00:00",
        finished=None,
        steps=[{"name": "start", "state": "running", "message": ""}],
    )


def finished_status(steps: list[dict], deployment_id: int = 7):
    """A finished FastDeploy deployment with the given steps."""
    from backups.fastdeploy_client import DeploymentStatus

    return DeploymentStatus(
        id=deployment_id,
        service_id=1,
        started="2026-01-01T00:00:00",
        finished="2026-01-01T00:01:00",
        steps=steps,
    )


def result_step(payload: dict, state: str = "success") -> dict:
    """A step whose message carries an ECHOPORT_RESULT payload."""
    return {
        "name": "result",
        "state": state,
        "message": "ECHOPORT_RESULT:" + json.dumps(payload),
    }


class FakeFastDeploy:
    """
    In-memory stand-in for FastDeployClient.

    Scripted with a deployment id (or a start error) and a sequence of
    status responses. Each entry is a DeploymentStatus to return or an
    exception to raise; once the sequence is exhausted the last entry is
    repeated (an empty sequence means "still running"). Result parsing
    uses the real ECHOPORT_RESULT parser. ``clock`` is the time the engines
    see: sleeping advances it, and so does every poll by ``poll_seconds``.
    """

    def __init__(self):
        self.deployment_id = 7
        self.start_error: Exception | None = None
        self.statuses: list = []
        self.client_kwargs: list[dict] = []
        self.started: list[tuple[str, dict]] = []
        self.polled: list[int] = []
        self.sleeps: list[float] = []
        self.clock = 0.0
        self.poll_seconds = 0.0
        self.exited = 0

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.clock += seconds

    # Used in place of the FastDeployClient class: "constructing" returns self.
    def __call__(self, base_url=None, service_token=None, timeout=30.0):
        self.client_kwargs.append({"base_url": base_url, "service_token": service_token})
        return self

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.exited += 1

    def start_deployment(self, service_name, context=None):
        self.started.append((service_name, context))
        if self.start_error is not None:
            raise self.start_error
        return self.deployment_id

    def get_deployment_status(self, deployment_id):
        self.polled.append(deployment_id)
        self.clock += self.poll_seconds
        if not self.statuses:
            response = running_status(deployment_id)
        elif len(self.statuses) == 1:
            response = self.statuses[0]
        else:
            response = self.statuses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response

    @staticmethod
    def parse_echoport_result(steps):
        from backups.fastdeploy_client import FastDeployClient

        return FastDeployClient.parse_echoport_result(steps)


@pytest.fixture
def fake_fastdeploy(monkeypatch, settings):
    """Replace FastDeployClient and the clock of both engines with a scripted fake."""
    fake = FakeFastDeploy()
    settings.FASTDEPLOY_POLL_INTERVAL = 1
    monkeypatch.setattr("backups.backup_engine.FastDeployClient", fake)
    monkeypatch.setattr("backups.restore_engine.FastDeployClient", fake)
    monkeypatch.setattr(
        "backups.fastdeploy_client.time",
        SimpleNamespace(sleep=fake.sleep, monotonic=lambda: fake.clock),
    )
    return fake


@pytest.fixture(autouse=True)
def keep_test_transaction_connection(monkeypatch):
    """
    Keep the test's database connection open while its test transaction runs.

    The engines and view thread bodies close the connection
    (close_old_connections(), connection.close()) because in production they
    run in their own thread. Called directly from a test they would close the
    connection that holds the test transaction, and every later query fails.
    SQLite never notices: Django does not close in-memory SQLite connections.
    This makes close() a no-op inside an atomic block on any database, so the
    suite behaves the same on PostgreSQL. Outside an atomic block (tests with
    transaction=True) and in other threads, close() still closes.
    """
    from django.db import connections

    conn = connections["default"]
    real_close = conn.close

    def close():
        if not conn.in_atomic_block:
            real_close()

    monkeypatch.setattr(conn, "close", close)
