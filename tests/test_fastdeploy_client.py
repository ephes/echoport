"""
Tests for how the FastDeploy client reads answers, over a mocked transport.
"""

import httpx
import pytest

from backups.fastdeploy_client import (
    DeploymentNotFoundError,
    DeploymentStartError,
    FastDeployClient,
    FastDeployError,
)

DEPLOYMENT = {"id": 7, "service_id": 1, "started": "x", "finished": None, "steps": []}


@pytest.fixture
def client():
    """A client whose server answers with ``client.answer`` (a response or an exception)."""

    def handler(request):
        if isinstance(client.answer, Exception):
            raise client.answer
        return client.answer

    client = FastDeployClient(base_url="http://fastdeploy", service_token="t")
    client._client = httpx.Client(base_url=client.base_url, transport=httpx.MockTransport(handler))
    return client


@pytest.mark.parametrize("answer", [
    httpx.Response(200, text="<html>"),
    httpx.Response(200, content=b"\xff\xfe\xfa"),
    httpx.Response(200, json=["x"]),
    httpx.Response(200, json={"status": "ok"}),
    httpx.Response(200, json={**DEPLOYMENT, "id": 8, "finished": "x"}),
    httpx.Response(200, json={**DEPLOYMENT, "steps": None}),
    httpx.Response(200, json={**DEPLOYMENT, "steps": ["x"]}),
    httpx.Response(502),
    httpx.ReadTimeout("slow"),
])
def test_unusable_status_answer_is_a_transient_error(client, answer):
    client.answer = answer
    with pytest.raises(FastDeployError) as error:
        client.get_deployment_status(7)
    assert not isinstance(error.value, DeploymentNotFoundError)


def test_status_answers(client):
    client.answer = httpx.Response(200, json=DEPLOYMENT)
    assert client.get_deployment_status(7).is_finished is False
    client.answer = httpx.Response(404)
    with pytest.raises(DeploymentNotFoundError):
        client.get_deployment_status(7)


@pytest.mark.parametrize(("answer", "unknown"), [
    (httpx.ReadTimeout("slow"), True),
    (httpx.RemoteProtocolError("server disconnected"), True),
    (httpx.Response(504), True),
    (httpx.Response(200, text="<html>"), True),
    (httpx.Response(200, json={"status": "ok"}), True),
    (httpx.Response(200, json={"id": "7"}), True),
    (httpx.ConnectError("refused"), False),
    (httpx.ConnectTimeout("slow"), False),
    (httpx.Response(409, json={"detail": "still running"}), False),
    (httpx.Response(500), False),
])
def test_start_error_says_whether_the_outcome_is_unknown(client, answer, unknown):
    client.answer = answer
    with pytest.raises(DeploymentStartError) as error:
        client.start_deployment("echoport-backup", {})
    assert ("outcome unknown" in str(error.value)) is unknown


def test_start_returns_the_deployment_id(client):
    client.answer = httpx.Response(200, json={"id": 7})
    assert client.start_deployment("echoport-backup", {}) == 7
