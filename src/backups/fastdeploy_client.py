"""
FastDeploy API client for Echoport.

Provides synchronous HTTP client for triggering deployments and polling status.
"""

import json
import logging
import re
import time
from dataclasses import dataclass, field
from typing import Any

import httpx
from django.conf import settings

logger = logging.getLogger(__name__)

# Consecutive 404 answers after which a deployment counts as gone (a minute at
# the default poll interval). A proxy in front of a restarting FastDeploy can
# answer 404 for a deployment that is still running.
MAX_NOT_FOUND_ANSWERS = 12


class FastDeployError(Exception):
    """Base exception for FastDeploy client errors."""

    pass


class DeploymentStartError(FastDeployError):
    """Failed to start a deployment."""

    pass


class DeploymentNotFoundError(FastDeployError):
    """Deployment not found."""

    pass


class EndpointConfigError(FastDeployError):
    """FastDeploy endpoint configuration error."""

    pass


def get_fastdeploy_config(
    endpoint_key: str | None = None,
    service_name: str | None = None,
    token_override: str | None = None,
) -> dict[str, str | None]:
    """
    Get FastDeploy endpoint configuration for the given key and service.

    Args:
        endpoint_key: Key to look up in FASTDEPLOY_ENDPOINTS setting.
                      If None or empty, returns default config.
        service_name: FastDeploy service name to look up in service_tokens.
                      If provided and a matching token exists, it overrides
                      the default endpoint token.
        token_override: If truthy, overrides all other token resolution.
                        Used by BackupTarget.service_token field.

    Returns:
        Dict with 'base_url' and 'token' keys.
        Values may be None to use FastDeployClient defaults.

    Raises:
        EndpointConfigError: If endpoint_key is set but not found or incomplete.

    Configuration format:
        FASTDEPLOY_ENDPOINTS = {
            "staging": {
                "base_url": "https://...",
                "token": "default-token",  # Fallback token
                "service_tokens": {        # Optional: per-service tokens
                    "my-backup-service": "service-specific-token",
                }
            }
        }
    """
    if endpoint_key:
        endpoints = getattr(settings, "FASTDEPLOY_ENDPOINTS", {})
        if endpoint_key not in endpoints:
            raise EndpointConfigError(
                f"FastDeploy endpoint key '{endpoint_key}' not found in settings. "
                f"Available endpoints: {list(endpoints.keys()) or '(none)'}. "
                "Configure FASTDEPLOY_ENDPOINTS or remove the endpoint key from the target."
            )

        endpoint = endpoints[endpoint_key]
        base_url = endpoint.get("base_url")

        # If token_override is provided, use it directly
        if token_override:
            if not base_url:
                raise EndpointConfigError(
                    f"FastDeploy endpoint '{endpoint_key}' is incomplete: "
                    "missing base_url. "
                    "Check FASTDEPLOY_ENDPOINTS configuration."
                )
            return {"base_url": base_url, "token": token_override}

        # Look up service-specific token first, fall back to default token
        token = None
        service_tokens = endpoint.get("service_tokens", {})

        # Validate service_tokens type (could be null from YAML)
        if service_tokens is None:
            service_tokens = {}
        elif not isinstance(service_tokens, dict):
            raise EndpointConfigError(
                f"FastDeploy endpoint '{endpoint_key}' has invalid service_tokens: "
                f"expected dict, got {type(service_tokens).__name__}. "
                "Check FASTDEPLOY_ENDPOINTS configuration."
            )

        if service_name and service_name in service_tokens:
            token = service_tokens[service_name]
            logger.debug(f"Using service-specific token for '{service_name}'")
        else:
            token = endpoint.get("token")
            if service_name and service_tokens:
                logger.debug(
                    f"No service token for '{service_name}', using default token. "
                    f"Available service tokens: {list(service_tokens.keys())}"
                )

        if not base_url or not token:
            missing = []
            if not base_url:
                missing.append("base_url")
            if not token:
                if service_name:
                    missing.append(f"token (no default and no service_tokens['{service_name}'])")
                else:
                    missing.append("token")
            raise EndpointConfigError(
                f"FastDeploy endpoint '{endpoint_key}' is incomplete: "
                f"missing {', '.join(missing)}. "
                "Check FASTDEPLOY_ENDPOINTS configuration."
            )

        return {"base_url": base_url, "token": token}

    # No endpoint key: token_override or defaults
    if token_override:
        return {"base_url": None, "token": token_override}

    return {"base_url": None, "token": None}


@dataclass
class DeploymentStatus:
    """Status of a FastDeploy deployment."""

    id: int
    service_id: int
    started: str | None
    finished: str | None
    steps: list[dict[str, Any]]

    @property
    def is_finished(self) -> bool:
        return self.finished is not None

    @property
    def is_successful(self) -> bool:
        if not self.is_finished:
            return False
        # Check if all steps completed successfully
        for step in self.steps:
            if step.get("state") not in ("success", "skipped"):
                return False
        return True

    @property
    def failed_step(self) -> dict[str, Any] | None:
        """Return the first failed step, if any."""
        for step in self.steps:
            if step.get("state") == "failure":
                return step
        return None


def _string_list(value: Any) -> list[str]:
    """A list of short strings from a result field, anything else as []."""
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, str) and 0 < len(item) <= 64]


@dataclass
class BackupResult:
    """
    Parsed result from ECHOPORT_RESULT in deployment step messages.

    Note: The full manifest is stored in the tarball, not transmitted here.
    This keeps the payload small to avoid FastDeploy's 4KB message truncation.
    """

    success: bool
    bucket: str
    key: str
    size_bytes: int
    checksum_sha256: str
    file_count: int = 0
    error: str | None = None
    # What the runner says it supports (e.g. ["restore-scratch"]); only strings.
    capabilities: list[str] = field(default_factory=list)
    # The whole parsed payload, for result fields of other actions (scratch restores).
    raw: dict[str, Any] = field(default_factory=dict)
    # The same deployment reported another result with different or unreadable content.
    conflicting: bool = False

    def contradictions(self) -> list[str]:
        """Why the reported results do not confirm a success; empty if they do."""
        errors = []
        if self.success is not True:
            errors.append("success must be true")
        if self.error not in (None, ""):
            errors.append("error contradicts success")
        if self.conflicting:
            errors.append("the deployment reported differing results")
        return errors


class FastDeployClient:
    """
    Synchronous HTTP client for FastDeploy API.

    Usage:
        with FastDeployClient() as client:
            deployment_id = client.start_deployment("my-service", {"key": "value"})
            status = client.get_deployment_status(deployment_id)
    """

    def __init__(
        self,
        base_url: str | None = None,
        service_token: str | None = None,
        timeout: float = 30.0,
    ):
        self.base_url = (base_url or settings.FASTDEPLOY_BASE_URL).rstrip("/")
        self.service_token = service_token or settings.FASTDEPLOY_SERVICE_TOKEN
        self.timeout = timeout
        self._client: httpx.Client | None = None

    def __enter__(self):
        self._client = httpx.Client(
            base_url=self.base_url,
            timeout=self.timeout,
            headers={
                "Authorization": f"Bearer {self.service_token}",
                "Content-Type": "application/json",
            },
        )
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._client:
            self._client.close()
            self._client = None

    @property
    def client(self) -> httpx.Client:
        if self._client is None:
            raise RuntimeError("Client not initialized. Use 'with' context manager.")
        return self._client

    def start_deployment(
        self,
        service_name: str,
        context: dict[str, Any] | None = None,
    ) -> int:
        """
        Start a new deployment on FastDeploy.

        Args:
            service_name: Name of the registered FastDeploy service
            context: Context dictionary to pass to the deployment script

        Returns:
            Deployment ID

        Raises:
            DeploymentStartError: If deployment fails to start
        """
        payload = {"env": context or {}}

        logger.info(f"Starting deployment for service '{service_name}'")
        logger.debug(f"Deployment context: {context}")

        try:
            response = self.client.post(
                "/deployments/",
                json=payload,
            )
            response.raise_for_status()
            deployment_id = response.json()["id"]
            if type(deployment_id) is not int:
                raise ValueError(f"invalid deployment id {deployment_id!r}")
            logger.info(f"Deployment started with ID: {deployment_id}")
            return deployment_id

        except httpx.HTTPStatusError as e:
            logger.error(f"Failed to start deployment: {e.response.status_code} - {e.response.text}")
            message = f"HTTP {e.response.status_code}: {e.response.text}"
            # A gateway may have lost the answer to a request it had passed on.
            unknown = e.response.status_code in (502, 504)
            error: Exception = e
        except (httpx.RequestError, ValueError, KeyError, TypeError) as e:
            logger.error(f"Request error starting deployment: {e!r}")
            message = str(e) or repr(e)
            # Without a connection nothing was sent; anything else may have arrived.
            unknown = not isinstance(e, (httpx.ConnectError, httpx.ConnectTimeout))
            error = e
        if unknown:
            message = f"outcome unknown, FastDeploy may have started the deployment ({message})"
        raise DeploymentStartError(message) from error

    def get_deployment_status(self, deployment_id: int) -> DeploymentStatus:
        """
        Get the current status of a deployment.

        Args:
            deployment_id: The deployment ID to check

        Returns:
            DeploymentStatus object

        Raises:
            DeploymentNotFoundError: If deployment doesn't exist
            FastDeployError: If the request failed or the answer is unusable
        """
        try:
            response = self.client.get(f"/deployments/{deployment_id}")
            response.raise_for_status()
            data = response.json()
            if data["id"] != deployment_id:
                raise ValueError(f"answer is about deployment {data['id']!r}")
            steps = data.get("steps", [])
            if not isinstance(steps, list) or not all(isinstance(step, dict) for step in steps):
                raise ValueError("steps is not a list of objects")

            return DeploymentStatus(
                id=data["id"],
                service_id=data["service_id"],
                started=data.get("started"),
                finished=data.get("finished"),
                steps=steps,
            )

        except httpx.HTTPStatusError as e:
            if e.response.status_code == 404:
                raise DeploymentNotFoundError(f"Deployment {deployment_id} not found") from e
            raise FastDeployError(f"HTTP {e.response.status_code}: {e.response.text}") from e
        except httpx.RequestError as e:
            raise FastDeployError(str(e)) from e
        except (ValueError, KeyError, TypeError, AttributeError) as e:
            # For example a proxy's HTML page with status 200.
            raise FastDeployError(f"Unusable status answer: {e!r}") from e

    @staticmethod
    def parse_echoport_result(steps: list[dict[str, Any]]) -> BackupResult | None:
        """
        Parse ECHOPORT_RESULT from deployment steps.

        The backup script emits ECHOPORT_RESULT as a step with the JSON
        payload in the message field, prefixed with "ECHOPORT_RESULT:".

        This approach ensures the result reaches Echoport because FastDeploy
        only captures valid JSON lines (step messages), not arbitrary output.

        Args:
            steps: List of step dictionaries from deployment status

        Returns:
            The first readable result, marked ``conflicting`` if the steps hold
            another one that differs or is unreadable (such as a truncated one).
            None without a readable result.
        """
        first: dict[str, Any] | None = None
        # Compared as sorted JSON: a repeated result counts once, and 1 is not true.
        contents: set[str | None] = set()

        for step in steps:
            for payload in re.findall(r"ECHOPORT_RESULT:(\{.*\}|\{)", step.get("message") or ""):
                try:
                    data = json.loads(payload)
                except (ValueError, RecursionError) as e:  # also oversized numbers and nesting
                    logger.error(f"Failed to parse ECHOPORT_RESULT JSON: {e}")
                    contents.add(None)
                    continue
                contents.add(json.dumps(data, sort_keys=True))
                if first is None:
                    first = data

        if first is None:
            logger.warning("No ECHOPORT_RESULT found in step messages")
            return None
        return BackupResult(
            success=first.get("success", False),
            bucket=first.get("bucket", ""),
            key=first.get("key", ""),
            size_bytes=first.get("size_bytes", 0),
            checksum_sha256=first.get("checksum_sha256", ""),
            file_count=first.get("file_count", 0),
            error=first.get("error"),
            capabilities=_string_list(first.get("capabilities")),
            raw=first,
            conflicting=len(contents) > 1,
        )


def wait_for_deployment(
    client: FastDeployClient, deployment_id: int, timeout: float
) -> DeploymentStatus | None:
    """
    Poll a deployment until it finishes. Returns None after ``timeout`` seconds.

    The time spent waiting for answers counts. Failed polls are retried.

    Raises:
        DeploymentNotFoundError: After MAX_NOT_FOUND_ANSWERS such answers in a row
    """
    poll_interval = getattr(settings, "FASTDEPLOY_POLL_INTERVAL", 5)
    deadline = time.monotonic() + timeout
    not_found = 0

    while time.monotonic() < deadline:
        time.sleep(poll_interval)
        try:
            status = client.get_deployment_status(deployment_id)
        except DeploymentNotFoundError as e:
            not_found += 1
            if not_found >= MAX_NOT_FOUND_ANSWERS:
                raise
            logger.warning(f"Error polling deployment status: {e}")
            continue
        except FastDeployError as e:
            not_found = 0
            logger.warning(f"Error polling deployment status: {e}")
            continue
        not_found = 0
        if status.is_finished:
            return status
    return None
