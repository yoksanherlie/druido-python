from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from ._models import ExecResult, RecoveryDetails, ServerErrorCode


class DruidoError(Exception):
    """Base exception for all errors raised by the Druido SDK."""

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        error_class: str | None = None,
        status_code: int | None = None,
        request_id: str | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.code = code
        self.error_class = error_class
        self.status_code = status_code
        self.request_id = request_id


class AuthenticationError(DruidoError):
    """Missing, unknown, or revoked API key (HTTP 401, code ``unauthorized``)."""


class InvalidArgumentError(DruidoError):
    """Invalid input, unsupported option, or unavailable template."""


class NotFoundError(DruidoError):
    """Base class for HTTP 404 resource-not-found errors."""


class SandboxNotFoundError(NotFoundError):
    """Sandbox does not exist, belongs to another key, or has ended (``sandbox_not_found``)."""


class SandboxFileNotFoundError(NotFoundError):
    """File or directory was not found inside the sandbox (``not_found``)."""


class VolumeNotFoundError(NotFoundError):
    """Volume does not exist, belongs to another key, or has been deleted (``volume_not_found``)."""


class ConflictError(DruidoError):
    """Resource conflict (e.g. sandbox is stopped; HTTP 409 ``conflict``)."""


class VolumeAttachedError(ConflictError):
    """Volume is still attached to a running sandbox (HTTP 409 ``volume_attached``)."""


class VolumeDirtyError(ConflictError):
    """Volume has unverified writes after an unclean compute loss (HTTP 409 ``volume_dirty``)."""


class ComputeLostRecoveredError(ConflictError):
    """Compute died mid-exec and was recovered onto fresh compute (HTTP 409 ``compute_lost_recovered``)."""

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        error_class: str | None = None,
        status_code: int | None = None,
        request_id: str | None = None,
        recovery: RecoveryDetails | None = None,
    ) -> None:
        super().__init__(
            message,
            code=code,
            error_class=error_class,
            status_code=status_code,
            request_id=request_id,
        )
        self.recovery = recovery


class DruidoTimeoutError(DruidoError):
    """Provider deadline or SDK HTTP request timeout elapsed."""


class CommandTimeoutError(DruidoTimeoutError):
    """Command ran past its own ``timeout`` (HTTP 504 ``command_timeout``, ``user_error``)."""


class ProviderError(DruidoError):
    """Upstream provider failed (HTTP 502, code ``provider_error``)."""


class MountFailedError(ProviderError):
    """Attaching or mounting a volume on the provider failed (HTTP 502 ``mount_failed``)."""


class NoCandidatesError(DruidoError):
    """No provider could serve the request (HTTP 503, code ``no_candidates``)."""


class APIConnectionError(DruidoError):
    """Network-level transport error (DNS, connection refused, reset)."""


class StreamError(DruidoError):
    """Malformed or prematurely terminated SSE stream."""


class CommandExitError(DruidoError):
    """Raised by ``sb.exec(..., check=True)`` when a command exits non-zero.

    Carries the full :class:`ExecResult` as ``result`` and mirrors all its fields.
    """

    def __init__(self, result: ExecResult, *, request_id: str | None = None) -> None:
        super().__init__(
            f"command exited with status {result.exit_code}",
            code="exit_code",
            request_id=request_id,
        )
        self.result = result
        self.exit_code = result.exit_code
        self.stdout = result.stdout
        self.stderr = result.stderr
        self.duration_ms = result.duration_ms
        self.stdout_truncated = result.stdout_truncated
        self.stderr_truncated = result.stderr_truncated
        self.provider = result.provider
        self.compute_generation = result.compute_generation
        self.recovered = result.recovered


# Exhaustive mapping over every wire Error.code in spec/openapi.yaml
# (verified by tests/test_spec_check.py).
SERVER_ERROR_CODE_MAP: dict[ServerErrorCode, type[DruidoError] | None] = {
    "unauthorized": AuthenticationError,
    "invalid_argument": InvalidArgumentError,
    "unsupported": InvalidArgumentError,
    "template_unavailable": InvalidArgumentError,
    "not_found": SandboxFileNotFoundError,
    "sandbox_not_found": SandboxNotFoundError,
    "volume_not_found": VolumeNotFoundError,
    "conflict": ConflictError,
    "volume_attached": VolumeAttachedError,
    "volume_dirty": VolumeDirtyError,
    "compute_lost_recovered": ComputeLostRecoveredError,
    "timeout": DruidoTimeoutError,
    "command_timeout": CommandTimeoutError,
    "provider_error": ProviderError,
    "mount_failed": MountFailedError,
    "no_candidates": NoCandidatesError,
    "internal": None,
    "canceled": None,
}

_CODE_LOOKUP: dict[str, type[DruidoError]] = {
    code: err_cls for code, err_cls in SERVER_ERROR_CODE_MAP.items() if err_cls is not None
}

_STATUS_ERROR_MAP: dict[int, type[DruidoError]] = {
    400: InvalidArgumentError,
    401: AuthenticationError,
    404: NotFoundError,
    409: ConflictError,
    413: InvalidArgumentError,
    502: ProviderError,
    503: NoCandidatesError,
    504: DruidoTimeoutError,
}

_CLASS_ERROR_MAP: dict[str, type[DruidoError]] = {
    "timeout": DruidoTimeoutError,
    "provider_error": ProviderError,
}


def _parse_recovery_details(raw: Any) -> RecoveryDetails | None:
    if not isinstance(raw, Mapping):
        return None
    recovered = raw.get("recovered")
    provider = raw.get("provider")
    gen = raw.get("compute_generation")
    dirty = raw.get("volume_dirty")
    if (
        not isinstance(recovered, bool)
        or not isinstance(provider, str)
        or isinstance(gen, bool)
        or not isinstance(gen, int)
        or not isinstance(dirty, bool)
    ):
        return None
    partial_stdout = raw.get("partial_stdout")
    partial_stderr = raw.get("partial_stderr")
    return RecoveryDetails(
        recovered=recovered,
        provider=provider,
        compute_generation=gen,
        volume_dirty=dirty,
        partial_stdout=partial_stdout
        if isinstance(partial_stdout, str) and partial_stdout
        else None,
        partial_stderr=partial_stderr
        if isinstance(partial_stderr, str) and partial_stderr
        else None,
    )


def error_from_envelope(
    body: Mapping[str, Any] | None,
    *,
    status_code: int | None = None,
    request_id: str | None = None,
    fallback_message: str | None = None,
) -> DruidoError:
    """Map a Druido JSON error envelope (or SSE ``error`` event) to a typed error."""
    raw_err = body.get("error") if isinstance(body, Mapping) else None
    err_obj: Mapping[str, Any] = raw_err if isinstance(raw_err, Mapping) else {}

    code_val = err_obj.get("code")
    code = code_val if isinstance(code_val, str) and code_val else None

    class_val = err_obj.get("class")
    error_class = class_val if isinstance(class_val, str) and class_val else None

    msg_val = err_obj.get("message")
    if isinstance(msg_val, str) and msg_val:
        message = msg_val
    elif fallback_message:
        message = fallback_message
    elif status_code is not None:
        message = f"request failed with HTTP {status_code}"
    else:
        message = "request failed"

    cls: type[DruidoError] | None = None
    if code is not None:
        cls = _CODE_LOOKUP.get(code)
    if cls is None and status_code is not None:
        cls = _STATUS_ERROR_MAP.get(status_code)
    if cls is None and error_class is not None:
        cls = _CLASS_ERROR_MAP.get(error_class)
    if cls is None:
        cls = DruidoError

    if issubclass(cls, ComputeLostRecoveredError):
        return cls(
            message,
            code=code,
            error_class=error_class,
            status_code=status_code,
            request_id=request_id,
            recovery=_parse_recovery_details(err_obj.get("recovery")),
        )

    return cls(
        message,
        code=code,
        error_class=error_class,
        status_code=status_code,
        request_id=request_id,
    )
