from __future__ import annotations

import pytest

from druido import (
    AuthenticationError,
    CommandExitError,
    CommandTimeoutError,
    ComputeLostRecoveredError,
    ConflictError,
    DruidoError,
    DruidoTimeoutError,
    ExecResult,
    InvalidArgumentError,
    MountFailedError,
    NoCandidatesError,
    NotFoundError,
    ProviderError,
    RecoveryDetails,
    SandboxFileNotFoundError,
    SandboxNotFoundError,
    VolumeAttachedError,
    VolumeDirtyError,
    VolumeNotFoundError,
)
from druido._errors import error_from_envelope


@pytest.mark.parametrize(
    ("code", "expected_cls"),
    [
        ("unauthorized", AuthenticationError),
        ("invalid_argument", InvalidArgumentError),
        ("unsupported", InvalidArgumentError),
        ("template_unavailable", InvalidArgumentError),
        ("not_found", SandboxFileNotFoundError),
        ("sandbox_not_found", SandboxNotFoundError),
        ("volume_not_found", VolumeNotFoundError),
        ("conflict", ConflictError),
        ("volume_attached", VolumeAttachedError),
        ("volume_dirty", VolumeDirtyError),
        ("compute_lost_recovered", ComputeLostRecoveredError),
        ("timeout", DruidoTimeoutError),
        ("command_timeout", CommandTimeoutError),
        ("provider_error", ProviderError),
        ("mount_failed", MountFailedError),
        ("no_candidates", NoCandidatesError),
        ("internal", DruidoError),
        ("canceled", DruidoError),
    ],
)
def test_error_code_mapping(code: str, expected_cls: type[DruidoError]) -> None:
    err = error_from_envelope(
        {"error": {"code": code, "message": "boom", "class": "user_error"}},
        status_code=500,
        request_id="req_123",
    )
    assert type(err) is expected_cls
    assert isinstance(err, DruidoError)
    assert err.code == code
    assert err.error_class == "user_error"
    assert err.status_code == 500
    assert err.request_id == "req_123"
    assert str(err) == "boom"


def test_subclasses_inheritance() -> None:
    assert issubclass(SandboxFileNotFoundError, NotFoundError)
    assert issubclass(SandboxNotFoundError, NotFoundError)
    assert issubclass(VolumeNotFoundError, NotFoundError)
    assert issubclass(VolumeAttachedError, ConflictError)
    assert issubclass(VolumeDirtyError, ConflictError)
    assert issubclass(ComputeLostRecoveredError, ConflictError)
    assert issubclass(MountFailedError, ProviderError)
    assert issubclass(CommandTimeoutError, DruidoTimeoutError)
    # Must never shadow Python built-in TimeoutError or FileNotFoundError.
    assert DruidoTimeoutError.__name__ != TimeoutError.__name__
    assert SandboxFileNotFoundError.__name__ != FileNotFoundError.__name__
    assert not issubclass(DruidoTimeoutError, TimeoutError)
    assert not issubclass(SandboxFileNotFoundError, FileNotFoundError)


def test_compute_lost_recovered_parses_recovery_details() -> None:
    err = error_from_envelope(
        {
            "error": {
                "code": "compute_lost_recovered",
                "message": "recovered onto daytona",
                "class": "provider_error",
                "recovery": {
                    "recovered": True,
                    "provider": "daytona",
                    "compute_generation": 2,
                    "volume_dirty": True,
                    "partial_stdout": "step 1\n",
                    "partial_stderr": "",
                },
            }
        },
        status_code=409,
        request_id="req_rec",
    )
    assert isinstance(err, ComputeLostRecoveredError)
    assert err.recovery == RecoveryDetails(
        recovered=True,
        provider="daytona",
        compute_generation=2,
        volume_dirty=True,
        partial_stdout="step 1\n",
        partial_stderr=None,
    )

    bad = error_from_envelope(
        {
            "error": {
                "code": "compute_lost_recovered",
                "message": "bad bool gen",
                "recovery": {
                    "recovered": True,
                    "provider": "daytona",
                    "compute_generation": True,
                    "volume_dirty": False,
                },
            }
        },
        status_code=409,
    )
    assert isinstance(bad, ComputeLostRecoveredError)
    assert bad.recovery is None


def test_status_and_class_fallback_when_envelope_missing() -> None:
    err404 = error_from_envelope(None, status_code=404, fallback_message="<html>Not Found</html>")
    assert type(err404) is NotFoundError
    assert "Not Found" in str(err404)

    err_class = error_from_envelope(
        {
            "error": {
                "code": "brand_new_code",
                "message": "upstream down",
                "class": "provider_error",
            }
        },
        status_code=599,
    )
    assert type(err_class) is ProviderError
    assert err_class.code == "brand_new_code"


def test_command_exit_error_carries_all_exec_result_fields() -> None:
    res = ExecResult(
        stdout="out",
        stderr="err",
        exit_code=42,
        duration_ms=12.5,
        stdout_truncated=True,
        stderr_truncated=True,
        provider="daytona",
        compute_generation=3,
        recovered=True,
    )
    err = CommandExitError(res, request_id="req_abc")
    assert isinstance(err, DruidoError)
    assert err.code == "exit_code"
    assert err.result == res
    assert err.exit_code == 42
    assert err.stdout == "out"
    assert err.stderr == "err"
    assert err.duration_ms == 12.5
    assert err.stdout_truncated is True
    assert err.stderr_truncated is True
    assert err.provider == "daytona"
    assert err.compute_generation == 3
    assert err.recovered is True
    assert err.request_id == "req_abc"
