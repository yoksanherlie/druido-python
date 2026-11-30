from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass

from ._errors import AuthenticationError, InvalidArgumentError
from ._models import RoutingOptions, RoutingOptionsDict
from ._parse import coerce_routing, normalize_request_timeout

DEFAULT_BASE_URL = "http://127.0.0.1:8080"
DEFAULT_REQUEST_TIMEOUT = 60.0
DEFAULT_CREATE_TIMEOUT = 300.0
DEFAULT_RETRIES = 2


@dataclass(frozen=True, slots=True)
class ClientConfig:
    """Resolved immutable configuration for a Druido client."""

    api_key: str
    base_url: str
    request_timeout: float | None
    create_timeout: float | None
    retries: int
    headers: dict[str, str]
    default_routing: RoutingOptions | None
    default_workload_type: str | None


def _env(name: str) -> str | None:
    val = os.environ.get(name)
    return val if val else None


def resolve_config(
    *,
    api_key: str | None = None,
    base_url: str | None = None,
    request_timeout: float | None = DEFAULT_REQUEST_TIMEOUT,
    create_timeout: float | None = DEFAULT_CREATE_TIMEOUT,
    retries: int = DEFAULT_RETRIES,
    headers: Mapping[str, str] | None = None,
    default_routing: RoutingOptions | RoutingOptionsDict | None = None,
    default_workload_type: str | None = None,
) -> ClientConfig:
    resolved_key = api_key if api_key else _env("DRUIDO_API_KEY")
    if not resolved_key:
        raise AuthenticationError(
            "Druido API key is required: set the DRUIDO_API_KEY environment variable "
            "or pass api_key, e.g. Druido(api_key='drd_...')",
            code="unauthorized",
        )

    resolved_url = (base_url if base_url else _env("DRUIDO_BASE_URL") or DEFAULT_BASE_URL).rstrip(
        "/"
    )
    if isinstance(retries, bool) or not isinstance(retries, int) or retries < 0:
        raise InvalidArgumentError(
            "retries must be a non-negative integer", code="invalid_argument"
        )

    return ClientConfig(
        api_key=resolved_key,
        base_url=resolved_url,
        request_timeout=normalize_request_timeout(request_timeout, "request_timeout"),
        create_timeout=normalize_request_timeout(create_timeout, "create_timeout"),
        retries=retries,
        headers=dict(headers) if headers else {},
        default_routing=coerce_routing(default_routing),
        default_workload_type=default_workload_type,
    )
