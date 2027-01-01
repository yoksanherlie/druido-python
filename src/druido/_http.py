from __future__ import annotations

import json
import random
import time
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from typing import Any

import httpx

from ._config import ClientConfig
from ._errors import (
    APIConnectionError,
    DruidoError,
    DruidoTimeoutError,
    StreamError,
    error_from_envelope,
)
from ._models import ExecMigratedEvent, ExecResult, ExecRetryEvent
from ._parse import normalize_request_timeout

_REQUEST_ID_HEADER = "x-request-id"
_RETRYABLE_TRANSPORT_ERRORS = (
    httpx.ConnectError,
    httpx.RemoteProtocolError,
    httpx.ReadError,
)


def compute_backoff(attempt: int) -> float:
    return float(min(0.2 * (2**attempt), 2.0) * (0.5 + random.random() / 2.0))


def build_httpx_timeout(
    effective_timeout: float | None,
    *,
    read_timeout: float | None = None,
    use_custom_read: bool = False,
) -> httpx.Timeout:
    if use_custom_read:
        if effective_timeout is None:
            return httpx.Timeout(read=read_timeout, connect=30.0, write=30.0, pool=30.0)
        phase = min(effective_timeout, 30.0)
        return httpx.Timeout(read=read_timeout, connect=phase, write=phase, pool=phase)
    if effective_timeout is None:
        return httpx.Timeout(None)
    return httpx.Timeout(effective_timeout)


def resolve_call_timeout(
    call_timeout: float | None,
    default_timeout: float | None,
) -> float | None:
    if call_timeout is None:
        return default_timeout
    return normalize_request_timeout(call_timeout, "request_timeout")


def translate_httpx_error(err: Exception, timeout: float | None) -> DruidoError:
    if isinstance(err, httpx.TimeoutException):
        label = f"{timeout:g}s" if timeout is not None else "deadline"
        return DruidoTimeoutError(f"request timed out after {label}", code="request_timeout")
    return APIConnectionError(f"network error: {err}", code="network_error")


def error_from_response(response: httpx.Response) -> DruidoError:
    request_id = response.headers.get(_REQUEST_ID_HEADER) or None
    try:
        text = response.text
    except Exception:
        text = ""

    body: Mapping[str, Any] | None = None
    if text:
        try:
            parsed = json.loads(text)
            if isinstance(parsed, dict) and "error" in parsed:
                body = parsed
        except ValueError:
            pass

    fallback = text.strip()[:500] or f"{response.status_code} {response.reason_phrase}".strip()
    return error_from_envelope(
        body,
        status_code=response.status_code,
        request_id=request_id,
        fallback_message=fallback,
    )


def decode_json_response(resp: httpx.Response) -> Any:
    if not resp.content:
        return None
    try:
        return resp.json()
    except ValueError as exc:
        request_id = resp.headers.get(_REQUEST_ID_HEADER) or None
        raise DruidoError(
            f"invalid JSON response from server: {resp.text[:200]}",
            code="internal",
            status_code=resp.status_code,
            request_id=request_id,
        ) from exc


def _parse_sse_json_object(data: str, request_id: str | None) -> dict[str, Any]:
    try:
        parsed = json.loads(data)
    except ValueError as exc:
        raise StreamError(
            f"malformed event from server: {data[:200]}",
            code="stream_error",
            request_id=request_id,
        ) from exc
    if not isinstance(parsed, dict):
        raise StreamError(
            f"malformed event from server: {data[:200]}",
            code="stream_error",
            request_id=request_id,
        )
    return parsed


def parse_sse_output(data: str, request_id: str | None) -> str:
    obj = _parse_sse_json_object(data, request_id)
    val = obj.get("data")
    if not isinstance(val, str):
        raise StreamError(
            f"malformed output event from server: {data[:200]}",
            code="stream_error",
            request_id=request_id,
        )
    return val


def parse_sse_exit(
    data: str,
    request_id: str | None,
    *,
    stdout: str = "",
    stderr: str = "",
) -> ExecResult:
    obj = _parse_sse_json_object(data, request_id)
    exit_code = obj.get("exit_code")
    duration_ms = obj.get("duration_ms")
    if (
        isinstance(exit_code, bool)
        or not isinstance(exit_code, int)
        or isinstance(duration_ms, bool)
        or not isinstance(duration_ms, (int, float))
    ):
        raise StreamError(
            f"malformed exit event from server: {data[:200]}",
            code="stream_error",
            request_id=request_id,
        )
    provider = obj.get("provider")
    gen = obj.get("compute_generation")
    if gen is not None and (isinstance(gen, bool) or not isinstance(gen, int)):
        raise StreamError(
            f"malformed exit event from server: {data[:200]}",
            code="stream_error",
            request_id=request_id,
        )
    recovered = obj.get("recovered")
    if recovered is not None and not isinstance(recovered, bool):
        raise StreamError(
            f"malformed exit event from server: {data[:200]}",
            code="stream_error",
            request_id=request_id,
        )
    return ExecResult(
        stdout=stdout,
        stderr=stderr,
        exit_code=exit_code,
        duration_ms=float(duration_ms),
        provider=provider if isinstance(provider, str) and provider else None,
        compute_generation=gen,
        recovered=bool(recovered) if recovered is not None else False,
    )


def parse_sse_migrated(data: str, request_id: str | None) -> ExecMigratedEvent:
    obj = _parse_sse_json_object(data, request_id)
    prev = obj.get("previous_provider")
    provider = obj.get("provider")
    gen = obj.get("compute_generation")
    if (
        not isinstance(prev, str)
        or not isinstance(provider, str)
        or isinstance(gen, bool)
        or not isinstance(gen, int)
    ):
        raise StreamError(
            f"malformed migrated event from server: {data[:200]}",
            code="stream_error",
            request_id=request_id,
        )
    return ExecMigratedEvent(
        previous_provider=prev,
        provider=provider,
        compute_generation=gen,
    )


def parse_sse_retry(data: str, request_id: str | None) -> ExecRetryEvent:
    obj = _parse_sse_json_object(data, request_id)
    reason = obj.get("reason")
    prev = obj.get("previous_provider")
    provider = obj.get("provider")
    gen = obj.get("compute_generation")
    restored = obj.get("checkpoint_restored")
    if (
        not isinstance(reason, str)
        or not isinstance(prev, str)
        or not isinstance(provider, str)
        or isinstance(gen, bool)
        or not isinstance(gen, int)
        or not isinstance(restored, bool)
    ):
        raise StreamError(
            f"malformed retry event from server: {data[:200]}",
            code="stream_error",
            request_id=request_id,
        )
    return ExecRetryEvent(
        reason=reason,
        previous_provider=prev,
        provider=provider,
        compute_generation=gen,
        checkpoint_restored=restored,
    )


def parse_sse_error(data: str, request_id: str | None) -> dict[str, Any]:
    obj = _parse_sse_json_object(data, request_id)
    if not isinstance(obj.get("error"), dict):
        raise StreamError(
            f"malformed error event from server: {data[:200]}",
            code="stream_error",
            request_id=request_id,
        )
    return obj


class SyncHttpClient:
    """Synchronous HTTP transport wrapping :class:`httpx.Client`."""

    def __init__(
        self,
        config: ClientConfig,
        *,
        http_client: httpx.Client | None = None,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.config = config
        self._owns_client = http_client is None
        self._client = (
            http_client
            if http_client is not None
            else httpx.Client(transport=transport, follow_redirects=False)
        )

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def _headers(
        self,
        *,
        accept: str = "application/json",
        content_type: str | None = None,
        include_auth: bool = True,
    ) -> dict[str, str]:
        headers = dict(self.config.headers)
        if include_auth:
            headers["Authorization"] = f"Bearer {self.config.api_key}"
        headers["Accept"] = accept
        if content_type is not None:
            headers["Content-Type"] = content_type
        return headers

    def _url(self, path: str) -> str:
        return self.config.base_url + path

    def _send_with_retries(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, str | int] | None = None,
        json_body: Any = None,
        content: bytes | Iterable[bytes] | None = None,
        accept: str = "application/json",
        content_type: str | None = None,
        timeout: httpx.Timeout,
        timeout_hint: float | None,
        retry: bool = False,
        include_auth: bool = True,
    ) -> httpx.Response:
        max_retries = self.config.retries if retry else 0
        headers = self._headers(
            accept=accept,
            content_type=content_type,
            include_auth=include_auth,
        )
        url = self._url(path)

        attempt = 0
        while True:
            try:
                response = self._client.request(
                    method,
                    url,
                    params=params,
                    json=json_body,
                    content=content,
                    headers=headers,
                    timeout=timeout,
                )
                break
            except _RETRYABLE_TRANSPORT_ERRORS as exc:
                if attempt >= max_retries:
                    raise translate_httpx_error(exc, timeout_hint) from exc
                time.sleep(compute_backoff(attempt))
                attempt += 1
            except httpx.HTTPError as exc:
                raise translate_httpx_error(exc, timeout_hint) from exc

        if response.is_error:
            raise error_from_response(response)
        return response

    def json(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, str | int] | None = None,
        json_body: Any = None,
        timeout: float | None = None,
        default_timeout: float | None = None,
        retry: bool = False,
        include_auth: bool = True,
    ) -> Any:
        base_default = self.config.request_timeout if default_timeout is None else default_timeout
        eff = resolve_call_timeout(timeout, base_default)
        resp = self._send_with_retries(
            method,
            path,
            params=params,
            json_body=json_body,
            content_type="application/json" if json_body is not None else None,
            timeout=build_httpx_timeout(eff),
            timeout_hint=eff,
            retry=retry,
            include_auth=include_auth,
        )
        return decode_json_response(resp)

    def json_with_request_id(
        self,
        method: str,
        path: str,
        *,
        json_body: Any,
        timeout: float | None = None,
        read_timeout: float | None = None,
    ) -> tuple[Any, str | None]:
        eff = resolve_call_timeout(timeout, self.config.request_timeout)
        httpx_timeout = build_httpx_timeout(eff, read_timeout=read_timeout, use_custom_read=True)
        resp = self._send_with_retries(
            method,
            path,
            json_body=json_body,
            content_type="application/json",
            timeout=httpx_timeout,
            timeout_hint=read_timeout,
            retry=False,
        )
        return decode_json_response(resp), resp.headers.get(_REQUEST_ID_HEADER) or None

    def read_bytes(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, str | int] | None = None,
        accept: str = "application/octet-stream",
        timeout: float | None = None,
        retry: bool = False,
    ) -> bytes:
        eff = resolve_call_timeout(timeout, self.config.request_timeout)
        resp = self._send_with_retries(
            method,
            path,
            params=params,
            accept=accept,
            timeout=build_httpx_timeout(eff),
            timeout_hint=eff,
            retry=retry,
        )
        return resp.content

    def empty(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, str | int] | None = None,
        content: bytes | Iterable[bytes] | None = None,
        content_type: str | None = None,
        timeout: float | None = None,
    ) -> None:
        eff = resolve_call_timeout(timeout, self.config.request_timeout)
        self._send_with_retries(
            method,
            path,
            params=params,
            content=content,
            content_type=content_type,
            timeout=build_httpx_timeout(eff),
            timeout_hint=eff,
            retry=False,
        )

    @contextmanager
    def stream(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, str | int] | None = None,
        json_body: Any = None,
        accept: str = "application/octet-stream",
        timeout: float | None = None,
        read_timeout: float | None = None,
        use_custom_read: bool = False,
        retry: bool = False,
    ) -> Iterator[httpx.Response]:
        eff = resolve_call_timeout(timeout, self.config.request_timeout)
        httpx_timeout = build_httpx_timeout(
            eff,
            read_timeout=read_timeout,
            use_custom_read=use_custom_read,
        )
        timeout_hint = read_timeout if use_custom_read else eff
        headers = self._headers(
            accept=accept,
            content_type="application/json" if json_body is not None else None,
        )
        url = self._url(path)
        max_retries = self.config.retries if retry else 0

        attempt = 0
        while True:
            cm = self._client.stream(
                method,
                url,
                params=params,
                json=json_body,
                headers=headers,
                timeout=httpx_timeout,
            )
            try:
                response = cm.__enter__()
                break
            except _RETRYABLE_TRANSPORT_ERRORS as exc:
                if attempt >= max_retries:
                    raise translate_httpx_error(exc, timeout_hint) from exc
                time.sleep(compute_backoff(attempt))
                attempt += 1
            except httpx.HTTPError as exc:
                raise translate_httpx_error(exc, timeout_hint) from exc

        try:
            if response.is_error:
                response.read()
                raise error_from_response(response)
            yield response
        except httpx.HTTPError as exc:
            raise translate_httpx_error(exc, timeout_hint) from exc
        finally:
            cm.__exit__(None, None, None)
