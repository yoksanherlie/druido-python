from __future__ import annotations

import asyncio
from collections.abc import AsyncIterable, AsyncIterator, Iterable, Mapping
from contextlib import asynccontextmanager
from typing import Any

import httpx

from ._config import ClientConfig
from ._http import (
    _REQUEST_ID_HEADER,
    _RETRYABLE_TRANSPORT_ERRORS,
    build_httpx_timeout,
    compute_backoff,
    decode_json_response,
    error_from_response,
    resolve_call_timeout,
    translate_httpx_error,
)


class AsyncHttpClient:
    """Asynchronous HTTP transport wrapping :class:`httpx.AsyncClient`."""

    def __init__(
        self,
        config: ClientConfig,
        *,
        http_client: httpx.AsyncClient | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config
        self._owns_client = http_client is None
        self._client = (
            http_client
            if http_client is not None
            else httpx.AsyncClient(transport=transport, follow_redirects=False)
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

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

    async def _send_with_retries(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, str | int] | None = None,
        json_body: Any = None,
        content: bytes | Iterable[bytes] | AsyncIterable[bytes] | None = None,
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
                response = await self._client.request(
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
                await asyncio.sleep(compute_backoff(attempt))
                attempt += 1
            except httpx.HTTPError as exc:
                raise translate_httpx_error(exc, timeout_hint) from exc

        if response.is_error:
            raise error_from_response(response)
        return response

    async def json(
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
        resp = await self._send_with_retries(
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

    async def json_with_request_id(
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
        resp = await self._send_with_retries(
            method,
            path,
            json_body=json_body,
            content_type="application/json",
            timeout=httpx_timeout,
            timeout_hint=read_timeout,
            retry=False,
        )
        return decode_json_response(resp), resp.headers.get(_REQUEST_ID_HEADER) or None

    async def read_bytes(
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
        resp = await self._send_with_retries(
            method,
            path,
            params=params,
            accept=accept,
            timeout=build_httpx_timeout(eff),
            timeout_hint=eff,
            retry=retry,
        )
        return resp.content

    async def empty(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, str | int] | None = None,
        content: bytes | Iterable[bytes] | AsyncIterable[bytes] | None = None,
        content_type: str | None = None,
        timeout: float | None = None,
    ) -> None:
        eff = resolve_call_timeout(timeout, self.config.request_timeout)
        await self._send_with_retries(
            method,
            path,
            params=params,
            content=content,
            content_type=content_type,
            timeout=build_httpx_timeout(eff),
            timeout_hint=eff,
            retry=False,
        )

    @asynccontextmanager
    async def stream(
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
    ) -> AsyncIterator[httpx.Response]:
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
                response = await cm.__aenter__()
                break
            except _RETRYABLE_TRANSPORT_ERRORS as exc:
                if attempt >= max_retries:
                    raise translate_httpx_error(exc, timeout_hint) from exc
                await asyncio.sleep(compute_backoff(attempt))
                attempt += 1
            except httpx.HTTPError as exc:
                raise translate_httpx_error(exc, timeout_hint) from exc

        try:
            if response.is_error:
                await response.aread()
                raise error_from_response(response)
            yield response
        except httpx.HTTPError as exc:
            raise translate_httpx_error(exc, timeout_hint) from exc
        finally:
            await cm.__aexit__(None, None, None)
