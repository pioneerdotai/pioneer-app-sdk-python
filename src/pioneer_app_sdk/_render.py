import asyncio
import base64
import binascii
import json
from dataclasses import dataclass
from urllib.parse import urlsplit, urlunsplit

import httpx

from ._config import HostConfig
from ._errors import PioneerError, host_error


@dataclass(frozen=True)
class Screenshot:
    data: bytes
    metadata: object


class Render:
    def __init__(self, host: HostConfig | None):
        self._host = host
        self._closed = False
        self._requests: set[asyncio.Task] = set()

    async def screenshot(self, path: str, input: object) -> Screenshot:
        data, headers = await self._request({"operation": "screenshot", "path": path, "input": input}, "image/png")
        try:
            token = headers["pioneer-render-metadata"].encode("ascii")
            decoded = base64.b64decode(token + b"=" * (-len(token) % 4), altchars=b"-_", validate=True)
            return Screenshot(data, json.loads(decoded.decode("utf-8")))
        except (KeyError, ValueError, RecursionError, binascii.Error):
            raise PioneerError("sdk.render_invalid_metadata") from None

    async def pdf(self, html: str) -> bytes:
        data, _ = await self._request({"operation": "pdf", "html": html}, "application/pdf")
        return data

    async def _request(self, body: dict, mime: str) -> tuple[bytes, httpx.Headers]:
        if self._closed:
            raise PioneerError("sdk.closed")
        host = self._host
        if host is None or "host.render" not in host.capabilities:
            raise PioneerError("sdk.capability_unavailable")
        task = asyncio.create_task(self._fetch(host, body, mime))
        self._requests.add(task)
        try:
            return await task
        except asyncio.CancelledError:
            if self._closed:
                raise PioneerError("sdk.render_cancelled") from None
            raise
        finally:
            self._requests.discard(task)

    @staticmethod
    async def _fetch(host: HostConfig, body: dict, mime: str) -> tuple[bytes, httpx.Headers]:
        endpoint = urlsplit(host.endpoint)
        url = urlunsplit(("https" if endpoint.scheme == "wss" else "http", endpoint.netloc,
                          endpoint.path.removesuffix("/") + "/render", "", ""))
        try:
            payload = json.dumps(body, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()
        except (TypeError, ValueError, RecursionError):
            raise PioneerError("sdk.invalid_params") from None
        if len(payload) > 64 * 1024**2:
            raise PioneerError("sdk.render_input_limit")
        headers = {"Authorization": f"Bearer {host.credential}", "Content-Type": "application/json"}
        try:
            async with asyncio.timeout(240):
                async with httpx.AsyncClient(follow_redirects=False, trust_env=False, timeout=None) as client:
                    async with client.stream("POST", url, content=payload, headers=headers) as response:
                        if response.status_code == 429:
                            raise host_error("host.render_busy")
                        if response.status_code in (401, 403):
                            raise host_error("host.revoked")
                        if response.is_redirect:
                            raise PioneerError("sdk.render_unavailable")
                        if not response.is_success or response.headers.get("content-type") != mime:
                            raise host_error("host.render_failed")
                        data = bytearray()
                        async for chunk in response.aiter_bytes(chunk_size=65536):
                            if len(data) + len(chunk) > 32 * 1024**2:
                                raise PioneerError("sdk.render_output_limit")
                            data.extend(chunk)
                        if not data:
                            raise PioneerError("sdk.render_empty_output")
                        return bytes(data), response.headers
        except TimeoutError:
            raise PioneerError("sdk.render_cancelled") from None
        except (httpx.HTTPError, httpx.InvalidURL):
            raise PioneerError("sdk.render_unavailable") from None

    async def _close(self) -> None:
        self._closed = True
        self._host = None
        tasks = tuple(self._requests)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
