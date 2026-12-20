import asyncio
import hmac
import re
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from ._config import Config, load_config
from ._errors import PioneerError
from ._pty import PtyService
from ._resources import AppResources, read_app_resources
from ._render import Render
from ._transport import Transport

RawHeaders = Iterable[tuple[str | bytes, str | bytes]]


@dataclass(frozen=True)
class User:
    id: str


@dataclass(frozen=True)
class UserContext:
    user: User


@dataclass(frozen=True)
class Execution:
    id: str


@dataclass(frozen=True)
class Host:
    capabilities: tuple[str, ...]
    render: Render
    pty: PtyService


class AppServerContext:
    def __init__(self, config: Config):
        self._execution = Execution(config.execution_id)
        self._app_data = config.app_data
        self._credential = config.credential
        self._transport = Transport(config.host)
        self._host = Host(config.host.capabilities if config.host else (),
                          Render(config.host), PtyService(self._transport))
        self._closing: asyncio.Task | None = None

    @property
    def execution(self) -> Execution:
        return self._execution

    @property
    def app_data(self) -> Path:
        return self._app_data

    @property
    def host(self) -> Host:
        return self._host

    async def resources(self) -> AppResources:
        if self._closing is not None:
            raise PioneerError("sdk.closed")
        resources = await read_app_resources()
        if self._closing is not None:
            raise PioneerError("sdk.closed")
        return resources

    def authenticate_service_request(self, headers: RawHeaders) -> None:
        self._check_service(_security_headers(headers))

    def authenticate_request(self, headers: RawHeaders) -> UserContext:
        fields = _security_headers(headers)
        self._check_service(fields)
        user = fields.get(b"pioneer-app-user-id")
        if user is None or not re.fullmatch(rb"[A-Za-z0-9]{21}", user):
            raise PioneerError("sdk.user_missing")
        return UserContext(User(user.decode("ascii")))

    def _check_service(self, fields: dict[bytes, bytes | None]) -> None:
        if self._closing is not None:
            raise PioneerError("sdk.closed")
        credential = fields.get(b"pioneer-app-execution-credential")
        if (credential is None or not re.fullmatch(rb"[a-f0-9]{64}", credential)
                or not hmac.compare_digest(self._credential.encode("ascii"), credential)):
            raise PioneerError("sdk.unauthorized")

    async def close(self) -> None:
        if self._closing is None:
            self._credential = ""
            self._host.pty._closed = True
            self._host.render._closed = True
            self._closing = asyncio.create_task(self._close())
        await asyncio.shield(self._closing)

    async def _close(self) -> None:
        try:
            await self._host.render._close()
            await self._host.pty._close()
        finally:
            await self._transport.close()

    async def __aenter__(self) -> "AppServerContext":
        if self._closing is not None:
            raise PioneerError("sdk.closed")
        return self

    async def __aexit__(self, exc_type, exc, traceback) -> None:
        await self.close()


async def create_app_server_context(
    *, bootstrap: object = None, bootstrap_path: str | Path | None = None,
    app_data: str | Path | None = None, development: bool | None = None,
) -> AppServerContext:
    config = await asyncio.to_thread(
        load_config, bootstrap=bootstrap, bootstrap_path=bootstrap_path,
        app_data=app_data, development=development,
    )
    return AppServerContext(config)


def _security_headers(headers: RawHeaders) -> dict[bytes, bytes | None]:
    fields: dict[bytes, bytes | None] = {}
    for name, value in headers:
        key = name.lower().encode("ascii", "replace") if isinstance(name, str) else name.lower()
        if key in (b"pioneer-app-execution-credential", b"pioneer-app-user-id"):
            if key in fields:
                fields[key] = None
            else:
                fields[key] = value.encode("ascii", "replace") if isinstance(value, str) else value
    return fields
