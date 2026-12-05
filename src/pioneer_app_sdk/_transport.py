import asyncio
import json
import secrets
from collections.abc import Callable
from dataclasses import dataclass

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import InvalidStatus, WebSocketException

from ._config import HostConfig
from ._errors import PioneerError, host_error
from ._output import PtyHead, decode_heads

_TIMEOUT = 10
_WIRE_LIMIT = 128 * 1024


class _DirectConnect(connect):
    def process_redirect(self, exc: Exception) -> Exception:
        # Never forward a Gateway bearer token to a redirect target.
        return exc


class SentCancellation(asyncio.CancelledError):
    """The operation may have reached Gateway before its caller cancelled."""


@dataclass
class _Call:
    future: asyncio.Future
    apply: Callable | None


class Transport:
    def __init__(self, host: HostConfig | None):
        self._host = host
        self._socket: ClientConnection | None = None
        self._opening: asyncio.Task | None = None
        self._readers: set[asyncio.Task] = set()
        self._pending: dict[str, _Call] = {}
        self._inflight = 0
        self.generation = 0
        self.closed_error: PioneerError | None = None
        self.outputs: dict[str, Callable[[dict], None]] = {}
        self.changes: dict[str, Callable[[PtyHead], None]] = {}
        self.disconnects: set[Callable[[], None]] = set()

    async def _open(self) -> ClientConnection:
        host = self._host
        try:
            socket = await _DirectConnect(
                host.endpoint, additional_headers={"Authorization": f"Bearer {host.credential}"},
                open_timeout=_TIMEOUT, close_timeout=1, max_size=_WIRE_LIMIT,
                proxy=None, compression=None, ping_interval=None,
            )
        except InvalidStatus as exc:
            if exc.response.status_code in (401, 403):
                self._revoke()
            raise self.closed_error or PioneerError("sdk.disconnected") from None
        except (OSError, ValueError, TimeoutError, WebSocketException):
            raise PioneerError("sdk.disconnected") from None
        finally:
            self._opening = None
        self._socket = socket
        reader = asyncio.create_task(self._receive(socket))
        self._readers.add(reader)
        reader.add_done_callback(self._readers.discard)
        return socket

    async def _connect(self) -> ClientConnection:
        if self.closed_error:
            raise self.closed_error
        if self._host is None or "host.pty" not in self._host.capabilities:
            raise PioneerError("sdk.capability_unavailable")
        if self._socket is not None:
            return self._socket
        if self._opening is None:
            self._opening = asyncio.create_task(self._open())
            # A caller may cancel while a shared handshake is pending.
            self._opening.add_done_callback(lambda task: None if task.cancelled() else task.exception())
        return await asyncio.shield(self._opening)

    async def call(self, method: str, params: dict, apply: Callable | None = None) -> object:
        if self._inflight >= 64:
            raise PioneerError("sdk.capacity")
        self._inflight += 1
        try:
            return await self._call(method, params, apply)
        finally:
            self._inflight -= 1

    async def _call(self, method: str, params: dict, apply: Callable | None) -> object:
        socket = await self._connect()
        if self.closed_error:
            raise self.closed_error
        if socket is not self._socket:
            raise PioneerError("sdk.disconnected")
        if socket.transport.get_write_buffer_size() > _WIRE_LIMIT:
            raise PioneerError("sdk.capacity")
        request_id = secrets.token_urlsafe(16)[:21]
        while request_id in self._pending:
            request_id = secrets.token_urlsafe(16)[:21]
        encoded = json.dumps({"jsonrpc": "2.0", "id": request_id, "method": method, "params": params}, separators=(",", ":"))
        if len(encoded.encode()) > 120 * 1024:
            raise PioneerError("sdk.limit")
        future = asyncio.get_running_loop().create_future()
        self._pending[request_id] = _Call(future, apply)
        try:
            async with asyncio.timeout(_TIMEOUT):
                await socket.send(encoded)
                return await future
        except asyncio.CancelledError:
            raise SentCancellation() from None
        except (TimeoutError, OSError, WebSocketException):
            self._reset(socket)
            raise self.closed_error or PioneerError("sdk.delivery_unknown") from None
        finally:
            self._pending.pop(request_id, None)
            if future.done() and not future.cancelled():
                future.exception()
            else:
                future.cancel()

    async def _receive(self, socket: ClientConnection) -> None:
        try:
            async for raw in socket:
                if socket is not self._socket:
                    break
                self._dispatch(json.loads(raw))
        except (OSError, ValueError, TypeError, RecursionError, WebSocketException, PioneerError):
            pass
        finally:
            self._reset(socket)
            await socket.close()

    def _dispatch(self, message: object) -> None:
        if not isinstance(message, dict) or message.get("jsonrpc") != "2.0":
            raise ValueError
        request_id = message.get("id")
        if isinstance(request_id, str):
            call = self._pending.pop(request_id, None)
            if call is None or call.future.done():
                return
            error = message.get("error")
            if isinstance(error, dict):
                failure = host_error(error.get("message"), error.get("code"))
                call.future.set_exception(failure)
                if failure.code == "host.revoked":
                    self._revoke()
            elif "result" in message:
                result = message["result"]
                try:
                    if call.apply:
                        call.apply(result)
                except PioneerError as exc:
                    call.future.set_exception(exc)
                else:
                    call.future.set_result(result)
            else:
                call.future.set_exception(PioneerError("sdk.delivery_unknown"))
                raise ValueError
        elif message.get("method") == "host.pty.output":
            params = message.get("params")
            if not isinstance(params, dict) or not isinstance(params.get("session_id"), str):
                raise ValueError
            callback = self.outputs.get(params["session_id"])
            if callback:
                callback(params)
        elif message.get("method") == "host.pty.changed":
            for session, head in decode_heads(message.get("params")):
                callback = self.changes.get(session)
                if callback:
                    callback(head)

    def _reset(self, socket: ClientConnection, *, abort: bool = True) -> None:
        if self._socket is not socket:
            return
        self._socket = None
        self.generation += 1
        for call in self._pending.values():
            if not call.future.done():
                call.future.set_exception(self.closed_error or PioneerError("sdk.delivery_unknown"))
        self._pending.clear()
        if abort:
            socket.transport.abort()
        for callback in tuple(self.disconnects):
            callback()

    def _revoke(self) -> None:
        self.closed_error = host_error("host.revoked")
        if self._socket is not None:
            self._reset(self._socket)
        else:
            for callback in tuple(self.disconnects):
                callback()

    async def close(self) -> None:
        self.closed_error = self.closed_error or PioneerError("sdk.closed")
        opening = self._opening
        if opening:
            opening.cancel()
        socket = self._socket
        if socket is not None:
            self._reset(socket, abort=False)
            await socket.close()
        await asyncio.gather(*self._readers, *((opening,) if opening else ()), return_exceptions=True)
        self.outputs.clear()
        self.changes.clear()
        self.disconnects.clear()
        self._host = None
