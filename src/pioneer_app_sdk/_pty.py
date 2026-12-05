import asyncio
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from uuid import uuid4

from ._errors import PioneerError, host_error
from ._output import CHUNK_SIZE, WINDOW, PtyHead, PtyOutput, PtySnapshot, decode_output, unsigned
from ._transport import SentCancellation, Transport

_RECONNECT_ERRORS = {"sdk.disconnected", "sdk.delivery_unknown"}
_UNSENT_INPUT_ERRORS = {"sdk.capacity", "sdk.disconnected", "host.input_backpressure"}


@dataclass(frozen=True)
class Dimensions:
    cols: int
    rows: int
    pixel_width: int = 0
    pixel_height: int = 0

    def _wire(self) -> dict[str, int]:
        if (not all(unsigned(v, 1000) and v > 0 for v in (self.cols, self.rows))
                or not all(unsigned(v, 65535) for v in (self.pixel_width, self.pixel_height))):
            raise PioneerError("sdk.invalid_dimensions")
        return {"cols": self.cols, "rows": self.rows, "pixel_width": self.pixel_width,
                "pixel_height": self.pixel_height}


@dataclass(frozen=True)
class OutputFrame(PtyOutput):
    stream_id: str
    _ack: Callable[[], Awaitable[None]] = field(repr=False, compare=False)

    async def ack(self) -> None:
        await self._ack()


def _result_flag(value: object, key: str) -> None:
    if not isinstance(value, dict) or value.get(key) is not True:
        raise PioneerError("sdk.invalid_response")


class OutputSubscription:
    def __init__(
        self, pty: "Pty", after: int, on_output: Callable[[OutputFrame], None],
        on_error: Callable[[PioneerError], None],
    ):
        self._pty = pty
        self._transport = pty._transport
        self._on_output = on_output
        self._on_error = on_error
        self._cursor = after
        self._delivered = after
        self._stream = ""
        self._active = True
        self._recovering = True
        self._recoveries = 0
        self._recovery: asyncio.Task | None = None
        self._outstanding: deque[int] = deque()
        self._ack_lock = asyncio.Lock()
        self._pending_acks = 0
        self._transport.disconnects.add(self._disconnected)

    @property
    def cursor(self) -> int:
        return self._cursor

    def dispose(self) -> None:
        if not self._active:
            return
        self._active = False
        self._transport.outputs.pop(self._pty.id, None)
        self._transport.disconnects.discard(self._disconnected)
        self._pty._subscription = None
        if self._recovery and self._recovery is not asyncio.current_task():
            self._recovery.cancel()

    def _fail(self, error: PioneerError) -> None:
        if not self._active:
            return
        self.dispose()
        try:
            self._on_error(error)
        except Exception:
            pass

    async def _start(self) -> None:
        try:
            await self._watch()
        except PioneerError as error:
            await self._restore(error)
        finally:
            self._recovering = False

    async def _watch(self) -> None:
        if not self._active:
            raise PioneerError("sdk.cancelled")
        stream = str(uuid4())
        self._stream = stream
        self._delivered = self._cursor
        self._outstanding.clear()
        self._transport.outputs[self._pty.id] = self._receive
        connection = None

        def apply(value: object) -> None:
            nonlocal connection
            _result_flag(value, "subscribed")
            if value.get("window") != WINDOW:
                raise PioneerError("sdk.invalid_response")
            connection = self._transport.generation

        await self._transport.call("host.pty.subscribe", {
            "session_id": self._pty.id, "stream_id": stream, "after": self._cursor,
        }, apply)
        if not self._active:
            raise PioneerError("sdk.cancelled")
        if self._transport.closed_error:
            raise self._transport.closed_error
        if connection != self._transport.generation:
            raise PioneerError("sdk.disconnected")

    async def _restore(self, last: PioneerError) -> None:
        while self._active and self._recoveries < 3 and last.code in _RECONNECT_ERRORS:
            self._recoveries += 1
            try:
                await self._watch()
                return
            except PioneerError as error:
                last = error
        raise last

    def _disconnected(self) -> None:
        self._stream = ""
        if self._transport.closed_error:
            self._fail(self._transport.closed_error)
        elif self._active and not self._recovering:
            self._recovering = True
            self._recovery = asyncio.create_task(self._recover())

    async def _recover(self) -> None:
        try:
            await self._restore(PioneerError("sdk.disconnected"))
        except PioneerError as error:
            self._fail(error)
        finally:
            self._recovering = False

    def _receive(self, raw: dict) -> None:
        stream = self._stream
        if not self._active or not stream or raw.get("stream_id") != stream:
            return
        try:
            if raw.get("error"):
                raise host_error(raw["error"])
            if not unsigned(raw.get("after")) or raw["after"] != self._delivered:
                raise PioneerError("sdk.invalid_output")
            output = decode_output(raw, self._delivered)
            if (output.next - self._cursor > WINDOW
                    or (output.bytes and len(self._outstanding) >= 64)):
                raise PioneerError("sdk.capacity")
        except PioneerError as error:
            self._fail(error)
            return
        if output.bytes:
            self._outstanding.append(output.next)
        self._delivered = output.next
        frame = OutputFrame(
            output.after, output.next, output.end, output.bytes, output.exit_status,
            output.failed, stream, lambda: self._ack(stream, output.next),
        )
        try:
            self._on_output(frame)
        except Exception:
            self._fail(PioneerError("sdk.callback_failed"))

    async def _ack(self, stream: str, next_cursor: int) -> None:
        if self._pending_acks >= 64:
            raise PioneerError("sdk.capacity")
        self._pending_acks += 1
        try:
            async with self._ack_lock:
                if not self._active or self._stream != stream:
                    raise PioneerError("sdk.stale_receipt")
                if next_cursor <= self._cursor:
                    return

                def apply(value: object) -> None:
                    if (not self._active or self._stream != stream
                            or not isinstance(value, dict) or value.get("acknowledged") is not True):
                        raise PioneerError("sdk.stale_receipt")
                    self._cursor = next_cursor
                    while self._outstanding and self._outstanding[0] <= self._cursor:
                        self._outstanding.popleft()

                try:
                    await self._transport.call("host.pty.ack", {
                        "session_id": self._pty.id, "stream_id": stream, "after": next_cursor,
                    }, apply)
                except SentCancellation:
                    # Gateway may already have granted credit. Replace the stream
                    # from the last locally confirmed cursor.
                    if self._active and self._stream == stream:
                        self._disconnected()
                    raise
        finally:
            self._pending_acks -= 1


class Pty:
    def __init__(self, transport: Transport, session_id: str, sequence: int, release: Callable[[], None]):
        self._transport = transport
        self._id = session_id
        self._sequence = sequence
        self._release = release
        self._blocked = False
        self._closed = False
        self._closing: asyncio.Task | None = None
        self._lease_error: PioneerError | None = None
        self._last_lease = asyncio.get_running_loop().time()
        self._lease_failures = 0
        self._input_lock = asyncio.Lock()
        self._queued = 0
        self._subscription: OutputSubscription | None = None
        self._changes: set[Callable[[PtyHead], None]] = set()
        transport.changes[session_id] = self._changed
        transport.disconnects.add(self._disconnected)
        self._heartbeat = asyncio.create_task(self._maintain_lease())

    @property
    def id(self) -> str:
        return self._id

    def _check(self) -> None:
        if self._closed:
            raise PioneerError("sdk.closed")
        if self._transport.closed_error:
            raise self._transport.closed_error
        if self._lease_error:
            raise self._lease_error

    async def _call(self, operation: str, **params: object) -> object:
        self._check()
        return await self._transport.call(f"host.pty.{operation}", {"session_id": self.id, **params})

    async def write(self, data: str | bytes) -> None:
        self._check()
        if not isinstance(data, (str, bytes, bytearray, memoryview)):
            raise PioneerError("sdk.invalid_params")
        payload = data.encode() if isinstance(data, str) else bytes(data)
        if len(payload) > CHUNK_SIZE:
            raise PioneerError("sdk.limit")
        if self._queued >= 16:
            raise PioneerError("sdk.capacity")
        self._queued += 1
        try:
            async with self._input_lock:
                self._check()
                if self._blocked:
                    raise PioneerError("sdk.input_blocked")
                if not payload:
                    return
                sequence = self._sequence + 1
                if not unsigned(sequence):
                    raise PioneerError("sdk.limit")
                try:
                    result = await self._call("input", sequence=sequence, bytes=list(payload))
                    accepted = result.get("accepted_sequence") if isinstance(result, dict) else None
                    if not unsigned(accepted) or accepted != sequence:
                        raise PioneerError("sdk.invalid_response")
                    self._sequence = sequence
                except SentCancellation:
                    self._blocked = True
                    raise
                except PioneerError as error:
                    if error.code not in _UNSENT_INPUT_ERRORS:
                        self._blocked = True
                    raise
        finally:
            self._queued -= 1

    async def resize(self, dimensions: Dimensions) -> None:
        _result_flag(await self._call("resize", dimensions=dimensions._wire()), "resized")

    async def read(self, after: int) -> PtySnapshot:
        if not unsigned(after):
            raise PioneerError("sdk.invalid_cursor")
        raw = await self._call("read", after=after)
        out = decode_output(raw, after)
        sequence = raw.get("input_sequence")
        if not unsigned(sequence):
            raise PioneerError("sdk.invalid_output")
        return PtySnapshot(out.after, out.next, out.end, out.bytes, out.exit_status, out.failed, sequence)

    async def keepalive(self) -> None:
        self._check()

        def apply(value: object) -> None:
            _result_flag(value, "alive")
            self._lease_failures = 0
            self._last_lease = asyncio.get_running_loop().time()

        await self._transport.call("host.pty.keepalive", {"session_id": self.id}, apply)

    def on_changed(self, listener: Callable[[PtyHead], None]) -> Callable[[], None]:
        self._check()
        if len(self._changes) >= 64:
            raise PioneerError("sdk.capacity")
        self._changes.add(listener)
        return lambda: self._changes.discard(listener)

    def _changed(self, head: PtyHead) -> None:
        for listener in tuple(self._changes):
            if listener in self._changes:
                try:
                    listener(head)
                except Exception:
                    pass

    async def subscribe(
        self, *, on_output: Callable[[OutputFrame], None],
        on_error: Callable[[PioneerError], None], after: int = 0,
    ) -> OutputSubscription:
        self._check()
        if self._subscription is not None:
            raise PioneerError("sdk.subscription_exists")
        if not unsigned(after):
            raise PioneerError("sdk.invalid_cursor")
        subscription = OutputSubscription(self, after, on_output, on_error)
        self._subscription = subscription
        try:
            await subscription._start()
        except (PioneerError, asyncio.CancelledError):
            subscription.dispose()
            raise
        return subscription

    async def _maintain_lease(self) -> None:
        while True:
            await asyncio.sleep(10)
            if asyncio.get_running_loop().time() - self._last_lease >= 240:
                self._stop_lease(PioneerError("sdk.lease_unconfirmed"))
                return
            try:
                await self.keepalive()
            except PioneerError as error:
                if error.source == "host" and error.code not in {"host.capacity", "host.operation_failed"}:
                    self._stop_lease(error)
                    return
                self._lease_failures += 1
                if self._lease_failures >= 3:
                    self._stop_lease(PioneerError("sdk.lease_unconfirmed"))
                    return

    def _disconnected(self) -> None:
        if self._transport.closed_error:
            self._stop_lease(self._transport.closed_error)

    def _stop_lease(self, error: PioneerError) -> None:
        self._lease_error = error
        if self._subscription:
            self._subscription._fail(error)
        self._detach()

    def _detach(self) -> None:
        if self._heartbeat is not asyncio.current_task():
            self._heartbeat.cancel()
        self._transport.disconnects.discard(self._disconnected)
        self._transport.changes.pop(self.id, None)
        self._changes.clear()

    async def close(self) -> None:
        if self._closing is None:
            self._closed = True
            self._detach()
            if self._subscription:
                self._subscription.dispose()
            self._closing = asyncio.create_task(self._close())
        await asyncio.shield(self._closing)

    async def _close(self) -> None:
        await asyncio.gather(self._heartbeat, return_exceptions=True)
        result = await self._transport.call("host.pty.close", {"session_id": self.id})
        _result_flag(result, "closed")
        self._release()


class PtyService:
    def __init__(self, transport: Transport):
        self._transport = transport
        self._owned: set[Pty] = set()
        self._creating: set[asyncio.Task] = set()
        self._uncertain: set[str] = set()
        self._closed = False

    async def create(self, dimensions: Dimensions, *, command: Sequence[str] | None = None,
                     cwd: str | None = None) -> Pty:
        if self._closed:
            raise PioneerError("sdk.closed")
        if len(self._owned) + len(self._creating) + len(self._uncertain) >= 8:
            raise PioneerError("sdk.capacity")
        params = {"key": str(uuid4()), "dimensions": dimensions._wire()}
        if command is not None:
            if (isinstance(command, (str, bytes)) or not isinstance(command, Sequence)
                    or not 1 <= len(command) <= 128
                    or any(not _valid_argument(arg, 16384) or not arg for arg in command)):
                raise PioneerError("sdk.invalid_params")
            params["command"] = list(command)
        if cwd is not None:
            if not _valid_argument(cwd, 4096):
                raise PioneerError("sdk.invalid_params")
            params["cwd"] = cwd
        task = asyncio.create_task(self._create(params))
        self._creating.add(task)
        task.add_done_callback(self._creating.discard)
        return await task

    async def _create(self, params: dict) -> Pty:
        key = params["key"]
        try:
            try:
                result = await self._transport.call("host.pty.create", params)
            except PioneerError as error:
                if error.code != "sdk.delivery_unknown":
                    raise
                self._uncertain.add(key)
                # A retry uses the same Gateway idempotency key.
                result = await self._transport.call("host.pty.create", params)
        except SentCancellation:
            self._uncertain.add(key)
            raise
        if (not isinstance(result, dict) or not isinstance(result.get("session_id"), str)
                or not unsigned(result.get("input_sequence"))):
            self._uncertain.add(key)
            raise PioneerError("sdk.invalid_response")
        self._uncertain.discard(key)
        pty = Pty(self._transport, result["session_id"], result["input_sequence"], lambda: self._owned.discard(pty))
        self._owned.add(pty)
        if self._closed:
            await pty.close()
            raise PioneerError("sdk.closed")
        return pty

    async def _close(self) -> None:
        self._closed = True
        await asyncio.gather(*self._creating, return_exceptions=True)
        results = await asyncio.gather(*(pty.close() for pty in self._owned), return_exceptions=True)
        if self._uncertain or any(isinstance(result, BaseException) for result in results):
            raise PioneerError("sdk.cleanup_incomplete")


def _valid_argument(value: object, limit: int) -> bool:
    if not isinstance(value, str) or "\x00" in value:
        return False
    try:
        return len(value.encode()) <= limit
    except UnicodeError:
        return False
