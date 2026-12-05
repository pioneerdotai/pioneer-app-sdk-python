from dataclasses import dataclass

from ._errors import PioneerError

MAX_INTEGER = 2**53 - 1
CHUNK_SIZE = 16384
WINDOW = 65536


def unsigned(value: object, maximum: int = MAX_INTEGER) -> bool:
    return type(value) is int and 0 <= value <= maximum


@dataclass(frozen=True)
class PtyHead:
    start: int
    end: int
    exit_status: int | None
    failed: bool


@dataclass(frozen=True)
class PtyOutput:
    after: int
    next: int
    end: int
    bytes: bytes
    exit_status: int | None
    failed: bool


@dataclass(frozen=True)
class PtySnapshot(PtyOutput):
    input_sequence: int


def decode_output(value: object, after: int) -> PtyOutput:
    if not isinstance(value, dict):
        raise PioneerError("sdk.invalid_output")
    data = value.get("bytes")
    next_cursor, end = value.get("next"), value.get("end")
    exit_status, failed = _status(value)
    if (not isinstance(data, list) or len(data) > CHUNK_SIZE or not all(unsigned(b, 255) for b in data)
            or not unsigned(next_cursor) or next_cursor != after + len(data)
            or not unsigned(end) or end < next_cursor):
        raise PioneerError("sdk.invalid_output")
    return PtyOutput(after, next_cursor, end, bytes(data), exit_status, failed)


def decode_heads(value: object) -> list[tuple[str, PtyHead]]:
    entries = value.get("sessions") if isinstance(value, dict) else None
    if not isinstance(entries, list) or len(entries) > 8:
        raise PioneerError("sdk.invalid_output")
    heads = []
    for item in entries:
        if not isinstance(item, dict):
            raise PioneerError("sdk.invalid_output")
        session, start, end = item.get("session_id"), item.get("start"), item.get("end")
        status, failed = _status(item)
        if not isinstance(session, str) or not unsigned(start) or not unsigned(end) or end < start:
            raise PioneerError("sdk.invalid_output")
        heads.append((session, PtyHead(start, end, status, failed)))
    return heads


def _status(value: dict) -> tuple[int | None, bool]:
    status, failed = value.get("exit_status"), value.get("failed")
    if "exit_status" not in value or (status is not None and not unsigned(status, 2**32 - 1)) or type(failed) is not bool:
        raise PioneerError("sdk.invalid_output")
    return status, failed
