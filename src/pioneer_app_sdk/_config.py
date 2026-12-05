import json
import os
import re
import stat
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

from ._errors import PioneerError

_LIMIT = 16384
_CREDENTIAL = re.compile(r"[a-f0-9]{64}")


@dataclass(frozen=True)
class HostConfig:
    endpoint: str = field(repr=False)
    credential: str = field(repr=False)
    capabilities: tuple[str, ...]


@dataclass(frozen=True)
class Config:
    execution_id: str
    credential: str = field(repr=False)
    app_data: Path
    host: HostConfig | None


def _read(path: Path) -> bytes:
    # Nonblocking open avoids waiting on a FIFO where supported.
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0))
    with os.fdopen(fd, "rb") as file:
        info = os.fstat(file.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > _LIMIT:
            raise ValueError
        return file.read(_LIMIT + 1)


def load_config(
    *, bootstrap: object = None, bootstrap_path: str | Path | None = None,
    app_data: str | Path | None = None, development: bool | None = None,
) -> Config:
    configured_path = bootstrap_path if bootstrap_path is not None else os.getenv("PIONEER_BOOTSTRAP")
    if development is None:
        development = os.getenv("PIONEER_ENV", os.getenv("NODE_ENV")) == "development"
    local = development and bootstrap is None and configured_path is None
    data = app_data if app_data is not None else os.getenv("APP_DATA")
    if data is None and local:
        data = Path.cwd() / ".pioneer-data"
    if not isinstance(data, (str, Path)) or "\x00" in str(data) or not Path(data).is_absolute():
        raise PioneerError("sdk.invalid_app_data")

    path = Path.cwd() / "credential.json" if local else configured_path
    if bootstrap is None and (not isinstance(path, (str, Path)) or not Path(path).is_absolute()):
        raise PioneerError("sdk.bootstrap_missing")
    try:
        raw = _read(Path(path)) if bootstrap is None else json.dumps(
            bootstrap, ensure_ascii=False, allow_nan=False, separators=(",", ":")
        ).encode()
        if len(raw) > _LIMIT:
            raise ValueError
        value = json.loads(raw.decode("utf-8"))
        execution_id = value["execution_id"]
        credential = value["ui_proxy"]["credential"]
        if not re.fullmatch(r"[A-Za-z0-9_-]{21}", execution_id) or not _CREDENTIAL.fullmatch(credential):
            raise ValueError
        if value.get("ui_base_path", "/") != "/":
            raise ValueError
        host = _host_config(value["host_api"])
        if local and host is None:
            raise ValueError
        return Config(execution_id, credential, Path(data), host)
    except FileNotFoundError:
        code = "sdk.dev_credentials_missing" if local else "sdk.invalid_bootstrap"
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError, OverflowError):
        code = "sdk.invalid_bootstrap"
    # Raise outside the handler so parse exceptions cannot expose credentials.
    raise PioneerError(code)


def _host_config(value: object) -> HostConfig | None:
    if value is None:
        return None
    endpoint = value["endpoint"]
    credential = value["credential"]
    capabilities = value["capabilities"]
    if not _CREDENTIAL.fullmatch(credential) or not isinstance(capabilities, list):
        raise ValueError
    if any(not isinstance(item, str) or len(item) > 128 for item in capabilities):
        raise ValueError
    if not isinstance(endpoint, str) or any(ord(char) <= 32 or ord(char) == 127 for char in endpoint):
        raise ValueError
    url = urlsplit(endpoint)
    if (url.scheme not in ("ws", "wss") or not url.hostname or url.username is not None
            or "?" in endpoint or "#" in endpoint or '\\' in endpoint or url.port == 0):
        raise ValueError
    return HostConfig(endpoint, credential, tuple(capabilities))
