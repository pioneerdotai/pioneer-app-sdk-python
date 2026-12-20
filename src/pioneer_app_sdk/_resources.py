"""Server-only, execution-scoped managed database connections."""
import asyncio
import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

from ._errors import PioneerError


@dataclass(frozen=True)
class Postgres:
    url: str = field(repr=False)
    pool_size: int
    max_connections: int


@dataclass(frozen=True)
class KiviDB:
    url: str = field(repr=False)
    prefix: str
    lua: bool


@dataclass(frozen=True)
class AppResources:
    installation_id: str
    postgres: Postgres | None
    kividb: KiviDB | None


def _url(value: str, scheme: str, identity: str, path: str) -> str:
    parsed = urlsplit(value)
    if (parsed.scheme != scheme or parsed.hostname != "host.microsandbox.internal"
            or parsed.username != identity or not re.fullmatch("[a-f0-9]{64}", parsed.password or "")
            or not parsed.port or parsed.path != path or parsed.query or parsed.fragment
            or parsed.geturl() != value):
        raise ValueError
    return value


def _read(path: Path) -> AppResources:
    with path.open("rb") as stream:
        raw = stream.read(16385)
    if len(raw) > 16384:
        raise ValueError
    data = json.loads(raw)
    if (type(data["version"]) is not int or data["version"] != 1
            or set(data) - {"version", "installationId", "postgres", "kividb"}):
        raise ValueError
    identity = data["installationId"]
    if not re.fullmatch("pa_[0-9a-f]{32}", identity):
        raise ValueError
    pg = kv = None
    if "postgres" in data:
        db = data["postgres"]
        if (set(db) != {"url", "maxConnections", "poolSize"}
                or type(db["poolSize"]) is not int or type(db["maxConnections"]) is not int
                or not 1 <= db["poolSize"] <= db["maxConnections"]):
            raise ValueError
        pg = Postgres(_url(db["url"], "postgresql", identity, "/" + identity),
                      db["poolSize"], db["maxConnections"])
    if "kividb" in data:
        cache = data["kividb"]
        if (set(cache) != {"url", "prefix", "lua"} or cache["prefix"] != "app:" + identity
                or type(cache["lua"]) is not bool):
            raise ValueError
        kv = KiviDB(_url(cache["url"], "redis", identity, "/0"), cache["prefix"], cache["lua"])
    if not pg and not kv:
        raise ValueError
    return AppResources(identity, pg, kv)


async def read_app_resources(path: Path | None = None) -> AppResources:
    path = path or Path(os.environ.get("PIONEER_RESOURCES", ""))
    if not path.is_absolute():
        raise PioneerError("sdk.resources_missing")
    try:
        return await asyncio.to_thread(_read, path)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError):
        raise PioneerError("sdk.invalid_resources") from None
