import re


class PioneerError(Exception):
    """Stable error code, independent of the Gateway's diagnostic text."""

    def __init__(self, code: str, *, rpc_code: int | None = None):
        self.code = code
        self.source = "host" if code.startswith("host.") else "sdk"
        self.rpc_code = rpc_code
        super().__init__(f"Pioneer operation failed ({code}).")


def host_error(code: object, rpc_code: object = None) -> PioneerError:
    safe = code if isinstance(code, str) and re.fullmatch(r"host\.[a-z_]{1,64}", code) else "host.operation_failed"
    return PioneerError(safe, rpc_code=rpc_code if type(rpc_code) is int else None)
