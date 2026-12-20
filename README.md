# Pioneer App SDK for Python

Async Python server SDK for Pioneer Apps. Python 3.11+. The core API works with any framework. The optional ASGI adapter uses raw request headers and has no framework dependency.

The browser continues to use `@pioneercompany/app-sdk/client`. A Reflex app can import it through a React wrapper and initialize it in the browser module.

## Use in a backend

Run `uv sync` from this checkout, or install the checkout with `pip install /path/to/pioneer-app-sdk-py`.

Create one context per application execution and close it during shutdown. Gateway supplies `PIONEER_BOOTSTRAP` and `APP_DATA` to installed apps.

```python
from pioneer_app_sdk import create_app_server_context

app = await create_app_server_context()

# Use raw header pairs from the HTTP request or the WebSocket handshake.
identity = app.authenticate_request(raw_headers)
user_id = identity.user.id

# Readiness checks only the execution credential.
app.authenticate_service_request(readiness_headers)

await app.close()
```

For FastAPI or Starlette, pass the request or WebSocket's `scope` to `pioneer_app_sdk.asgi.authenticate_request(app, scope)`. Map authorization failures to the appropriate HTTP response or reject the WebSocket before accepting it. Use the resulting user ID when checking access to application resources. The SDK rejects duplicate security headers, so pass header pairs before any framework normalization that combines duplicates.

For a registered development app, pass `development=True` to load `credential.json` from the working directory when Gateway has supplied neither a bootstrap path nor explicit configuration. `PIONEER_ENV=development` enables the same behavior. The default development data directory is `.pioneer-data`.

## Host capabilities

Query `app.host.capabilities` before using optional Gateway services.

- `host.render` provides `await app.host.render.screenshot(path, input)` (PNG bytes and metadata) and `await app.host.render.pdf(html)` (PDF bytes).
- `host.pty` provides PTY creation, input, resize, snapshot reads, keepalive, change notifications and output streaming. The app is responsible for determining which users may access each PTY.

```python
import asyncio
from pioneer_app_sdk import Dimensions

frames = asyncio.Queue()
errors = []
pty = await app.host.pty.create(Dimensions(cols=80, rows=24))
try:
    output = await pty.subscribe(on_output=frames.put_nowait, on_error=errors.append)
    try:
        # In a long-running consumer, handle on_error alongside the frame queue.
        frame = await frames.get()
        consume(frame.bytes)
        await frame.ack()
    finally:
        output.dispose()
finally:
    await pty.close()
```

After a reconnect, frames carry a new `stream_id` and replay starts from the last confirmed cursor. Discard queued frames from the older stream and use byte cursors to avoid applying replayed bytes twice. Disposing a subscription stops local delivery and credit updates. Closing the PTY destroys the Gateway session.

Use `PioneerError.code` and `PioneerError.source` for error handling. Python task cancellation propagates as `CancelledError`. Input cancelled after send may already have reached Gateway, so the SDK blocks further writes to that PTY. Context shutdown reports `sdk.cleanup_incomplete` when it cannot account for all operations that could have created or left a PTY alive.

## Verify the package

```sh
uv run python -m unittest discover -s tests -v
uv build
```

The tests use local protocol peers and an HTTP mock. A production Gateway and installed Reflex app are separate integration checks.

## Release to PyPI

The GitHub workflow builds the wheel and source distribution, runs the test suite, and publishes version tags to PyPI with Trusted Publishing.

For the first release, configure a [pending Trusted Publisher](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/) in the PyPI account that will own the project. Use these values.

| Field | Value |
| --- | --- |
| PyPI project name | `pioneer-app-sdk` |
| GitHub owner | `pioneerdotai` |
| GitHub repository | `pioneer-app-sdk-python` |
| Workflow filename | `publish.yml` |
| GitHub environment | `pypi` |

Set the version in `pyproject.toml`, refresh `uv.lock` with `uv lock`, and push a matching `vX.Y.Z` tag from the release commit on `main`. GitHub obtains temporary publishing credentials through OIDC.

## Managed database connections

Request `postgres` or `kividb` in the installed App's manifest, then use
`await app.resources()` from the server context. Workers can call
`await read_app_resources()` directly. Use `resources.postgres.url` and
`resources.postgres.pool_size` with a PostgreSQL driver. Prefix every Redis key and
channel with `resources.kividb.prefix + ":"`. Read fresh credentials at each launch.
Never expose these URLs to views, logs or persistent App data.
