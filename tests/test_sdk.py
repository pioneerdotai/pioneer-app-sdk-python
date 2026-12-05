import asyncio
import base64
import json
import re
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx
from websockets.asyncio.server import serve
from websockets.http11 import Response
from websockets.datastructures import Headers

from pioneer_app_sdk import Dimensions, PioneerError, create_app_server_context
from pioneer_app_sdk.asgi import authenticate_request

CREDENTIAL = "a" * 64
USER = "UserFixture0000000001"
EXECUTION = "execution_fixture_001"
AUTH = [(b"pioneer-app-execution-credential", CREDENTIAL.encode()), (b"pioneer-app-user-id", USER.encode())]


def bootstrap(endpoint=None, capabilities=()):
    host = {"endpoint": endpoint, "credential": CREDENTIAL, "capabilities": list(capabilities)} if endpoint else None
    return {"execution_id": EXECUTION, "ui_proxy": {"credential": CREDENTIAL}, "host_api": host}


async def context(endpoint=None, capabilities=()):
    return await create_app_server_context(
        bootstrap=bootstrap(endpoint, capabilities), app_data=Path(tempfile.gettempdir())
    )


async def reply(socket, request, result):
    await socket.send(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}))


async def frame(socket, params, after, data):
    await socket.send(json.dumps({"jsonrpc": "2.0", "method": "host.pty.output", "params": {
        "session_id": params["session_id"], "stream_id": params["stream_id"],
        "after": after, "next": after + len(data), "end": after + len(data),
        "bytes": list(data), "failed": False, "exit_status": None,
    }}))


class AuthTest(unittest.IsolatedAsyncioTestCase):
    async def test_authorize_http_and_websocket_from_raw_headers(self):
        async with await context() as app:
            self.assertEqual(app.execution.id, EXECUTION)
            self.assertEqual(app.authenticate_request(AUTH).user.id, USER)
            for scope_type in ("http", "websocket"):
                self.assertEqual(authenticate_request(app, {"type": scope_type, "headers": AUTH}).user.id, USER)
            app.authenticate_service_request(AUTH[:1])
            with self.assertRaisesRegex(PioneerError, r"sdk\.unauthorized"):
                app.authenticate_request(AUTH + [(b"Pioneer-App-Execution-Credential", CREDENTIAL.encode())])
            with self.assertRaisesRegex(PioneerError, r"sdk\.user_missing"):
                app.authenticate_request(AUTH + AUTH[1:])
            with self.assertRaisesRegex(PioneerError, r"sdk\.unauthorized"):
                app.authenticate_request(AUTH[1:])
        with self.assertRaisesRegex(PioneerError, r"sdk\.closed"):
            app.authenticate_request(AUTH)

    async def test_bootstrap_file_and_invalid_inputs(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "bootstrap.json"
            path.write_text(json.dumps(bootstrap()), encoding="utf-8")
            async with await create_app_server_context(bootstrap_path=path, app_data=directory) as app:
                self.assertEqual(app.app_data, Path(directory))
            for bad in (b"private-data", b" " * 16385):
                path.write_bytes(bad)
                with self.assertRaisesRegex(PioneerError, r"sdk\.invalid_bootstrap") as raised:
                    await create_app_server_context(bootstrap_path=path, app_data=directory)
                self.assertIsNone(raised.exception.__context__)

    async def test_no_host_capabilities(self):
        async with await context() as app:
            with self.assertRaisesRegex(PioneerError, r"sdk\.capability_unavailable"):
                await app.host.pty.create(Dimensions(80, 24))
            with self.assertRaisesRegex(PioneerError, r"sdk\.capability_unavailable"):
                await app.host.render.pdf("<p>hi</p>")


class PtyTest(unittest.IsolatedAsyncioTestCase):
    async def test_stream_ack_replay_and_close(self):
        seen = asyncio.Queue()
        output = asyncio.Queue()
        errors = []
        first_connection = asyncio.Future()
        closed = asyncio.Event()
        connection_count = 0

        async def handler(socket):
            nonlocal connection_count
            connection_count += 1
            if connection_count == 1:
                first_connection.set_result(socket)
            self.assertEqual(socket.request.headers["Authorization"], f"Bearer {CREDENTIAL}")
            async for data in socket:
                request = json.loads(data)
                params = request["params"]
                method = request["method"]
                self.assertTrue(re.fullmatch(r"[A-Za-z0-9_-]{21}", request["id"]))
                await seen.put((method, params))
                if method == "host.pty.create":
                    await reply(socket, request, {"session_id": "test-pty", "input_sequence": 0})
                elif method == "host.pty.subscribe":
                    await reply(socket, request, {"subscribed": True, "window": 65536})
                    await frame(socket, params, params["after"], b"a" if not params["after"] else b"b")
                elif method == "host.pty.ack":
                    await reply(socket, request, {"acknowledged": True})
                elif method == "host.pty.input":
                    await reply(socket, request, {"accepted_sequence": params["sequence"]})
                elif method == "host.pty.read":
                    await reply(socket, request, {"next": 1, "end": 1, "bytes": [97],
                                                  "exit_status": None, "failed": False, "input_sequence": 2})
                elif method == "host.pty.resize":
                    await reply(socket, request, {"resized": True})
                elif method == "host.pty.keepalive":
                    await reply(socket, request, {"alive": True})
                elif method == "host.pty.close":
                    await reply(socket, request, {"closed": True})
                    closed.set()

        async with serve(handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            async with await context(f"ws://127.0.0.1:{port}/apps/host", ["host.pty"]) as app:
                async with asyncio.timeout(5):
                    pty = await app.host.pty.create(Dimensions(80, 24))
                    await asyncio.gather(pty.write("one"), pty.write("two"))
                    await pty.resize(Dimensions(100, 30))
                    await pty.keepalive()
                    snapshot = await pty.read(0)
                    self.assertEqual((snapshot.bytes, snapshot.input_sequence), (b"a", 2))
                    sub = await pty.subscribe(on_output=output.put_nowait, on_error=errors.append)
                    first = await output.get()
                    self.assertEqual(first.bytes, b"a")
                    self.assertEqual(sub.cursor, 0)
                    await first.ack()
                    self.assertEqual(sub.cursor, 1)
                    await (await first_connection).close()
                    replay = await output.get()
                    self.assertEqual((replay.after, replay.bytes), (1, b"b"))
                    with self.assertRaisesRegex(PioneerError, r"sdk\.stale_receipt"):
                        await first.ack()
                    await replay.ack()
                    sub.dispose()
                    self.assertEqual(errors, [])
            self.assertTrue(closed.is_set())
            events = [seen.get_nowait() for _ in range(seen.qsize())]
            self.assertEqual([p["sequence"] for m, p in events if m == "host.pty.input"], [1, 2])
            self.assertEqual([p["after"] for m, p in events if m == "host.pty.subscribe"], [0, 1])

    async def test_ambiguous_create_reuses_key_and_cancelled_input_blocks_replay(self):
        create_keys = []
        input_received = asyncio.Event()

        async def handler(socket):
            async for data in socket:
                request = json.loads(data)
                method, params = request["method"], request["params"]
                if method == "host.pty.create":
                    create_keys.append(params["key"])
                    if len(create_keys) == 1:
                        await socket.close()
                        return
                    await reply(socket, request, {"session_id": "test-pty", "input_sequence": 0})
                elif method == "host.pty.input":
                    input_received.set()
                elif method == "host.pty.close":
                    await reply(socket, request, {"closed": True})

        async with serve(handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            async with await context(f"ws://127.0.0.1:{port}/apps/host", ["host.pty"]) as app:
                async with asyncio.timeout(5):
                    pty = await app.host.pty.create(Dimensions(80, 24))
                    self.assertEqual(create_keys, [create_keys[0]] * 2)
                    writing = asyncio.create_task(pty.write("one"))
                    await input_received.wait()
                    writing.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await writing
                    with self.assertRaisesRegex(PioneerError, r"sdk\.input_blocked"):
                        await pty.write("two")

    async def test_gateway_credentials_are_not_forwarded_on_redirect(self):
        reached = []

        async def target(socket):
            reached.append(socket.request.path)

        async with serve(target, "127.0.0.1", 0) as redirect_target:
            target_port = redirect_target.sockets[0].getsockname()[1]

            def redirect(connection, request):
                return Response(302, "Found", Headers({"Location": f"ws://127.0.0.1:{target_port}/"}), b"")

            async with serve(target, "127.0.0.1", 0, process_request=redirect) as server:
                port = server.sockets[0].getsockname()[1]
                async with await context(f"ws://127.0.0.1:{port}/apps/host", ["host.pty"]) as app:
                    with self.assertRaisesRegex(PioneerError, r"sdk\.disconnected"):
                        await app.host.pty.create(Dimensions(80, 24))
        self.assertEqual(reached, [])


class RenderTest(unittest.IsolatedAsyncioTestCase):
    async def test_render_route_media_and_status(self):
        def handler(request):
            self.assertEqual(str(request.url), "http://localhost:9000/apps/host/render")
            self.assertEqual(request.headers["authorization"], f"Bearer {CREDENTIAL}")
            body = json.loads(request.content)
            if body["operation"] == "screenshot":
                encoded = base64.urlsafe_b64encode(b'{"page":1}').decode().rstrip("=")
                return httpx.Response(200, headers={
                    "content-type": "image/png", "pioneer-render-metadata": encoded,
                }, content=b"png")
            if body["html"] == "busy":
                return httpx.Response(429)
            return httpx.Response(200, headers={"content-type": "application/pdf"}, content=b"pdf")

        client = httpx.AsyncClient
        transport = httpx.MockTransport(handler)
        with patch("pioneer_app_sdk._render.httpx.AsyncClient", side_effect=lambda **kw: client(**kw, transport=transport)):
            async with await context("ws://localhost:9000/apps/host", ["host.render"]) as app:
                result = await app.host.render.screenshot("/render-page", {"a": 1})
                self.assertEqual((result.data, result.metadata), (b"png", {"page": 1}))
                self.assertEqual(await app.host.render.pdf("<p>hi</p>"), b"pdf")
                with self.assertRaisesRegex(PioneerError, r"host\.render_busy"):
                    await app.host.render.pdf("busy")
