import json
import tempfile
import unittest
from pathlib import Path

from pioneer_app_sdk import PioneerError, read_app_resources


class ResourceTests(unittest.IsolatedAsyncioTestCase):
    async def test_bound_credentials(self):
        identity = "pa_" + "0" * 32
        secret = "a" * 64
        auth = f"{identity}:{secret}@host.microsandbox.internal"
        grant = {
            "version": 1, "installationId": identity,
            "postgres": {"url": f"postgresql://{auth}:4500/{identity}",
                         "poolSize": 4, "maxConnections": 8},
            "kividb": {"url": f"redis://{auth}:4501/0",
                       "prefix": f"app:{identity}", "lua": True},
        }
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "resources.json"
            path.write_text(json.dumps(grant))
            resources = await read_app_resources(path)
            self.assertEqual(resources.postgres.pool_size, 4)
            self.assertEqual(resources.kividb.prefix, f"app:{identity}")
            self.assertNotIn(secret, repr(resources))
            grant["installationId"] = "pa_" + "f" * 32
            path.write_text(json.dumps(grant))
            with self.assertRaises(PioneerError) as error:
                await read_app_resources(path)
            self.assertEqual(error.exception.code, "sdk.invalid_resources")
            self.assertNotIn(secret, str(error.exception))
