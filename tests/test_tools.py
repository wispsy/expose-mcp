import asyncio
import importlib.util
import os
import sys
import unittest
from pathlib import Path

from expose_mcp import LEGACY, MODERN, Client, RPCError, connect_stdio
from expose_mcp.rpc import INVALID_PARAMS, INVALID_REQUEST, UNSUPPORTED_VERSION
from expose_mcp.server import CLIENT_CAPABILITIES, PROTOCOL_VERSION

_FIXTURE = str(Path(__file__).with_name("tools_fixture.py"))
_HAS_REFERENCE = importlib.util.find_spec("mcp") is not None


class ToolsTests(unittest.IsolatedAsyncioTestCase):
    async def test_python_client_uses_each_revision_and_validates_input(self):
        for revision in (LEGACY, MODERN):
            with self.subTest(revision=revision):
                async with connect_stdio([sys.executable, _FIXTURE]) as peer:
                    client = Client(peer)
                    await client.initialize(revision=revision, timeout=3)
                    result = await client.list_tools()
                    tool = result["tools"][0]
                    self.assertEqual(tool["inputSchema"]["required"], ["name"])
                    self.assertEqual(tool["outputSchema"]["properties"]["result"]["type"], "array")
                    result = await client.call_tool("greet", {"name": "Ada", "count": 2})
                    self.assertEqual(result["structuredContent"], {"result": ["Hello Ada"] * 2})
                    invalid = await client.call_tool("greet", {"name": "Ada", "count": True})
                    self.assertTrue(invalid["isError"])
                    with self.assertRaises(RPCError) as caught:
                        await client.call_tool("unselected", {})
                    self.assertEqual(caught.exception.code, INVALID_PARAMS)

    async def test_rejects_requests_outside_a_valid_protocol_context(self):
        async with connect_stdio([sys.executable, _FIXTURE]) as peer:
            with self.assertRaises(RPCError) as caught:
                await peer.request("tools/list")
            self.assertEqual(caught.exception.code, INVALID_REQUEST)
            invalid_version = {PROTOCOL_VERSION: "2100-01-01", CLIENT_CAPABILITIES: {}}
            with self.assertRaises(RPCError) as caught:
                await peer.request("tools/list", {"_meta": invalid_version})
            self.assertEqual(caught.exception.code, UNSUPPORTED_VERSION)
            self.assertEqual(caught.exception.data["supported"], [MODERN, LEGACY])
            with self.assertRaises(RPCError) as caught:
                await peer.request("tools/list", {"_meta": {PROTOCOL_VERSION: MODERN}})
            self.assertEqual(caught.exception.code, INVALID_PARAMS)

    @unittest.skipUnless(_HAS_REFERENCE, "Install reference MCP SDK for interoperability checks")
    async def test_reference_client_connects_to_expose_server(self):
        from mcp import Client as ReferenceClient, StdioServerParameters

        for mode, revision in (("legacy", LEGACY), ("auto", MODERN)):
            with self.subTest(mode=mode):
                params = StdioServerParameters(command=sys.executable, args=[_FIXTURE], env={
                    "PYTHONPATH": os.environ.get("PYTHONPATH", ""),
                })
                async with asyncio.timeout(10):
                    async with ReferenceClient(params, mode=mode, read_timeout_seconds=3) as client:
                        self.assertEqual(client.protocol_version, revision)
                        self.assertEqual((await client.list_tools()).tools[0].name, "greet")
                        response = await client.call_tool("greet", {"name": "Ada"})
                        self.assertEqual(response.structured_content, {"result": ["Hello Ada"]})

    @unittest.skipUnless(_HAS_REFERENCE, "Install reference MCP SDK for interoperability checks")
    async def test_expose_client_connects_to_reference_server(self):
        for revision in (LEGACY, MODERN):
            with self.subTest(revision=revision):
                async with connect_stdio([sys.executable, _FIXTURE, "reference"]) as peer:
                    client = Client(peer)
                    await client.initialize(revision=revision, timeout=3)
                    response = await client.call_tool("greet", {"name": "Ada"})
                    self.assertEqual(response["structuredContent"], {"result": ["Hello Ada"]})
