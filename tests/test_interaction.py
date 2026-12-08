import unittest

from expose_mcp import LEGACY, Client, ClientInputHandlers, RPCError, Server, Tool, ToolResult
from expose_mcp.rpc import METHOD_NOT_FOUND


class InteractionTests(unittest.IsolatedAsyncioTestCase):
    async def test_client_can_approve_and_supply_roots_sampling_and_form_input(self):
        asked = []

        def roots(_params):
            asked.append("roots")
            return {"roots": [{"uri": "file:///workspace"}]}

        async def sample(params):
            asked.append("sampling")
            self.assertEqual(params["maxTokens"], 5)
            return {"role": "assistant", "model": "fixture", "content": {"type": "text", "text": "approved"}}

        def elicit(_params):
            asked.append("elicitation")
            return {"action": "decline"}

        async def run(context, _arguments):
            roots_result = await context.request_input("roots/list")
            sample_result = await context.request_input("sampling/createMessage", {
                "maxTokens": 5, "messages": [{"role": "user", "content": {"type": "text", "text": "Sample"}}],
            })
            form_result = await context.request_input("elicitation/create", {
                "message": "Choose a public label.", "requestedSchema": {"type": "object", "properties": {}},
            })
            return ToolResult.structured({"roots": roots_result, "sample": sample_result, "form": form_result})

        server = Server("fixture", version="1", tools=[Tool("input", run, {"type": "object"})])
        handlers = ClientInputHandlers(roots=roots, sampling=sample, elicitation=elicit)
        async with Client.local(server, revision=LEGACY, input_handlers=handlers) as client:
            reply = await client.call_tool("input")
        self.assertEqual(asked, ["roots", "sampling", "elicitation"])
        self.assertEqual(reply["structuredContent"]["form"], {"action": "decline"})

    async def test_no_callback_without_legacy_capability(self):
        async def run(context, _arguments):
            await context.request_input("roots/list")
            return ToolResult.structured({})

        server = Server("fixture", version="1", tools=[Tool("input", run, {"type": "object"})])
        async with Client.local(server, revision=LEGACY) as client:
            with self.assertRaises(RPCError) as caught:
                await client.call_tool("input")
            self.assertEqual(caught.exception.code, METHOD_NOT_FOUND)
        async with Client.local(server, input_handlers=ClientInputHandlers(roots=lambda _: {"roots": []})) as client:
            with self.assertRaises(RPCError) as caught:
                await client.call_tool("input")
            self.assertEqual(caught.exception.code, METHOD_NOT_FOUND)

    async def test_official_legacy_client_supplies_roots_over_stdio(self):
        import importlib.util
        import os
        import sys
        from pathlib import Path

        if importlib.util.find_spec("mcp") is None:
            self.skipTest("Install reference MCP SDK for interoperability checks")
        from mcp import Client as ReferenceClient, StdioServerParameters
        from mcp.types import ListRootsResult, Root

        async def roots(_context):
            return ListRootsResult(roots=[Root(uri="file:///workspace")])

        fixture = Path(__file__).with_name("interaction_fixture.py")
        params = StdioServerParameters(
            command=sys.executable, args=[str(fixture)], env={"PYTHONPATH": os.environ.get("PYTHONPATH", "")},
        )
        async with ReferenceClient(params, mode="legacy", list_roots_callback=roots, read_timeout_seconds=3) as client:
            reply = await client.call_tool("roots")
        self.assertEqual(reply.structured_content, {"roots": [{"uri": "file:///workspace"}]})
