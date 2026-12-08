import importlib.util
import os
import sys
import unittest
from pathlib import Path

from expose_mcp import Client, ClientInputHandlers, HTTPConnection, InputRequest, InputRequired, RPCError
from expose_mcp import MODERN, Server, Tool, ToolResult, connect_local
from expose_mcp.http import HTTPApp, HTTPGrant
from expose_mcp.protocol import CLIENT_CAPABILITIES, PROTOCOL_VERSION
from expose_mcp.rpc import INVALID_PARAMS, MISSING_CLIENT_CAPABILITY
from test_http_client import exchange_for

_FORM = InputRequest("elicitation/create", {
    "message": "Choose a public label.", "mode": "form",
    "requestedSchema": {"type": "object", "properties": {"label": {"type": "string"}}},
})


async def choose(context, arguments):
    answer = context.input_responses.get("label")
    if answer is None:
        return InputRequired({"label": _FORM}, {"selected": arguments["name"]})
    if answer["action"] != "accept":
        return ToolResult.failure("The label was declined.")
    return ToolResult.structured({"selected": context.request_state, "content": answer["content"]})


def server_for_input():
    return Server("input", version="1", tools=[Tool("choose", choose, {"type": "object"})])


def accept_form(_params):
    return {"action": "accept", "content": {"label": "open"}}


def request_params(name="original"):
    return {
        "name": "choose", "arguments": {"name": name},
        "_meta": {PROTOCOL_VERSION: MODERN, CLIENT_CAPABILITIES: {"elicitation": {"form": {}}}},
    }


class ContinuationTests(unittest.IsolatedAsyncioTestCase):
    async def test_modern_client_completes_registered_user_input(self):
        async with Client.local(
            server_for_input(), input_handlers=ClientInputHandlers(elicitation=accept_form),
        ) as client:
            reply = await client.call_tool("choose", {"name": "original"})
            self.assertEqual(reply["structuredContent"], {
                "selected": {"selected": "original"}, "content": {"label": "open"},
            })

    async def test_rejects_tampered_state_changed_arguments_and_cross_connection_replay(self):
        server = server_for_input()
        async with connect_local(server) as peer, connect_local(server) as other:
            original = request_params()
            offered = await peer.request("tools/call", original, timeout=3)
            self.assertEqual(offered["resultType"], "input_required")
            token = offered["requestState"]
            resumed = {
                **original, "requestState": token,
                "inputResponses": {"label": accept_form({}), "unexpected": "ignored"},
            }
            for target, request in (
                (peer, {**resumed, "requestState": token + "x"}),
                (peer, {**resumed, "arguments": {"name": "different"}}),
                (other, resumed),
                (peer, {**resumed, "inputResponses": {"label": {"action": "unknown"}}}),
            ):
                with self.assertRaises(RPCError) as caught:
                    await target.request("tools/call", request, timeout=3)
                self.assertEqual(caught.exception.code, INVALID_PARAMS)
            next_round = await peer.request("tools/call", {**resumed, "inputResponses": {}}, timeout=3)
            self.assertEqual(next_round["resultType"], "input_required")
            reply = await peer.request("tools/call", resumed, timeout=3)
            self.assertEqual(reply["structuredContent"]["content"], {"label": "open"})

    async def test_unadvertised_client_capability_cannot_trigger_disclosure(self):
        async with Client.local(server_for_input()) as client:
            with self.assertRaises(RPCError) as caught:
                await client.call_tool("choose", {"name": "original"})
            self.assertEqual(caught.exception.code, MISSING_CLIENT_CAPABILITY)

    @unittest.skipUnless(importlib.util.find_spec("mcp"), "Install the interoperability HTTP harness")
    async def test_http_binds_each_continuation_to_the_authorized_principal(self):
        async def authorize(request):
            token = request.headers.get("authorization")
            if token in ("fixture-alice", "fixture-bob"):
                return HTTPGrant(token.removeprefix("fixture-"))
            return False

        app = HTTPApp(server_for_input(), authorize=authorize, stream_responses=True)
        async with exchange_for(app) as exchange:
            url = "http://127.0.0.1:8000/mcp"
            alice = HTTPConnection(url, exchange, headers={"authorization": "fixture-alice"})
            bob = HTTPConnection(url, exchange, headers={"authorization": "fixture-bob"})
            request = request_params()
            offered = await alice.request("tools/call", request, timeout=3)
            resumed = {**request, "requestState": offered["requestState"], "inputResponses": {"label": accept_form({})}}
            with self.assertRaises(RPCError) as caught:
                await bob.request("tools/call", resumed, timeout=3)
            self.assertEqual(caught.exception.code, INVALID_PARAMS)
            reply = await alice.request("tools/call", resumed, timeout=3)
            self.assertEqual(reply["structuredContent"]["content"], {"label": "open"})
            await alice.aclose()
            await bob.aclose()

    @unittest.skipUnless(importlib.util.find_spec("mcp"), "Install reference MCP SDK")
    async def test_official_client_retries_a_modern_request(self):
        from mcp import Client as ReferenceClient, StdioServerParameters
        from mcp.types import ElicitResult

        async def respond(*_arguments):
            return ElicitResult(action="accept", content={"label": "open"})

        fixture = Path(__file__).with_name("continuation_fixture.py")
        params = StdioServerParameters(
            command=sys.executable, args=[str(fixture)], env={"PYTHONPATH": os.environ.get("PYTHONPATH", "")},
        )
        async with ReferenceClient(params, elicitation_callback=respond, read_timeout_seconds=3) as client:
            self.assertEqual(client.protocol_version, MODERN)
            result = await client.call_tool("choose", {"name": "original"})
        self.assertEqual(result.structured_content["content"], {"label": "open"})
