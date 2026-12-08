import asyncio
import importlib.util
import json
import unittest

from expose_mcp import LEGACY, MODERN, Server, Tool, ToolResult, function_tool
from expose_mcp.http import HTTPApp
from expose_mcp.server import CLIENT_CAPABILITIES, PROTOCOL_VERSION

_HEADERS = {
    "host": "127.0.0.1:8000",
    "accept": "application/json, text/event-stream",
    "content-type": "application/json",
    "authorization": "Bearer test-authorized",
}


async def authorize(request):
    return request.headers.get("authorization") == _HEADERS["authorization"]


def modern(method, **params):
    return {
        "jsonrpc": "2.0", "id": 1, "method": method, "params": {
            **params, "_meta": {PROTOCOL_VERSION: MODERN, CLIENT_CAPABILITIES: {}},
        },
    }


async def post(app, *, headers=None, data=None, body=None, method="POST"):
    received = asyncio.Queue()
    sent = []
    supplied = {**_HEADERS, **(headers or {})}
    scope = {
        "type": "http", "path": "/mcp", "method": method,
        "headers": [(key.encode(), value.encode()) for key, value in supplied.items()],
    }
    await received.put({
        "type": "http.request", "body": body if body is not None else json.dumps(data).encode(),
    })

    async def send(event):
        sent.append(event)

    await app(scope, received.get, send)
    return sent[0]["status"], sent[1]["body"]


class HTTPTests(unittest.IsolatedAsyncioTestCase):
    async def test_origin_authorization_and_body_limit_precede_dispatch(self):
        called = False

        def greet(name: str) -> str:
            nonlocal called
            called = True
            return name

        app = HTTPApp(Server("hello", version="1", tools=[function_tool(greet)]),
                      authorize=authorize, max_request_body_size=256)
        for headers, expected in (
            ({"host": "example.org"}, 421),
            ({"origin": "https://example.org"}, 403),
            ({"authorization": "Bearer untrusted"}, 401),
            ({}, 413),
        ):
            with self.subTest(headers=headers):
                status, _ = await post(app, headers=headers, body=b"x" * 257)
                self.assertEqual(status, expected)
        self.assertFalse(called)

    async def test_modern_headers_are_checked_before_tool_invocation(self):
        calls = []

        def greet(name: str) -> str:
            calls.append(name)
            return name

        app = HTTPApp(Server("hello", version="1", tools=[function_tool(greet)]), authorize=authorize)
        data = modern("tools/call", name="greet", arguments={"name": "Ada"})
        correct = {"mcp-protocol-version": MODERN, "mcp-method": "tools/call", "mcp-name": "greet"}
        for wrong in ({"mcp-method": "ping"}, {"mcp-name": "other"}, {"mcp-protocol-version": LEGACY}):
            status, body = await post(app, headers={**correct, **wrong}, data=data)
            self.assertEqual(status, 400)
            self.assertEqual(json.loads(body)["error"]["code"], -32020)
        self.assertEqual(calls, [])
        status, body = await post(app, headers=correct, data=data)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["result"]["structuredContent"], {"result": "Ada"})
        self.assertEqual(calls, ["Ada"])

    async def test_modern_metadata_and_legacy_methods_have_distinct_errors(self):
        app = HTTPApp(Server("hello", version="1"), authorize=authorize)
        modern_headers = {"mcp-protocol-version": MODERN, "mcp-method": "server/discover"}
        request = modern("server/discover")
        request["params"] = {}
        status, body = await post(app, headers=modern_headers, data=request)
        self.assertEqual((status, json.loads(body)["error"]["code"]), (400, -32602))
        request["params"]["_meta"] = {PROTOCOL_VERSION: MODERN}
        status, body = await post(app, headers=modern_headers, data=request)
        self.assertEqual((status, json.loads(body)["error"]["code"]), (400, -32602))
        status, body = await post(app, headers={**modern_headers, "mcp-method": "ping"}, data=modern("ping"))
        self.assertEqual((status, json.loads(body)["error"]["code"]), (404, -32601))
        status, body = await post(app, headers={"mcp-protocol-version": LEGACY, "mcp-method": "ping"}, data={
            "jsonrpc": "2.0", "id": 2, "method": "ping",
        })
        self.assertEqual((status, json.loads(body)["result"]), (200, {}))

    async def test_schema_defined_routing_is_verified_before_dispatch(self):
        calls = []

        def handler(_context, arguments):
            calls.append(arguments)
            return ToolResult.structured(arguments)

        tool = Tool("route", handler, {"type": "object", "properties": {
            "nested": {"type": "object", "properties": {
                "team": {"type": "string", "x-mcp-header": "Team"},
                "slot": {"type": "integer", "x-mcp-header": "Slot"},
            }},
        }})
        app = HTTPApp(Server("routes", version="1", tools=[tool]), authorize=authorize)
        request = modern("tools/call", name="route", arguments={"nested": {"team": "世界", "slot": 2}})
        required = {
            "mcp-protocol-version": MODERN, "mcp-method": "tools/call", "mcp-name": "route",
            "mcp-param-team": "=?base64?5LiW55WM?=", "mcp-param-slot": "2.0",
        }
        for omitted in ("mcp-param-team", "mcp-param-slot"):
            status, body = await post(app, headers={k: v for k, v in required.items() if k != omitted}, data=request)
            self.assertEqual((status, json.loads(body)["error"]["code"]), (400, -32020))
        wrong = {**required, "mcp-param-team": "=?base64?invalid!?="}
        status, body = await post(app, headers=wrong, data=request)
        self.assertEqual((status, json.loads(body)["error"]["code"]), (400, -32020))
        self.assertEqual(calls, [])
        status, body = await post(app, headers=required, data=request)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["result"]["structuredContent"], request["params"]["arguments"])
        self.assertEqual(len(calls), 1)

    def test_routing_schema_requires_unique_primitive_property_paths(self):
        def handler(_context, _arguments):
            return ToolResult.structured({})

        with self.assertRaises(ValueError):
            Tool("bad", handler, {"type": "object", "properties": {
                "items": {"type": "array", "items": {"type": "string", "x-mcp-header": "nested"}},
            }})
        with self.assertRaises(ValueError):
            Tool("bad", handler, {"type": "object", "properties": {
                "one": {"type": "integer", "x-mcp-header": "Header"},
                "two": {"type": "integer", "x-mcp-header": "header"},
            }})

    async def test_capacity_and_disconnect_cancel_only_the_active_request(self):
        touched = asyncio.Event()
        ended = asyncio.Event()

        async def work() -> str:
            touched.set()
            try:
                await asyncio.Future()
            finally:
                ended.set()
            return "done"

        app = HTTPApp(Server("hello", version="1", tools=[function_tool(work)]),
                      authorize=authorize, max_concurrency=1)
        events = asyncio.Queue()
        sent = []
        data = modern("tools/call", name="work")
        headers = {**_HEADERS, "mcp-protocol-version": MODERN, "mcp-method": "tools/call", "mcp-name": "work"}
        scope = {
            "type": "http", "path": "/mcp", "method": "POST",
            "headers": [(key.encode(), value.encode()) for key, value in headers.items()],
        }

        async def send(event):
            sent.append(event)

        await events.put({"type": "http.request", "body": json.dumps(data).encode()})
        task = asyncio.create_task(app(scope, events.get, send))
        try:
            async with asyncio.timeout(2):
                await touched.wait()
                status, _ = await post(app)
                self.assertEqual(status, 503)
        finally:
            await events.put({"type": "http.disconnect"})
            await asyncio.wait_for(task, 2)
        self.assertTrue(ended.is_set())
        self.assertEqual(sent, [])

    async def test_session_ids_are_not_accepted(self):
        app = HTTPApp(Server("hello", version="1"), authorize=authorize)
        status, _ = await post(app, headers={"mcp-session-id": "arbitrary"})
        self.assertEqual(status, 404)

    @unittest.skipUnless(importlib.util.find_spec("mcp"), "Install reference MCP SDK")
    async def test_reference_client_in_both_revisions(self):
        from httpx2 import ASGITransport, AsyncClient
        from mcp import Client
        from mcp.client.streamable_http import streamable_http_client

        def greet(name: str) -> str:
            return f"Hello {name}"

        app = HTTPApp(Server("hello", version="1", tools=[function_tool(greet)]), authorize=authorize)
        for mode, revision in (("legacy", LEGACY), ("auto", MODERN)):
            with self.subTest(mode=mode):
                async with asyncio.timeout(10):
                    async with AsyncClient(
                        transport=ASGITransport(app), headers={"authorization": _HEADERS["authorization"]},
                    ) as http:
                        transport = streamable_http_client("http://127.0.0.1:8000/mcp", http_client=http)
                        async with Client(transport, mode=mode, read_timeout_seconds=3) as client:
                            self.assertEqual(client.protocol_version, revision)
                            self.assertEqual((await client.list_tools()).tools[0].name, "greet")
                            response = await client.call_tool("greet", {"name": "Ada"})
                            self.assertEqual(response.structured_content, {"result": "Hello Ada"})
