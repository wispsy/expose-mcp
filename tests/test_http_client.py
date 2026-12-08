import importlib.util
import unittest
from contextlib import asynccontextmanager

from expose_mcp import HTTPConnection, LEGACY, MODERN, Client, RPCError, Server, Tool, ToolResult
from expose_mcp.http import HTTPApp
from expose_mcp.http_client import HTTPResponse
from expose_mcp.peer import ConnectionClosed
from expose_mcp.protocol import PROTOCOL_VERSION
from expose_mcp.rpc import INVALID_REQUEST


@asynccontextmanager
async def exchange_for(app):
    from httpx2 import ASGITransport, AsyncClient

    async with AsyncClient(transport=ASGITransport(app)) as http:
        @asynccontextmanager
        async def exchange(method, url, *, headers, body):
            async with http.stream(
                method, url, headers=headers, content=body, follow_redirects=False,
            ) as response:
                yield HTTPResponse(response.status_code, response.headers, response.aiter_bytes())

        yield exchange


async def authorize(_request):
    return True


class HTTPClientTests(unittest.IsolatedAsyncioTestCase):
    async def test_sse_chunk_boundaries_and_correlation(self):
        received = []

        async def notice(message):
            received.append(message)

        async def chunks():
            for value in (
                b"\xef\xbb\xbf: heartbeat\r", b"\n\r\n",
                b'data: {"jsonrpc":"2.0","method":"notifications/progress","params":{"progress":1}}\n\n',
                b'event: message\r\ndata: {"jsonrpc":"2.0","id":0,\r',
                b'\ndata: "result":{"done":true}}\r\n\r\n',
            ):
                yield value

        @asynccontextmanager
        async def exchange(_method, _url, *, headers, body):
            self.assertEqual(headers["mcp-method"], "tools/list")
            self.assertEqual(headers["mcp-protocol-version"], MODERN)
            self.assertIsInstance(body, bytes)
            yield HTTPResponse(200, {"Content-Type": "text/event-stream"}, chunks())

        connection = HTTPConnection("http://127.0.0.1:8000/mcp", exchange, on_notification=notice)
        result = await connection.request("tools/list", {"_meta": {PROTOCOL_VERSION: MODERN}})
        self.assertEqual(result, {"done": True})
        self.assertEqual([event.method for event in received], ["notifications/progress"])
        await connection.aclose()
        with self.assertRaises(ConnectionClosed):
            await connection.request("tools/list")

    async def test_wrong_response_id_is_rejected(self):
        async def chunks():
            yield b'{"jsonrpc":"2.0","id":99,"result":{}}'

        @asynccontextmanager
        async def exchange(_method, _url, *, headers, body):
            yield HTTPResponse(200, {"content-type": "application/json"}, chunks())

        connection = HTTPConnection("http://127.0.0.1:8000/mcp", exchange)
        with self.assertRaises(RPCError) as caught:
            await connection.request("server/discover", {"_meta": {PROTOCOL_VERSION: MODERN}})
        self.assertEqual(caught.exception.code, INVALID_REQUEST)

    @unittest.skipUnless(importlib.util.find_spec("mcp"), "Install reference MCP SDK")
    async def test_http_client_in_both_directions_and_both_revisions(self):
        from mcp.server import Server as ReferenceServer
        from mcp.types import CallToolResult, ListToolsResult, TextContent, Tool as ReferenceTool

        async def list_tools(_context, _params):
            return ListToolsResult(tools=[ReferenceTool(name="echo", input_schema={"type": "object"})])

        async def call_tool(_context, _params):
            return CallToolResult(
                content=[TextContent(type="text", text="approved")], structured_content={"echo": "approved"},
            )

        for revision, json_response in ((LEGACY, False), (MODERN, True), (MODERN, False)):
            with self.subTest(revision=revision, json_response=json_response):
                server = ReferenceServer("reference", version="1", on_list_tools=list_tools, on_call_tool=call_tool)
                app = server.streamable_http_app(json_response=json_response, stateless_http=revision == MODERN)
                async with app.router.lifespan_context(app), exchange_for(app) as exchange:
                    connection = HTTPConnection("http://127.0.0.1:8000/mcp", exchange)
                    client = Client(connection)
                    try:
                        await client.initialize(revision=revision, timeout=3)
                        self.assertEqual((await client.list_tools())["tools"][0]["name"], "echo")
                        self.assertEqual((await client.call_tool("echo"))["structuredContent"], {"echo": "approved"})
                        if revision == LEGACY:
                            self.assertIsNotNone(connection._session_id)
                    finally:
                        await connection.aclose()

    @unittest.skipUnless(importlib.util.find_spec("mcp"), "Install the interoperability HTTP harness")
    async def test_client_mirrors_known_custom_headers(self):
        def handler(_context, arguments):
            return ToolResult.structured(arguments)

        tool = Tool("echo", handler, {"type": "object", "properties": {
            "route": {"type": "string", "x-mcp-header": "Route"},
        }})
        app = HTTPApp(Server("host", version="1", tools=[tool]), authorize=authorize)
        async with exchange_for(app) as exchange:
            connection = HTTPConnection("http://127.0.0.1:8000/mcp", exchange)
            client = Client(connection)
            await client.initialize(timeout=3)
            await client.list_tools()
            reply = await client.call_tool("echo", {"route": "世界"})
            self.assertEqual(reply["structuredContent"], {"route": "世界"})
            await connection.aclose()

    @unittest.skipUnless(importlib.util.find_spec("mcp"), "Install the interoperability HTTP harness")
    async def test_sse_server_streams_request_scoped_progress_to_reference_client(self):
        from httpx2 import ASGITransport, AsyncClient
        from mcp import Client as ReferenceClient
        from mcp.client.streamable_http import streamable_http_client

        events = []

        async def progress(value, total, _message):
            events.append((value, total))

        async def handler(context, _arguments):
            await context.progress(1, total=2)
            await context.progress(2, total=2)
            return ToolResult.structured({"done": True})

        tool = Tool("progress", handler, {"type": "object"})
        app = HTTPApp(Server("stream", version="1", tools=[tool]), authorize=authorize, stream_responses=True)
        for mode in ("legacy", "auto"):
            with self.subTest(mode=mode):
                events.clear()
                async with AsyncClient(transport=ASGITransport(app)) as http:
                    transport = streamable_http_client("http://127.0.0.1:8000/mcp", http_client=http)
                    async with ReferenceClient(transport, mode=mode, read_timeout_seconds=3) as client:
                        result = await client.call_tool("progress", progress_callback=progress)
                        self.assertEqual(result.structured_content, {"done": True})
                self.assertEqual(events, [(1, 2), (2, 2)])

    @unittest.skipUnless(importlib.util.find_spec("mcp"), "Install the interoperability HTTP harness")
    async def test_sse_server_preserves_protocol_errors_before_first_event(self):
        def handler(_context, _arguments):
            return ToolResult.structured({})

        app = HTTPApp(
            Server("stream", version="1", tools=[Tool("available", handler, {"type": "object"})]),
            authorize=authorize, stream_responses=True,
        )
        async with exchange_for(app) as exchange:
            connection = HTTPConnection("http://127.0.0.1:8000/mcp", exchange)
            client = Client(connection)
            try:
                await client.initialize(timeout=3)
                with self.assertRaises(RPCError) as caught:
                    await client.request("removed/method", timeout=3)
                self.assertEqual(caught.exception.code, -32601)
            finally:
                await connection.aclose()
