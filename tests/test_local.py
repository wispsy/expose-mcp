import asyncio
import unittest

from expose_mcp import Client, RPCError, Server, Tool, ToolResult
from expose_mcp.peer import ConnectionClosed
from expose_mcp.rpc import INVALID_PARAMS


class LocalTests(unittest.IsolatedAsyncioTestCase):
    async def test_progress_and_result_share_the_framed_transport(self):
        notices = []

        async def notice(message):
            notices.append(message)

        async def echo(context, arguments):
            await context.progress(1, total=2)
            await context.progress(2, total=2)
            return ToolResult.structured(arguments)

        server = Server("local", version="1", tools=[Tool("echo", echo, {"type": "object"})])
        async with Client.local(server, on_notification=notice) as client:
            response = await client.request("tools/call", {
                "name": "echo", "arguments": {"yes": True}, "_meta": {"progressToken": "abc"},
            })
            self.assertEqual(response["structuredContent"], {"yes": True})
            self.assertEqual([event.params["progress"] for event in notices], [1, 2])
            self.assertEqual([event.params["progressToken"] for event in notices], ["abc", "abc"])
            with self.assertRaises(RPCError) as caught:
                await client.call_tool("unselected", {})
            self.assertEqual(caught.exception.code, INVALID_PARAMS)

    async def test_teardown_cancels_work_and_fails_the_pending_request(self):
        started = asyncio.Event()
        stopped = asyncio.Event()

        async def wait(_context, _arguments):
            started.set()
            try:
                await asyncio.Future()
            finally:
                stopped.set()

        server = Server("local", version="1", tools=[Tool("wait", wait, {"type": "object"})])
        async with Client.local(server) as client:
            pending = asyncio.create_task(client.call_tool("wait"))
            await asyncio.wait_for(started.wait(), 2)
        self.assertTrue(stopped.is_set())
        with self.assertRaises(ConnectionClosed):
            await pending
