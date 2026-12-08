import asyncio
import unittest

from expose_mcp import LEGACY, Client, Resource, ResourceContents, RPCError, Server, Tool, ToolResult
from expose_mcp.protocol import LOG_LEVEL


async def read(_context, uri):
    return [ResourceContents(uri, "example")]


class NotificationsTests(unittest.IsolatedAsyncioTestCase):
    async def test_updates_are_delivered_only_to_the_subscribed_stream(self):
        uri = "memory://watched"
        resource = Resource(uri, "Watched", read)
        server = Server("updates", version="1", resources=[resource], legacy_notifications=True)
        left, right = asyncio.Queue(), asyncio.Queue()
        async with (
            Client.local(server, revision=LEGACY, on_notification=left.put) as subscriber,
            Client.local(server, revision=LEGACY, on_notification=right.put) as observer,
            asyncio.timeout(3),
        ):
            await subscriber.subscribe_resource(uri)
            await server.resource_updated(uri)
            event = await left.get()
            self.assertEqual((event.method, event.params), ("notifications/resources/updated", {"uri": uri}))
            await subscriber.unsubscribe_resource(uri)
            await server.resource_updated(uri)
            await observer.list_resources()
            await subscriber.list_resources()
            self.assertTrue(left.empty())
            self.assertTrue(right.empty())
            await server.replace_content(resources=[Resource("memory://new", "New", read)])
            self.assertEqual((await left.get()).method, "notifications/resources/list_changed")
            self.assertEqual((await right.get()).method, "notifications/resources/list_changed")
            with self.assertRaises(RPCError):
                await subscriber.read_resource(uri)
        await server.replace_content()

    async def test_log_opt_in_for_legacy_connections_and_modern_requests(self):
        received = []

        async def notice(message):
            received.append(message)

        async def work(context, _arguments):
            await context.log("info", {"task": "example"})
            await context.log("error", {"task": "example"}, logger="fixture")
            return ToolResult.structured({})

        server = Server("logs", version="1", tools=[Tool("work", work, {"type": "object"})], stream_logging=True)
        async with Client.local(server, revision=LEGACY, on_notification=notice) as client:
            await client.call_tool("work")
            self.assertEqual(received, [])
            await client.set_log_level("warning")
            await client.call_tool("work")
            self.assertEqual([event.params["level"] for event in received], ["error"])
        received.clear()
        async with Client.local(server, on_notification=notice) as client:
            await client.call_tool("work")
            self.assertEqual(received, [])
            await client.request("tools/call", {"name": "work", "_meta": {LOG_LEVEL: "warning"}})
            self.assertEqual([event.params["level"] for event in received], ["error"])
            await client.call_tool("work")
            self.assertEqual(len(received), 1)
