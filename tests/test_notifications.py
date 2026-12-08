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
        server = Server(
            "updates", version="1", resources=[resource], legacy_notifications=True,
            authorize_subscription=lambda _context, _uri: True,
        )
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

    async def test_modern_acknowledges_and_filters_resource_and_list_updates(self):
        uri = "memory://watched"
        denied = "memory://secret"
        server = Server(
            "updates", version="1", resources=[Resource(uri, "Watched", read), Resource(denied, "Secret", read)],
            modern_subscriptions=True, authorize_subscription=lambda _context, candidate: candidate == uri,
        )
        notices = asyncio.Queue()
        async with Client.local(server, on_notification=notices.put) as client, asyncio.timeout(3):
            stream = asyncio.create_task(client.listen_notifications({
                "resourceSubscriptions": [uri, denied], "resourcesListChanged": True, "promptsListChanged": True,
            }))
            try:
                ack = await notices.get()
                self.assertEqual(ack.method, "notifications/subscriptions/acknowledged")
                self.assertEqual(ack.params["notifications"], {
                    "resourcesListChanged": True, "resourceSubscriptions": [uri],
                })
                subscription_id = ack.params["_meta"]
                await server.resource_updated(denied)
                await server.resource_updated(uri)
                update = await notices.get()
                self.assertEqual(update.method, "notifications/resources/updated")
                self.assertEqual(update.params, {"uri": uri, "_meta": subscription_id})
                await server.replace_content(resources=[Resource(denied, "Secret", read)])
                changed = await notices.get()
                self.assertEqual(changed.method, "notifications/resources/list_changed")
                self.assertEqual(changed.params["_meta"], subscription_id)
                server.close_subscriptions()
                self.assertEqual((await stream)["_meta"], subscription_id)
                self.assertTrue(notices.empty())
            finally:
                if not stream.done():
                    stream.cancel()
                    await asyncio.gather(stream, return_exceptions=True)

    async def test_official_client_receives_modern_resource_updates_over_stdio(self):
        import importlib.util
        import os
        import sys
        from pathlib import Path

        if importlib.util.find_spec("mcp") is None:
            self.skipTest("Install reference MCP SDK for interoperability checks")
        from mcp import Client as ReferenceClient, StdioServerParameters
        from mcp.client.subscriptions import ResourceUpdated

        fixture = Path(__file__).with_name("subscription_fixture.py")
        params = StdioServerParameters(
            command=sys.executable, args=[str(fixture)], env={"PYTHONPATH": os.environ.get("PYTHONPATH", "")},
        )
        async with asyncio.timeout(5), ReferenceClient(params, read_timeout_seconds=3) as client:
            async with client.listen(resource_subscriptions=["memory://test"]) as sub:
                await client.call_tool("update")
                event = await anext(sub)
                self.assertIsInstance(event, ResourceUpdated)
                self.assertEqual(event.uri, "memory://test")
                await client.call_tool("close")
                with self.assertRaises(StopAsyncIteration):
                    await anext(sub)
