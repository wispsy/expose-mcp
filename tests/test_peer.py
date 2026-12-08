import asyncio
import sys
import unittest
from contextlib import asynccontextmanager
from pathlib import Path

from expose_mcp.peer import ConnectionClosed, Peer
from expose_mcp.rpc import INVALID_REQUEST, METHOD_NOT_FOUND, Error, Request, encode, parse
from expose_mcp.stdio import connect_stdio


class MemoryChannel:
    def __init__(self, incoming, outgoing):
        self.incoming = incoming
        self.outgoing = outgoing

    async def receive(self):
        return await self.incoming.get()

    async def send(self, frame):
        await self.outgoing.put(frame)


@asynccontextmanager
async def connected(on_request, client_handler=None):
    incoming, outgoing = asyncio.Queue(), asyncio.Queue()
    server = Peer(MemoryChannel(incoming, outgoing), on_request=on_request)
    client = Peer(MemoryChannel(outgoing, incoming), on_request=client_handler)
    server_task = asyncio.create_task(server.run())
    client_task = asyncio.create_task(client.run())
    try:
        async with asyncio.timeout(3):
            yield client, server
    finally:
        await incoming.put(None)
        await outgoing.put(None)
        await asyncio.gather(server_task, client_task)


class PeerTests(unittest.IsolatedAsyncioTestCase):
    async def test_out_of_order_correlation_and_bidirectional_exchange(self):
        hold = asyncio.Event()

        async def handle(message):
            if message.method == "slow":
                await hold.wait()
            if message.method == "nested":
                return await server.request("callback")
            return {"method": message.method}

        async def callback(message):
            return {"callback": message.method}

        async with connected(handle, callback) as (client, server):
            slow = asyncio.create_task(client.request("slow"))
            try:
                self.assertEqual(await client.request("fast"), {"method": "fast"})
                self.assertEqual(await client.request("nested"), {"callback": "callback"})
            finally:
                hold.set()
            self.assertEqual(await slow, {"method": "slow"})

    async def test_deadline_cancels_only_the_correlated_handler(self):
        started = asyncio.Event()
        cancelled = asyncio.Event()

        async def handle(message):
            if message.method == "wait":
                started.set()
                try:
                    await asyncio.Future()
                finally:
                    cancelled.set()
            return {}

        async with connected(handle) as (client, _):
            with self.assertRaises(TimeoutError):
                await client.request("wait", timeout=0.1)
            self.assertTrue(started.is_set())
            await cancelled.wait()
            self.assertEqual(await client.request("ping"), {})

    async def test_write_disconnect_has_the_public_connection_error(self):
        class BrokenPipeChannel:
            async def send(self, _frame):
                raise BrokenPipeError

        with self.assertRaises(ConnectionClosed):
            await Peer(BrokenPipeChannel()).request("ping")

    async def test_eof_fails_pending_calls(self):
        incoming, outgoing = asyncio.Queue(), asyncio.Queue()
        peer = Peer(MemoryChannel(incoming, outgoing))
        runner = asyncio.create_task(peer.run())
        async with asyncio.timeout(2):
            pending = asyncio.create_task(peer.request("pending"))
            self.assertEqual(parse(await outgoing.get()), Request(0, "pending"))
            await incoming.put(None)
            with self.assertRaises(ConnectionClosed):
                await pending
            await runner

    async def test_duplicate_request_does_not_replace_original_response(self):
        incoming, outgoing = asyncio.Queue(), asyncio.Queue()
        peer = Peer(MemoryChannel(incoming, outgoing))
        runner = asyncio.create_task(peer.run())
        try:
            async with asyncio.timeout(2):
                frame = encode(Request("fixed", "unknown"))
                await incoming.put(frame)
                original = parse(await outgoing.get())
                self.assertIsInstance(original, Error)
                self.assertEqual((original.id, original.code), ("fixed", METHOD_NOT_FOUND))
                await incoming.put(frame)
                duplicate = parse(await outgoing.get())
                self.assertIsInstance(duplicate, Error)
                self.assertEqual((duplicate.id, duplicate.code), (None, INVALID_REQUEST))
        finally:
            await incoming.put(None)
            await runner

    async def test_real_stdio_frames_and_shutdown(self):
        fixture = Path(__file__).with_name("stdio_fixture.py")
        async with connect_stdio([sys.executable, str(fixture)]) as peer:
            result = await peer.request("example", {"text": "café\nline"}, timeout=3)
            self.assertEqual(result, {"text": "café\nline"})

    async def test_oversized_stdio_frame_closes_connection(self):
        program = "import sys; sys.stdout.write('x' * 129 + chr(10)); sys.stdout.flush()"
        async with connect_stdio([sys.executable, "-c", program], max_frame=128) as peer:
            with self.assertRaises(ConnectionClosed):
                await peer.request("ping", timeout=3)
