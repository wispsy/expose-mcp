"""In-process transport for the same framed protocol used over stdio."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

from .peer import NotificationHandler, Peer, RequestHandler
from .stdio import DEFAULT_MAX_FRAME, FrameError

if TYPE_CHECKING:
    from .server import Server


class _LocalChannel:
    def __init__(
        self, incoming: asyncio.Queue[bytes], outgoing: asyncio.Queue[bytes], max_frame: int,
    ) -> None:
        self.incoming = incoming
        self.outgoing = outgoing
        self.max_frame = max_frame

    async def send(self, frame: bytes) -> None:
        if len(frame) > self.max_frame:
            raise FrameError("Local frame exceeded its size limit.")
        await self.outgoing.put(frame)

    async def receive(self) -> bytes:
        return await self.incoming.get()


@asynccontextmanager
async def connect_local(
    server: Server, *, on_request: RequestHandler | None = None,
    on_notification: NotificationHandler | None = None,
    max_frame: int = DEFAULT_MAX_FRAME,
) -> AsyncIterator[Peer]:
    """Connect to an application in the current event loop."""
    if type(max_frame) is not int or max_frame < 1:
        raise ValueError("A positive frame limit is required.")
    requests: asyncio.Queue[bytes] = asyncio.Queue(maxsize=32)
    responses: asyncio.Queue[bytes] = asyncio.Queue(maxsize=32)
    client = Peer(
        _LocalChannel(responses, requests, max_frame),
        on_request=on_request, on_notification=on_notification,
    )
    server_peer = server.connection(_LocalChannel(requests, responses, max_frame))
    receiving = asyncio.create_task(client.run())
    serving = asyncio.create_task(server_peer.run())
    try:
        yield client
    finally:
        receiving.cancel()
        serving.cancel()
        await asyncio.gather(receiving, serving, return_exceptions=True)
