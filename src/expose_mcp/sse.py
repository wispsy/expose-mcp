"""An ASGI writer for request-scoped MCP server-sent events."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

from .rpc import INTERNAL_ERROR, JSONObject, Message, Notification, RPCError, encode


class EventWriter:
    def __init__(self, send: Callable[[dict[str, Any]], Awaitable[None]], maximum: int) -> None:
        self.send = send
        self.started = False
        self.finished = False
        self._remaining = maximum
        self._lock = asyncio.Lock()

    async def notify(self, method: str, params: JSONObject) -> None:
        await self.emit(Notification(method, params))

    async def emit(self, message: Message) -> None:
        body = b"data: " + encode(message) + b"\n\n"
        async with self._lock:
            if self.finished:
                return
            if len(body) > self._remaining:
                raise RPCError(INTERNAL_ERROR, "Stream exceeded the configured response limit.")
            if not self.started:
                await self.send({
                    "type": "http.response.start", "status": 200,
                    "headers": [
                        (b"content-type", b"text/event-stream"),
                        (b"cache-control", b"no-store"),
                        (b"x-accel-buffering", b"no"),
                    ],
                })
                self.started = True
            self._remaining -= len(body)
            await self.send({"type": "http.response.body", "body": body, "more_body": True})

    async def finish(self) -> None:
        if self.finished:
            return
        self.finished = True
        if self.started:
            await self.send({"type": "http.response.body", "body": b"", "more_body": False})
