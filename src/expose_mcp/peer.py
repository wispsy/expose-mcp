"""Transport-independent async request and notification exchange."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from typing import Protocol

from .rpc import (
    INTERNAL_ERROR, INVALID_REQUEST, METHOD_NOT_FOUND, OVERLOADED,
    Error, JSONObject, Message, Notification, RPCError, Request, RequestID,
    Result, encode, is_request_id, parse,
)

_CANCEL = "notifications/cancelled"
_NEGOTIATION_METHODS = {"initialize", "server/discover"}


class Channel(Protocol):
    """An ordered exchange of complete message frames."""

    async def receive(self) -> bytes | None: ...
    async def send(self, frame: bytes) -> None: ...


RequestHandler = Callable[[Request], Awaitable[JSONObject]]
NotificationHandler = Callable[[Notification], Awaitable[None]]


class ConnectionClosed(ConnectionError):
    """The transport can no longer exchange messages."""


class Peer:
    """Correlate requests and dispatch independently in both directions.

    Run exactly one receive loop for the lifetime of the channel. The caller
    owns the channel and its cleanup.
    """

    def __init__(
        self,
        channel: Channel,
        *,
        on_request: RequestHandler | None = None,
        on_notification: NotificationHandler | None = None,
        on_close: Callable[[], None] | None = None,
        max_in_flight: int = 32,
        max_incoming_requests: int = 100_000,
    ) -> None:
        if type(max_in_flight) is not int or max_in_flight < 1:
            raise ValueError("max_in_flight must be a positive integer.")
        if type(max_incoming_requests) is not int or max_incoming_requests < 1:
            raise ValueError("max_incoming_requests must be a positive integer.")
        self.channel = channel
        self.on_request = on_request
        self.on_notification = on_notification
        self.on_close = on_close
        self.max_in_flight = max_in_flight
        self.max_incoming_requests = max_incoming_requests
        self._pending: dict[RequestID, asyncio.Future[Result | Error]] = {}
        self._active: dict[RequestID, tuple[str, asyncio.Task[None]]] = {}
        self._seen: set[RequestID] = set()
        self._next_id = 0
        self._started = False
        self._closed = False
        self._write_lock = asyncio.Lock()
        self._read_task: asyncio.Task[None] | None = None

    @property
    def has_pending_requests(self) -> bool:
        return any(not response.done() for response in self._pending.values())

    async def _send(self, message: Message) -> None:
        frame = encode(message)
        async with self._write_lock:
            if self._closed:
                raise ConnectionClosed("The peer is closed.")
            try:
                await self.channel.send(frame)
            except (ConnectionError, EOFError) as error:
                raise ConnectionClosed("The peer disconnected during the write.") from error

    async def request(
        self, method: str, params: JSONObject | None = None, *, timeout: float | None = 30,
    ) -> JSONObject:
        if self._closed:
            raise ConnectionClosed("The peer is closed.")
        if len(self._pending) >= self.max_in_flight:
            raise RPCError(OVERLOADED, "Outgoing request capacity exceeded.")
        request_id = self._next_id
        self._next_id += 1
        response = asyncio.get_running_loop().create_future()
        self._pending[request_id] = response
        try:
            async with asyncio.timeout(timeout):
                await self._send(Request(request_id, method, params))
                message = await response
        except (TimeoutError, asyncio.CancelledError):
            if method not in _NEGOTIATION_METHODS and not self._closed:
                with suppress(ConnectionError, TimeoutError):
                    async with asyncio.timeout(0.25):
                        await self.notify(_CANCEL, {"requestId": request_id})
            raise
        finally:
            self._pending.pop(request_id, None)
            if not response.done():
                response.cancel()
            elif not response.cancelled():
                response.exception()
        if isinstance(message, Error):
            raise RPCError(message.code, message.message, message.data)
        return message.result

    async def notify(self, method: str, params: JSONObject | None = None) -> None:
        await self._send(Notification(method, params))

    async def _handle_request(self, request: Request) -> None:
        try:
            if self.on_request is None:
                raise RPCError(METHOD_NOT_FOUND, "Unknown method.")
            value = await self.on_request(request)
            frame = Result(request.id, value)
            await self._send(frame)
        except asyncio.CancelledError:
            raise
        except RPCError as error:
            await self._send(error.response(request.id))
        except (ConnectionError, EOFError):
            if self._read_task is not None:
                self._read_task.cancel()
        except Exception:
            # Application exceptions can contain private data.
            await self._send(Error(request.id, INTERNAL_ERROR, "Internal error."))

    async def _dispatch(
        self, message: Message, tasks: asyncio.TaskGroup,
    ) -> None:
        if isinstance(message, (Result, Error)):
            pending = self._pending.get(message.id) if message.id is not None else None
            if pending is not None and not pending.done():
                pending.set_result(message)
        elif isinstance(message, Notification):
            if message.method == _CANCEL:
                request_id = (message.params or {}).get("requestId")
                active = self._active.get(request_id) if is_request_id(request_id) else None
                if active is not None and active[0] not in _NEGOTIATION_METHODS:
                    active[1].cancel()
            elif self.on_notification is not None:
                await self.on_notification(message)
        elif message.id in self._seen:
            # An uncorrelated error avoids replacing the original in-flight response.
            await self._send(Error(None, INVALID_REQUEST, "Request ID was already used."))
        elif len(self._seen) >= self.max_incoming_requests:
            await self._send(Error(message.id, OVERLOADED, "Connection request limit exceeded."))
        else:
            self._seen.add(message.id)
            if len(self._active) >= self.max_in_flight:
                await self._send(Error(message.id, OVERLOADED, "Incoming request capacity exceeded."))
                return
            task = tasks.create_task(self._handle_request(message))
            self._active[message.id] = (message.method, task)
            task.add_done_callback(lambda _: self._active.pop(message.id, None))

    async def run(self) -> None:
        """Run until EOF or cancellation, then cancel handlers and fail waiters."""
        if self._started:
            raise RuntimeError("A peer can only run once.")
        self._started = True
        self._read_task = asyncio.current_task()
        try:
            async with asyncio.TaskGroup() as tasks:
                try:
                    while (frame := await self.channel.receive()) is not None:
                        try:
                            message = parse(frame)
                        except RPCError as error:
                            await self._send(error.response())
                        else:
                            await self._dispatch(message, tasks)
                        # Some buffered channels can return without suspending.
                        await asyncio.sleep(0)
                except (ConnectionError, EOFError):
                    pass
                finally:
                    self._closed = True
                    for pending in self._pending.values():
                        if not pending.done():
                            pending.set_exception(ConnectionClosed("The peer disconnected."))
                    for _, task in self._active.values():
                        task.cancel()
        finally:
            self._read_task = None
            if self.on_close is not None:
                self.on_close()
