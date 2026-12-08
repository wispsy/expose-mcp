"""Stateless, JSON-response Streamable HTTP for local ASGI hosts."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, replace
from math import isfinite
from types import MappingProxyType
from typing import Any

from .routing import decode_header_value
from .rpc import (
    INTERNAL_ERROR, INVALID_PARAMS, METHOD_NOT_FOUND, MISSING_CLIENT_CAPABILITY, Error, JSONObject,
    Notification, RPCError, Request, Result, encode, parse,
)
from .server import LEGACY, MODERN, PROTOCOL_VERSION, RequestContext, Server, legacy_metadata, modern_context
from .sse import EventWriter

Scope = Mapping[str, Any]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]
HEADER_MISMATCH = -32020
_LOCAL_HOST = re.compile(r"(?:localhost|127\.0\.0\.1|\[::1\])(?::[0-9]{1,5})?\Z", re.IGNORECASE)
_UNIQUE = {"host", "origin", "authorization", "content-type", "content-length", "mcp-protocol-version",
           "mcp-session-id", "mcp-method", "mcp-name"}


@dataclass(frozen=True, slots=True)
class HTTPRequest:
    """Request envelope exposed to the host's authorization policy."""

    headers: Mapping[str, str]
    method: str
    path: str
    client: tuple[str, int] | None


@dataclass(frozen=True, slots=True)
class HTTPGrant:
    """An authorized, stable principal supplied by the application's policy."""

    principal: str

    def __post_init__(self) -> None:
        if not isinstance(self.principal, str) or not 1 <= len(self.principal) <= 512:
            raise ValueError("An authorized principal must contain 1–512 characters.")


@dataclass(frozen=True, slots=True)
class HTTPDenial:
    status: int
    challenge: str

    def __post_init__(self) -> None:
        if (self.status not in (401, 403) or not isinstance(self.challenge, str) or not self.challenge
                or any(not 32 <= ord(letter) <= 126 for letter in self.challenge)):
            raise ValueError("Invalid authorization challenge.")


Authorizer = Callable[[HTTPRequest], Awaitable[bool | HTTPGrant | HTTPDenial]]


@dataclass(frozen=True, slots=True)
class _StreamPlan:
    request: Request
    context: RequestContext


def _rpc_status(error: RPCError, modern: bool) -> int:
    if modern:
        if error.code == MISSING_CLIENT_CAPABILITY:
            return 400
        if error.code == METHOD_NOT_FOUND:
            return 404
    return 200


class _HTTPError(Exception):
    def __init__(self, status: int, message: str, *, headers: Sequence[tuple[bytes, bytes]] = ()) -> None:
        super().__init__(message)
        self.status = status
        self.headers = headers


class _Disconnected(Exception):
    pass


async def _respond(
    send: Send, status: int, body: bytes = b"", *, content_type: bytes | None = None,
    response_headers: Sequence[tuple[bytes, bytes]] = (),
) -> None:
    headers = [(b"content-length", str(len(body)).encode("ascii")), (b"cache-control", b"no-store")]
    if content_type is not None:
        headers.append((b"content-type", content_type))
    if status == 405 and not any(name == b"allow" for name, _ in response_headers):
        headers.append((b"allow", b"POST"))
    headers.extend(response_headers)
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body})


def _headers(scope: Scope) -> dict[str, str]:
    headers: dict[str, str] = {}
    size = 0
    for key, value in scope["headers"]:
        size += len(key) + len(value) + 4
        if size > 65536:
            raise _HTTPError(431, "Request headers exceed the configured limit.")
        name = key.decode("ascii").lower()
        field = value.decode("latin-1")
        if name in headers:
            if name in _UNIQUE or name.startswith("mcp-param-"):
                raise _HTTPError(400, "Ambiguous request headers.")
            field = f"{headers[name]},{field}"
        headers[name] = field
    return headers


def _validate_routing(request: Request, headers: Mapping[str, str], server: Server) -> None:
    if headers.get("mcp-method") != request.method:
        raise RPCError(HEADER_MISMATCH, "Mcp-Method does not match the request method.")
    names = {"tools/call": "name", "prompts/get": "name", "resources/read": "uri"}
    name_key = names.get(request.method)
    if name_key is None:
        return
    supplied = headers.get("mcp-name")
    params = request.params or {}
    expected = params.get(name_key)
    try:
        matches = supplied is not None and decode_header_value(supplied) == expected
    except ValueError:
        matches = False
    if not matches:
        raise RPCError(HEADER_MISMATCH, "Mcp-Name does not match the request.")
    if request.method == "tools/call" and isinstance(expected, str):
        raw_arguments = params.get("arguments", {})
        arguments = raw_arguments if isinstance(raw_arguments, dict) else {}
        for field in server.tool_routing(expected):
            if not field.matches(headers.get(field.name), field.value_at(arguments)):
                raise RPCError(HEADER_MISMATCH, "A tool routing header does not match the request.")


async def _watch_disconnect(receive: Receive) -> None:
    while (await receive())["type"] != "http.disconnect":
        await asyncio.sleep(0)


def _allows_mcp(accept: str) -> bool:
    media_types = set()
    for item in accept.lower().split(","):
        media, *params = item.strip().split(";")
        if any(re.fullmatch(r"q\s*=\s*0(?:\.0*)?", param.strip()) for param in params):
            continue
        media_types.add(media.strip())
    return {"application/json", "text/event-stream"} <= media_types


class HTTPApp:
    """A local MCP endpoint with independent authorization for every request.

    All requests are stateless. POST responses default to JSON and can opt into SSE.
    Application code owns the supplied authorization policy.
    """

    def __init__(
        self, server: Server, *, authorize: Authorizer,
        allowed_origins: Collection[str] = (), path: str = "/mcp",
        request_timeout: float = 30, max_concurrency: int = 16,
        max_request_body_size: int = 1024 * 1024, max_response_body_size: int = 4 * 1024 * 1024,
        stream_responses: bool = False, trusted_https_host: str | None = None,
    ) -> None:
        if not callable(authorize):
            raise ValueError("An explicit asynchronous authorizer is required.")
        if (type(request_timeout) not in (int, float) or not isfinite(request_timeout)
                or not 0 < request_timeout <= 120):
            raise ValueError("Request timeout must be finite and between 0 and 120 seconds.")
        if type(max_concurrency) is not int or not 1 <= max_concurrency <= 64:
            raise ValueError("Concurrency must be between 1 and 64.")
        for value in (max_request_body_size, max_response_body_size):
            if type(value) is not int or not 1 <= value <= 4 * 1024 * 1024:
                raise ValueError("Body size limits must be between one byte and 4 MiB.")
        if not path.startswith("/") or "?" in path or "#" in path:
            raise ValueError("An absolute endpoint path is required.")
        self.server = server
        self.authorize = authorize
        self.path = path
        self.allowed_origins = frozenset(allowed_origins)
        self.request_timeout = request_timeout
        self.max_concurrency = max_concurrency
        self.max_request_body_size = max_request_body_size
        self.max_response_body_size = max_response_body_size
        self.stream_responses = stream_responses
        self.trusted_https_host = trusted_https_host
        self._active = 0

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan":
            while True:
                event = (await receive())["type"]
                if event == "lifespan.startup":
                    await send({"type": "lifespan.startup.complete"})
                elif event == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return
        if scope["type"] != "http":
            raise ValueError("Only HTTP and lifespan scopes are supported.")
        if self._active >= self.max_concurrency:
            await _respond(send, 503, b"Request capacity exceeded.", content_type=b"text/plain")
            return
        self._active += 1
        writer = None
        response_headers: Sequence[tuple[bytes, bytes]] = ()
        try:
            try:
                async with asyncio.timeout(self.request_timeout) as deadline:
                    outcome = await self._exchange(scope, receive)
                    if isinstance(outcome, _StreamPlan):
                        if outcome.request.method == "subscriptions/listen" and self.server.subscription_lifetime:
                            deadline.reschedule(asyncio.get_running_loop().time() + self.server.subscription_lifetime + 5)
                        writer = EventWriter(send, self.max_response_body_size)
                        await self._stream(outcome, writer, receive, send)
                        return
                    status, body, media = outcome
            except (_Disconnected, OSError):
                return
            except _HTTPError as error:
                status, body, media = error.status, str(error).encode("utf-8"), b"text/plain"
                response_headers = error.headers
            except TimeoutError:
                if writer is not None and writer.started:
                    with suppress(OSError):
                        async with asyncio.timeout(1):
                            await writer.finish()
                    return
                status, body, media = 504, b"Request deadline exceeded.", b"text/plain"
            await _respond(send, status, body, content_type=media, response_headers=response_headers)
        finally:
            self._active -= 1

    async def _exchange(self, scope: Scope, receive: Receive) -> tuple[int, bytes, bytes | None] | _StreamPlan:
        path = scope["path"]
        root = scope.get("root_path", "").rstrip("/")
        if path != self.path and root and path.startswith(root + "/"):
            path = path[len(root):]
        if path != self.path:
            raise _HTTPError(404, "Unknown endpoint.")
        headers = _headers(scope)
        host = headers.get("host", "").lower()
        if self.trusted_https_host is None:
            if not _LOCAL_HOST.fullmatch(host):
                raise _HTTPError(421, "Invalid host.")
        elif scope.get("scheme") != "https" or host != self.trusted_https_host:
            raise _HTTPError(421, "Invalid host or transport security.")
        origin = headers.get("origin")
        if origin is not None and origin not in self.allowed_origins:
            raise _HTTPError(403, "Invalid origin.")
        request = HTTPRequest(MappingProxyType(headers), scope["method"], scope["path"], scope.get("client"))
        try:
            allowed = await self.authorize(request)
        except Exception:
            allowed = False
        if isinstance(allowed, HTTPDenial):
            raise _HTTPError(
                allowed.status, "Request authorization required.",
                headers=((b"www-authenticate", allowed.challenge.encode("ascii")),),
            )
        if allowed is not True and not isinstance(allowed, HTTPGrant):
            raise _HTTPError(401, "Request authorization required.")
        principal = allowed.principal if isinstance(allowed, HTTPGrant) else None
        if request.method != "POST":
            raise _HTTPError(405, "Only POST is supported.")
        if "mcp-session-id" in headers and headers.get("mcp-protocol-version") != MODERN:
            raise _HTTPError(404, "Unknown session.")
        body = await self._read_body(receive)
        if headers.get("content-type", "").partition(";")[0].strip().lower() != "application/json":
            raise _HTTPError(415, "Expected application/json.")
        if not _allows_mcp(headers.get("accept", "")):
            raise _HTTPError(406, "Accept must include application/json and text/event-stream.")
        return await self._dispatch(body, headers, receive, principal)

    async def _read_body(self, receive: Receive) -> bytes:
        buffer = bytearray()
        while True:
            event = await receive()
            if event["type"] == "http.disconnect":
                raise _Disconnected()
            chunk = event.get("body", b"")
            if len(chunk) > self.max_request_body_size - len(buffer):
                raise _HTTPError(413, "Request body exceeds the configured limit.")
            buffer.extend(chunk)
            if not event.get("more_body", False):
                return bytes(buffer)

    async def _dispatch(
        self, body: bytes, headers: Mapping[str, str], receive: Receive, principal: str | None,
    ) -> tuple[int, bytes, bytes | None] | _StreamPlan:
        try:
            message = parse(body)
        except RPCError as error:
            return 400, encode(error.response()), b"application/json"
        version = headers.get("mcp-protocol-version")
        if isinstance(message, Notification):
            if (version in (None, LEGACY) and message.method == "notifications/initialized"):
                return 202, b"", None
            raise _HTTPError(400, "Unsupported notification.")
        if not isinstance(message, Request):
            raise _HTTPError(400, "Expected a request or notification.")
        params = message.params or {}
        meta = params.get("_meta")
        modern = (
            version == MODERN or (isinstance(meta, dict) and PROTOCOL_VERSION in meta)
            or (version != LEGACY and "mcp-method" in headers)
        )
        if modern:
            try:
                if not isinstance(meta, dict) or not isinstance(meta.get(PROTOCOL_VERSION), str):
                    raise RPCError(INVALID_PARAMS, "Missing MCP protocol version metadata.")
                if version is None or meta[PROTOCOL_VERSION] != version:
                    raise RPCError(HEADER_MISMATCH, "Protocol version header and request metadata must agree.")
                context = replace(modern_context(message), principal=principal)
                _validate_routing(message, headers, self.server)
            except RPCError as error:
                return 400, encode(error.response(message.id)), b"application/json"
        try:
            if not modern:
                if version != LEGACY and not (version is None and message.method == "initialize"):
                    raise _HTTPError(400, "Unsupported MCP protocol version header.")
                if message.method == "initialize":
                    legacy_metadata(params)
                    return 200, encode(Result(message.id, self.server._initialization())), b"application/json"
                context = RequestContext(message.id, LEGACY, {}, None, meta if isinstance(meta, dict) else {})
            if self.stream_responses:
                return _StreamPlan(message, context)
            reply = await self._until_disconnect(message, context, receive)
            encoded = encode(Result(message.id, reply))
            if len(encoded) > self.max_response_body_size:
                raise RPCError(INTERNAL_ERROR, "Response exceeded the configured limit.")
        except RPCError as error:
            return _rpc_status(error, modern), encode(error.response(message.id)), b"application/json"
        except (_Disconnected, _HTTPError):
            raise
        except Exception:
            return 200, encode(Error(message.id, INTERNAL_ERROR, "Internal error.")), b"application/json"
        return 200, encoded, b"application/json"

    async def _stream(self, plan: _StreamPlan, writer: EventWriter, receive: Receive, send: Send) -> None:
        request = plan.request
        try:
            context = self.server.stream_context(plan.context, writer.notify)
            result = await self._until_disconnect(request, context, receive)
            await writer.emit(Result(request.id, result))
        except (_Disconnected, OSError):
            raise
        except Exception as error:
            if not isinstance(error, RPCError):
                error = RPCError(INTERNAL_ERROR, "Internal error.")
            message = error.response(request.id)
            if not writer.started:
                status = _rpc_status(error, plan.context.revision == MODERN)
                await _respond(send, status, encode(message), content_type=b"application/json")
            else:
                with suppress(RPCError):
                    await writer.emit(message)
        await writer.finish()

    async def _until_disconnect(
        self, message: Request, context: RequestContext, receive: Receive,
    ) -> JSONObject:
        work = asyncio.create_task(self.server.dispatch(message, context))
        connection = asyncio.create_task(_watch_disconnect(receive))
        try:
            await asyncio.wait((work, connection), return_when=asyncio.FIRST_COMPLETED)
            if connection.done():
                connection.result()
                raise _Disconnected()
            return work.result()
        finally:
            work.cancel()
            connection.cancel()
            await asyncio.gather(work, connection, return_exceptions=True)
