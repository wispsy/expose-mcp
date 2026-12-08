"""MCP Streamable HTTP client over application-owned HTTP I/O."""

from __future__ import annotations

import asyncio
import re
from collections.abc import AsyncIterable, AsyncIterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from itertools import count
from typing import Protocol
from urllib.parse import urlsplit

from .peer import ConnectionClosed, NotificationHandler, RequestHandler
from .protocol import LEGACY, MODERN, PROTOCOL_VERSION
from .routing import RoutingField, encode_header_value, routing_fields
from .rpc import (
    INTERNAL_ERROR, INVALID_PARAMS, INVALID_REQUEST, METHOD_NOT_FOUND,
    Error, JSONObject, Message, Notification, RPCError, Request, Result, encode, parse,
)

_ACCEPT = "application/json, text/event-stream"
_SESSION_ID = re.compile(r"[!-~]{1,512}\Z")
_LINE_END = re.compile(rb"\r\n|\r|\n")
_NAME_FIELDS = {"tools/call": "name", "resources/read": "uri", "prompts/get": "name"}


@dataclass(frozen=True, slots=True)
class HTTPResponse:
    status: int
    headers: Mapping[str, str]
    body: AsyncIterable[bytes]


class HTTPExchange(Protocol):
    """Send one request without following redirects. Close the body on exit."""

    def __call__(
        self, method: str, url: str, *, headers: Mapping[str, str], body: bytes | None,
    ) -> AbstractAsyncContextManager[HTTPResponse]: ...


class BufferedResponse(Protocol):
    @property
    def status(self) -> int: ...

    @property
    def headers(self) -> Sequence[tuple[str, str]]: ...

    @property
    def body(self) -> bytes: ...


class BufferedHTTPClient(Protocol):
    async def request(
        self, method: str, url: str, *, headers: Mapping[str, str],
        body: bytes | None, follow_redirects: bool,
    ) -> BufferedResponse: ...


def buffered_http_exchange(client: BufferedHTTPClient) -> HTTPExchange:
    """Adapt a bounded buffered client such as Requ's AsyncClient."""
    @asynccontextmanager
    async def exchange(
        method: str, url: str, *, headers: Mapping[str, str], body: bytes | None,
    ) -> AsyncIterator[HTTPResponse]:
        response = await client.request(method, url, headers=headers, body=body, follow_redirects=False)

        async def chunks() -> AsyncIterator[bytes]:
            yield response.body

        yield HTTPResponse(response.status, dict(response.headers), chunks())

    return exchange


class HTTPStatusError(ConnectionError):
    """HTTP failure before a correlated MCP response was returned."""

    def __init__(self, status: int, www_authenticate: str | None = None) -> None:
        super().__init__(f"MCP endpoint returned HTTP {status}.")
        self.status = status
        self.www_authenticate = www_authenticate


async def _bounded(chunks: AsyncIterable[bytes], maximum: int) -> AsyncIterator[bytes]:
    remaining = maximum
    async for chunk in chunks:
        remaining -= len(chunk)
        if remaining < 0:
            raise ConnectionClosed("HTTP response exceeded its body limit.")
        yield chunk


async def _events(chunks: AsyncIterable[bytes]) -> AsyncIterator[bytes]:
    line_buffer = bytearray()
    data: list[bytes] = []
    event = b""
    first_line = True
    async for chunk in chunks:
        line_buffer.extend(chunk)
        offset = 0
        while (end := _LINE_END.search(line_buffer, offset)) is not None:
            if end.group() == b"\r" and end.end() == len(line_buffer):
                break
            line = bytes(line_buffer[offset:end.start()])
            offset = end.end()
            if first_line:
                line = line.removeprefix(b"\xef\xbb\xbf")
                first_line = False
            if not line:
                if data and event in (b"", b"message"):
                    yield b"\n".join(data)
                data.clear()
                event = b""
                continue
            field, _, value = line.partition(b":")
            value = value.removeprefix(b" ")
            if field == b"data":
                data.append(value)
            elif field == b"event":
                event = value
        del line_buffer[:offset]
    # A final CR is itself an SSE line delimiter.
    if line_buffer == b"\r" and data and event in (b"", b"message"):
        yield b"\n".join(data)


class HTTPConnection:
    """Correlate modern and legacy MCP JSON/SSE exchanges at one endpoint."""

    def __init__(
        self, url: str, exchange: HTTPExchange, *, headers: Mapping[str, str] | None = None,
        on_notification: NotificationHandler | None = None, max_body: int = 4 * 1024 * 1024,
    ) -> None:
        target = urlsplit(url)
        if target.scheme not in ("http", "https") or not target.hostname or target.username is not None or target.fragment:
            raise ValueError("An absolute HTTP(S) MCP endpoint without user information or a fragment is required.")
        if type(max_body) is not int or max_body < 1:
            raise ValueError("max_body must be a positive integer.")
        self.url = url
        self.exchange = exchange
        self.headers = {key.lower(): value for key, value in (headers or {}).items()}
        if (self.headers.keys() & {
            "accept", "content-type", "mcp-method", "mcp-name", "mcp-protocol-version", "mcp-session-id",
        } or any(key.startswith("mcp-param-") for key in self.headers)):
            raise ValueError("The MCP connection owns protocol headers.")
        self.on_request: RequestHandler | None = None
        self.on_notification = on_notification
        self.max_body = max_body
        self._ids = count()
        self._active = 0
        self._session_id: str | None = None
        self._revision: str | None = None
        self._routing: dict[str, tuple[RoutingField, ...]] = {}
        self._closed = False

    @property
    def has_pending_requests(self) -> bool:
        return self._active > 0

    def _headers(self, revision: str) -> dict[str, str]:
        headers = {**self.headers, "accept": _ACCEPT, "mcp-protocol-version": revision}
        if revision == LEGACY and self._session_id is not None:
            headers["mcp-session-id"] = self._session_id
        return headers

    def _request_headers(self, request: Request, revision: str) -> dict[str, str]:
        headers = {**self._headers(revision), "content-type": "application/json"}
        if revision != MODERN:
            return headers
        headers["mcp-method"] = request.method
        params = request.params or {}
        name_key = _NAME_FIELDS.get(request.method)
        name = params.get(name_key) if name_key else None
        if not isinstance(name, str):
            return headers
        headers["mcp-name"] = encode_header_value(name)
        arguments = params.get("arguments")
        if request.method == "tools/call" and isinstance(arguments, dict):
            for field in self._routing.get(name, ()):
                value = field.value_at(arguments)
                if value is None:
                    continue
                if field.kind == "integer" and type(value) in (int, float):
                    value = int(value) if int(value) == value else value
                encoded = encode_header_value(str(value).lower() if type(value) is bool else str(value))
                if not field.matches(encoded, value):
                    raise RPCError(INVALID_PARAMS, "Invalid value for an HTTP routing field.")
                headers[field.name] = encoded
        return headers

    def _remember_routing(self, result: JSONObject) -> None:
        tools = result.get("tools")
        if not isinstance(tools, list):
            return
        accepted = []
        for tool in tools:
            if not isinstance(tool, dict):
                continue
            name, schema = tool.get("name"), tool.get("inputSchema")
            if not isinstance(name, str) or not isinstance(schema, dict):
                continue
            try:
                self._routing[name] = routing_fields(schema)
            except (ValueError, RecursionError):
                self._routing.pop(name, None)
                continue
            accepted.append(tool)
        result["tools"] = accepted

    async def _post_message(self, message: Message, revision: str) -> None:
        headers = {**self._headers(revision), "content-type": "application/json"}
        async with self.exchange("POST", self.url, headers=headers, body=encode(message)) as reply:
            if reply.status != 202:
                raise HTTPStatusError(reply.status)

    async def _reply(self, request: Request) -> None:
        try:
            if self.on_request is None:
                raise RPCError(METHOD_NOT_FOUND, "No client input handler is registered.")
            response: Message = Result(request.id, await self.on_request(request))
        except RPCError as error:
            response = error.response(request.id)
        except Exception:
            response = Error(request.id, INTERNAL_ERROR, "Internal error.")
        await self._post_message(response, LEGACY)

    async def _result(
        self, response: HTTPResponse, media_type: str, request: Request, revision: str,
    ) -> Result:
        chunks = _bounded(response.body, self.max_body)
        if media_type == "text/event-stream" and response.status == 200:
            async for frame in _events(chunks):
                message = parse(frame)
                if isinstance(message, Notification):
                    if self.on_notification is not None:
                        await self.on_notification(message)
                elif isinstance(message, Request):
                    if revision != LEGACY:
                        raise RPCError(INVALID_REQUEST, "Unexpected server request on a modern stream.")
                    await self._reply(message)
                else:
                    return self._match_response(message, request)
            raise ConnectionClosed("The HTTP response stream closed before returning a result.")
        if media_type != "application/json":
            raise HTTPStatusError(response.status)
        body = b"".join([chunk async for chunk in chunks])
        message = parse(body)
        if response.status != 200 and not isinstance(message, Error):
            raise HTTPStatusError(response.status)
        return self._match_response(message, request)

    @staticmethod
    def _match_response(message: Message, request: Request) -> Result:
        if not isinstance(message, (Result, Error)) or message.id != request.id:
            raise RPCError(INVALID_REQUEST, "HTTP response did not match the MCP request ID.")
        if isinstance(message, Error):
            raise RPCError(message.code, message.message, message.data)
        return message

    async def request(
        self, method: str, params: JSONObject | None = None, *, timeout: float | None = 30,
    ) -> JSONObject:
        if self._closed:
            raise ConnectionClosed("The MCP HTTP connection is closed.")
        arguments = params or {}
        meta = arguments.get("_meta")
        revision = meta.get(PROTOCOL_VERSION) if isinstance(meta, dict) else None
        procedure = arguments.get("protocolVersion") if method == "initialize" else self._revision
        revision = revision if isinstance(revision, str) else procedure
        if revision not in (LEGACY, MODERN):
            raise ValueError("An MCP protocol revision is required for HTTP.")
        request = Request(next(self._ids), method, arguments)
        frame = encode(request)
        if len(frame) > self.max_body:
            raise ValueError("HTTP request exceeded its body limit.")
        self._active += 1
        try:
            async with asyncio.timeout(timeout):
                headers = self._request_headers(request, revision)
                async with self.exchange("POST", self.url, headers=headers, body=frame) as response:
                    received = {key.lower(): value for key, value in response.headers.items()}
                    if response.status not in (200, 400, 404):
                        raise HTTPStatusError(response.status, received.get("www-authenticate"))
                    media = received.get("content-type", "").partition(";")[0].strip().lower()
                    result = (await self._result(response, media, request, revision)).result
                    if method == "initialize" and "mcp-session-id" in received:
                        session = received["mcp-session-id"]
                        if not _SESSION_ID.fullmatch(session):
                            raise RPCError(INVALID_REQUEST, "Invalid MCP session ID.")
                        self._session_id = session
        finally:
            self._active -= 1
        if method == "tools/list" and revision == MODERN:
            if "cursor" not in arguments:
                self._routing.clear()
            self._remember_routing(result)
        self._revision = revision
        return result

    async def notify(self, method: str, params: JSONObject | None = None) -> None:
        if self._closed or self._revision is None:
            raise ConnectionClosed("The MCP HTTP connection is unavailable.")
        await self._post_message(Notification(method, params), self._revision)

    async def aclose(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._session_id is not None:
            async with asyncio.timeout(5):
                async with self.exchange("DELETE", self.url, headers=self._headers(LEGACY), body=None) as response:
                    if response.status not in (200, 204, 404, 405):
                        raise HTTPStatusError(response.status)
