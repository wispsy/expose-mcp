"""A small typed client for standard MCP tools."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from .continuation import INPUT_METHODS
from .http_client import HTTPConnection
from .interaction import CLIENT_METHODS, ClientInputHandlers
from .local import connect_local
from .peer import NotificationHandler, Peer, RequestHandler
from .rpc import INVALID_REQUEST, METHOD_NOT_FOUND, JSONObject, RPCError, Request
from .server import CLIENT_CAPABILITIES, CLIENT_INFO, LEGACY, MODERN, PROTOCOL_VERSION, Server


class Client:
    """Negotiate an MCP revision over an active message peer."""

    def __init__(
        self, peer: Peer | HTTPConnection, *, name: str = "expose-mcp", version: str = "0.1.0",
        input_handlers: ClientInputHandlers | None = None,
    ) -> None:
        self.peer = peer
        self.identity: JSONObject = {"name": name, "version": version}
        self.capabilities: JSONObject = {}
        self.protocol_version: str | None = None
        self.input_handlers = input_handlers or ClientInputHandlers()
        self._other_request_handler = peer.on_request
        peer.on_request = self._handle_request

    async def _handle_request(self, request: Request) -> JSONObject:
        if request.method == "ping" and self.protocol_version == LEGACY:
            return {}
        if request.method in CLIENT_METHODS:
            if self.protocol_version != LEGACY or not self.peer.has_pending_requests:
                raise RPCError(INVALID_REQUEST, "Client input must belong to an active legacy request.")
            return await self.input_handlers.handle(request.method, request.params or {})
        if self._other_request_handler is not None:
            return await self._other_request_handler(request)
        raise RPCError(METHOD_NOT_FOUND, "Unknown method.")

    @classmethod
    @asynccontextmanager
    async def local(
        cls, server: Server, *, revision: str = MODERN,
        on_request: RequestHandler | None = None,
        on_notification: NotificationHandler | None = None,
        input_handlers: ClientInputHandlers | None = None,
    ) -> AsyncIterator[Client]:
        """Connect to a local application and negotiate the selected revision."""
        async with connect_local(
            server, on_request=on_request, on_notification=on_notification,
        ) as peer:
            client = cls(peer, input_handlers=input_handlers)
            await client.initialize(revision=revision)
            yield client

    async def initialize(self, *, revision: str = MODERN, timeout: float = 30) -> JSONObject:
        if self.protocol_version is not None:
            raise RuntimeError("The client is already initialized.")
        if revision == MODERN:
            result = await self.peer.request("server/discover", self._modern_params({}), timeout=timeout)
            if not isinstance(result.get("supportedVersions"), list) or MODERN not in result["supportedVersions"]:
                raise RPCError(INVALID_REQUEST, "Server did not confirm the selected protocol revision.")
        elif revision == LEGACY:
            result = await self.peer.request("initialize", {
                "protocolVersion": LEGACY, "clientInfo": self.identity,
                "capabilities": {**self.capabilities, **self.input_handlers.capabilities()},
            }, timeout=timeout)
            if result.get("protocolVersion") != LEGACY:
                raise RPCError(INVALID_REQUEST, "Server selected an unsupported protocol revision.")
            await self.peer.notify("notifications/initialized")
        else:
            raise ValueError("Unsupported MCP revision.")
        self.protocol_version = revision
        return result

    def _modern_params(self, params: JSONObject) -> JSONObject:
        meta = params.get("_meta", {})
        if not isinstance(meta, dict):
            raise ValueError("Request metadata must be an object.")
        return {**params, "_meta": {
            **meta, PROTOCOL_VERSION: MODERN, CLIENT_INFO: self.identity,
            CLIENT_CAPABILITIES: {**self.capabilities, **self.input_handlers.capabilities()},
        }}

    async def request(
        self, method: str, params: JSONObject | None = None, *, timeout: float | None = 30,
    ) -> JSONObject:
        if self.protocol_version is None:
            raise RuntimeError("Initialize the MCP client first.")
        body = params or {}
        if self.protocol_version != MODERN:
            return await self.peer.request(method, body, timeout=timeout)
        original = self._modern_params(body)
        current = original
        async with asyncio.timeout(timeout):
            for attempt in range(11):
                result = await self.peer.request(method, current, timeout=None)
                if result.get("resultType") != "input_required":
                    return result
                if method not in INPUT_METHODS or attempt == 10:
                    raise RPCError(INVALID_REQUEST, "Unexpected or excessive client input rounds.")
                current = await self._input_round(original, result)
        raise AssertionError("Input rounds must return or fail.")

    async def _input_round(self, original: JSONObject, result: JSONObject) -> JSONObject:
        inputs = result.get("inputRequests", {})
        token = result.get("requestState")
        if (not isinstance(inputs, dict) or len(inputs) > 32
                or (token is not None and not isinstance(token, str)) or not (inputs or token)):
            raise RPCError(INVALID_REQUEST, "Invalid request for client input.")
        retry = {key: value for key, value in original.items() if key not in {"requestState", "inputResponses"}}
        if token is not None:
            retry["requestState"] = token
        if inputs:
            responses: JSONObject = {}
            for key, entry in inputs.items():
                if not isinstance(entry, dict) or not isinstance(entry.get("method"), str):
                    raise RPCError(INVALID_REQUEST, "Unsupported client input request.")
                params = entry.get("params", {})
                if not isinstance(params, dict):
                    raise RPCError(INVALID_REQUEST, "Invalid client input parameters.")
                responses[key] = await self.input_handlers.handle(entry["method"], params)
            retry["inputResponses"] = responses
        return retry

    async def list_tools(self, *, cursor: str | None = None) -> JSONObject:
        return await self._list("tools/list", cursor)

    async def _list(self, method: str, cursor: str | None) -> JSONObject:
        return await self.request(method, {"cursor": cursor} if cursor is not None else {})

    async def list_resources(self, *, cursor: str | None = None) -> JSONObject:
        return await self._list("resources/list", cursor)

    async def list_resource_templates(self, *, cursor: str | None = None) -> JSONObject:
        return await self._list("resources/templates/list", cursor)

    async def read_resource(self, uri: str) -> JSONObject:
        return await self.request("resources/read", {"uri": uri})

    async def subscribe_resource(self, uri: str) -> JSONObject:
        return await self.request("resources/subscribe", {"uri": uri})

    async def unsubscribe_resource(self, uri: str) -> JSONObject:
        return await self.request("resources/unsubscribe", {"uri": uri})

    async def set_log_level(self, level: str) -> JSONObject:
        return await self.request("logging/setLevel", {"level": level})

    async def list_prompts(self, *, cursor: str | None = None) -> JSONObject:
        return await self._list("prompts/list", cursor)

    async def listen_notifications(self, notifications: JSONObject) -> JSONObject:
        """Keep listening until the server closes the modern subscription or the caller cancels."""
        return await self.request("subscriptions/listen", {"notifications": notifications}, timeout=None)

    async def get_prompt(self, name: str, arguments: JSONObject | None = None) -> JSONObject:
        return await self.request("prompts/get", {"name": name, "arguments": arguments or {}})

    async def complete(
        self, ref: JSONObject, name: str, value: str, *, arguments: JSONObject | None = None,
    ) -> JSONObject:
        return await self.request("completion/complete", {
            "ref": ref, "argument": {"name": name, "value": value},
            "context": {"arguments": arguments or {}},
        })

    async def call_tool(self, name: str, arguments: JSONObject | None = None) -> JSONObject:
        return await self.request("tools/call", {"name": name, "arguments": arguments or {}})
