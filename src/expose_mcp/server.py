"""MCP revision handling and application-side tool dispatch."""

from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable, Iterable
from copy import deepcopy
from dataclasses import dataclass, field, replace

from .content import Content, Prompt, Resource, ResourceTemplate
from .interaction import CLIENT_METHODS, check_input_request, check_input_response
from .pagination import Pagination
from .peer import Channel, Peer
from .protocol import CLIENT_CAPABILITIES, CLIENT_INFO, LEGACY, MODERN, PROTOCOL_VERSION, SERVER_INFO
from .routing import RoutingField
from .rpc import (
    INVALID_PARAMS, INVALID_REQUEST, METHOD_NOT_FOUND, MISSING_CLIENT_CAPABILITY, UNSUPPORTED_VERSION,
    JSONObject, Notification, RPCError, Request, RequestID, is_request_id,
)
from .stdio import DEFAULT_MAX_FRAME, system_channel
from .tools import Tool

Notify = Callable[[str, JSONObject], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class RequestContext:
    id: RequestID
    revision: str
    client_capabilities: JSONObject
    client_info: JSONObject | None
    metadata: JSONObject
    notify: Notify | None = None
    _peer: Peer | None = field(default=None, repr=False, compare=False)

    def require_client_capability(self, capability: str) -> JSONObject:
        value = self.client_capabilities.get(capability)
        if isinstance(value, dict):
            return value
        if self.revision == LEGACY:
            raise RPCError(METHOD_NOT_FOUND, "The client did not offer the requested capability.")
        raise RPCError(
            MISSING_CLIENT_CAPABILITY, "The client did not offer the requested capability.",
            {"requiredCapabilities": {capability: {}}},
        )

    async def request_input(
        self, method: str, params: JSONObject | None = None, *, timeout: float = 30,
    ) -> JSONObject:
        """Request application-approved input during an active legacy stream call."""
        if self.revision != LEGACY or self._peer is None or method not in CLIENT_METHODS:
            raise RPCError(METHOD_NOT_FOUND, "Server-to-client requests require a legacy stream connection.")
        capability = self.require_client_capability(CLIENT_METHODS[method])
        arguments = params or {}
        check_input_request(method, arguments, capability)
        reply = await self._peer.request(method, arguments, timeout=timeout)
        return check_input_response(method, reply)

    async def progress(self, progress: int | float, *, total: int | float | None = None) -> None:
        token = self.metadata.get("progressToken")
        if self.notify is None or not is_request_id(token):
            return
        params: JSONObject = {"progressToken": token, "progress": progress}
        if total is not None:
            params["total"] = total
        await self.notify("notifications/progress", params)


class Server:
    """One application shared across independent MCP connections."""

    def __init__(
        self, name: str, *, version: str, tools: Iterable[Tool] = (),
        instructions: str | None = None, resources: Iterable[Resource] = (),
        resource_templates: Iterable[ResourceTemplate] = (), prompts: Iterable[Prompt] = (),
        page_size: int = 100,
    ) -> None:
        if not name or not version:
            raise ValueError("Server name and version are required.")
        self.name = name
        self.version = version
        self.instructions = instructions
        self._content = Content(resources, resource_templates, prompts)
        self._pagination = Pagination(page_size)
        self._tools: dict[str, Tool] = {}
        for tool in tools:
            if tool.name in self._tools:
                raise ValueError(f"Duplicate tool {tool.name!r}.")
            self._tools[tool.name] = replace(tool)

    def capabilities(self) -> JSONObject:
        capabilities = self._content.capabilities()
        if self._tools:
            capabilities["tools"] = {}
        return capabilities

    def tool_routing(self, name: str) -> tuple[RoutingField, ...]:
        tool = self._tools.get(name)
        return tool.routing if tool is not None else ()

    def _identity(self) -> JSONObject:
        return {"name": self.name, "version": self.version}

    def _initialization(self) -> JSONObject:
        result: JSONObject = {
            "protocolVersion": LEGACY, "serverInfo": self._identity(), "capabilities": self.capabilities(),
        }
        if self.instructions is not None:
            result["instructions"] = self.instructions
        return result

    async def dispatch(self, request: Request, context: RequestContext) -> JSONObject:
        """Dispatch a validated request from any supported transport."""
        method = request.method
        params = request.params or {}
        if method == "ping" and context.revision == LEGACY:
            return {}
        if method == "server/discover" and context.revision == MODERN:
            result: JSONObject = {
                "capabilities": self.capabilities(), "supportedVersions": [MODERN, LEGACY],
                "_meta": {SERVER_INFO: self._identity()}, "cacheScope": "private", "ttlMs": 0,
            }
            if self.instructions is not None:
                result["instructions"] = self.instructions
            return self._complete(result, cache=False)
        if method == "tools/list" and self._tools:
            return self._page(request, context, "tools", [self._tools[name].wire() for name in sorted(self._tools)])
        if self._content.resources or self._content.templates:
            if method == "resources/list":
                return self._page(request, context, "resources", [item.wire() for item in self._content.resources.values()])
            if method == "resources/templates/list":
                return self._page(request, context, "resourceTemplates", [item.wire() for item in self._content.templates.values()])
        if method == "prompts/list" and self._content.prompts:
            return self._page(request, context, "prompts", [item.wire() for item in self._content.prompts.values()])
        if method == "tools/call" and self._tools:
            name = params.get("name")
            arguments = params.get("arguments", {})
            if not isinstance(name, str) or name not in self._tools:
                raise RPCError(INVALID_PARAMS, "Unknown or unexposed tool.")
            if not isinstance(arguments, dict):
                raise RPCError(INVALID_PARAMS, "Tool arguments must be an object.")
            tool = self._tools[name]
            outcome = tool.handler(context, arguments)
            if inspect.isawaitable(outcome):
                outcome = await outcome
            result = outcome.wire()
            return self._complete(result, cache=False) if context.revision == MODERN else result
        result, cache = await self._content.dispatch(method, context, params)
        return self._complete(result, cache=cache) if context.revision == MODERN else result

    def _page(
        self, request: Request, context: RequestContext, key: str, entries: list[JSONObject],
    ) -> JSONObject:
        result = self._pagination.page(request.method, key, entries, request.params or {})
        return self._complete(result, cache=True) if context.revision == MODERN else result

    @staticmethod
    def _complete(result: JSONObject, *, cache: bool) -> JSONObject:
        result["resultType"] = "complete"
        if cache:
            result.update(cacheScope="private", ttlMs=0)
        return result

    def connection(self, channel: Channel) -> Peer:
        """Bind independent protocol negotiation to a stream transport."""
        state = _Connection(self)
        peer = Peer(channel, on_request=state.request, on_notification=state.notification)
        state.peer = peer
        return peer


def modern_context(request: Request, notify: Notify | None = None) -> RequestContext:
    """Validate per-request metadata shared by modern transports."""
    meta = (request.params or {}).get("_meta")
    if not isinstance(meta, dict) or not isinstance(meta.get(PROTOCOL_VERSION), str):
        raise RPCError(INVALID_PARAMS, "Missing MCP protocol version metadata.")
    version = meta[PROTOCOL_VERSION]
    if version != MODERN:
        raise RPCError(
            UNSUPPORTED_VERSION, "Unsupported protocol version.",
            {"requested": version, "supported": [MODERN, LEGACY]},
        )
    capabilities = meta.get(CLIENT_CAPABILITIES)
    if not isinstance(capabilities, dict):
        raise RPCError(INVALID_PARAMS, "Client capabilities metadata must be an object.")
    info = meta.get(CLIENT_INFO)
    return RequestContext(request.id, MODERN, capabilities, info if isinstance(info, dict) else None, meta, notify)


def legacy_metadata(params: JSONObject) -> tuple[JSONObject, JSONObject]:
    """Validate the legacy client announcement."""
    version, capabilities, info = params.get("protocolVersion"), params.get("capabilities"), params.get("clientInfo")
    if (not isinstance(version, str) or not isinstance(capabilities, dict) or not isinstance(info, dict)
            or not isinstance(info.get("name"), str) or not isinstance(info.get("version"), str)):
        raise RPCError(INVALID_PARAMS, "Invalid initialization parameters.")
    return capabilities, info


class _Connection:
    def __init__(self, server: Server) -> None:
        self.server = server
        self.revision: str | None = None
        self.ready = False
        self.client_capabilities: JSONObject = {}
        self.client_info: JSONObject | None = None
        self.peer: Peer | None = None

    async def notification(self, message: Notification) -> None:
        if message.method == "notifications/initialized" and self.revision == LEGACY:
            self.ready = True

    async def request(self, message: Request) -> JSONObject:
        params = message.params or {}
        notify = self.peer.notify if self.peer is not None else None
        meta = params.get("_meta", {})
        if message.method == "initialize":
            if self.revision is not None:
                raise RPCError(INVALID_REQUEST, "This connection already selected a protocol revision.")
            self.client_capabilities, self.client_info = legacy_metadata(params)
            self.revision = LEGACY
            return self.server._initialization()
        modern = isinstance(meta, dict) and PROTOCOL_VERSION in meta
        if self.revision == MODERN or modern or message.method == "server/discover":
            if self.revision == LEGACY:
                raise RPCError(INVALID_REQUEST, "This connection already selected the legacy protocol.")
            context = modern_context(message, notify)
            self.revision = MODERN
        else:
            if not self.ready and message.method != "ping":
                raise RPCError(INVALID_REQUEST, "Initialize the MCP connection first.")
            context = RequestContext(
                message.id, LEGACY, deepcopy(self.client_capabilities), deepcopy(self.client_info),
                meta if isinstance(meta, dict) else {}, notify, self.peer,
            )
        return await self.server.dispatch(message, context)


async def serve_stdio(server: Server, *, max_frame: int = DEFAULT_MAX_FRAME) -> None:
    """Serve tools on the application's stdin and stdout."""
    await server.connection(system_channel(max_frame)).run()
