"""MCP revision handling and application-side tool dispatch."""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable, Callable, Iterable
from contextlib import suppress
from copy import deepcopy
from dataclasses import dataclass, field, replace
from math import isfinite
from secrets import token_urlsafe

from .content import RESOURCE_NOT_FOUND, Content, Prompt, Resource, ResourceTemplate
from .continuation import INPUT_METHODS, Continuation, InputRequired
from .interaction import CLIENT_METHODS, check_input_request, check_input_response
from .pagination import Pagination
from .peer import Channel, ConnectionClosed, Peer
from .protocol import CLIENT_CAPABILITIES, CLIENT_INFO, LEGACY, LOG_LEVEL, LOG_LEVELS, MODERN, PROTOCOL_VERSION, SERVER_INFO
from .routing import RoutingField
from .rpc import (
    INVALID_PARAMS, INVALID_REQUEST, METHOD_NOT_FOUND, MISSING_CLIENT_CAPABILITY, UNSUPPORTED_VERSION,
    JSONObject, JSONValue, Notification, RPCError, Request, RequestID, is_request_id,
)
from .stdio import DEFAULT_MAX_FRAME, system_channel
from .subscriptions import SubscriptionHub
from .tools import Tool

Notify = Callable[[str, JSONObject], Awaitable[None]]
AuthorizeSubscription = Callable[["RequestContext", str], bool | Awaitable[bool]]


@dataclass(frozen=True, slots=True)
class RequestContext:
    id: RequestID
    revision: str
    client_capabilities: JSONObject
    client_info: JSONObject | None
    metadata: JSONObject
    notify: Notify | None = None
    _peer: Peer | None = field(default=None, repr=False, compare=False)
    log_level: str | None = None
    principal: str | None = field(default=None, repr=False)
    request_state: JSONValue = None
    input_responses: dict[str, JSONObject] = field(default_factory=dict)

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

    async def log(self, level: str, data: JSONValue, *, logger: str | None = None) -> None:
        """Emit an opted-in MCP structured log for this request."""
        if level not in LOG_LEVELS:
            raise ValueError("Unknown MCP log level.")
        if self.notify is None or self.log_level is None:
            return
        if LOG_LEVELS.index(level) >= LOG_LEVELS.index(self.log_level):
            params: JSONObject = {"level": level, "data": data}
            if logger is not None:
                params["logger"] = logger
            await self.notify("notifications/message", params)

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
        page_size: int = 100, legacy_notifications: bool = False, stream_logging: bool = False,
        continuation_key: bytes | None = None, modern_subscriptions: bool = False,
        authorize_subscription: AuthorizeSubscription | None = None,
        subscription_limit: int = 8, subscription_lifetime: float = 60,
    ) -> None:
        if not name or not version:
            raise ValueError("Server name and version are required.")
        self.name = name
        self.version = version
        self.instructions = instructions
        self._continuation = Continuation(continuation_key)
        self._content = Content(resources, resource_templates, prompts)
        self._pagination = Pagination(page_size)
        self._legacy_notifications = legacy_notifications
        self._stream_logging = stream_logging
        if type(subscription_limit) is not int or not 1 <= subscription_limit <= 64:
            raise ValueError("subscription_limit must be between 1 and 64.")
        if (type(subscription_lifetime) not in (int, float) or not isfinite(subscription_lifetime)
                or not 0 < subscription_lifetime <= 3600):
            raise ValueError("subscription_lifetime must be finite and between 0 and 3600 seconds.")
        self._authorize_subscription = authorize_subscription
        self._subscriptions = SubscriptionHub(subscription_limit, subscription_lifetime) if modern_subscriptions else None
        self._legacy_connections: set[_Connection] = set()
        self._tools = self._collect_tools(tools)

    @staticmethod
    def _collect_tools(tools: Iterable[Tool]) -> dict[str, Tool]:
        definitions: dict[str, Tool] = {}
        for tool in tools:
            if tool.name in definitions:
                raise ValueError(f"Duplicate tool {tool.name!r}.")
            definitions[tool.name] = replace(tool)
        return definitions

    def capabilities(self, *, stream_revision: str | None = None) -> JSONObject:
        capabilities = self._content.capabilities()
        if self._tools:
            capabilities["tools"] = {}
        if ((stream_revision == LEGACY and self._legacy_notifications)
                or (stream_revision == MODERN and self._subscriptions is not None)):
            for name in ("tools", "resources", "prompts"):
                capability = capabilities.get(name)
                if isinstance(capability, dict):
                    capability["listChanged"] = True
                    if name == "resources" and self._authorize_subscription is not None:
                        capability["subscribe"] = True
        if stream_revision is not None and self._stream_logging:
            capabilities["logging"] = {}
        return capabilities

    async def _notify_legacy(self, method: str, params: JSONObject | None = None, *, uri: str | None = None) -> None:
        async def deliver(state: _Connection) -> None:
            if state.peer is not None:
                with suppress(ConnectionClosed, TimeoutError):
                    async with asyncio.timeout(1):
                        await state.peer.notify(method, params)

        if self._legacy_notifications:
            targets = tuple(
                state for state in self._legacy_connections if uri is None or uri in state.subscriptions
            )
            await asyncio.gather(*(deliver(state) for state in targets))

    async def _publish_change(self, method: str, params: JSONObject | None = None, *, uri: str | None = None) -> None:
        if self._subscriptions is not None:
            self._subscriptions.publish(method, params or {}, uri)
        await self._notify_legacy(method, params, uri=uri)

    async def can_subscribe(self, context: RequestContext, uri: str) -> bool:
        if self._authorize_subscription is None or self._content.reader(uri) is None:
            return False
        allowed = self._authorize_subscription(replace(context, notify=None), uri)
        if inspect.isawaitable(allowed):
            allowed = await allowed
        return allowed is True

    @property
    def subscription_lifetime(self) -> float:
        return self._subscriptions.lifetime if self._subscriptions else 0

    def close_subscriptions(self) -> None:
        """Close active modern subscriptions with a graceful final result."""
        if self._subscriptions is not None:
            self._subscriptions.close()

    async def _subscribe(self, context: RequestContext, params: JSONObject) -> JSONObject:
        assert self._subscriptions is not None
        requested = params.get("notifications")
        if not isinstance(requested, dict):
            raise RPCError(INVALID_PARAMS, "A subscription filter object is required.")
        honored: JSONObject = {}
        supported = self.capabilities(stream_revision=MODERN)
        for field, capability in (
            ("toolsListChanged", "tools"), ("resourcesListChanged", "resources"), ("promptsListChanged", "prompts"),
        ):
            if field in requested and type(requested[field]) is not bool:
                raise RPCError(INVALID_PARAMS, "List change subscription filters must be boolean.")
            if requested.get(field) is True and capability in supported:
                honored[field] = True
        uris = requested.get("resourceSubscriptions", [])
        if (not isinstance(uris, list) or len(uris) > 128
                or any(not isinstance(uri, str) for uri in uris)):
            raise RPCError(INVALID_PARAMS, "Resource subscriptions must contain at most 128 URI strings.")
        allowed = [uri for uri in dict.fromkeys(uris) if await self.can_subscribe(context, uri)]
        if allowed:
            honored["resourceSubscriptions"] = allowed
        return await self._subscriptions.listen(context, honored, frozenset(allowed))

    async def replace_tools(self, tools: Iterable[Tool]) -> None:
        """Replace the selected tools and invalidate existing list cursors."""
        definitions = self._collect_tools(tools)
        had_tools = bool(self._tools)
        self._tools = definitions
        self._pagination = Pagination(self._pagination.page_size)
        if had_tools:
            await self._publish_change("notifications/tools/list_changed")

    async def replace_content(
        self, *, resources: Iterable[Resource] = (), resource_templates: Iterable[ResourceTemplate] = (),
        prompts: Iterable[Prompt] = (),
    ) -> None:
        """Replace the resource and prompt registrations as one snapshot."""
        content = Content(resources, resource_templates, prompts)
        previous = self._content
        retained = {
            state: {uri for uri in state.subscriptions if content.reader(uri) is not None}
            for state in self._legacy_connections
        }
        if self._subscriptions is not None:
            self._subscriptions.retain_resources(lambda uri: content.reader(uri) is not None)
        self._content = content
        self._pagination = Pagination(self._pagination.page_size)
        for state, subscriptions in retained.items():
            state.subscriptions = subscriptions
        if previous.resources or previous.templates:
            await self._publish_change("notifications/resources/list_changed")
        if previous.prompts:
            await self._publish_change("notifications/prompts/list_changed")

    async def resource_updated(self, uri: str) -> None:
        """Notify legacy streams subscribed to an explicitly registered resource."""
        if self._content.reader(uri) is None:
            raise ValueError("Unknown resource URI.")
        await self._publish_change("notifications/resources/updated", {"uri": uri}, uri=uri)

    def tool_routing(self, name: str) -> tuple[RoutingField, ...]:
        tool = self._tools.get(name)
        return tool.routing if tool is not None else ()

    def _identity(self) -> JSONObject:
        return {"name": self.name, "version": self.version}

    def _initialization(self, *, stream: bool = False) -> JSONObject:
        result: JSONObject = {
            "protocolVersion": LEGACY, "serverInfo": self._identity(),
            "capabilities": self.capabilities(stream_revision=LEGACY if stream else None),
        }
        if self.instructions is not None:
            result["instructions"] = self.instructions
        return result

    async def dispatch(self, request: Request, context: RequestContext) -> JSONObject:
        """Dispatch a validated request from any supported transport."""
        method = request.method
        params = request.params or {}
        if method in INPUT_METHODS and context.revision == MODERN and (
            "requestState" in params or "inputResponses" in params
        ):
            if context.principal is None:
                raise RPCError(INVALID_PARAMS, "A verified continuation principal is required.")
            state, responses = self._continuation.resume(request, context.principal)
            context = replace(context, request_state=state, input_responses=responses)
        if method == "subscriptions/listen" and context.revision == MODERN:
            if context.notify is None or self._subscriptions is None:
                raise RPCError(METHOD_NOT_FOUND, "Modern subscription streams are disabled.")
            return self._complete(await self._subscribe(context, params), cache=False)
        if method == "ping" and context.revision == LEGACY:
            return {}
        if method == "server/discover" and context.revision == MODERN:
            result: JSONObject = {
                "capabilities": self.capabilities(stream_revision=MODERN if context.notify else None),
                "supportedVersions": [MODERN, LEGACY],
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
            result = outcome if isinstance(outcome, InputRequired) else outcome.wire()
            return self._finish(request, context, result, cache=False)
        result, cache = await self._content.dispatch(method, context, params)
        return self._finish(request, context, result, cache=cache)

    def _finish(
        self, request: Request, context: RequestContext, result: JSONObject | InputRequired, *, cache: bool,
    ) -> JSONObject:
        if not isinstance(result, InputRequired):
            return self._complete(result, cache=cache) if context.revision == MODERN else result
        if context.revision != MODERN or context.principal is None:
            raise RPCError(INVALID_PARAMS, "Multi-round input requires a modern authorized connection.")
        inputs: JSONObject = {}
        for identifier, entry in result.requests.items():
            capability = context.require_client_capability(CLIENT_METHODS[entry.method])
            arguments = entry.params or {}
            check_input_request(entry.method, arguments, capability)
            inputs[identifier] = {"method": entry.method, "params": arguments}
        wire: JSONObject = {"resultType": "input_required",
                            "requestState": self._continuation.sign(request, context.principal, result)}
        if inputs:
            wire["inputRequests"] = inputs
        return wire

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

    def stream_context(self, context: RequestContext, notify: Notify) -> RequestContext:
        """Attach a stream writer and apply modern request-level log opt-in."""
        level = context.log_level
        if self._stream_logging and context.revision == MODERN and LOG_LEVEL in context.metadata:
            level = context.metadata[LOG_LEVEL]
            if not isinstance(level, str) or level not in LOG_LEVELS:
                raise RPCError(INVALID_PARAMS, "Unknown MCP log level.")
        return replace(context, notify=notify, log_level=level)

    def connection(self, channel: Channel) -> Peer:
        """Bind independent protocol negotiation to a stream transport."""
        state = _Connection(self)
        peer = Peer(
            channel, on_request=state.request, on_notification=state.notification,
            on_close=lambda: self._legacy_connections.discard(state),
        )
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
        self.subscriptions: set[str] = set()
        self.log_level: str | None = None
        self.principal = token_urlsafe(18)

    async def notification(self, message: Notification) -> None:
        if message.method == "notifications/initialized" and self.revision == LEGACY:
            self.ready = True
            if self.server._legacy_notifications:
                self.server._legacy_connections.add(self)

    async def _legacy_control(
        self, method: str, params: JSONObject, context: RequestContext,
    ) -> JSONObject | None:
        if self.server._stream_logging and method == "logging/setLevel":
            level = params.get("level")
            if not isinstance(level, str) or level not in LOG_LEVELS:
                raise RPCError(INVALID_PARAMS, "Unknown MCP log level.")
            self.log_level = level
            return {}
        if self.server._legacy_notifications and method in ("resources/subscribe", "resources/unsubscribe"):
            uri = params.get("uri")
            if not isinstance(uri, str):
                raise RPCError(INVALID_PARAMS, "Resource URI is required.")
            if method == "resources/unsubscribe":
                self.subscriptions.discard(uri)
            else:
                if not await self.server.can_subscribe(context, uri):
                    raise RPCError(RESOURCE_NOT_FOUND, "Resource is unavailable for subscription.", {"uri": uri})
                if len(self.subscriptions) >= 128 and uri not in self.subscriptions:
                    raise RPCError(INVALID_PARAMS, "Resource subscription capacity exceeded.")
                self.subscriptions.add(uri)
            return {}
        return None

    async def request(self, message: Request) -> JSONObject:
        params = message.params or {}
        notify = self.peer.notify if self.peer is not None else None
        meta = params.get("_meta", {})
        if message.method == "initialize":
            if self.revision is not None:
                raise RPCError(INVALID_REQUEST, "This connection already selected a protocol revision.")
            self.client_capabilities, self.client_info = legacy_metadata(params)
            self.revision = LEGACY
            return self.server._initialization(stream=True)
        modern = isinstance(meta, dict) and PROTOCOL_VERSION in meta
        if self.revision == MODERN or modern or message.method == "server/discover":
            if self.revision == LEGACY:
                raise RPCError(INVALID_REQUEST, "This connection already selected the legacy protocol.")
            context = replace(modern_context(message, notify), principal=self.principal)
            self.revision = MODERN
            if notify is not None:
                context = self.server.stream_context(context, notify)
        else:
            if not self.ready and message.method != "ping":
                raise RPCError(INVALID_REQUEST, "Initialize the MCP connection first.")
            context = RequestContext(
                message.id, LEGACY, deepcopy(self.client_capabilities), deepcopy(self.client_info),
                meta if isinstance(meta, dict) else {}, notify, self.peer, self.log_level,
            )
            if self.ready:
                controlled = await self._legacy_control(message.method, params, context)
                if controlled is not None:
                    return controlled
        return await self.server.dispatch(message, context)


async def serve_stdio(server: Server, *, max_frame: int = DEFAULT_MAX_FRAME) -> None:
    """Serve tools on the application's stdin and stdout."""
    await server.connection(system_channel(max_frame)).run()
