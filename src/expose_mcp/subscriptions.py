"""Bounded in-process delivery for modern MCP subscription streams."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from .rpc import OVERLOADED, JSONObject, RPCError

if TYPE_CHECKING:
    from .server import RequestContext

SUBSCRIPTION_ID = "io.modelcontextprotocol/subscriptionId"
CHANGES = {
    "notifications/tools/list_changed": "toolsListChanged",
    "notifications/prompts/list_changed": "promptsListChanged",
    "notifications/resources/list_changed": "resourcesListChanged",
}
RESOURCE_UPDATE = "notifications/resources/updated"


@dataclass(eq=False, slots=True)
class _Listener:
    filters: JSONObject
    uris: frozenset[str]
    pending: dict[tuple[str, str | None], JSONObject] = field(default_factory=dict)
    wake: asyncio.Event = field(default_factory=asyncio.Event)
    closed: bool = False


class SubscriptionHub:
    def __init__(self, maximum: int, lifetime: float) -> None:
        self.maximum = maximum
        self.lifetime = lifetime
        self.listeners: set[_Listener] = set()

    def publish(self, method: str, params: JSONObject, uri: str | None) -> None:
        for listener in self.listeners:
            if listener.closed:
                continue
            if method == RESOURCE_UPDATE:
                honored = uri in listener.uris
            else:
                honored = listener.filters.get(CHANGES.get(method, "")) is True
            if honored:
                # Changes are invalidations. One pending event per URI or list is enough.
                listener.pending[method, uri] = params
                listener.wake.set()

    def retain_resources(self, allowed: Callable[[str], bool]) -> None:
        retained = {
            listener: frozenset(uri for uri in listener.uris if allowed(uri))
            for listener in self.listeners
        }
        for listener, uris in retained.items():
            listener.uris = uris
            listener.pending = {
                (method, uri): params for (method, uri), params in listener.pending.items()
                if method != RESOURCE_UPDATE or uri in uris
            }

    def close(self) -> None:
        for listener in self.listeners:
            listener.closed = True
            listener.wake.set()

    async def listen(
        self, context: RequestContext, filters: JSONObject, uris: frozenset[str],
    ) -> JSONObject:
        assert context.notify is not None
        if len(self.listeners) >= self.maximum:
            raise RPCError(OVERLOADED, "Subscription capacity exceeded.")
        listener = _Listener(filters, uris)
        self.listeners.add(listener)
        meta = {SUBSCRIPTION_ID: context.id}
        try:
            await context.notify("notifications/subscriptions/acknowledged", {
                "notifications": filters, "_meta": meta,
            })
            try:
                async with asyncio.timeout(self.lifetime):
                    while not listener.closed:
                        await listener.wake.wait()
                        listener.wake.clear()
                        pending, listener.pending = listener.pending, {}
                        for (method, _), params in pending.items():
                            await context.notify(method, {**params, "_meta": meta})
            except TimeoutError:
                pass
            return {"_meta": meta}
        finally:
            self.listeners.discard(listener)
