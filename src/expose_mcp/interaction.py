"""Optional application-owned handlers for server-to-client requests."""

from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from urllib.parse import urlsplit

from .rpc import INVALID_PARAMS, METHOD_NOT_FOUND, JSONObject, RPCError

InputHandler = Callable[[JSONObject], JSONObject | Awaitable[JSONObject]]
CLIENT_METHODS = {
    "roots/list": "roots",
    "sampling/createMessage": "sampling",
    "elicitation/create": "elicitation",
}


def check_input_request(method: str, params: JSONObject, capability: JSONObject) -> None:
    if method == "sampling/createMessage":
        messages = params.get("messages")
        max_tokens = params.get("maxTokens")
        if (not isinstance(messages, list) or not messages or type(max_tokens) is not int
                or max_tokens < 1):
            raise RPCError(INVALID_PARAMS, "Sampling requires messages and a positive token budget.")
        for message in messages:
            if (not isinstance(message, dict) or message.get("role") not in ("user", "assistant")
                    or not isinstance(message.get("content"), (dict, list))):
                raise RPCError(INVALID_PARAMS, "Invalid sampling message.")
        if ("tools" in params or "toolChoice" in params) and not isinstance(capability.get("tools"), dict):
            raise RPCError(INVALID_PARAMS, "The client did not offer tool-enabled sampling.")
        if params.get("includeContext", "none") != "none" and not isinstance(capability.get("context"), dict):
            raise RPCError(INVALID_PARAMS, "The client did not offer sampling with shared context.")
    elif method == "elicitation/create":
        mode = params.get("mode", "form")
        if mode != "form" or (capability and not isinstance(capability.get("form"), dict)):
            raise RPCError(INVALID_PARAMS, "The client did not offer form elicitation.")
        schema = params.get("requestedSchema")
        if not isinstance(params.get("message"), str) or not isinstance(schema, dict) or schema.get("type") != "object":
            raise RPCError(INVALID_PARAMS, "Form elicitation requires a message and an object schema.")


def check_input_response(method: str, response: JSONObject) -> JSONObject:
    error = RPCError(INVALID_PARAMS, "The client returned invalid input.")
    if not isinstance(response, dict):
        raise error
    if method == "roots/list":
        roots = response.get("roots")
        if not isinstance(roots, list):
            raise error
        for root in roots:
            if not isinstance(root, dict) or not isinstance(root.get("uri"), str):
                raise error
            uri = root["uri"]
            try:
                path = urlsplit(uri).path
            except (ValueError, UnicodeError):
                raise error from None
            if not uri.startswith("file://") or not path.startswith("/"):
                raise error
    elif method == "sampling/createMessage":
        if (not isinstance(response.get("model"), str) or response.get("role") not in ("user", "assistant")
                or not isinstance(response.get("content"), (dict, list))):
            raise error
    elif method == "elicitation/create":
        action = response.get("action")
        if action not in ("accept", "decline", "cancel"):
            raise error
        if ("content" in response and not isinstance(response["content"], dict)):
            raise error
    return response


@dataclass(frozen=True, slots=True)
class ClientInputHandlers:
    """Explicit UI or application callbacks. Each callback controls disclosure."""

    roots: InputHandler | None = None
    sampling: InputHandler | None = None
    elicitation: InputHandler | None = None

    def capabilities(self) -> JSONObject:
        capabilities: JSONObject = {}
        if self.roots is not None:
            capabilities["roots"] = {}
        if self.sampling is not None:
            capabilities["sampling"] = {}
        if self.elicitation is not None:
            capabilities["elicitation"] = {"form": {}}
        return capabilities

    async def handle(self, method: str, params: JSONObject) -> JSONObject:
        name = CLIENT_METHODS.get(method)
        handler = getattr(self, name) if name is not None else None
        if handler is None:
            raise RPCError(METHOD_NOT_FOUND, "The client did not offer the requested capability.")
        check_input_request(method, params, self.capabilities()[name])
        response = handler(params)
        if inspect.isawaitable(response):
            response = await response
        return check_input_response(method, response)
