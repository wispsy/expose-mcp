"""Explicit resource, template, prompt, and completion registrations."""

from __future__ import annotations

import inspect
import re
from base64 import b64encode
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, TypeVar

from .continuation import InputRequired
from .protocol import LEGACY
from .rpc import INVALID_PARAMS, METHOD_NOT_FOUND, JSONObject, JSONValue, RPCError

if TYPE_CHECKING:
    from .server import RequestContext

RESOURCE_NOT_FOUND = -32002
_URI = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*:")


@dataclass(frozen=True, slots=True)
class ResourceContents:
    uri: str
    data: str | bytes
    mime_type: str | None = None

    def wire(self) -> JSONObject:
        payload: JSONObject = {"uri": self.uri}
        if isinstance(self.data, bytes):
            payload["blob"] = b64encode(self.data).decode("ascii")
        else:
            payload["text"] = self.data
        if self.mime_type is not None:
            payload["mimeType"] = self.mime_type
        return payload


@dataclass(frozen=True, slots=True)
class PromptMessage:
    role: str
    content: JSONObject

    def __post_init__(self) -> None:
        if self.role not in ("user", "assistant"):
            raise ValueError("A prompt message role must be user or assistant.")

    @classmethod
    def text(cls, role: str, text: str) -> PromptMessage:
        return cls(role, {"type": "text", "text": text})

    def wire(self) -> JSONObject:
        return {"role": self.role, "content": self.content}


@dataclass(frozen=True, slots=True)
class PromptArgument:
    name: str
    description: str | None = None
    required: bool = False

    def wire(self) -> JSONObject:
        payload: JSONObject = {"name": self.name, "required": self.required}
        if self.description is not None:
            payload["description"] = self.description
        return payload


@dataclass(frozen=True, slots=True)
class Completion:
    values: Sequence[str]
    total: int | None = None
    has_more: bool = False

    def wire(self) -> JSONObject:
        if len(self.values) > 100 or any(not isinstance(value, str) for value in self.values):
            raise ValueError("Completion must return at most 100 strings.")
        payload: JSONObject = {"values": list(self.values), "hasMore": self.has_more}
        if self.total is not None:
            if type(self.total) is not int or self.total < len(self.values):
                raise ValueError("Completion total must include at least the returned values.")
            payload["total"] = self.total
        return payload


ReaderResult = Sequence[ResourceContents] | InputRequired
PromptResult = Sequence[PromptMessage] | InputRequired
ReadResource = Callable[["RequestContext", str], ReaderResult | Awaitable[ReaderResult]]
GetPrompt = Callable[["RequestContext", dict[str, str]], PromptResult | Awaitable[PromptResult]]
Complete = Callable[["RequestContext", str, str, dict[str, str]], Completion | Awaitable[Completion]]
_T = TypeVar("_T")


async def _finish(outcome: _T | Awaitable[_T]) -> _T:
    if inspect.isawaitable(outcome):
        return await outcome
    return outcome


def _descriptor(name: str, description: str | None, mime_type: str | None = None) -> JSONObject:
    result: JSONObject = {"name": name}
    if description is not None:
        result["description"] = description
    if mime_type is not None:
        result["mimeType"] = mime_type
    return result


@dataclass(frozen=True, slots=True)
class Resource:
    uri: str
    name: str
    read: ReadResource
    description: str | None = None
    mime_type: str | None = None

    def wire(self) -> JSONObject:
        return {"uri": self.uri, **_descriptor(self.name, self.description, self.mime_type)}


@dataclass(frozen=True, slots=True)
class ResourceTemplate:
    uri_template: str
    name: str
    matches: Callable[[str], bool]
    read: ReadResource
    description: str | None = None
    mime_type: str | None = None
    complete: Complete | None = None

    def wire(self) -> JSONObject:
        return {"uriTemplate": self.uri_template, **_descriptor(self.name, self.description, self.mime_type)}


@dataclass(frozen=True, slots=True)
class Prompt:
    name: str
    get: GetPrompt
    arguments: tuple[PromptArgument, ...] = ()
    description: str | None = None
    complete: Complete | None = None

    def __post_init__(self) -> None:
        names = {argument.name for argument in self.arguments}
        if "" in names or len(names) != len(self.arguments):
            raise ValueError("Prompt arguments require unique, nonempty names.")

    def wire(self) -> JSONObject:
        result = _descriptor(self.name, self.description)
        if self.arguments:
            result["arguments"] = [argument.wire() for argument in self.arguments]
        return result


def _registered(items: Iterable[_T], key: Callable[[_T], str]) -> dict[str, _T]:
    found: dict[str, _T] = {}
    for item in items:
        identifier = key(item)
        if not identifier or identifier in found:
            raise ValueError(f"Invalid or duplicate registration {identifier!r}.")
        found[identifier] = item
    return dict(sorted(found.items()))


def _arguments(data: JSONValue) -> dict[str, str]:
    if not isinstance(data, dict) or any(not isinstance(value, str) for value in data.values()):
        raise RPCError(INVALID_PARAMS, "Arguments must be an object of strings.")
    return {key: value for key, value in data.items() if isinstance(value, str)}


class Content:
    """Own the application's static resource and prompt registrations."""

    def __init__(
        self, resources: Iterable[Resource], templates: Iterable[ResourceTemplate], prompts: Iterable[Prompt],
    ) -> None:
        self.resources = _registered(resources, lambda resource: resource.uri)
        self.templates = _registered(templates, lambda template: template.uri_template)
        self.prompts = _registered(prompts, lambda prompt: prompt.name)
        if any(not _URI.match(uri) for uri in (*self.resources, *self.templates)):
            raise ValueError("Resource URIs and URI templates must include a URI scheme.")
        self.completions = any(
            definition.complete is not None for definition in (*self.templates.values(), *self.prompts.values())
        )

    def capabilities(self) -> JSONObject:
        capabilities: JSONObject = {}
        if self.resources or self.templates:
            capabilities["resources"] = {}
        if self.prompts:
            capabilities["prompts"] = {}
        if self.completions:
            capabilities["completions"] = {}
        return capabilities

    def reader(self, uri: str) -> ReadResource | None:
        resource = self.resources.get(uri)
        if resource is not None:
            return resource.read
        candidates = [template for template in self.templates.values() if template.matches(uri)]
        return candidates[0].read if len(candidates) == 1 else None

    async def read(self, context: RequestContext, params: JSONObject) -> JSONObject | InputRequired:
        uri = params.get("uri")
        if not isinstance(uri, str) or not _URI.match(uri):
            raise RPCError(INVALID_PARAMS, "Resource URI is required.")
        handler = self.reader(uri)
        if handler is None:
            code = RESOURCE_NOT_FOUND if context.revision == LEGACY else INVALID_PARAMS
            raise RPCError(code, "Resource URI did not select one registered resource.", {"uri": uri})
        outcome = await _finish(handler(context, uri))
        if isinstance(outcome, InputRequired):
            return outcome
        return {"contents": [part.wire() for part in outcome]}

    async def get(self, context: RequestContext, params: JSONObject) -> JSONObject | InputRequired:
        name = params.get("name")
        if not isinstance(name, str) or name not in self.prompts:
            raise RPCError(INVALID_PARAMS, "Unknown prompt.")
        prompt = self.prompts[name]
        arguments = _arguments(params.get("arguments", {}))
        names = {argument.name for argument in prompt.arguments}
        required = {argument.name for argument in prompt.arguments if argument.required}
        if arguments.keys() - names or required - arguments.keys():
            raise RPCError(INVALID_PARAMS, "Arguments do not match the prompt registration.")
        outcome = await _finish(prompt.get(context, arguments))
        if isinstance(outcome, InputRequired):
            return outcome
        result: JSONObject = {"messages": [msg.wire() for msg in outcome]}
        if prompt.description is not None:
            result["description"] = prompt.description
        return result

    async def complete(self, context: RequestContext, params: JSONObject) -> JSONObject:
        ref = params.get("ref")
        argument = params.get("argument")
        values = params.get("context", {})
        if not isinstance(ref, dict) or not isinstance(argument, dict) or not isinstance(values, dict):
            raise RPCError(INVALID_PARAMS, "Invalid completion parameters.")
        name, value = argument.get("name"), argument.get("value")
        if not isinstance(name, str) or not isinstance(value, str):
            raise RPCError(INVALID_PARAMS, "Completion requires an argument name and value.")
        if ref.get("type") == "ref/prompt":
            prompt_name = ref.get("name")
            prompt = self.prompts.get(prompt_name) if isinstance(prompt_name, str) else None
            handler = prompt.complete if prompt and any(arg.name == name for arg in prompt.arguments) else None
        elif ref.get("type") == "ref/resource":
            template_uri = ref.get("uri")
            template = self.templates.get(template_uri) if isinstance(template_uri, str) else None
            handler = template.complete if template else None
        else:
            raise RPCError(INVALID_PARAMS, "Unknown completion reference.")
        if handler is None:
            raise RPCError(INVALID_PARAMS, "No completion is registered for the argument.")
        result = await _finish(handler(context, name, value, _arguments(values.get("arguments", {}))))
        return {"completion": result.wire()}

    async def dispatch(self, method: str, context: RequestContext, params: JSONObject) -> tuple[JSONObject | InputRequired, bool]:
        if method == "resources/read" and (self.resources or self.templates):
            return await self.read(context, params), True
        if method == "prompts/get" and self.prompts:
            return await self.get(context, params), False
        if method == "completion/complete" and self.completions:
            return await self.complete(context, params), False
        raise RPCError(METHOD_NOT_FOUND, "Unknown method.")
