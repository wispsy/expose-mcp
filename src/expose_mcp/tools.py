"""Explicitly registered Python tools and their MCP wire contracts."""

from __future__ import annotations

import inspect
import json
import re
from collections.abc import Awaitable, Callable
from copy import deepcopy
from dataclasses import dataclass, field
from math import isfinite
from typing import TYPE_CHECKING, get_args, get_origin, get_type_hints

from .continuation import InputRequired
from .routing import RoutingField, routing_fields
from .rpc import JSONObject, JSONValue

if TYPE_CHECKING:
    from .server import RequestContext


class ToolInputError(ValueError):
    """Arguments did not satisfy the registered Python signature."""


@dataclass(frozen=True, slots=True)
class ToolResult:
    content: list[JSONObject]
    structured_content: JSONObject | None = None
    is_error: bool = False

    @classmethod
    def structured(cls, value: JSONObject) -> ToolResult:
        text = json.dumps(value, ensure_ascii=False, allow_nan=False)
        return cls([{"type": "text", "text": text}], value)

    @classmethod
    def failure(cls, message: str) -> ToolResult:
        return cls([{"type": "text", "text": message}], is_error=True)

    def wire(self) -> JSONObject:
        payload: JSONObject = {"content": list(self.content)}
        if self.structured_content is not None:
            payload["structuredContent"] = self.structured_content
        if self.is_error:
            payload["isError"] = True
        return payload


ToolOutcome = ToolResult | InputRequired
ToolHandler = Callable[["RequestContext", JSONObject], ToolOutcome | Awaitable[ToolOutcome]]


@dataclass(frozen=True, slots=True)
class Tool:
    name: str
    handler: ToolHandler
    input_schema: JSONObject
    description: str | None = None
    output_schema: JSONObject | None = None
    annotations: JSONObject | None = None
    routing: tuple[RoutingField, ...] = field(init=False, repr=False)

    def __post_init__(self) -> None:
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", self.name):
            raise ValueError("Tool name must contain 1–128 ASCII letters, digits, dots, hyphens or underscores.")
        for schema in (self.input_schema, self.output_schema):
            if schema is not None and schema.get("type") != "object":
                raise ValueError("MCP tool schemas must describe objects.")
        object.__setattr__(self, "input_schema", deepcopy(self.input_schema))
        object.__setattr__(self, "output_schema", deepcopy(self.output_schema))
        object.__setattr__(self, "annotations", deepcopy(self.annotations))
        object.__setattr__(self, "routing", routing_fields(self.input_schema))

    def wire(self) -> JSONObject:
        payload: JSONObject = {"name": self.name, "inputSchema": deepcopy(self.input_schema)}
        if self.description is not None:
            payload["description"] = self.description
        if self.output_schema is not None:
            payload["outputSchema"] = deepcopy(self.output_schema)
        if self.annotations is not None:
            payload["annotations"] = deepcopy(self.annotations)
        return payload


_SCALARS = {type(None): "null", bool: "boolean", int: "integer", float: "number", str: "string"}


def _schema(annotation: object) -> JSONObject:
    if annotation in _SCALARS:
        return {"type": _SCALARS[annotation]}
    origin = get_origin(annotation)
    args = get_args(annotation)
    if origin is list and len(args) == 1:
        return {"type": "array", "items": _schema(args[0])}
    if origin is dict and len(args) == 2 and args[0] is str:
        return {"type": "object", "additionalProperties": _schema(args[1])}
    raise TypeError(f"Unsupported tool annotation: {annotation!r}.")


def _matches(value: JSONValue, annotation: object) -> bool:
    if annotation in _SCALARS:
        if annotation is float:
            return type(value) in (int, float) and (type(value) is int or isfinite(value))
        return type(value) is annotation
    if get_origin(annotation) is list:
        return isinstance(value, list) and all(_matches(item, get_args(annotation)[0]) for item in value)
    return isinstance(value, dict) and all(
        isinstance(key, str) and _matches(item, get_args(annotation)[1]) for key, item in value.items()
    )


def function_tool(
    function: Callable[..., object], *, name: str | None = None, description: str | None = None,
) -> Tool:
    """Expose an annotated Python function with JSON scalar and container types."""
    signature = inspect.signature(function)
    hints = get_type_hints(function)
    properties: JSONObject = {}
    required: list[JSONValue] = []
    for parameter in signature.parameters.values():
        if parameter.kind not in (parameter.POSITIONAL_OR_KEYWORD, parameter.KEYWORD_ONLY):
            raise TypeError("Tool parameters must be addressable by name.")
        properties[parameter.name] = _schema(hints.get(parameter.name))
        if parameter.default is parameter.empty:
            required.append(parameter.name)
        elif not _matches(parameter.default, hints[parameter.name]):
            raise TypeError(f"Invalid default for {parameter.name!r}.")
    if "return" not in hints:
        raise TypeError("Tool functions require a return annotation.")
    return_schema = _schema(hints["return"])

    async def invoke(_context: RequestContext, arguments: JSONObject) -> ToolResult:
        try:
            bound = signature.bind(**arguments)
            for key, value in bound.arguments.items():
                if not _matches(value, hints[key]):
                    raise ToolInputError(f"Invalid argument {key!r}.")
        except TypeError:
            return ToolResult.failure("Arguments do not match the tool signature.")
        except ToolInputError as error:
            return ToolResult.failure(str(error))
        result = function(*bound.args, **bound.kwargs)
        if inspect.isawaitable(result):
            result = await result
        if not _matches(result, hints["return"]):
            return ToolResult.failure("Return value does not match the tool schema.")
        return ToolResult.structured({"result": result})

    return Tool(
        name or function.__name__, invoke,
        {"type": "object", "properties": properties, "required": required, "additionalProperties": False},
        description if description is not None else inspect.getdoc(function),
        {"type": "object", "properties": {"result": return_schema}, "required": ["result"],
         "additionalProperties": False},
    )
