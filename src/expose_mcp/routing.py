"""Schema-defined MCP HTTP routing fields."""

from __future__ import annotations

import base64
import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

from .rpc import JSONObject, JSONValue

_HEADER = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+\Z")
_DECIMAL = re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?\Z")
_MAP_SCHEMAS = ("$defs", "definitions", "dependentSchemas", "patternProperties")
_LIST_SCHEMAS = ("allOf", "anyOf", "oneOf", "prefixItems")
_SINGLE_SCHEMAS = (
    "additionalProperties", "contains", "contentSchema", "else", "if", "items",
    "not", "propertyNames", "then", "unevaluatedItems", "unevaluatedProperties",
)
_SENTINEL = "=?base64?"
_SAFE_INTEGER = (1 << 53) - 1


@dataclass(frozen=True, slots=True)
class RoutingField:
    name: str
    path: tuple[str, ...]
    kind: str

    def value_at(self, arguments: JSONObject) -> JSONValue:
        value: JSONValue = arguments
        for key in self.path:
            if not isinstance(value, dict):
                return None
            value = value.get(key)
        return value

    def matches(self, header: str | None, value: JSONValue) -> bool:
        if value is None or header is None:
            return value is None and header is None
        try:
            decoded = decode_header_value(header)
            if self.kind == "string":
                return type(value) is str and decoded == value
            if self.kind == "boolean":
                return type(value) is bool and decoded == ("true" if value else "false")
            if (type(value) not in (int, float) or abs(value) > _SAFE_INTEGER
                    or int(value) != value or len(decoded) > 64 or not _DECIMAL.fullmatch(decoded)):
                return False
            return Decimal(decoded) == int(value)
        except (ValueError, OverflowError, InvalidOperation):
            return False


def routing_fields(schema: JSONObject) -> tuple[RoutingField, ...]:
    fields: dict[str, RoutingField] = {}

    def visit(node: JSONValue, path: tuple[str, ...] | None) -> None:
        if not isinstance(node, dict):
            return
        if "x-mcp-header" in node:
            value, kind = node["x-mcp-header"], node.get("type")
            if (not path or not isinstance(value, str) or not _HEADER.fullmatch(value)
                    or kind not in ("string", "integer", "boolean")):
                raise ValueError("A routing field needs a unique HTTP token and a primitive property path.")
            key = f"mcp-param-{value.lower()}"
            if key in fields:
                raise ValueError("Duplicate MCP routing field.")
            fields[key] = RoutingField(key, path, kind)
        properties = node.get("properties")
        if isinstance(properties, dict):
            for key, child in properties.items():
                visit(child, path + (key,) if path is not None else None)
        for keyword in _MAP_SCHEMAS:
            children = node.get(keyword)
            if isinstance(children, dict):
                for child in children.values():
                    visit(child, None)
        for keyword in _LIST_SCHEMAS:
            children = node.get(keyword)
            if isinstance(children, list):
                for child in children:
                    visit(child, None)
        for keyword in _SINGLE_SCHEMAS:
            visit(node.get(keyword), None)

    visit(schema, ())
    return tuple(fields.values())


def decode_header_value(value: str) -> str:
    if value.startswith(_SENTINEL) and value.endswith("?="):
        return base64.b64decode(value[len(_SENTINEL):-2], validate=True).decode("utf-8")
    if value.strip(" \t") != value or any(
        not 32 <= ord(character) <= 126 and character != "\t" for character in value
    ):
        raise ValueError("Invalid HTTP routing header.")
    return value


def encode_header_value(value: str) -> str:
    needs_encoding = (
        value.strip(" \t") != value or (value.startswith(_SENTINEL) and value.endswith("?="))
        or any(not 32 <= ord(character) <= 126 and character != "\t" for character in value)
    )
    if needs_encoding:
        encoded = base64.b64encode(value.encode("utf-8")).decode("ascii")
        return f"{_SENTINEL}{encoded}?="
    return value
