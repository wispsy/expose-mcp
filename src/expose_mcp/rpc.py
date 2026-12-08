"""JSON-RPC message contracts for MCP transports."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import TypeAlias

JSONValue: TypeAlias = "None | bool | int | float | str | list[JSONValue] | dict[str, JSONValue]"
JSONObject: TypeAlias = dict[str, JSONValue]
RequestID: TypeAlias = int | str

PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602
INTERNAL_ERROR = -32603
REQUEST_CANCELLED = -32000
OVERLOADED = -32001
MISSING_CLIENT_CAPABILITY = -32021
UNSUPPORTED_VERSION = -32022


@dataclass(frozen=True, slots=True)
class Request:
    id: RequestID
    method: str
    params: JSONObject | None = None


@dataclass(frozen=True, slots=True)
class Notification:
    method: str
    params: JSONObject | None = None


@dataclass(frozen=True, slots=True)
class Result:
    id: RequestID
    result: JSONObject


@dataclass(frozen=True, slots=True)
class Error:
    id: RequestID | None
    code: int
    message: str
    data: JSONValue = None


Message: TypeAlias = Request | Notification | Result | Error


class RPCError(Exception):
    """A protocol error whose message can be sent to the peer."""

    def __init__(self, code: int, message: str, data: JSONValue = None) -> None:
        super().__init__(message)
        self.code = code
        self.data = data

    def response(self, request_id: RequestID | None = None) -> Error:
        return Error(request_id, self.code, str(self), self.data)


def is_request_id(value: object) -> bool:
    return type(value) in (int, str)


def _unique_object(pairs: list[tuple[str, JSONValue]]) -> JSONObject:
    result: JSONObject = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON member.")
        result[key] = value
    return result


def _finite_constant(value: str) -> None:
    raise ValueError(f"Invalid JSON numeric constant: {value}.")


def _finite_float(value: str) -> float:
    from math import isfinite

    number = float(value)
    if not isfinite(number):
        raise ValueError("JSON number is outside the supported range.")
    return number


def decode_json(frame: bytes) -> JSONValue:
    """Decode finite UTF-8 JSON and reject duplicate members."""
    return json.loads(
        frame.decode("utf-8"), object_pairs_hook=_unique_object,
        parse_constant=_finite_constant, parse_float=_finite_float,
    )


def parse(frame: bytes) -> Message:
    """Decode one UTF-8 MCP message using the JSON-RPC 2.0 envelope."""
    try:
        payload = decode_json(frame)
    except (ValueError, RecursionError) as error:
        raise RPCError(PARSE_ERROR, "Invalid UTF-8 JSON.") from error
    return from_object(payload)


def from_object(payload: object) -> Message:
    """Validate an already decoded MCP message."""
    invalid = RPCError(INVALID_REQUEST, "Invalid JSON-RPC message.")
    if not isinstance(payload, dict) or payload.get("jsonrpc") != "2.0":
        raise invalid
    request_id = payload.get("id")
    if "method" in payload:
        method = payload["method"]
        params = payload.get("params")
        if ("result" in payload or "error" in payload
                or not isinstance(method, str)
                or ("params" in payload and not isinstance(params, dict))):
            raise invalid
        if "id" not in payload:
            return Notification(method, params)
        if is_request_id(request_id):
            return Request(request_id, method, params)
    elif "params" not in payload and "result" in payload and "error" not in payload:
        if is_request_id(request_id) and isinstance(payload["result"], dict):
            return Result(request_id, payload["result"])
    elif "params" not in payload and "error" in payload and "result" not in payload:
        error = payload["error"]
        if (request_id is None or is_request_id(request_id)) and isinstance(error, dict):
            if type(error.get("code")) is int and isinstance(error.get("message"), str):
                return Error(request_id, error["code"], error["message"], error.get("data"))
    raise invalid


def to_object(message: Message) -> JSONObject:
    payload: JSONObject = {"jsonrpc": "2.0"}
    match message:
        case Request(request_id, method, params):
            payload.update(id=request_id, method=method)
            if params is not None:
                payload["params"] = params
        case Notification(method, params):
            payload["method"] = method
            if params is not None:
                payload["params"] = params
        case Result(request_id, result):
            payload.update(id=request_id, result=result)
        case Error(request_id, code, description, data):
            error: JSONObject = {"code": code, "message": description}
            if data is not None:
                error["data"] = data
            payload.update(id=request_id, error=error)
    return payload


def encode(message: Message) -> bytes:
    """Encode one compact UTF-8 message; framing belongs to the transport."""
    payload = to_object(message)
    from_object(payload)
    # ASCII escapes preserve valid JSON even for isolated UTF-16 surrogates.
    return json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8")
