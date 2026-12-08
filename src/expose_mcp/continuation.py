"""Authenticated state for modern MCP multi-round-trip requests."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time
from collections.abc import Mapping
from dataclasses import dataclass

from .interaction import CLIENT_METHODS, check_input_response
from .rpc import INVALID_PARAMS, INTERNAL_ERROR, JSONObject, JSONValue, RPCError, Request

INPUT_METHODS = frozenset({"tools/call", "resources/read", "prompts/get"})
_CONTROL = {"_meta", "requestState", "inputResponses"}
_MAX_TOKEN = 65536


@dataclass(frozen=True, slots=True)
class InputRequest:
    method: str
    params: JSONObject | None = None

    def __post_init__(self) -> None:
        if self.method not in CLIENT_METHODS:
            raise ValueError("Unsupported MCP client input method.")


@dataclass(frozen=True, slots=True)
class InputRequired:
    requests: Mapping[str, InputRequest]
    state: JSONValue = None


def _json(data: JSONValue) -> bytes:
    return json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("ascii")


def _binding(request: Request, principal: str) -> str:
    original = {key: value for key, value in (request.params or {}).items() if key not in _CONTROL}
    return hashlib.sha256(_json([principal, request.method, original])).hexdigest()


class Continuation:
    def __init__(self, key: bytes | None) -> None:
        if key is not None and (type(key) is not bytes or len(key) < 32):
            raise ValueError("A continuation signing key must contain at least 32 bytes.")
        self._key = key if key is not None else secrets.token_bytes(32)

    def sign(self, request: Request, principal: str, required: InputRequired) -> str:
        if len(required.requests) > 32 or any(not identifier for identifier in required.requests):
            raise RPCError(INTERNAL_ERROR, "Invalid continuation input identifiers.")
        payload: JSONObject = {
            "binding": _binding(request, principal),
            "expires": int(time.time()) + 300,
            "state": required.state,
            "methods": {identifier: entry.method for identifier, entry in required.requests.items()},
        }
        raw = base64.urlsafe_b64encode(_json(payload))
        tag = hmac.digest(self._key, raw, "sha256").hex()
        token = f"{raw.decode('ascii')}.{tag}"
        if len(token) > _MAX_TOKEN:
            raise RPCError(INTERNAL_ERROR, "Continuation state exceeded its size limit.")
        return token

    def resume(self, request: Request, principal: str) -> tuple[JSONValue, dict[str, JSONObject]]:
        params = request.params or {}
        token = params.get("requestState")
        responses = params.get("inputResponses", {})
        rejected = RPCError(INVALID_PARAMS, "Invalid or expired continuation state.")
        if not isinstance(token, str) or len(token) > _MAX_TOKEN or not isinstance(responses, dict):
            raise rejected
        try:
            raw, tag = token.encode("ascii").rsplit(b".", 1)
            expected = hmac.digest(self._key, raw, "sha256").hex().encode("ascii")
            if not hmac.compare_digest(tag, expected):
                raise rejected
            payload = json.loads(base64.b64decode(raw, altchars=b"-_", validate=True).decode("ascii"))
        except (ValueError, RecursionError) as error:
            raise rejected from error
        if payload["expires"] <= time.time() or payload["binding"] != _binding(request, principal):
            raise rejected
        selected = {}
        for identifier, method in payload["methods"].items():
            if identifier in responses:
                selected[identifier] = check_input_response(method, responses[identifier])
        return payload["state"], selected
