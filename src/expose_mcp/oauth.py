"""OAuth protected resource metadata and verified bearer-token authorization."""

from __future__ import annotations

import hashlib
import json
import re
import time
from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass
from math import isfinite
from urllib.parse import SplitResult, urlsplit, urlunsplit

from .http import HTTPApp, HTTPDenial, HTTPGrant, HTTPRequest, Receive, Scope, Send, _HTTPError, _headers, _respond
from .server import Server

_BEARER = re.compile(r"Bearer +([A-Za-z0-9._~+/-]+=*)\Z", re.ASCII | re.IGNORECASE)
_SCOPE = re.compile(r"[!#-\[\]-~]+\Z")
_WELL_KNOWN = "/.well-known/oauth-protected-resource"


@dataclass(frozen=True, slots=True)
class VerifiedAccessToken:
    """Claims returned by an issuer's trusted verifier or introspection layer."""

    issuer: str
    subject: str
    audiences: frozenset[str]
    scopes: frozenset[str]
    expires_at: int | float


TokenVerifier = Callable[[str], Awaitable[VerifiedAccessToken | None]]


def _https_url(value: str) -> SplitResult:
    target = urlsplit(value)
    if (target.scheme != "https" or not target.hostname or target.username is not None
            or target.query or target.fragment or any(not 33 <= ord(char) <= 126 or char in '"\\' for char in value)):
        raise ValueError("Use an absolute HTTPS URL without user information, query or fragment.")
    _ = target.port
    return target


class OAuthResourceApp:
    """An OAuth resource server using an explicitly trusted access-token verifier.

    The verifier authenticates the token before returning claims, for example
    by checking the issuer's signature or through authenticated introspection.
    This app checks the authorized audience, issuer, expiration, and scopes.
    """

    def __init__(
        self, server: Server, *, resource: str, authorization_servers: Collection[str],
        verify_token: TokenVerifier, required_scopes: Collection[str] = (),
        allowed_origins: Collection[str] = (), stream_responses: bool = True,
    ) -> None:
        target = _https_url(resource)
        if not authorization_servers or not callable(verify_token):
            raise ValueError("At least one authorization server and a token verifier are required.")
        for issuer in authorization_servers:
            _https_url(issuer)
        scopes = frozenset(required_scopes)
        if any(not _SCOPE.fullmatch(scope) for scope in scopes):
            raise ValueError("OAuth scopes must be nonempty scope tokens.")
        self.resource = resource
        self.authorization_servers = frozenset(authorization_servers)
        self.required_scopes = scopes
        self.verify_token = verify_token
        self.host = target.netloc.lower()
        self.allowed_origins = frozenset(allowed_origins)
        self.metadata_path = _WELL_KNOWN + ("" if target.path == "/" else target.path)
        self.metadata_url = urlunsplit((target.scheme, target.netloc, self.metadata_path, "", ""))
        metadata = {
            "resource": resource, "authorization_servers": sorted(self.authorization_servers),
            "bearer_methods_supported": ["header"],
        }
        if scopes:
            metadata["scopes_supported"] = sorted(scopes)
        self._metadata = json.dumps(metadata, separators=(",", ":")).encode("utf-8")
        self._transport = HTTPApp(
            server, authorize=self._authorize, path=target.path or "/",
            trusted_https_host=self.host, allowed_origins=allowed_origins,
            stream_responses=stream_responses,
        )

    def _challenge(self, status: int, *, error: str | None = None) -> HTTPDenial:
        fields = [f'resource_metadata="{self.metadata_url}"']
        if error is not None:
            fields.append(f'error="{error}"')
        if self.required_scopes:
            scope = " ".join(sorted(self.required_scopes))
            fields.append(f'scope="{scope}"')
        return HTTPDenial(status, "Bearer " + ", ".join(fields))

    async def _authorize(self, request: HTTPRequest) -> HTTPGrant | HTTPDenial:
        header = request.headers.get("authorization")
        if header is None:
            return self._challenge(401)
        match = _BEARER.fullmatch(header) if len(header) <= 16384 else None
        if match is None:
            return self._challenge(401, error="invalid_token")
        try:
            claims = await self.verify_token(match[1])
        except Exception:
            claims = None
        if not isinstance(claims, VerifiedAccessToken):
            return self._challenge(401, error="invalid_token")
        if (claims.issuer not in self.authorization_servers or not claims.subject or self.resource not in claims.audiences
                or type(claims.expires_at) not in (int, float) or not isfinite(claims.expires_at)
                or claims.expires_at <= time.time()):
            return self._challenge(401, error="invalid_token")
        if not self.required_scopes <= claims.scopes:
            return self._challenge(403, error="insufficient_scope")
        identity = json.dumps([claims.issuer, claims.subject, sorted(claims.scopes)]).encode("ascii")
        return HTTPGrant(hashlib.sha256(identity).hexdigest())

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and scope["path"] in (self.metadata_path, _WELL_KNOWN):
            try:
                headers = _headers(scope)
            except _HTTPError as error:
                await _respond(send, error.status)
                return
            if scope.get("scheme") != "https" or headers.get("host", "").lower() != self.host:
                await _respond(send, 421)
            elif headers.get("origin") is not None and headers["origin"] not in self.allowed_origins:
                await _respond(send, 403)
            elif scope["method"] != "GET":
                await _respond(send, 405, response_headers=((b"allow", b"GET"),))
            else:
                await _respond(send, 200, self._metadata, content_type=b"application/json")
            return
        await self._transport(scope, receive, send)
