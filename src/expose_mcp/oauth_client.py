"""OAuth discovery and public-client authorization for a trusted MCP resource."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import ipaddress
import secrets
from collections.abc import Collection
from dataclasses import dataclass, field
from urllib.parse import SplitResult, parse_qsl, urlencode, urlsplit, urlunsplit
from urllib.request import parse_http_list

from .http_client import HTTPConnection, HTTPExchange, HTTPStatusError, _bounded
from .oauth import _BEARER, _SCOPE, _WELL_KNOWN, _https_url
from .rpc import JSONObject, decode_json

_MAX_DOCUMENT = 128 * 1024


class OAuthError(ValueError):
    """Invalid OAuth discovery, authorization response, or token response."""


def _origin(url: SplitResult) -> tuple[str, int]:
    return url.hostname or "", url.port or 443


def _well_known(url: SplitResult, suffix: str, *, append: bool = False) -> str:
    path = url.path.rstrip("/")
    marker = f"/.well-known/{suffix}"
    location = path + marker if append else marker + path
    return urlunsplit((url.scheme, url.netloc, location, "", ""))


def _challenge(value: str | None) -> dict[str, str]:
    result: dict[str, str] = {}
    bearer = False
    for field in parse_http_list(value or ""):
        first, space, tail = field.strip().partition(" ")
        if space and first.casefold() == "bearer":
            bearer = True
            field = tail.strip()
        elif space and "=" not in first and not tail.lstrip().startswith("="):
            bearer = False
        if bearer:
            name, separator, raw = field.partition("=")
            if separator:
                key = name.strip().casefold()
                candidate = raw.strip()
                if key in ("resource_metadata", "scope"):
                    if key in result:
                        raise OAuthError("Ambiguous OAuth bearer challenge.")
                    if len(candidate) >= 2 and candidate[0] == candidate[-1] == '"':
                        candidate = candidate[1:-1]
                    result[key] = candidate
    return result


async def _json_response(
    exchange: HTTPExchange, method: str, url: str, body: bytes | None = None,
) -> JSONObject:
    headers = {"accept": "application/json"}
    if body is not None:
        headers["content-type"] = "application/x-www-form-urlencoded"
    async with asyncio.timeout(15):
        async with exchange(method, url, headers=headers, body=body) as response:
            if response.status != 200:
                raise HTTPStatusError(response.status)
            media_type = next((value for key, value in response.headers.items() if key.lower() == "content-type"), "")
            if media_type.partition(";")[0].strip().lower() != "application/json":
                raise OAuthError("Expected OAuth JSON metadata or token response.")
            try:
                payload = decode_json(b"".join([
                    part async for part in _bounded(response.body, _MAX_DOCUMENT)
                ]))
            except (ValueError, RecursionError) as error:
                raise OAuthError("Invalid OAuth JSON response.") from error
    if not isinstance(payload, dict):
        raise OAuthError("The OAuth response must be an object.")
    return payload


async def _discover_document(exchange: HTTPExchange, candidates: Collection[str]) -> JSONObject:
    for url in dict.fromkeys(candidates):
        try:
            return await _json_response(exchange, "GET", url)
        except HTTPStatusError as error:
            if error.status != 404:
                raise
    raise OAuthError("No OAuth discovery document was found.")


def _scopes(values: Collection[str]) -> tuple[str, ...]:
    if any(not isinstance(value, str) or not _SCOPE.fullmatch(value) for value in values):
        raise OAuthError("Invalid OAuth scopes.")
    return tuple(dict.fromkeys(values))


@dataclass(frozen=True, slots=True)
class OAuthDiscovery:
    resource: str
    issuer: str
    authorization_endpoint: str
    token_endpoint: str
    issuer_parameter_required: bool
    scopes: tuple[str, ...]

    def __post_init__(self) -> None:
        _https_url(self.resource)
        provider = _https_url(self.issuer)
        if any(_origin(_https_url(url)) != _origin(provider)
               for url in (self.authorization_endpoint, self.token_endpoint)):
            raise OAuthError("Authorization endpoints must use the configured issuer origin.")
        _scopes(self.scopes)

    @classmethod
    async def discover(
        cls, resource: str, *, trusted_issuers: Collection[str], exchange: HTTPExchange,
        www_authenticate: str | None = None,
    ) -> OAuthDiscovery:
        target = _https_url(resource)
        for issuer in trusted_issuers:
            _https_url(issuer)
        challenge = _challenge(www_authenticate)
        metadata = challenge.get("resource_metadata")
        if metadata is not None:
            if _origin(_https_url(metadata)) != _origin(target):
                raise OAuthError("Resource metadata must use the configured resource origin.")
            protected = await _discover_document(exchange, [metadata])
        else:
            protected = await _discover_document(exchange, [
                _well_known(target, "oauth-protected-resource"),
                urlunsplit((target.scheme, target.netloc, _WELL_KNOWN, "", "")),
            ])
        advertised = protected.get("authorization_servers")
        if protected.get("resource") != resource or not isinstance(advertised, list):
            raise OAuthError("Protected-resource metadata does not identify the configured resource.")
        issuer = next((value for value in advertised if isinstance(value, str) and value in trusted_issuers), None)
        if issuer is None:
            raise OAuthError("The resource lists no configured trusted authorization server.")
        provider = _https_url(issuer)
        configuration = await _discover_document(exchange, [
            _well_known(provider, "oauth-authorization-server"),
            _well_known(provider, "openid-configuration"),
            _well_known(provider, "openid-configuration", append=True),
        ])
        methods = configuration.get("code_challenge_methods_supported")
        if configuration.get("issuer") != issuer or not isinstance(methods, list) or "S256" not in methods:
            raise OAuthError("The authorization server did not confirm its issuer and S256 PKCE.")
        authorize = configuration.get("authorization_endpoint")
        token = configuration.get("token_endpoint")
        if not isinstance(authorize, str) or not isinstance(token, str):
            raise OAuthError("The authorization server did not provide both endpoints.")
        raw_scopes = protected.get("scopes_supported", [])
        if not isinstance(raw_scopes, list):
            raise OAuthError("Invalid protected-resource scopes.")
        scopes = _scopes(challenge["scope"].split() if "scope" in challenge else raw_scopes)
        return cls(resource, issuer, authorize, token,
                   configuration.get("authorization_response_iss_parameter_supported") is True, scopes)


@dataclass(frozen=True, slots=True)
class OAuthToken:
    resource: str
    issuer: str
    access_token: str = field(repr=False)

    def connection(self, exchange: HTTPExchange) -> HTTPConnection:
        """Send the verified token only to the resource selected for authorization."""
        return HTTPConnection(self.resource, exchange, headers={"authorization": f"Bearer {self.access_token}"})


class AuthorizationFlow:
    """One authorization code grant with PKCE for a registered public client."""

    def __init__(self, discovery: OAuthDiscovery, client_id: str, redirect_uri: str) -> None:
        redirect = urlsplit(redirect_uri)
        if redirect.scheme != "https":
            try:
                loopback = redirect.scheme == "http" and ipaddress.ip_address(redirect.hostname or "").is_loopback
            except ValueError:
                loopback = False
            if (not loopback or redirect.username is not None or redirect.query or redirect.fragment):
                raise OAuthError("Use a registered HTTPS or HTTP loopback callback without query or fragment.")
        else:
            _https_url(redirect_uri)
        if not client_id:
            raise OAuthError("The client must have an issuer-specific client ID.")
        self.discovery = discovery
        self.client_id = client_id
        self.redirect_uri = redirect_uri
        self._state = secrets.token_urlsafe(32)
        self._verifier = secrets.token_urlsafe(48)
        self._used = False

    def authorization_url(self) -> str:
        challenge = base64.urlsafe_b64encode(hashlib.sha256(self._verifier.encode("ascii")).digest())
        query = {
            "response_type": "code", "client_id": self.client_id, "redirect_uri": self.redirect_uri,
            "state": self._state, "code_challenge_method": "S256",
            "code_challenge": challenge.rstrip(b"=").decode("ascii"), "resource": self.discovery.resource,
        }
        if self.discovery.scopes:
            query["scope"] = " ".join(self.discovery.scopes)
        return f"{self.discovery.authorization_endpoint}?{urlencode(query)}"

    async def complete(self, callback_url: str, exchange: HTTPExchange) -> OAuthToken:
        callback = urlsplit(callback_url)
        if self._used or callback.fragment or urlunsplit(callback._replace(query="")) != self.redirect_uri:
            raise OAuthError("Invalid or reused authorization callback.")
        try:
            entries = parse_qsl(callback.query, strict_parsing=True, max_num_fields=32)
        except ValueError as error:
            raise OAuthError("Invalid authorization callback parameters.") from error
        query = dict(entries)
        issuer = query.get("iss")
        if len(query) != len(entries) or not hmac.compare_digest(
            query.get("state", "").encode("utf-8"), self._state.encode("ascii"),
        ):
            raise OAuthError("Invalid authorization state.")
        if ((issuer is not None or self.discovery.issuer_parameter_required) and issuer != self.discovery.issuer):
            raise OAuthError("The authorization callback issuer does not match discovery.")
        code = query.get("code")
        if not code or "error" in query:
            raise OAuthError("The authorization server did not return a code.")
        self._used = True
        form = urlencode({
            "grant_type": "authorization_code", "code": code, "client_id": self.client_id,
            "redirect_uri": self.redirect_uri, "code_verifier": self._verifier, "resource": self.discovery.resource,
        }).encode("ascii")
        response = await _json_response(exchange, "POST", self.discovery.token_endpoint, form)
        token, kind = response.get("access_token"), response.get("token_type")
        if (not isinstance(token, str) or not 1 <= len(token) <= 16384 or not _BEARER.fullmatch(f"Bearer {token}")
                or not isinstance(kind, str) or kind.casefold() != "bearer"):
            raise OAuthError("The authorization server did not return a valid bearer token.")
        return OAuthToken(self.discovery.resource, self.discovery.issuer, token)
