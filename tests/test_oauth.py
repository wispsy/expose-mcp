import asyncio
import json
import time
import unittest

from expose_mcp import MODERN, Server, Tool, ToolResult
from expose_mcp.oauth import OAuthResourceApp, VerifiedAccessToken
from expose_mcp.protocol import CLIENT_CAPABILITIES, PROTOCOL_VERSION

_RESOURCE = "https://mcp.example.test/mcp"
_ISSUER = "https://id.example.test"
_METADATA = "https://mcp.example.test/.well-known/oauth-protected-resource/mcp"
_REQUIRED = frozenset({"fixture:read"})


async def request(
    app, *, method="POST", path="/mcp", token=None, host="mcp.example.test",
    scheme="https", extra=(), root_path="",
):
    headers = [
        ("host", host), ("accept", "application/json, text/event-stream"),
        ("content-type", "application/json"), ("mcp-protocol-version", MODERN),
        ("mcp-method", "tools/call"), ("mcp-name", "fixture"), *extra,
    ]
    if token is not None:
        headers.append(("authorization", token))
    payload = {
        "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
            "name": "fixture", "_meta": {PROTOCOL_VERSION: MODERN, CLIENT_CAPABILITIES: {}},
        },
    }
    scope = {
        "type": "http", "path": path, "root_path": root_path, "method": method, "scheme": scheme,
        "headers": [(name.encode("ascii"), value.encode("ascii")) for name, value in headers],
    }
    events = asyncio.Queue()
    await events.put({"type": "http.request", "body": json.dumps(payload).encode("utf-8")})
    sent = []

    async def send(event):
        sent.append(event)

    async with asyncio.timeout(3):
        await app(scope, events.get, send)
    return sent[0]["status"], dict(sent[0]["headers"]), sent[1]["body"]


class ResourceAuthorizationTests(unittest.IsolatedAsyncioTestCase):
    async def test_discovery_challenge_and_dispatch_boundaries(self):
        dispatch = []

        def handler(context, _arguments):
            dispatch.append(context.principal)
            return ToolResult.structured({"ready": True})

        now = time.time()
        fixtures = {
            "valid": VerifiedAccessToken(_ISSUER, "person", frozenset({_RESOURCE}), _REQUIRED, now + 60),
            "wrong-issuer": VerifiedAccessToken("https://other.example.test", "person",
                                                frozenset({_RESOURCE}), _REQUIRED, now + 60),
            "wrong-audience": VerifiedAccessToken(_ISSUER, "person", frozenset({_ISSUER}), _REQUIRED, now + 60),
            "expired": VerifiedAccessToken(_ISSUER, "person", frozenset({_RESOURCE}), _REQUIRED, now - 60),
            "insufficient": VerifiedAccessToken(_ISSUER, "person", frozenset({_RESOURCE}), frozenset(), now + 60),
        }

        async def verify(token):
            if token == "exception":
                raise ValueError("private-verifier-detail")
            return fixtures.get(token)

        app = OAuthResourceApp(
            Server("protected", version="1", tools=[Tool("fixture", handler, {"type": "object"})]),
            resource=_RESOURCE, authorization_servers=[_ISSUER], verify_token=verify,
            required_scopes=_REQUIRED, stream_responses=False,
        )
        status, _, body = await request(app, method="GET", path="/.well-known/oauth-protected-resource/mcp")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {
            "resource": _RESOURCE, "authorization_servers": [_ISSUER],
            "bearer_methods_supported": ["header"], "scopes_supported": ["fixture:read"],
        })
        status, headers, _ = await request(app)
        self.assertEqual(status, 401)
        self.assertIn(f'resource_metadata="{_METADATA}"'.encode(), headers[b"www-authenticate"])
        self.assertIn(b'scope="fixture:read"', headers[b"www-authenticate"])
        for token in ("wrong-issuer", "wrong-audience", "expired", "exception", "unrecognized"):
            with self.subTest(token=token):
                status, headers, body = await request(app, token=f"Bearer {token}")
                self.assertEqual(status, 401)
                self.assertIn(b'error="invalid_token"', headers[b"www-authenticate"])
                self.assertNotIn(b"private-verifier-detail", body)
        self.assertEqual((await request(app, token="Bearer valid", scheme="http"))[0], 421)
        self.assertEqual((await request(app, token="Bearer valid", host="attacker.example.test"))[0], 421)
        self.assertEqual((await request(app, token="Bearer valid", extra=[("origin", "https://other.example.test")]))[0], 403)
        status, headers, _ = await request(app, token="Bearer insufficient")
        self.assertEqual(status, 403)
        self.assertIn(b'error="insufficient_scope"', headers[b"www-authenticate"])
        self.assertEqual(dispatch, [])
        status, _, body = await request(app, token="Bearer valid")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["result"]["structuredContent"], {"ready": True})
        self.assertEqual(len(dispatch), 1)
        self.assertTrue(dispatch[0])

    async def test_mounted_resource_accepts_its_canonical_path(self):
        resource = "https://mcp.example.test/service/mcp"

        async def verify(_token):
            return VerifiedAccessToken(_ISSUER, "person", frozenset({resource}), _REQUIRED, time.time() + 60)

        server = Server("mounted", version="1", tools=[Tool(
            "fixture", lambda _context, _arguments: ToolResult.structured({"ready": True}), {"type": "object"},
        )])
        app = OAuthResourceApp(
            server, resource=resource, authorization_servers=[_ISSUER], verify_token=verify,
            required_scopes=_REQUIRED, stream_responses=False,
        )
        status, _, body = await request(
            app, path="/service/mcp", root_path="/service", token="Bearer fixture-token",
        )
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["result"]["structuredContent"], {"ready": True})

    async def test_rejects_non_https_and_ambiguous_resource_urls(self):
        async def verify(_token):
            return None

        for resource in ("http://mcp.example.test", "https://user@mcp.example.test", "https://mcp.example.test/#fragment"):
            with self.subTest(resource=resource), self.assertRaises(ValueError):
                OAuthResourceApp(Server("test", version="1"), resource=resource,
                                 authorization_servers=[_ISSUER], verify_token=verify)


class ClientAuthorizationTests(unittest.IsolatedAsyncioTestCase):
    async def test_authorization_discovery_issuer_pkce_and_resource_binding(self):
        import base64
        import hashlib
        from contextlib import asynccontextmanager
        from urllib.parse import parse_qs, urlencode, urlsplit

        from expose_mcp.http_client import HTTPResponse
        from expose_mcp.oauth_client import AuthorizationFlow, OAuthDiscovery, OAuthError

        issuer = "https://id.example.test/tenant"
        metadata_path = "https://id.example.test/tenant/.well-known/openid-configuration"
        visits = []
        forms = []

        @asynccontextmanager
        async def exchange(method, url, *, headers, body):
            visits.append((method, url))
            status = 200
            if url == _METADATA:
                document = {"resource": _RESOURCE, "authorization_servers": [issuer],
                            "scopes_supported": ["basic"]}
            elif url == metadata_path:
                document = {
                    "issuer": issuer, "authorization_endpoint": "https://id.example.test/authorize",
                    "token_endpoint": "https://id.example.test/token",
                    "authorization_response_iss_parameter_supported": True,
                    "code_challenge_methods_supported": ["S256"],
                }
            elif url == "https://id.example.test/token":
                self.assertEqual(headers["content-type"], "application/x-www-form-urlencoded")
                forms.append(parse_qs(body.decode("ascii")))
                document = {"access_token": "fixture-access-token", "token_type": "Bearer"}
            else:
                status, document = 404, {}

            async def chunks():
                yield json.dumps(document).encode("ascii")

            yield HTTPResponse(status, {"content-type": "application/json"}, chunks())

        discovery = await OAuthDiscovery.discover(
            _RESOURCE, trusted_issuers=[issuer], exchange=exchange,
            www_authenticate=f'Basic realm="other", Bearer resource_metadata="{_METADATA}", scope="fixture:read"',
        )
        self.assertEqual(visits, [
            ("GET", _METADATA),
            ("GET", "https://id.example.test/.well-known/oauth-authorization-server/tenant"),
            ("GET", "https://id.example.test/.well-known/openid-configuration/tenant"),
            ("GET", metadata_path),
        ])
        self.assertEqual(discovery.scopes, ("fixture:read",))
        redirect = "http://127.0.0.1:8123/return"
        flow = AuthorizationFlow(discovery, "fixture-client", redirect)
        parameters = parse_qs(urlsplit(flow.authorization_url()).query)
        self.assertEqual(parameters["resource"], [_RESOURCE])
        self.assertEqual(parameters["code_challenge_method"], ["S256"])
        base = {"state": parameters["state"][0], "code": "fixture-code"}
        for callback in ({**base, "iss": "https://untrusted.example.test"}, base):
            with self.assertRaises(OAuthError):
                await flow.complete(f"{redirect}?{urlencode(callback)}", exchange)
        self.assertEqual(forms, [])
        callback = f"{redirect}?{urlencode({**base, 'iss': issuer})}"
        token = await flow.complete(callback, exchange)
        verifier = forms[0]["code_verifier"][0].encode("ascii")
        challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier).digest()).rstrip(b"=").decode("ascii")
        self.assertEqual(parameters["code_challenge"], [challenge])
        self.assertEqual(forms[0]["resource"], [_RESOURCE])
        self.assertEqual(token.connection(exchange).url, _RESOURCE)
        self.assertNotIn("fixture-access-token", repr(token))
        with self.assertRaises(OAuthError):
            await flow.complete(callback, exchange)

    async def test_oauth_metadata_cannot_route_to_an_untrusted_origin(self):
        from contextlib import asynccontextmanager
        from expose_mcp.oauth_client import OAuthDiscovery, OAuthError

        @asynccontextmanager
        async def exchange(*_args, **_kwargs):
            self.fail("Untrusted discovery location was contacted.")
            yield

        with self.assertRaises(OAuthError):
            await OAuthDiscovery.discover(
                _RESOURCE, trusted_issuers=[_ISSUER], exchange=exchange,
                www_authenticate='Bearer resource_metadata="https://outsider.example.test/metadata"',
            )
