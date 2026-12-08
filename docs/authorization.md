# OAuth-protected HTTP

`expose_mcp.oauth.OAuthResourceApp` serves an HTTPS MCP endpoint and its OAuth
Protected Resource Metadata. It advertises issuer URLs and the required scopes
in discovery and Bearer challenges. Run it with an ASGI server configured for
TLS or a trusted TLS-terminating proxy. The application uses the ASGI scheme
and exact configured Host. It does not read forwarded headers itself.

Supply an async `verify_token` callback backed by signature verification with
a trusted issuer or authenticated token introspection. Return
`VerifiedAccessToken` claims only after authenticating the token. The resource
app checks expiration, issuer, resource audience and required scopes before
any MCP dispatch. Per-capability access to application data remains the
responsibility of the tool, prompt or resource handler. A verified principal
for request continuations incorporates the issuer, subject and granted scopes.
Tokens are accepted only in the Authorization header.

A public MCP client can use `expose_mcp.oauth_client.OAuthDiscovery.discover()`
with the configured resource, trusted issuer names, and an HTTP exchange with
redirects disabled. It can pass the HTTP error's `www_authenticate` field to
use the challenge's discovery location and scope. The client checks the exact
issuer from RFC 8414 or OpenID Connect discovery, and uses S256 PKCE.
`AuthorizationFlow` accepts a registered client ID or a separately hosted
Client ID Metadata Document URL. It builds the browser URL, validates the
callback URI, state and issuer, and sends the code only to the verified token
endpoint. The resulting `OAuthToken.connection()` sends the token only to
the configured MCP resource.

Metadata URLs stay within the configured resource or issuer origin in this
profile. The application hosts the browser callback and manages registration,
token storage, scope changes and reauthorization. Tests use synthetic OAuth
exchanges and a verifier fixture. Live identity-provider qualification,
automatic client registration and refresh are tracked separately.
