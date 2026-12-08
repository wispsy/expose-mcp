# Protocol scope and ecosystem boundaries

The Hidden Moves MCP adapter is distributed from the
[Hidden Moves repository](https://github.com/wispsy/hidden-moves/tree/main/packages/hidden-moves-mcp).
It uses Expose MCP for typed tool descriptors and results, async handlers,
stdio, and loopback Streamable HTTP. The adapter preserves explicit selection,
aliases, annotations, argument validation, structured and text results,
deadlines, authorization, and bounded requests. Its interoperability tests use
MCP Python SDK 2.3 to exercise legacy initialization and modern discovery.

| MCP revision | Lifecycle | Target transports |
| --- | --- | --- |
| [2025-11-25](https://modelcontextprotocol.io/specification/2025-11-25) | Initialize, initialized notification, connection-scoped request IDs | stdio and Streamable HTTP |
| [2026-07-28](https://modelcontextprotocol.io/specification/2026-07-28) | Per-request metadata and server discovery | stdio and Streamable HTTP |
| [Earlier revisions](https://github.com/modelcontextprotocol/modelcontextprotocol/tree/main/schema) | Revision-specific legacy negotiation | Evaluate against consumer and fixture evidence |

The stdio implementation qualifies legacy ping, discovery or initialization, tool
listing and invocation, errors, and structured results in both directions with
the reference Python SDK 2.3. The stream dispatcher supports concurrent calls,
deadlines, cancellation and progress emission when the client supplies a token.
The standalone Python client exposes selection of either revision and an
optional notification handler on the stdio connection.

Beyond this tested subset, the table lists implementation targets. Support requires an explicit version entry,
validation against the dated schema, and interoperability evidence for the
applicable capability and transport. Experimental extensions require opt-in
registration and their own evidence. Keep version-specific behavior at the
protocol boundary so new revisions can share application registrations.

| Existing component | Ownership and reuse |
| --- | --- |
| expose-api | HTTP application routing and policies. Its Python 3.14 runtime floor makes it an optional integration for a Python 3.11 protocol core. |
| expose-interface | Explicit registration of ordinary functions for a CLI. Its public design informs the MCP registration API. |
| expose-protocol | macOS URL schemes and local app launching. MCP framing and version handling have a separate lifecycle. |
| compose-application | Optional application composition. A composition profile can consume MCP without making it a core dependency. |
| enforce-type | Compiled annotation validation and serialization on Python 3.14. Assess an optional bridge before adding overlapping model support. |
| serve-asgi | Optional production ASGI host on Python 3.14. Keep the MCP app portable across compliant ASGI hosts. |
| serve-gateway | Peer/session routing and resumable messaging. Use only when a deployment calls for a separate gateway. |
| requ | Bounded buffered HTTP client. It fits JSON-response operations on Python 3.14. Streaming needs a separately qualified interface. |
| apiconn | REST and GraphQL operation layer over requ. Its abstractions belong to application clients. |
| sametime | Bounded synchronous thread concurrency. Connector lifecycle and cancellation use asyncio. |
| hidden-moves | Owns plugin loading, explicit selection, neutral schema generation, and catalog invocation. The adapter consumes these contracts. |
| hidden-moves-mcp | Maps selected catalog capabilities to MCP tools and supplies local host policy. |

Protocol envelopes, request correlation, lifecycle, capability methods, and
transport framing belong to Expose MCP. The application owns principals,
authorization, tool selection, and execution effects. MCP HTTP authorization
adds interoperable OAuth discovery and token requirements beyond a caller
authorization callback. Reference SDKs are development-only.

## Local Streamable HTTP profile

The ASGI transport qualifies reference SDK 2.3 clients in both editions using
stateless JSON POST responses. It requires an application authorization policy
on every request, validates loopback Host and the Origin allowlist, checks
modern version and routing headers, and caps request bytes and concurrent
dispatch. Client disconnect cancels the associated cooperative handler.

This profile validates standard method and name routing headers and recognizes
schema-defined `x-mcp-header` bindings for tools. The HTTP client qualifies
legacy session, modern stateless, JSON and SSE exchanges against the Python
reference server. The bundled ASGI server uses stateless JSON by default and
can stream request-scoped progress and logging over SSE. The optional OAuth
profile qualifies protected-resource and public-client flows with synthetic
exchanges. Live identity-provider qualification and resumable legacy sessions
remain separate work. Keep the transport behind a loopback
listener. Treat headers as untrusted input in application policies.

## Application capabilities

| Capability | 2025-11-25 | 2026-07-28 |
| --- | --- | --- |
| Tools list/call and structured results | Reference SDK stdio and POST | Reference SDK stdio and POST |
| Resource list/read and resource templates | Reference SDK stdio | Reference SDK stdio |
| Prompt list/get and argument completion | Reference SDK stdio | Reference SDK stdio |
| Paginated registrations | Reference SDK stdio | Reference SDK stdio |
| Progress | In-process framed exchange and reference SDK over SSE | In-process framed exchange and reference SDK over SSE |
| Resource updates and list-change notifications | Opt-in on framed stream connections | Opt-in filtered subscriptions over stdio and SSE |
| Structured logging notifications | Opt-in connection threshold | Opt-in request threshold on framed streams; feature deprecated |
| Roots, sampling and elicitation | Explicit stream callbacks for roots, basic sampling and form elicitation | HMAC-bound multi-round interaction over framed streams and authorized HTTP |
| OAuth and authorized remote hosting | Protected resource and public-client flow tested with synthetic exchanges | Same authorization profile |

On 2025-11-25 stdio and in-process connections, an application can opt into
roots, basic sampling, and form elicitation with `ClientInputHandlers`.
Handlers own eligibility, approval, and user-facing review. A server tool can
use `RequestContext.request_input()` while processing a legacy call, and the
client answers only while an application request is active. Roots are supplied
explicitly and do not grant filesystem access. The callback envelope validates
the declared capability and basic request and result shapes. Applications must
apply form validation before relying on submitted data.

Set `legacy_notifications=True` on a server to opt into legacy resource
subscriptions and list change notifications over stdio and local connections.
The host may replace registrations and publish explicit resource updates.
Each connection subscribes independently and its selections are released on
disconnect. Set `stream_logging=True` to opt into structured logs. A legacy
client selects a connection threshold, and a modern client opts in separately
on each request using MCP metadata. These hooks are scoped to framed streams.

In MCP 2026-07-28, a tool, prompt or resource can return `InputRequired`. The
client may supply application-approved inputs through `ClientInputHandlers`
and retry with an opaque state token. The server verifies a five-minute HMAC
token against the original method, arguments, and principal. HTTP deployments
must return an `HTTPGrant` with an authenticated principal to use continuations.
Use the same signing key across replicas that process retries. Keep secrets out
of the state payload. An application issuing a one-time authorization must
enforce single use itself.

Enable `modern_subscriptions=True` to accept 2026-07-28 `subscriptions/listen`
over stdio or an SSE-enabled HTTP app. The server acknowledges the supported
filter before sending updates and stamps each event with the originating
request ID. An explicit `authorize_subscription` policy is required in both
revisions before delivering resource updates. The application publishes
invalidations through its server instance. The in-process queue coalesces
repeated invalidations, and a finite subscription lifetime bounds authorizer
reuse and slow consumers. Call `close_subscriptions()` to finish active
modern streams gracefully.
