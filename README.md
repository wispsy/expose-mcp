<table>
  <tr>
    <td valign="middle">
      <img src="https://raw.githubusercontent.com/wispsy/expose-mcp/main/docs/assets/expose-mcp-avatar.png" width="75" alt="expose-mcp mark" />
    </td>
    <td valign="middle">
      <h1>expose-mcp</h1>
      <a href="https://github.com/wispsy/expose-mcp/actions/workflows/tests.yml"><img src="https://img.shields.io/badge/CI%20%F0%9F%8D%91-private-blue" alt="CI 🍑 | private" /></a>
      <a href="https://pypi.org/project/expose-mcp/"><img src="https://img.shields.io/pypi/v/expose-mcp" alt="pypi | version" /></a>
      <a href="#quickstart"><img src="https://img.shields.io/badge/python-3.11%2B-blue" alt="python | 3.11+" /></a>
    </td>
  </tr>
</table>

Expose typed Python functions as tools over the Model Context Protocol. Python
3.11 or later. The core has no runtime dependencies.

## Quickstart

```sh
python -m pip install expose-mcp
```

Or in a compatible [Evok](https://github.com/wispsy/evok) project:

```sh
ev add expose-mcp
ev install
```

## Run a stdio server

Save as `hello.py`:

```python
import asyncio

from expose_mcp import Server, function_tool, serve_stdio


def greet(name: str) -> str:
    """Greet someone by name."""
    return f"Hello, {name}!"


server = Server("hello", version="1.0", tools=[function_tool(greet)])
asyncio.run(serve_stdio(server))
```

Set an MCP client's stdio command to the Python executable and pass the path to
`hello.py`. Reserve stdout for protocol frames and send diagnostics to stderr.

## Connect to a stdio server

```python
import asyncio
import sys

from expose_mcp import Client, connect_stdio


async def main() -> None:
    async with connect_stdio([sys.executable, "hello.py"]) as peer:
        client = Client(peer)
        await client.initialize()
        print(await client.list_tools())
        print(await client.call_tool("greet", {"name": "Ada"}))


asyncio.run(main())
```

Pass `revision=LEGACY` to `initialize()` for a 2025-11-25 connection. The
default uses discovery and per-request metadata (2026-07-28).

`function_tool()` validates annotated arguments and results for JSON scalars,
lists, and string-keyed dictionaries. An explicit `Tool` accepts schemas and
a handler taking `RequestContext` and a JSON arguments object. The explicit
handler owns validation and serialization, which lets existing typed catalogs
supply their own implementations. Synchronous code runs on the event loop.
Use async functions for I/O or arrange bounded thread offloading in the host.

See [protocol coverage](https://github.com/wispsy/expose-mcp/blob/main/docs/compatibility.md) for qualified behavior.

## Local Streamable HTTP

`expose_mcp.http.HTTPApp(server, authorize=policy)` creates an ASGI application
with a `/mcp` endpoint. Run it on loopback using an ASGI server such as
[serve-asgi](https://github.com/wispsy/serve-asgi). The async authorization policy
receives the method, path, peer address and headers, and must return exactly
`True` for each allowed request. Configure exact allowed browser origins when
needed. With the default empty allowlist, requests with an Origin are rejected.

The server returns JSON by default. Set `stream_responses=True` to use SSE for
request-scoped progress and opted-in logging. Both profiles use bounded, independent requests
for both revisions. This profile is for local hosts with application-owned
authorization. Modern subscriptions can opt into long-lived SSE streams. The local profile
keeps authorization application-owned.

For an application in the same event loop, `async with Client.local(server) as
client` opens a bounded in-process connection. It exercises the same request
and response handling as stdio and closes outstanding requests on exit.

## Publish resources and prompts

Pass `Resource`, `ResourceTemplate`, or `Prompt` registrations to `Server`.
A resource reader returns one or more `ResourceContents` with text or bytes.
A resource template advertises its URI template and supplies a predicate that
selects the concrete URIs its reader accepts. Applications authorize resource
access in their own readers. The transport does not open a resource URI.

```python
from expose_mcp import Prompt, PromptArgument, PromptMessage, Resource, ResourceContents, Server


def read_note(_context, uri):
    return [ResourceContents(uri, "A local note", "text/plain")]


def greet(_context, arguments):
    return [PromptMessage.text("user", f"Say hello to {arguments['name']}.")]


server = Server(
    "notes",
    version="1",
    resources=[Resource("notes://latest", "Latest note", read_note)],
    prompts=[Prompt("greet", greet, (PromptArgument("name", required=True),))],
    page_size=20,
)
```

A prompt or template can register a completion callback. Clients use
`nextCursor` to fetch additional pages and treat cursor values as opaque.

### Connect over HTTP

`HTTPConnection` accepts a caller-owned HTTP exchange with an asynchronous
response body. It accepts JSON and SSE responses and manages a legacy session
ID when the server supplies one. Use a streaming exchange to receive events
before the response ends. The optional Requ adapter uses buffered responses.

```python
from contextlib import aclosing

from expose_mcp import Client, HTTPConnection, buffered_http_exchange
from requ import AsyncClient


async def run(endpoint: str) -> None:
    async with AsyncClient(timeout=10, max_bytes=2_000_000) as http:
        connection = HTTPConnection(endpoint, buffered_http_exchange(http))
        async with aclosing(connection):
            client = Client(connection)
            await client.initialize()
            print(await client.list_tools())
```

Install Requ separately on Python 3.14 or later for this example. The exchange
must keep redirects disabled and apply the application's HTTP authorization
policy. List tools before invoking an HTTP tool that declares routing fields.

The [OAuth transport guide](https://github.com/wispsy/expose-mcp/blob/main/docs/authorization.md) describes the optional
HTTPS resource-server and public-client authorization profiles.
