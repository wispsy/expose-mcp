import asyncio

from expose_mcp import Resource, ResourceContents, Server, Tool, ToolResult, serve_stdio


def read(_context, uri):
    return [ResourceContents(uri, "text")]


async def update(_context, _arguments):
    await server.resource_updated("memory://test")
    return ToolResult.structured({})


async def close(_context, _arguments):
    server.close_subscriptions()
    return ToolResult.structured({})


server = Server(
    "subscriptions", version="1", modern_subscriptions=True,
    authorize_subscription=lambda _context, uri: uri == "memory://test",
    resources=[Resource("memory://test", "Test", read)],
    tools=[Tool("update", update, {"type": "object"}), Tool("close", close, {"type": "object"})],
)


if __name__ == "__main__":
    asyncio.run(serve_stdio(server))
