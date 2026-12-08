import asyncio

from expose_mcp import Server, Tool, ToolResult, serve_stdio


async def roots(context, _arguments):
    return ToolResult.structured(await context.request_input("roots/list"))


if __name__ == "__main__":
    asyncio.run(serve_stdio(Server(
        "input", version="1", tools=[Tool("roots", roots, {"type": "object"})],
    )))
