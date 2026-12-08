import asyncio
import sys

from expose_mcp import Server, function_tool, serve_stdio


async def greet(name: str, count: int = 1) -> list[str]:
    return [f"Hello {name}"] * count


async def reference_server():
    from mcp.server import Server as ReferenceServer
    from mcp.server.stdio import stdio_server
    from mcp.types import CallToolResult, ListToolsResult, TextContent, Tool

    async def list_tools(_context, _params):
        return ListToolsResult(tools=[Tool(
            name="greet", input_schema={"type": "object", "properties": {"name": {"type": "string"}}},
        )])

    async def call_tool(_context, params):
        text = f"Hello {params.arguments['name']}"
        return CallToolResult(content=[TextContent(type="text", text=text)], structured_content={"result": [text]})

    server = ReferenceServer("reference", version="1", on_list_tools=list_tools, on_call_tool=call_tool)
    async with stdio_server() as (read, write):
        await server.run(read, write, server.create_initialization_options())


if __name__ == "__main__":
    if sys.argv[1:] == ["reference"]:
        asyncio.run(reference_server())
    else:
        asyncio.run(serve_stdio(Server("hello", version="1", tools=[function_tool(greet)])))
