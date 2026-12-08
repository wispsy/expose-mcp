import asyncio

from expose_mcp.stdio import run_stdio


async def echo(message):
    return message.params or {}


if __name__ == "__main__":
    asyncio.run(run_stdio(echo))
