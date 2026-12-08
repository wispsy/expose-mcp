import asyncio

from expose_mcp import serve_stdio
from test_continuation import server_for_input


if __name__ == "__main__":
    asyncio.run(serve_stdio(server_for_input()))
