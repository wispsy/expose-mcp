"""Typed Python applications exposed through the Model Context Protocol."""

from .client import Client
from .local import connect_local
from .rpc import RPCError
from .server import LEGACY, MODERN, RequestContext, Server, serve_stdio
from .stdio import connect_stdio
from .tools import Tool, ToolResult, function_tool

__all__ = [
    "Client", "LEGACY", "MODERN", "RPCError", "RequestContext", "Server", "Tool",
    "ToolResult", "connect_local", "connect_stdio", "function_tool", "serve_stdio",
]
