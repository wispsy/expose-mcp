"""Typed Python applications exposed through the Model Context Protocol."""

from .client import Client
from .content import Completion, Prompt, PromptArgument, PromptMessage, Resource, ResourceContents, ResourceTemplate
from .interaction import ClientInputHandlers
from .local import connect_local
from .rpc import RPCError
from .server import LEGACY, MODERN, RequestContext, Server, serve_stdio
from .stdio import connect_stdio
from .tools import Tool, ToolResult, function_tool

__all__ = [
    "Client", "ClientInputHandlers", "Completion", "LEGACY", "MODERN", "Prompt", "PromptArgument", "PromptMessage",
    "RPCError", "RequestContext", "Resource", "ResourceContents", "ResourceTemplate", "Server", "Tool",
    "ToolResult", "connect_local", "connect_stdio", "function_tool", "serve_stdio",
]
