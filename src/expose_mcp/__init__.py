"""Typed Python applications exposed through the Model Context Protocol."""

from .client import Client
from .content import Completion, Prompt, PromptArgument, PromptMessage, Resource, ResourceContents, ResourceTemplate
from .continuation import InputRequest, InputRequired
from .http_client import HTTPConnection, HTTPStatusError, buffered_http_exchange
from .interaction import ClientInputHandlers
from .local import connect_local
from .rpc import RPCError
from .server import LEGACY, MODERN, RequestContext, Server, serve_stdio
from .stdio import connect_stdio
from .tools import Tool, ToolResult, function_tool

__all__ = [
    "Client", "ClientInputHandlers", "Completion", "HTTPConnection", "HTTPStatusError", "InputRequest", "InputRequired", "LEGACY", "MODERN", "Prompt", "PromptArgument", "PromptMessage",
    "RPCError", "RequestContext", "Resource", "ResourceContents", "ResourceTemplate", "Server", "Tool",
    "ToolResult", "buffered_http_exchange", "connect_local", "connect_stdio", "function_tool", "serve_stdio",
]
