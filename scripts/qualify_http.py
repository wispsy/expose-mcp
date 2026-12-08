"""Run selected official scenarios against a synthetic loopback server."""

import argparse
import asyncio
import base64
import json
import re
import socket
from contextlib import asynccontextmanager
from pathlib import Path

import uvicorn

from expose_mcp import (
    LEGACY, MODERN, InputRequest, InputRequired, Prompt, PromptMessage, Resource, ResourceContents, ResourceTemplate,
    Server, Tool, ToolResult,
)
from expose_mcp.http import HTTPApp, HTTPGrant

_RUNNER = "@modelcontextprotocol/conformance@0.2.0-alpha.12"
_SCENARIOS = {
    LEGACY: ("server-initialize", "ping", "tools-list", "tools-call-simple-text", "dns-rebinding-protection"),
    MODERN: (
        "tools-list", "tools-call-simple-text", "http-header-validation", "dns-rebinding-protection",
        "resources-list", "resources-read-text", "resources-read-binary", "resources-templates-read",
        "prompts-list", "sep-2164-resource-not-found",
    ),
}
_PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jfp8AAAAASUVORK5CYII="
)
_TEMPLATE = re.compile(r"test://template/([0-9]+)/data\Z")


def simple_text(_context, _arguments):
    return ToolResult([{"type": "text", "text": "This is a simple text response for testing."}])


def read_text(_context, uri):
    return [ResourceContents(uri, "This is the content of the static text resource.", "text/plain")]


def read_binary(_context, uri):
    return [ResourceContents(uri, _PNG, "image/png")]


def read_template(_context, uri):
    identifier = uri.split("/")[3]
    value = {"id": identifier, "templateTest": True, "data": f"Data for ID: {identifier}"}
    return [ResourceContents(uri, json.dumps(value), "application/json")]


def get_prompt(_context, _arguments):
    return [PromptMessage.text("user", "A static test prompt.")]


def require_sampling(context, _arguments):
    context.require_client_capability("sampling")
    return ToolResult.structured({"allowed": True})


def elicit_label(context, _arguments):
    if context.input_responses:
        return ToolResult.structured({"accepted": True})
    return InputRequired({"input": InputRequest("elicitation/create", {
        "mode": "form", "message": "Choose a label.",
        "requestedSchema": {"type": "object", "properties": {}},
    })})


async def log_fixture(context, _arguments):
    await context.log("info", {"fixture": True})
    return ToolResult.structured({"logged": True})


async def allow_fixture(_request):
    return HTTPGrant("synthetic-qualification-principal")


def fixture(origin: str, *, stream: bool) -> HTTPApp:
    tools = [Tool("test_simple_text", simple_text, {"type": "object"}, "Return the text fixture.")]
    if stream:
        tools.extend([
            Tool("test_missing_capability", require_sampling, {"type": "object"}, "Require sampling."),
            Tool("test_streaming_elicitation", elicit_label, {"type": "object"}, "Request a label."),
            Tool("test_logging_tool", log_fixture, {"type": "object"}, "Emit an opted-in log."),
        ])
    server = Server(
        "expose-mcp-qualification", version="0.1.0", tools=tools, stream_logging=stream,
        resources=[
            Resource("test://static-text", "Static text", read_text, "A static text resource."),
            Resource("test://static-binary", "Static binary", read_binary, "A small PNG image."),
        ],
        resource_templates=[
            ResourceTemplate(
                "test://template/{id}/data", "Data", lambda uri: _TEMPLATE.fullmatch(uri) is not None,
                read_template, "A resource template for numeric identifiers.",
            ),
        ],
        prompts=[Prompt("test_simple_prompt", get_prompt, description="A static user prompt.")],
    )
    return HTTPApp(server, authorize=allow_fixture, allowed_origins=[origin], stream_responses=stream)


@asynccontextmanager
async def endpoint(*, stream: bool):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(32)
        listener.setblocking(False)
        origin = f"http://127.0.0.1:{listener.getsockname()[1]}"
        config = uvicorn.Config(fixture(origin, stream=stream), log_level="error", proxy_headers=False)
        host = uvicorn.Server(config)
        serving = asyncio.create_task(host.serve(sockets=[listener]))
        try:
            async with asyncio.timeout(5):
                while not host.started:
                    if serving.done():
                        await serving
                        raise RuntimeError("The loopback fixture stopped during startup.")
                    await asyncio.sleep(0.01)
            yield f"{origin}/mcp"
        finally:
            host.should_exit = True
            await asyncio.wait_for(serving, timeout=5)


async def scenario(url: str, revision: str, name: str, output: Path) -> None:
    print(f"{revision} {name}", flush=True)
    process = await asyncio.create_subprocess_exec(
        "npx", "--yes", _RUNNER, "server", "--url", url, "--spec-version", revision,
        "--scenario", name, "--timeout", "10000",
        "--output-dir", str(output / revision / name),
    )
    if await process.wait() != 0:
        raise RuntimeError(f"Conformance scenario failed: {revision} {name}")


async def run(output: Path) -> None:
    async with endpoint(stream=False) as url:
        for revision, names in _SCENARIOS.items():
            for name in names:
                await scenario(url, revision, name, output)
    async with endpoint(stream=True) as url:
        await scenario(url, MODERN, "server-stateless", output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    asyncio.run(run(parser.parse_args().output))
