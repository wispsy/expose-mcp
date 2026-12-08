import asyncio

from expose_mcp import (
    Completion, Prompt, PromptArgument, PromptMessage,
    Resource, ResourceContents, ResourceTemplate, Server, serve_stdio,
)


async def read(_context, uri):
    return [ResourceContents(uri, "hello", "text/plain")]


def greeting(_context, arguments):
    return [PromptMessage.text("user", f"Hello {arguments['name']}")]


def suggest(_context, name, value, _arguments):
    values = [item for item in ("Ada", "Ari", "Lin") if item.startswith(value)] if name == "name" else []
    return Completion(values)


def content_server():
    return Server(
        "content", version="1", page_size=1,
        resources=[
            Resource("memory://second", "Second", read),
            Resource("memory://first", "First", read),
        ],
        resource_templates=[
            ResourceTemplate(
                "notes://name/{name}", "Note",
                lambda uri: uri in {"notes://name/Ada", "notes://name/Lin"},
                read, complete=suggest,
            ),
        ],
        prompts=[
            Prompt("greeting", greeting, (PromptArgument("name", required=True),), complete=suggest),
        ],
    )


if __name__ == "__main__":
    asyncio.run(serve_stdio(content_server()))
