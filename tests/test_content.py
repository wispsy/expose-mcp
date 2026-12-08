import asyncio
import importlib.util
import os
import sys
import unittest
from pathlib import Path

from expose_mcp import LEGACY, MODERN, Client, RPCError
from expose_mcp.content import RESOURCE_NOT_FOUND
from expose_mcp.rpc import INVALID_PARAMS
from content_fixture import content_server

_FIXTURE = str(Path(__file__).with_name("content_fixture.py"))


class ContentTests(unittest.IsolatedAsyncioTestCase):
    async def test_discover_paginate_read_and_expand_registered_templates(self):
        for revision in (LEGACY, MODERN):
            with self.subTest(revision=revision):
                async with Client.local(content_server(), revision=revision) as client:
                    first = await client.list_resources()
                    self.assertEqual(first["resources"][0]["uri"], "memory://first")
                    second = await client.list_resources(cursor=first["nextCursor"])
                    self.assertEqual(second["resources"][0]["uri"], "memory://second")
                    self.assertNotIn("nextCursor", second)
                    with self.assertRaises(RPCError) as invalid:
                        await client.list_prompts(cursor=first["nextCursor"])
                    self.assertEqual(invalid.exception.code, INVALID_PARAMS)
                    templates = await client.list_resource_templates()
                    self.assertEqual(templates["resourceTemplates"][0]["uriTemplate"], "notes://name/{name}")
                    result = await client.read_resource("notes://name/Ada")
                    self.assertEqual(result["contents"][0]["text"], "hello")
                    if revision == MODERN:
                        self.assertEqual(result["cacheScope"], "private")
                    with self.assertRaises(RPCError) as unavailable:
                        await client.read_resource("notes://name/unselected")
                    self.assertEqual(unavailable.exception.code, RESOURCE_NOT_FOUND if revision == LEGACY else INVALID_PARAMS)

    async def test_prompt_validation_and_completion(self):
        async with Client.local(content_server()) as client:
            with self.assertRaises(RPCError):
                await client.get_prompt("greeting", {"name": 1})
            with self.assertRaises(RPCError):
                await client.get_prompt("greeting")
            prompt = await client.get_prompt("greeting", {"name": "Ada"})
            self.assertEqual(prompt["messages"][0], {
                "role": "user", "content": {"type": "text", "text": "Hello Ada"},
            })
            result = await client.complete({"type": "ref/prompt", "name": "greeting"}, "name", "A")
            self.assertEqual(result["completion"]["values"], ["Ada", "Ari"])
            with self.assertRaises(RPCError):
                await client.complete({"type": "ref/prompt", "name": "greeting"}, "unknown", "")

    @unittest.skipUnless(importlib.util.find_spec("mcp"), "Install reference MCP SDK")
    async def test_reference_clients_decode_resource_prompt_and_completion_wire_types(self):
        from mcp import Client as ReferenceClient, StdioServerParameters
        from mcp.types import PromptReference

        params = StdioServerParameters(command=sys.executable, args=[_FIXTURE], env={
            "PYTHONPATH": os.environ.get("PYTHONPATH", ""),
        })
        for mode in ("legacy", "auto"):
            with self.subTest(mode=mode):
                async with asyncio.timeout(10), ReferenceClient(params, mode=mode, read_timeout_seconds=3) as client:
                    first = await client.list_resources()
                    second = await client.list_resources(cursor=first.next_cursor)
                    self.assertEqual(second.resources[0].uri, "memory://second")
                    templates = await client.list_resource_templates()
                    self.assertEqual(templates.resource_templates[0].uri_template, "notes://name/{name}")
                    content = await client.read_resource("notes://name/Ada")
                    self.assertEqual(content.contents[0].text, "hello")
                    prompt = await client.get_prompt("greeting", {"name": "Ada"})
                    self.assertEqual(prompt.messages[0].content.text, "Hello Ada")
                    completion = await client.complete(PromptReference(name="greeting"), {"name": "name", "value": "A"})
                    self.assertEqual(completion.completion.values, ["Ada", "Ari"])
