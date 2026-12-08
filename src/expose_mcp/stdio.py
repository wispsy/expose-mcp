"""Newline-delimited UTF-8 MCP messages over subprocess standard I/O."""

from __future__ import annotations

import asyncio
import sys
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from typing import BinaryIO

from .peer import NotificationHandler, Peer, RequestHandler

DEFAULT_MAX_FRAME = 1024 * 1024


class FrameError(ConnectionError):
    """A frame exceeded the transport's size or delimiter requirements."""


def _frame(line: bytes, limit: int) -> bytes | None:
    if not line:
        return None
    if len(line) > limit + 1 or not line.endswith(b"\n"):
        raise FrameError("Invalid stdio frame size or missing delimiter.")
    return line[:-1]


class StreamChannel:
    """Adapt asyncio byte streams using one JSON message per line."""

    def __init__(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, max_frame: int,
    ) -> None:
        self.reader = reader
        self.writer = writer
        self.max_frame = max_frame

    async def receive(self) -> bytes | None:
        try:
            line = await self.reader.readline()
        except ValueError as error:
            raise FrameError("Stdio frame exceeded its size limit.") from error
        return _frame(line, self.max_frame)

    async def send(self, frame: bytes) -> None:
        if len(frame) > self.max_frame:
            raise FrameError("Stdio output exceeded its size limit.")
        self.writer.write(frame + b"\n")
        await self.writer.drain()


class StandardChannel:
    """Adapt binary stdin/stdout, including subprocess pipes on Windows."""

    def __init__(self, reader: BinaryIO, writer: BinaryIO, max_frame: int) -> None:
        self.reader = reader
        self.writer = writer
        self.max_frame = max_frame

    async def receive(self) -> bytes | None:
        line = await asyncio.to_thread(self.reader.readline, self.max_frame + 2)
        return _frame(line, self.max_frame)

    def _write(self, frame: bytes) -> None:
        self.writer.write(frame + b"\n")
        self.writer.flush()

    async def send(self, frame: bytes) -> None:
        if len(frame) > self.max_frame:
            raise FrameError("Stdio output exceeded its size limit.")
        await asyncio.to_thread(self._write, frame)


@asynccontextmanager
async def connect_stdio(
    command: Sequence[str],
    *,
    env: Mapping[str, str] | None = None,
    on_request: RequestHandler | None = None,
    on_notification: NotificationHandler | None = None,
    max_frame: int = DEFAULT_MAX_FRAME,
) -> AsyncIterator[Peer]:
    """Launch a subprocess without a shell and exchange MCP frames."""
    if not command or max_frame < 1:
        raise ValueError("A command and positive frame limit are required.")
    process = await asyncio.create_subprocess_exec(
        *command, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
        env=env, limit=max_frame + 1,
    )
    assert process.stdin is not None and process.stdout is not None
    peer = Peer(
        StreamChannel(process.stdout, process.stdin, max_frame),
        on_request=on_request, on_notification=on_notification,
    )
    runner = asyncio.create_task(peer.run())
    try:
        yield peer
    finally:
        process.stdin.close()
        try:
            async with asyncio.timeout(2):
                await process.wait()
        except TimeoutError:
            with suppress(ProcessLookupError):
                process.terminate()
            try:
                async with asyncio.timeout(2):
                    await process.wait()
            except TimeoutError:
                with suppress(ProcessLookupError):
                    process.kill()
                await process.wait()
        finally:
            runner.cancel()
            with suppress(asyncio.CancelledError):
                await runner


async def run_stdio(
    on_request: RequestHandler,
    *,
    on_notification: NotificationHandler | None = None,
    max_frame: int = DEFAULT_MAX_FRAME,
) -> None:
    """Serve a single MCP connection on system stdin and stdout."""
    await Peer(
        system_channel(max_frame), on_request=on_request, on_notification=on_notification,
    ).run()


def system_channel(max_frame: int = DEFAULT_MAX_FRAME) -> StandardChannel:
    if max_frame < 1:
        raise ValueError("A positive frame limit is required.")
    return StandardChannel(sys.stdin.buffer, sys.stdout.buffer, max_frame)
