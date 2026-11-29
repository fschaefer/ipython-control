"""Local stdio MCP server for persistent, separate IPython kernels."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import stat
import sys
from collections.abc import Awaitable, Callable, Sequence
from typing import Literal

from mcp.server.fastmcp import FastMCP
from mcp.server.stdio import stdio_server
from mcp.types import CallToolResult, ImageContent, TextContent

from . import __version__
from .kernel_runtime import clean
from .kernel_service import Job, Rejected, Service, bounded

mcp = FastMCP('ipython-control', instructions=(
    'Local trusted-code execution, not a sandbox. Use kernel_session and remember its kernel_epoch. '
    'Submit cells with a unique request_id; poll kernel_result rather than resubmitting. '
    'A wait timeout does not stop an execution. Use kernel_interrupt explicitly. '
    'A failed or interrupted cell may have changed state. Restart only when state loss is intended.'
), log_level='WARNING')
service: Service


def result(data: dict, displays: Sequence[dict] = ()) -> CallToolResult:
    if displays:
        data = {**data, 'displays': [{k: v for k, v in d.items() if k != 'images'} for d in displays]}
    content: list[TextContent | ImageContent] = [TextContent(type='text', text=json.dumps(data, ensure_ascii=False))]
    for display in displays:
        content.extend(ImageContent(type='image', data=encoded, mimeType=mime)
                       for mime, encoded in display['images'].items())
    return CallToolResult(content=content, structuredContent=data,
                          isError=data.get('status') in {'rejected', 'error', 'interrupted', 'timeout', 'kernel_lost'})


async def protect(operation: Callable[[], Awaitable]) -> CallToolResult:
    try:
        payload = await operation()
        return result(*payload) if isinstance(payload, tuple) else result(payload)
    except Rejected as exc:
        return result({'status': 'rejected',
                       'error': {'code': exc.kind, 'ename': type(exc).__name__, 'evalue': str(exc), 'traceback': []},
                       **exc.details})
    except (OSError, ValueError) as exc:
        return result({'status': 'rejected', 'error': {
            'code': 'operation_failed', 'ename': type(exc).__name__, 'evalue': clean(exc, 1000), 'traceback': []}})


async def wait_for_job(job: Job, seconds: float) -> None:
    if seconds:
        # asyncio.wait does not cancel the job when time elapses or this tool
        # call is cancelled. Only the job-specific interrupt changes execution.
        await asyncio.wait({asyncio.wrap_future(job.future)}, timeout=seconds)


@mcp.tool()
async def kernel_session(action: Literal['create', 'list', 'status', 'restart', 'close'],
                         session_id: str | None = None, cwd: str | None = None,
                         kernelspec: str | None = None) -> CallToolResult:
    """Manage process-scoped kernels. Create returns a session ID and verified runtime; restart discards Python state."""
    return await protect(lambda: asyncio.to_thread(service.session, action, session_id, cwd, kernelspec))


@mcp.tool()
async def kernel_execute(code: str, session_id: str | None = None, expected_kernel_epoch: str | None = None,
                         request_id: str | None = None, wait_seconds: float = 0,
                         execution_timeout_seconds: float = 300) -> CallToolResult:
    """Submit one Python or IPython cell. Use a unique request_id for retries and expected_kernel_epoch for dependent work. Poll kernel_result if still running."""
    async def run():
        bounded(wait_seconds, 0, 30, 'wait_seconds')
        j = service.submit(code, session_id, expected_kernel_epoch, request_id, execution_timeout_seconds)
        await wait_for_job(j, wait_seconds)
        return service.describe(j)
    return await protect(run)


@mcp.tool()
async def kernel_result(execution_id: str, stream: Literal['stdout', 'stderr'] | None = None,
                        cursor: int = 0, limit: int = 4096, wait_seconds: float = 0) -> CallToolResult:
    """Read job status or final output. For longer stdout/stderr, read the selected stream with next_cursor until null. Cursor and limit count characters."""
    async def run():
        bounded(wait_seconds, 0, 30, 'wait_seconds')
        j = service.lookup(execution_id)
        await wait_for_job(j, wait_seconds)
        return service.describe(j, stream, cursor, limit)
    return await protect(run)


@mcp.tool()
async def kernel_interrupt(execution_id: str) -> CallToolResult:
    """Request an interrupt for this execution only. Poll kernel_result for outcome; state changes are not rolled back."""
    async def run():
        return service.interrupt(execution_id)
    return await protect(run)


@mcp.tool()
async def kernel_inspect(session_id: str, include_namespace: bool = False, limit: int = 20) -> CallToolResult:
    """Read execution history. Request namespace names and types only when idle."""
    return await protect(lambda: asyncio.to_thread(service.inspect, session_id, include_namespace, limit))


async def serve() -> None:
    # FastMCP does not expose the product version or stdin override through its
    # public wrapper. The SDK dependency and wire tests cover this seam.
    server = mcp._mcp_server
    server.version = __version__
    loop = asyncio.get_running_loop()
    transport = None
    lines = None
    try:
        if sys.platform != 'win32' and stat.S_ISFIFO(os.fstat(sys.stdin.fileno()).st_mode):
            reader = asyncio.StreamReader(limit=1024 * 1024)
            transport, _ = await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin.buffer)
            lines = (line.decode('utf-8', 'replace') async for line in reader)
            # SIGTERM acts like EOF even if the client keeps its write end open.
            loop.add_signal_handler(signal.SIGTERM, transport.close)
        async with stdio_server(stdin=lines) as (read, write):
            await server.run(read, write, server.create_initialization_options())
    finally:
        if transport is not None:
            transport.close()
        service.close()


def main() -> None:
    global service
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--version', action='version', version=f'%(prog)s {__version__}')
    parser.parse_args()
    try:
        service = Service()
    except ValueError as exc:
        parser.exit(2, f'ipython-control: invalid configuration: {exc}\n')
    try:
        asyncio.run(serve())
    except KeyboardInterrupt:
        pass
