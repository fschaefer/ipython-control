#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["mcp>=1,<2"]
# ///
"""Small end-to-end check using the official MCP client."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


async def main() -> None:
    root = Path(__file__).resolve().parents[1]
    server = StdioServerParameters(
        command=os.getenv("IPYTHON_CONTROL_TEST_SERVER", str(root / "scripts" / "ipython_mcp.py")),
        env={**os.environ, "IPYTHON_CONTROL_IDLE_SECONDS": "1"},
    )
    async with stdio_client(server) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            tools = await session.list_tools()
            assert {tool.name for tool in tools.tools} == {
                "kernel_session", "kernel_execute", "kernel_result",
                "kernel_interrupt", "kernel_inspect",
            }

            created = await session.call_tool("kernel_session", {"action": "create", "cwd": str(root)})
            assert not created.isError
            sid = created.structuredContent["session_id"]
            epoch = created.structuredContent["kernel_epoch"]

            def run(code: str, **extra):
                return session.call_tool(
                    "kernel_execute",
                    {"session_id": sid, "expected_kernel_epoch": epoch, "code": code, "wait_seconds": 10, **extra},
                )

            first = await run("value = 40")
            assert not first.isError
            second = await run("value + 2")
            assert not second.isError and second.structuredContent["result"] == "42"

            error = await run("1 / 0")
            assert error.isError and error.structuredContent["error"]["ename"] == "ZeroDivisionError"
            retained = await run("value")
            assert retained.structuredContent["result"] == "40"

            shell = await run("%%bash\nprintf 'shell-ok'")
            assert shell.structuredContent["stdout"] == "shell-ok"

            rich = await run(
                "import base64\n"
                "from IPython.display import Image, Markdown, display\n"
                "display(Markdown('**rich-ok**'))\n"
                "pixel = base64.b64decode('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGNgYGD4DwABBAEAHnOcQAAAAABJRU5ErkJggg==')\n"
                "display(Image(data=pixel, format='png'))"
            )
            assert any(block.type == "image" for block in rich.content)
            assert any(d.get("text") == "**rich-ok**" for d in rich.structuredContent["displays"])

            timed_out = await run("import time\ntime.sleep(5)", execution_timeout_seconds=1)
            assert timed_out.isError and timed_out.structuredContent["status"] == "timeout"
            after_timeout = await run("value")
            assert after_timeout.structuredContent["result"] == "40"

            await asyncio.sleep(1.5)
            expired = await run("value")
            assert expired.isError and expired.structuredContent["error"]["code"] == "kernel_unavailable"
            status = await session.call_tool("kernel_session", {"action": "status", "session_id": sid})
            assert status.structuredContent["state"] == "expired"

            restarted = await session.call_tool("kernel_session", {"action": "restart", "session_id": sid})
            assert not restarted.isError and restarted.structuredContent["kernel_epoch"] != epoch
            closed = await session.call_tool("kernel_session", {"action": "close", "session_id": sid})
            assert not closed.isError and closed.structuredContent["state"] == "closed"
    print("MCP handshake, persistence, rich output, timeout recovery, idle expiry, and restart: ok")


if __name__ == "__main__":
    asyncio.run(main())
