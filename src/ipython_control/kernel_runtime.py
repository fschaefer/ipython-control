"""Jupyter transport: one owning thread per kernel, no MCP dependencies."""
from __future__ import annotations

import ast
import base64
import binascii
import os
import queue
import re
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path
from threading import Event
from typing import Any

from jupyter_client import KernelManager

STREAM_BYTES = 256 * 1024  # UTF-8 retention per stream and execution
DISPLAY_CHARS = 1024 * 1024  # total encoded payload per execution
ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
CWD = "__import__('os').getcwd()"
RUNTIME = "(__import__('sys').executable, __import__('platform').python_version())"
# Only public variable names and type names; no user object formatting.
NAMESPACE = "[(k[:200], type.__getattribute__(type(v), '__name__')[:120]) for k, v in __import__('itertools').islice(((k, v) for k, v in get_ipython().user_ns.items() if not k.startswith('_') and k not in ('In', 'Out', 'get_ipython', 'exit', 'quit', 'open')), 101)]"


def clean(value: Any, limit: int) -> str:
    return ANSI.sub('', str(value)[:limit])


@dataclass
class Capture:
    stdout: str = ''
    stderr: str = ''
    truncated: set[str] = field(default_factory=set)
    size: dict[str, int] = field(default_factory=lambda: {'stdout': 0, 'stderr': 0})
    result: str | None = None
    displays: list[dict] = field(default_factory=list)
    display_size: int = 0
    error: dict | None = None
    execution_count: int | None = None
    reply: dict = field(default_factory=dict)

    def add_stream(self, name: str, text: str) -> None:
        remaining = STREAM_BYTES - self.size[name]
        data = clean(text, STREAM_BYTES + 1).encode('utf-8', 'replace')
        if len(data) > remaining or len(text) > STREAM_BYTES + 1:
            self.truncated.add(name)
        chunk = data[:remaining].decode('utf-8', 'ignore')
        setattr(self, name, getattr(self, name) + chunk)
        self.size[name] += len(chunk.encode())

    def add_display(self, data: dict, result: bool) -> None:
        images = {}
        text = None
        for mime in ('text/markdown', 'text/plain', 'text/html'):
            value = data.get(mime)
            if isinstance(value, str) and value and not (result and mime == 'text/plain'):
                text = clean(value, 8192)
                if len(value) > 8192:
                    self.truncated.add('displays')
                break
        if len(self.displays) >= 16:
            if text or any(str(mime).startswith('image/') for mime in data):
                self.truncated.add('displays')
            return
        if text:
            self.display_size += len(text)
        for mime in ('image/png', 'image/jpeg', 'image/gif', 'image/webp'):
            value = data.get(mime)
            if isinstance(value, str):
                if len(value) > DISPLAY_CHARS - self.display_size:
                    self.truncated.add('displays')
                    continue
                try:
                    base64.b64decode(value, validate=True)
                except (ValueError, binascii.Error):
                    continue
                self.display_size += len(value)
                images[mime] = value
        if text or images:
            self.displays.append({'text': text, 'images': images, 'mime_types': list(data)[:16]})

    def set_error(self, content: dict) -> None:
        self.error = {'ename': clean(content.get('ename', 'Error'), 200),
                      'evalue': clean(content.get('evalue', ''), 4000),
                      'traceback': [clean(line, 1000) for line in content.get('traceback', [])[:12]]}

    def expression(self, key: str) -> Any:
        data = self.reply.get('user_expressions', {}).get(key, {})
        text = data.get('data', {}).get('text/plain')
        if data.get('status') == 'ok' and isinstance(text, str) and len(text) <= 65536:
            # ipykernel pretty-prints containers over several lines. Literal parsing
            # handles them without executing anything returned by the kernel.
            try:
                return ast.literal_eval(text)
            except (ValueError, SyntaxError, RecursionError):
                pass
        return None


class CellStopped(Exception):
    def __init__(self, reason: str, recovered: bool) -> None:
        self.reason, self.recovered = reason, recovered
        super().__init__(reason)


class Kernel:
    def __init__(self, spec: str, cwd: Path, inherit: set[str]) -> None:
        self.manager = KernelManager(kernel_name=spec)
        self.client = None
        safe_names = {'PATH', 'HOME', 'USER', 'LOGNAME', 'SHELL', 'TMPDIR', 'TMP', 'TEMP',
                      'LANG', 'LC_ALL', 'LC_CTYPE', 'SYSTEMROOT', 'WINDIR', 'USERPROFILE'}
        env = {k: v for k, v in os.environ.items() if k in safe_names | inherit}
        # Default PATH also permits shell magics when the launcher supplied no PATH.
        env.setdefault('PATH', os.defpath)
        env['NO_COLOR'] = '1'
        try:
            self.manager.start_kernel(cwd=str(cwd), env=env, stdout=subprocess.DEVNULL,
                                      stderr=subprocess.DEVNULL)
            self.client = self.manager.client()
            self.client.start_channels()
            self.client.wait_for_ready(timeout=20)
            capture = Capture()
            self.run("get_ipython().colors = 'NoColor'", 5, Event(), capture,
                     {'runtime': RUNTIME, 'cwd': CWD}, internal=True)
            runtime = capture.expression('runtime')
            if not isinstance(runtime, tuple) or len(runtime) != 2 or capture.error:
                raise RuntimeError('Could not verify kernel interpreter')
            self.runtime = {'kernelspec': spec, 'executable': runtime[0], 'python_version': runtime[1]}
            self.cwd = capture.expression('cwd')
        except BaseException:
            self.close()
            raise

    def alive(self) -> bool:
        return self.manager.is_alive()

    def close(self) -> None:
        try:
            if self.client:
                self.client.stop_channels()
        finally:
            # No automatic restart: session state loss is visible to the caller.
            if self.manager.has_kernel:
                self.manager.shutdown_kernel(now=True)

    def run(self, code: str, timeout: float, cancel: Event, capture: Capture,
            expressions: dict[str, str] | None = None, *, internal: bool = False) -> None:
        if cancel.is_set():
            raise CellStopped('interrupted', True)
        if not self.alive():
            raise RuntimeError('Kernel exited before cell dispatch')
        msg_id = self.client.execute(code, allow_stdin=False, store_history=not internal,
                                     stop_on_error=True, user_expressions=expressions or {'cwd': CWD})
        deadline = time.monotonic() + timeout
        recovery_deadline = None
        stop_reason = None
        idle = busy = signalled = False
        next_health_check = time.monotonic()

        def belongs(msg: dict) -> bool:
            return msg.get('parent_header', {}).get('msg_id') == msg_id

        while not (idle and capture.reply):
            now = time.monotonic()
            if stop_reason is None and (cancel.is_set() or now >= deadline):
                stop_reason = 'interrupted' if cancel.is_set() else 'timeout'
                recovery_deadline = now + 5
            if recovery_deadline is not None and now >= recovery_deadline:
                raise CellStopped(stop_reason, False)
            if now >= next_health_check:
                if not self.alive():
                    if stop_reason:
                        raise CellStopped(stop_reason, False)
                    raise RuntimeError('Kernel exited during execution')
                next_health_check = now + 0.25
            if stop_reason and busy and not idle and not signalled:
                # Wait for a matching busy message so the signal cannot hit an
                # unrelated cell or be lost before the kernel accepts this one.
                self.manager.interrupt_kernel()
                signalled = True
            for _ in range(8):
                try:
                    reply = self.client.get_shell_msg(timeout=0)
                except queue.Empty:
                    break
                if belongs(reply):
                    capture.reply = reply['content']
                    break
            if idle and capture.reply:
                break
            try:
                msg = self.client.get_iopub_msg(timeout=0.05)
            except queue.Empty:
                continue
            if not belongs(msg):
                continue
            content, kind = msg['content'], msg['msg_type']
            if kind == 'status':
                busy |= content.get('execution_state') == 'busy'
                idle |= content.get('execution_state') == 'idle'
            elif kind == 'stream':
                name = 'stderr' if content.get('name') == 'stderr' else 'stdout'
                capture.add_stream(name, content['text'])
            elif kind in {'execute_result', 'display_data', 'update_display_data'}:
                data = content.get('data', {})
                if kind == 'execute_result':
                    capture.result = clean(data.get('text/plain', ''), 8192) or None
                    if len(data.get('text/plain', '')) > 8192:
                        capture.truncated.add('result')
                capture.add_display(data, kind == 'execute_result')
            elif kind == 'error':
                capture.set_error(content)
        capture.execution_count = capture.reply.get('execution_count')
        if capture.reply.get('status') != 'ok' and capture.error is None:
            capture.set_error(capture.reply)
        if stop_reason:
            raise CellStopped(stop_reason, True)
