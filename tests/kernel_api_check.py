#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["mcp>=1,<2"]
# ///
"""Exercise the generic API over a real stdio connection and real kernels."""
from __future__ import annotations

import asyncio
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

SERVER = Path(__file__).resolve().parents[1] / 'scripts' / 'ipython_mcp.py'


async def check(mcp: ClientSession, root: Path) -> None:
    async def call(tool, **args):
        reply = await mcp.call_tool(tool, args)
        assert reply.structuredContent is not None, (tool, reply.content)
        return reply.structuredContent

    async def session(action, **args):
        return await call('kernel_session', action=action, **args)

    async def execute(s, code, **args):
        return await call('kernel_execute', code=code, session_id=s['session_id'],
                          expected_kernel_epoch=s['kernel_epoch'], **{'wait_seconds': 5, **args})

    async def job(eid, **args):
        return await call('kernel_result', execution_id=eid, **args)

    lazy = await call('kernel_execute', code='6 * 7', wait_seconds=10)
    assert lazy['session_id'] == 'default' and lazy['result'] == '42', lazy
    assert (await session('close', session_id='default'))['state'] == 'closed'

    a, b = await asyncio.gather(session('create', cwd=str(root), kernelspec='python3'),
                                 session('create', cwd=str(root)))
    sid, bid = a['session_id'], b['session_id']
    assert sid != bid and a['kernel_epoch'] != b['kernel_epoch']
    assert a['state'] == 'idle' and a['runtime']['python_version'] and a['runtime']['executable']
    quota = await session('create', cwd=str(root))
    assert quota['error']['code'] == 'session_limit', quota
    smoke = await execute(a, 'counter = 1\ncounter')
    assert smoke['result'] == '1' and smoke['cwd'] == str(root), smoke
    isolated = await execute(b, "'counter' in globals()")
    assert isolated['result'] == 'False', isolated

    code = 'import time\ncounter += 1\ntime.sleep(1)\ncounter'
    first, duplicate = await asyncio.gather(*(execute(a, code, request_id='increment', wait_seconds=.01) for _ in range(2)))
    assert first['status'] in {'accepted', 'running'}, first
    eid = first['execution_id']
    assert duplicate['execution_id'] == eid
    conflict = await execute(a, 'counter = 99', request_id='increment')
    assert conflict['error']['code'] == 'request_conflict', conflict
    busy = await execute(a, 'counter = 99', wait_seconds=0, request_id='busy-retry')
    assert busy['error']['code'] == 'session_busy', busy
    assert (await execute(b, '21 * 2'))['result'] == '42'
    assert (await job(eid, wait_seconds=5))['result'] == '2'
    assert (await execute(a, code, request_id='increment'))['execution_id'] == eid
    assert (await execute(a, 'counter', request_id='busy-retry'))['result'] == '2'

    even = 'é' * 3000
    out = await execute(a, "print('é' * 3000, end='')")
    chunks, cursor = [], 0
    while cursor is not None:
        part = await job(out['execution_id'], stream='stdout', limit=1024, cursor=cursor)
        chunks.append(part['text'])
        cursor = part['next_cursor']
    assert ''.join(chunks) == even
    large = await execute(a, "print('é' * 150000, end='')")
    assert large['status'] == 'ok' and 'stdout' in large['truncated'], large['status']
    assert large['retained_chars']['stdout'] == 131072

    pixels = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGNgYGD4DwABBAEAHnOcQAAAAABJRU5ErkJggg=='
    rich = await mcp.call_tool('kernel_execute', {'session_id': sid, 'wait_seconds': 5, 'code':
        f"from IPython.display import Image\nimport base64\nImage(data=base64.b64decode('{pixels}'), format='png')"})
    assert not rich.isError and any(c.type == 'image' for c in rich.content), rich.structuredContent

    long = await execute(a, 'import time\ntime.sleep(15)', wait_seconds=.01)
    pending = asyncio.create_task(job(long['execution_id'], wait_seconds=10))
    await asyncio.sleep(.2)
    assert (await call('kernel_interrupt', execution_id=long['execution_id']))['interrupt_requested']
    interrupted = await asyncio.wait_for(pending, 8)
    assert interrupted['status'] == 'interrupted' and interrupted['state_loss_reason'] is None, interrupted
    assert (await execute(a, 'counter'))['result'] == '2'

    sub = root / 'sub'
    sub.mkdir()
    failed = await execute(a, "import os\nos.chdir('sub')\nraise ValueError('changed')")
    assert failed['cwd'] == str(sub) and failed['changes_may_be_partial'], failed
    info = await call('kernel_inspect', session_id=sid, include_namespace=True)
    assert {'name': 'counter', 'type': 'int'} in info['namespace'], info
    assert len(info['history']) > 2

    b2 = await session('restart', session_id=bid)
    assert b2['kernel_epoch'] != b['kernel_epoch']
    assert (await execute(b, '999'))['error']['code'] == 'epoch_mismatch'
    crashed = await execute(b2, 'import os; os._exit(9)')
    assert crashed['status'] == 'kernel_lost', crashed
    assert (await session('status', session_id=bid))['state'] == 'dead'
    assert (await execute(b2, '999'))['error']['code'] == 'kernel_unavailable'
    assert (await session('close', session_id=bid))['state'] == 'closed'
    assert (await session('close', session_id=sid))['state'] == 'closed'
    assert (await session('list'))['sessions'] == []


async def main():
    env = {**os.environ, 'IPYTHON_CONTROL_IDLE_SECONDS': '60',
           'IPYTHON_CONTROL_RETENTION_SECONDS': '60', 'IPYTHON_CONTROL_MAX_SESSIONS': '2',
           'IPYTHON_CONTROL_MAX_JOBS': '128'}
    with TemporaryDirectory(prefix='ipython-contract-') as directory:
        async with stdio_client(StdioServerParameters(command=os.getenv("IPYTHON_CONTROL_TEST_SERVER", str(SERVER)), env=env)) as (read, write):
            async with ClientSession(read, write) as mcp:
                await mcp.initialize()
                await asyncio.wait_for(check(mcp, Path(directory).resolve()), 75)
    print('Kernel API: isolation, epochs, jobs, replay, interrupt, output, inspection and crash recovery: ok')


if __name__ == '__main__':
    asyncio.run(main())
