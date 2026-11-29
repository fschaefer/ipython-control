"""Raw JSON-RPC MCP acceptance check; no SDK or checkout needed by the server."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory


async def exercise(command, workspace, *, terminate=False, version=None, startup_failure=False):
    env = {**os.environ, 'IPYTHON_CONTROL_MAX_SESSIONS': '2'}
    server = await asyncio.create_subprocess_exec(
        *command, cwd=workspace, env=env, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)
    seq, pids = 0, []

    async def request(method, params=None, *, notification=False, no_wait=False):
        nonlocal seq
        seq += 1
        msg = {'jsonrpc': '2.0', 'method': method, 'params': params or {}}
        if not notification:
            msg['id'] = seq
        server.stdin.write(json.dumps(msg).encode() + b'\n')
        await server.stdin.drain()
        if notification or no_wait:
            return
        while line := await asyncio.wait_for(server.stdout.readline(), 30):
            reply = json.loads(line)
            if reply.get('id') == seq:
                assert 'result' in reply, reply
                return reply['result']
        raise AssertionError(f'Server closed stdout while waiting for {method}')

    async def call(name, **args):
        reply = await request('tools/call', {'name': name, 'arguments': args})
        return reply['structuredContent']

    try:
        info = await request('initialize', {'protocolVersion': '2025-11-25', 'capabilities': {},
                                            'clientInfo': {'name': 'ipython-control-check', 'version': '1'}})
        assert info['serverInfo']['name'] == 'ipython-control', info
        if version:
            assert info['serverInfo']['version'] == version, info
        await request('notifications/initialized', notification=True)
        if startup_failure:
            for _ in range(3):
                failed = await call('kernel_session', action='create', kernelspec='ipython-control-test-no-such-kernelspec')
                assert failed.get('error', {}).get('code') == 'kernel_start_failed', failed
            assert (await call('kernel_session', action='list'))['sessions'] == []
        for _ in range(2):
            session = await call('kernel_session', action='create', cwd=workspace)
            sid = session['session_id']
            pid = await call('kernel_execute', session_id=sid, code='import os; os.getpid()', wait_seconds=8)
            pids.append(int(pid['result']))
        assert len(set(pids)) == 2
        marker = Path(workspace, 'busy')
        # Escaped Unicode expands the JSON frame beyond asyncio's default 64 KiB.
        code = "# " + 'é' * 18000 + "\nfrom pathlib import Path\nimport time\n_ = Path('busy').touch()\ntime.sleep(90)"
        busy = await call('kernel_execute', session_id=sid, wait_seconds=0, code=code)
        assert busy['status'] in {'accepted', 'running'}, busy
        for _ in range(200):
            if marker.exists():
                break
            await asyncio.sleep(.025)
        assert marker.exists(), 'Cell did not enter execution'
        if terminate:
            server.terminate()
        else:
            server.stdin.close()
        assert await asyncio.wait_for(server.wait(), 12) == 0
        for pid in pids:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                pass
            else:
                raise AssertionError(f'Kernel {pid} survived server shutdown')
    finally:
        if server.returncode is None:
            server.stdin.close()
            try:
                await asyncio.wait_for(server.wait(), 10)
            except TimeoutError:
                server.kill()
                await server.wait()


async def main(args):
    for terminate in ([False, True] if args.mode == 'both' else [args.mode == 'term']):
        for cycle in range(args.cycles):
            with TemporaryDirectory(prefix='ipython-stdio-') as workspace:
                await exercise(args.command, str(Path(workspace).resolve()), terminate=terminate,
                               version=args.version, startup_failure=args.startup_failure and cycle == 0)
        print(f"Raw MCP: {args.cycles} clean {'SIGTERM' if terminate else 'EOF'} shutdown(s) with active and idle kernels")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--version')
    parser.add_argument('--mode', choices=['both', 'eof', 'term'], default='both')
    parser.add_argument('--cycles', type=int, default=2)
    parser.add_argument('--startup-failure', action='store_true')
    parser.add_argument('command', nargs=argparse.REMAINDER)
    args = parser.parse_args()
    args.command = args.command[1:] if args.command[:1] == ['--'] else args.command
    if not args.command or args.cycles < 1:
        parser.error('Specify a server command after -- and at least one cycle')
    asyncio.run(main(args))
