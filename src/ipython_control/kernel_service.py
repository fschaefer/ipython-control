"""Process-scoped session and job contracts for the MCP adapter."""
from __future__ import annotations

import math
import os
import time
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from threading import Event, RLock, Thread
from uuid import uuid4

from .kernel_runtime import CWD, NAMESPACE, Capture, CellStopped, Kernel, clean

MAX_CODE = 64 * 1024
TERMINAL = {'ok', 'error', 'interrupted', 'timeout', 'kernel_lost'}


class Rejected(ValueError):
    def __init__(self, kind: str, message: str, **details) -> None:
        self.kind = kind
        self.details = details
        super().__init__(message)


def bounded(value: float, lo: float, hi: float, name: str) -> float:
    if not math.isfinite(value) or not lo <= value <= hi:
        raise Rejected('invalid_argument', f'{name} must be between {lo:g} and {hi:g}')
    return value


@dataclass
class Job:
    session_id: str
    epoch: str
    code: str
    timeout: float
    request_id: str | None
    signature: tuple
    id: str = field(default_factory=lambda: uuid4().hex)
    cancel: Event = field(default_factory=Event)
    future: Future | None = None
    status: str = 'accepted'
    created: float = field(default_factory=time.time)
    finished: float | None = None
    duration_ms: float | None = None
    cwd: str | None = None
    state_loss_reason: str | None = None
    capture: Capture = field(default_factory=Capture)


@dataclass
class Session:
    id: str
    root: Path
    kernelspec: str
    worker: ThreadPoolExecutor
    state: str = 'starting'
    epoch: str | None = None
    reason: str | None = None
    kernel: Kernel | None = None  # only dereference on the owning thread
    runtime: dict | None = None
    cwd: str | None = None
    active: Job | None = None
    touched: float = field(default_factory=time.monotonic)


class Service:
    def __init__(self) -> None:
        self.idle = float(os.getenv('IPYTHON_CONTROL_IDLE_SECONDS', '3600'))
        self.retention = float(os.getenv('IPYTHON_CONTROL_RETENTION_SECONDS', '1800'))
        self.max_sessions = int(os.getenv('IPYTHON_CONTROL_MAX_SESSIONS', '4'))
        self.max_jobs = int(os.getenv('IPYTHON_CONTROL_MAX_JOBS', '128'))
        bounded(self.idle, 0.1, 86400 * 365, 'idle seconds')
        bounded(self.retention, 0.1, 86400 * 30, 'retention seconds')
        bounded(self.max_sessions, 1, 32, 'max sessions')
        bounded(self.max_jobs, 1, 512, 'max jobs')
        self.inherit = {k.strip() for k in os.getenv('IPYTHON_CONTROL_INHERIT_ENV', '').split(',') if k.strip()}
        self.sessions: dict[str, Session] = {}
        self.jobs: dict[str, Job] = {}
        self.requests: dict[tuple[str, str], Job] = {}
        self.lock = RLock()
        self.stopping = Event()
        self.collector = Thread(target=self._collect, daemon=True, name='kernel-expiry')
        self.collector.start()

    @staticmethod
    def _root(cwd: str | None) -> Path:
        root = Path(cwd or '.').expanduser().resolve()
        if not root.is_dir():
            raise Rejected('invalid_cwd', 'Working directory must exist')
        return root

    @staticmethod
    def snapshot(s: Session) -> dict:
        return {'session_id': s.id, 'state': s.state, 'kernel_epoch': s.epoch,
                'state_loss_reason': s.reason, 'workspace': str(s.root), 'cwd': s.cwd,
                'kernelspec': s.kernelspec, 'runtime': s.runtime,
                'active_execution_id': s.active.id if s.active else None}

    def _get(self, sid: str | None) -> Session:
        s = self.sessions.get('default' if sid is None else sid)
        if s is None:
            raise Rejected('session_not_found', 'Unknown session; create one or use the default with kernel_execute')
        return s

    def _new(self, sid: str, cwd: str | None, kernelspec: str | None) -> Session:
        spec = 'python3' if kernelspec is None else kernelspec.strip()
        if not spec:
            raise Rejected('invalid_argument', 'kernelspec must be a nonempty string')
        if len(self.sessions) >= self.max_sessions:
            raise Rejected('session_limit', 'Session limit reached; close an unused session (including expired sessions)')
        s = Session(sid, self._root(cwd), spec, ThreadPoolExecutor(1, thread_name_prefix=f'kernel-{sid[:8]}'))
        self.sessions[sid] = s
        return s

    def _drop(self, s: Session) -> None:
        if s.kernel is not None:
            s.kernel.close()
            s.kernel = None

    def _start(self, s: Session) -> None:
        self._drop(s)
        k = Kernel(s.kernelspec, s.root, self.inherit)
        s.kernel = k
        with self.lock:
            s.epoch = uuid4().hex
            s.runtime, s.cwd = k.runtime, k.cwd
            s.touched = time.monotonic()

    def _start_reserved(self, s: Session, new: bool = False) -> dict:
        try:
            self._start(s)
        except Exception as exc:
            with self.lock:
                s.state, s.reason, s.cwd, s.runtime = 'dead', 'start_failed', None, None
                details = {} if new else {'session': self.snapshot(s)}
                if new:
                    self.sessions.pop(s.id, None)
                    s.worker.shutdown(wait=False)
            raise Rejected('kernel_start_failed', clean(exc, 1000), **details) from exc
        with self.lock:
            s.state = 'idle'
            return self.snapshot(s)

    def _stop_reserved(self, s: Session, final_state: str) -> dict:
        try:
            self._drop(s)
        except Exception as exc:
            with self.lock:
                s.state, s.reason = 'dead', 'shutdown_failed'
            raise Rejected('kernel_shutdown_failed', clean(exc, 1000)) from exc
        with self.lock:
            s.state, s.cwd, s.runtime = final_state, None, None
            if final_state == 'closed':
                self.sessions.pop(s.id, None)
                s.worker.shutdown(wait=False)
            return self.snapshot(s)

    def session(self, action: str, sid: str | None, cwd: str | None, kernelspec: str | None) -> dict:
        with self.lock:
            if self.stopping.is_set():
                raise Rejected('server_stopping', 'Server is shutting down')
            if action == 'list':
                return {'sessions': [self.snapshot(s) for s in self.sessions.values()]}
            if action == 'create':
                if sid is not None:
                    raise Rejected('invalid_argument', 'Session IDs are assigned by the server')
                s = self._new(uuid4().hex, cwd, kernelspec)
                future = s.worker.submit(self._start_reserved, s, True)
            elif action in {'status', 'restart', 'close'}:
                s = self._get(sid)
                if action == 'status':
                    return self.snapshot(s)
                if s.state in {'busy', 'starting', 'closing', 'inspecting'}:
                    raise Rejected('session_busy', 'Wait for the current operation or interrupt its execution', session=self.snapshot(s))
                if action == 'close':
                    s.state, s.reason = 'closing', 'closed'
                    future = s.worker.submit(self._stop_reserved, s, 'closed')
                else:
                    root = self._root(cwd) if cwd is not None else s.root
                    spec = None if kernelspec is None else kernelspec.strip()
                    if spec == '':
                        raise Rejected('invalid_argument', 'kernelspec must be a nonempty string')
                    s.root, s.kernelspec = root, s.kernelspec if spec is None else spec
                    s.state, s.reason = 'starting', 'explicit_restart'
                    future = s.worker.submit(self._start_reserved, s)
            else:
                raise Rejected('invalid_action', 'Use create, list, status, restart, or close')
        return future.result()

    def submit(self, code: str, sid: str | None, expected: str | None, request: str | None,
               timeout: float) -> Job:
        bounded(timeout, 1, 3600, 'execution timeout')
        if not code.strip() or len(code.encode()) > MAX_CODE:
            raise Rejected('invalid_code', 'Code must be nonempty and no larger than 64 KiB')
        if request is not None and (not request or len(request) > 128):
            raise Rejected('invalid_request_id', 'request_id must have 1–128 characters')
        sid = 'default' if sid is None else sid
        signature = (code, expected, timeout)
        with self.lock:
            if self.stopping.is_set():
                raise Rejected('server_stopping', 'Server is shutting down')
            self._prune(time.monotonic())
            if request is not None and (existing := self.requests.get((sid, request))):
                if existing.signature != signature:
                    raise Rejected('request_conflict', 'request_id already represents different arguments')
                return existing
            if len(self.jobs) >= self.max_jobs:
                raise Rejected('job_limit', 'Job retention limit reached; retry after results expire')
            s = self.sessions.get(sid)
            if s is None:
                if sid != 'default' or expected is not None:
                    self._get(sid)
                s = self._new('default', None, None)
                # Reserve the first generation before the worker starts. It is
                # never reused after a start failure.
                s.epoch = uuid4().hex
            elif expected is not None and expected != s.epoch:
                raise Rejected('epoch_mismatch', 'Kernel generation differs; inspect the session before continuing', session=self.snapshot(s))
            elif s.state != 'idle':
                kind = 'kernel_unavailable' if s.state in {'dead', 'expired'} else 'session_busy'
                raise Rejected(kind, 'Kernel unavailable for execution; inspect session status', session=self.snapshot(s))
            job = Job(sid, s.epoch, code, timeout, request, signature)
            start_first = s.state == 'starting'
            s.active = job
            if not start_first:
                s.state = 'busy'
            self.jobs[job.id] = job
            if request is not None:
                self.requests[(sid, request)] = job
            job.future = s.worker.submit(self._run, s, job, start_first)
            return job

    def _run(self, s: Session, job: Job, start_first: bool) -> None:
        capture = job.capture
        started = time.monotonic()
        loss = None
        status = 'ok'
        cwd = s.cwd
        try:
            if start_first:
                # Lazy default: the epoch was already reserved at submission.
                s.kernel = Kernel(s.kernelspec, s.root, self.inherit)
                with self.lock:
                    s.runtime, s.cwd = s.kernel.runtime, s.kernel.cwd
                    cwd = s.cwd
            with self.lock:
                s.state, job.status = 'busy', 'running'
            s.kernel.run(job.code, job.timeout, job.cancel, capture)
            cwd = capture.expression('cwd')
            if capture.error:
                status = 'error'
                # user_expressions are skipped after a failed cell. Read cwd
                # separately; preserve the cell's original error and output.
                cwd = self._read_cwd(s.kernel)
        except CellStopped as exc:
            status = exc.reason
            if exc.recovered:
                cwd = self._read_cwd(s.kernel)
            else:
                loss = 'interrupt_recovery_failed'
            if capture.error is None or status == 'timeout':
                capture.error = {'ename': 'TimeoutError' if status == 'timeout' else 'KeyboardInterrupt',
                                 'evalue': 'Cell stopped; already applied changes are not rolled back', 'traceback': []}
        except Exception as exc:
            status = 'kernel_lost'
            loss = 'start_failed' if start_first and s.kernel is None else 'kernel_or_transport_failed'
            capture.error = {'ename': type(exc).__name__, 'evalue': clean(exc, 2000), 'traceback': []}
        finally:
            if loss:
                try:
                    self._drop(s)
                except Exception:
                    loss = 'shutdown_failed'
                cwd = None
            # Never retain raw shell output or expression payloads after parsing.
            capture.reply = {}
            with self.lock:
                s.cwd, job.cwd, job.state_loss_reason = cwd, cwd, loss
                if loss:
                    s.reason, s.runtime = loss, None
                s.state, s.active, s.touched = ('dead' if loss else 'idle'), None, time.monotonic()
                job.duration_ms = round((s.touched - started) * 1000, 1)
                job.finished, job.status = s.touched, status

    @staticmethod
    def _read_cwd(kernel: Kernel) -> str | None:
        observation = Capture()
        try:
            kernel.run('', 1, Event(), observation, {'cwd': CWD}, internal=True)
            value = observation.expression('cwd')
            return value if isinstance(value, str) else None
        except CellStopped as exc:
            if not exc.recovered:
                raise
            return None

    def lookup(self, eid: str) -> Job:
        with self.lock:
            self._prune(time.monotonic())
            if eid not in self.jobs:
                raise Rejected('execution_not_found', 'Execution unknown or retention elapsed')
            return self.jobs[eid]

    def describe(self, j: Job, stream: str | None = None, cursor: int = 0,
                 limit: int = 4096) -> tuple[dict, list[dict]]:
        bounded(limit, 1, 16384, 'limit')
        if cursor < 0 or stream not in {None, 'stdout', 'stderr'}:
            raise Rejected('invalid_argument', 'Use a nonnegative cursor and stdout or stderr')
        with self.lock:
            data = {'execution_id': j.id, 'session_id': j.session_id, 'kernel_epoch': j.epoch,
                    'status': j.status, 'interrupt_requested': j.cancel.is_set()}
            if j.status not in TERMINAL:
                return data, []
            c = j.capture
            data.update(cwd=j.cwd, duration_ms=j.duration_ms, error=c.error, result=c.result,
                        execution_count=c.execution_count, state_loss_reason=j.state_loss_reason,
                        truncated=sorted(c.truncated), retained_chars={'stdout': len(c.stdout), 'stderr': len(c.stderr)},
                        changes_may_be_partial=j.status != 'ok')
            if stream:
                out = getattr(c, stream)
                if cursor > len(out):
                    raise Rejected('invalid_cursor', 'Cursor is beyond retained output')
                end = min(len(out), cursor + limit)
                return {**data, 'stream': stream, 'text': out[cursor:end], 'next_cursor': end if end < len(out) else None}, []
            data.update(stdout=c.stdout[:limit], stderr=c.stderr[:limit],
                        next_cursor={name: limit if len(getattr(c, name)) > limit else None for name in ('stdout', 'stderr')})
            return data, c.displays

    def interrupt(self, eid: str) -> dict:
        with self.lock:
            j = self.lookup(eid)
            if j.finished is None:
                j.cancel.set()
            return {'execution_id': eid, 'status': j.status, 'interrupt_requested': j.cancel.is_set()}

    def inspect(self, sid: str, namespace: bool, limit: int) -> dict:
        bounded(limit, 1, 100, 'limit')
        with self.lock:
            s = self._get(sid)
            self._prune(time.monotonic())
            history = []
            for j in reversed(self.jobs.values()):
                if j.session_id == sid:
                    history.append({'execution_id': j.id, 'kernel_epoch': j.epoch, 'status': j.status,
                                    'code': j.code[:512], 'code_truncated': len(j.code) > 512, 'created_unix': j.created})
                if len(history) >= limit:
                    break
            data = {'session': self.snapshot(s), 'history': history}
            if not namespace:
                return data
            if s.state != 'idle':
                raise Rejected('namespace_unavailable', 'Namespace inspection requires an idle live kernel', **data)
            s.state = 'inspecting'
            task = s.worker.submit(self._namespace, s, limit)
        data.update(task.result())
        return data

    def _namespace(self, s: Session, limit: int) -> dict:
        capture = Capture()
        lost = False
        try:
            s.kernel.run('', 2, Event(), capture, {'namespace': NAMESPACE, 'cwd': CWD}, internal=True)
            names = capture.expression('namespace')
            if not isinstance(names, list):
                raise Rejected('namespace_failed', 'Kernel did not return a bounded namespace listing')
            with self.lock:
                s.cwd = capture.expression('cwd')
            return {'namespace': [{'name': name, 'type': kind} for name, kind in names[:limit]],
                    'namespace_truncated': len(names) > limit}
        except Rejected:
            raise
        except Exception as exc:
            lost = not isinstance(exc, CellStopped) or not exc.recovered
            if lost:
                self._drop(s)
            raise Rejected('namespace_failed', clean(exc, 1000)) from exc
        finally:
            with self.lock:
                s.state, s.touched = ('dead' if lost else 'idle'), time.monotonic()
                if lost:
                    s.reason, s.cwd, s.runtime = 'inspection_failed', None, None

    def _prune(self, now: float) -> None:
        for j in tuple(self.jobs.values()):
            if j.finished is not None and now - j.finished >= self.retention:
                self.jobs.pop(j.id)
                if j.request_id is not None:
                    self.requests.pop((j.session_id, j.request_id), None)

    def _probe(self, s: Session) -> None:
        with self.lock:
            if s.state != 'idle' or s.kernel is None:
                return
        try:
            alive = s.kernel.alive()
        except Exception:
            alive = False
        with self.lock:
            if not alive and s.state == 'idle':
                s.state, s.reason, s.cwd, s.runtime = 'dead', 'kernel_exited', None, None

    def _collect(self) -> None:
        while not self.stopping.wait(min(2.0, self.idle / 4, self.retention / 4)):
            now = time.monotonic()
            with self.lock:
                self._prune(now)
                for s in self.sessions.values():
                    if s.state == 'idle' and now - s.touched >= self.idle:
                        s.state, s.reason = 'closing', 'idle_expiry'
                        s.worker.submit(self._stop_reserved, s, 'expired')
                    elif s.state == 'idle':
                        s.worker.submit(self._probe, s)

    def close(self) -> None:
        self.stopping.set()
        self.collector.join()
        with self.lock:
            sessions = list(self.sessions.values())
            for s in sessions:
                if s.active:
                    s.active.cancel.set()
                if s.state != 'closing' or s.reason == 'idle_expiry':
                    s.worker.submit(self._drop, s)
        for s in sessions:
            s.worker.shutdown(wait=True)
