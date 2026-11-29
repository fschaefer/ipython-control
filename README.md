# IPython Control

A lightweight, agent-independent local stdio [Model Context Protocol (MCP)](https://modelcontextprotocol.io/) server for persistent IPython kernels.

Unlike stateless shell commands that start a fresh Python process on every tool call, `ipython-control` keeps live IPython kernels across calls—retaining imports, parsed datasets, intermediate results, and helper functions—while giving MCP clients explicit control over sessions, kernel epochs, interrupts, timeouts, and paged output.

It runs cells and manages execution state; it does not run an agent loop, call a model, require Node.js, or open an HTTP port.

> **Trust boundary:** This server executes trusted code with your operating-system user permissions. Separate sessions isolate Python namespaces, not files, accounts, or network access. Use external isolation for untrusted code, and do not place credentials in cells or outputs.

## Requirements

- macOS or Linux
- Python 3.11+
- [`uv`](https://docs.astral.sh/uv/) (recommended for installation)

## Installation

Install directly from GitHub with `uv`:

```sh
uv tool install git+https://github.com/fschaefer/ipython-control.git
ipython-control --version
```

Or install from a local checkout:

```sh
git clone https://github.com/fschaefer/ipython-control.git
cd ipython-control
uv tool install .
ipython-control --version
```

Or build and install the wheel:

```sh
uv build
uv tool install ./dist/ipython_control-1.0.0rc1-py3-none-any.whl
```

To run directly from a source checkout without installing:

```sh
uv run --script /absolute/path/to/ipython-control/scripts/ipython_mcp.py
```

## MCP Client Configuration

Configure your MCP client to start `ipython-control` over stdio with no arguments. Run `uv tool dir --bin` to find the absolute binary path (desktop clients often do not inherit your shell's `PATH`).

```json
{
  "mcpServers": {
    "ipython-control": {
      "command": "/absolute/path/to/ipython-control",
      "args": []
    }
  }
}
```

### Quick check

1. Call `kernel_execute` with `{"code": "value = 40", "wait_seconds": 5}`.
2. Call `kernel_execute` with `{"code": "value + 2", "wait_seconds": 5}` → returns `result: "42"`.

Logs are written to `stderr`; `stdout` carries only MCP JSON-RPC frames.

## Tools

| Tool | Arguments & behavior |
|---|---|
| `kernel_session` | `action`: `create`, `list`, `status`, `restart`, or `close`. `create` accepts `cwd` and an installed Jupyter `kernelspec` (default `python3`) and returns a server-assigned `session_id` and `kernel_epoch`. `restart` starts a fresh kernel with a new epoch. |
| `kernel_execute` | `code`, optional `session_id`, `expected_kernel_epoch`, `request_id`, `wait_seconds` (0–30), and `execution_timeout_seconds` (1–3600; default 300). Omit `session_id` to use the lazy `default` session. At most one execution runs per kernel; concurrent submissions are rejected with `session_busy`. |
| `kernel_result` | `execution_id`, optional `wait_seconds` (0–30), `stream` (`stdout` or `stderr`), `cursor`, and `limit` (1–16384). Cursors and limits count Unicode characters. Terminal results can include native MCP image blocks. |
| `kernel_interrupt` | `execution_id`. Requests a kernel interrupt for that execution only. Poll `kernel_result` for the terminal state. Ending or cancelling a client wait does not interrupt a running cell. |
| `kernel_inspect` | `session_id`, optional `include_namespace` (idle kernels only), and `limit` (1–100). Returns bounded execution history and optional public variable names and types. |

## Typical Workflow

1. **Create a session** with `kernel_session(action="create", cwd="/abs/path")` and keep `session_id` and `kernel_epoch`. Check `runtime.executable` and `runtime.python_version`.
2. **Submit cells** with `kernel_execute`, passing `session_id`, `expected_kernel_epoch`, a unique `request_id`, and a short `wait_seconds`. If the cell is still running, retain `execution_id`.
3. **Poll & page output** with `kernel_result` until a terminal status is reached (`ok`, `error`, `timeout`, `interrupted`, or `kernel_lost`). Page long `stdout`/`stderr` with `stream` and `next_cursor`.
4. **Recover context** with `kernel_inspect` for recent history and (when idle) namespace names/types.
5. **Write deliverables to disk** directly inside the workspace and reference their file paths.
6. **Close** with `kernel_session(action="close")` when finished. If a kernel is `dead` or `expired`, restart explicitly—state loss is never hidden.

## Execution States & Recovery

- **Nonterminal:** `accepted`, `running`
- **Terminal:** `ok`, `error`, `timeout`, `interrupted`, `kernel_lost`
- **Service rejection:** `rejected` with a structured `error.code` (`session_busy`, `request_conflict`, `epoch_mismatch`, `kernel_start_failed`, `kernel_unavailable`, `session_limit`, `job_limit`, `execution_not_found`, `invalid_argument`, `invalid_cwd`, `invalid_code`, `invalid_cursor`)
- Clients should read `structuredContent` rather than parsing the text block; `content` carries rendered JSON plus native MCP image blocks.
- `isError` is `true` for rejections as well as terminal cell errors, interrupts, timeouts, and kernel loss.
- Repeat `request_id` with identical arguments is idempotent while the job record is retained in the current server process; differing arguments return `request_conflict`.
- Closing `stdin` (EOF) or sending `SIGTERM` stops all managed kernels, including active executions.

## Configuration & Limits

| Environment variable | Default | Description |
|---|---|---|
| `IPYTHON_CONTROL_IDLE_SECONDS` | `3600` | Idle kernel lifetime before expiry (frees the kernel process, retains session status until closed) |
| `IPYTHON_CONTROL_RETENTION_SECONDS` | `1800` | Completed job, output, and retry-record retention window |
| `IPYTHON_CONTROL_MAX_SESSIONS` | `4` | Maximum concurrent sessions (1–32) |
| `IPYTHON_CONTROL_MAX_JOBS` | `128` | Maximum retained job records (1–512) |
| `IPYTHON_CONTROL_INHERIT_ENV` | *(empty)* | Comma-separated additional environment variable names forwarded to kernels |

Built-in bounds:
- Cell source: up to **64 KiB** UTF-8.
- Retained output: up to **256 KiB** UTF-8 per stream (`stdout` / `stderr`) and bounded rich display payloads (**1 MiB** encoded images, max 16 displays).
- All session state and job history live in memory and do not survive a server restart. Workspace files are never deleted.

## Testing & Release Checks

Run the end-to-end release check from the repository root:

```sh
bash tests/release-check.sh
```

This builds the sdist and wheel, installs the wheel into a fresh virtual environment, verifies package metadata and `--version`, and runs:

- `tests/integration_check.py` — MCP handshake, persistence, `%%bash`, rich display/images, timeout recovery, idle expiry, restart/close
- `tests/kernel_api_check.py` — session isolation, quotas, epochs, idempotent replay, interrupts, stream paging, namespace inspection, crash recovery
- `tests/stdio_lifecycle_check.py` — raw SDK-free JSON-RPC wire tests for version reporting, invalid kernelspec recovery, >64 KiB UTF-8 frames, and kernel reaping on EOF & `SIGTERM`

Set `RELEASE_PYTHON` to test against a specific Python binary, or run with a clean cache:

```sh
cache=$(mktemp -d)
UV_CACHE_DIR="$cache" bash tests/release-check.sh
rm -rf "$cache"
```

## License

[MIT](./LICENSE)
