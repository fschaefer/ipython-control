#!/usr/bin/env bash
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export PYTHONDONTWRITEBYTECODE=1 UV_PYTHON_DOWNLOADS=never
cd "$root"
uv build --out-dir "$work/dist"
uv venv --python "${RELEASE_PYTHON:-$(command -v python3)}" "$work/venv"
python="$work/venv/bin/python"
server="$work/venv/bin/ipython-control"
uv pip install --python "$python" "$work"/dist/*.whl
uv pip check --python "$python"
version=$("$python" -c 'from importlib.metadata import version; print(version("ipython-control"))')
test "$("$server" --version)" = "ipython-control $version"
export IPYTHON_CONTROL_TEST_SERVER="$server"
"$python" tests/integration_check.py
"$python" tests/kernel_api_check.py
"$python" tests/stdio_lifecycle_check.py --version "$version" --startup-failure -- "$server"
