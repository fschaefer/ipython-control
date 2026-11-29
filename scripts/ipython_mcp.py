#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "ipykernel>=6,<8",
#   "jupyter-client>=8,<9",
#   "mcp>=1.29,<2",
# ]
# ///
"""Compatibility launcher for an unpackaged source checkout."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from ipython_control.server import main


if __name__ == '__main__':
    main()
