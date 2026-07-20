#!/usr/bin/env python
"""Starts the local sandbox dashboard on 127.0.0.1:8000 (never 0.0.0.0)."""
from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import uvicorn  # noqa: E402


def main() -> None:
    """Start the FastAPI dashboard bound to localhost only."""
    uvicorn.run("demo.app.main:app", host="127.0.0.1", port=8000, reload=False)


if __name__ == "__main__":
    main()
