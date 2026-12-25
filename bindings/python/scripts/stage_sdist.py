#!/usr/bin/env python3
"""Convenience entrypoint forwarding to bindings/python/stage_sdist.py."""

from __future__ import annotations

from pathlib import Path
import sys

_PY_ROOT = Path(__file__).resolve().parent.parent
if str(_PY_ROOT) not in sys.path:
    sys.path.insert(0, str(_PY_ROOT))

from stage_sdist import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
