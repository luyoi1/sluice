#!/usr/bin/env python3
"""Header hygiene and DAG check for modules/micro/include/."""

from __future__ import annotations

import pathlib
import re
import sys

ALLOWED_STD_HEADERS = {
    "atomic",
    "cassert",
    "coroutine",
    "cstddef",
    "cstdint",
    "cstring",
    "type_traits",
    "utility",
}

ALLOWED_SLUICE_HEADERS = {
    "sluice/sluice_c.h",
    "sluice/cxx/coro.hpp",
    "sluice/cxx/engine.hpp",
    "sluice/cxx/error.hpp",
    "sluice/cxx/expected.hpp",
    "sluice/cxx/span.hpp",
    "sluice/cxx/types.hpp",
    "sluice/cxx/gate.hpp",
    "sluice/cxx/cq.hpp",
    "sluice/cxx/group.hpp",
    "sluice/execution/core.hpp",
}

HEADER_RANK = {
    "sluice/micro/config.hpp": 0,
    "sluice/micro/task.hpp": 1,
    "sluice/micro/deque.hpp": 2,
    "sluice/micro/mpsc_inbox.hpp": 2,
    "sluice/micro/spsc_queue.hpp": 2,
    "sluice/micro/micro_pool.hpp": 3,
    "sluice/micro/sharded_byte_cache.hpp": 3,
    "sluice/micro/bridge.hpp": 4,
    "sluice/micro/coro_offload.hpp": 4,
    "sluice/micro/execution_scheduler.hpp": 5,
    "sluice/micro/telemetry_adapter.hpp": 5,
    "sluice/micro.hpp": 5,
}

FORBIDDEN_KEYWORDS = re.compile(
    r"\b(throw|try|catch|dynamic_cast|typeid|new|delete)\b"
)
INCLUDE_RE = re.compile(r'^\s*#\s*include\s*([<"])([^>"]+)[>"]', re.MULTILINE)


def strip_comments(text: str) -> str:
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.DOTALL)
    text = re.sub(r"//[^\n]*", "", text)
    return text


def strip_deleted_decls(text: str) -> str:
    # Allow C++ `= delete;` on special member functions while still catching `delete ptr`
    return re.sub(r"=\s*delete\b", "= ", text)


def main() -> int:
    module_root = pathlib.Path(__file__).resolve().parent.parent
    inc_root = module_root / "include"
    headers = sorted(inc_root.rglob("*.hpp"))
    if not headers:
        print("ERROR: no headers found under modules/micro/include", file=sys.stderr)
        return 1

    errors: list[str] = []
    for path in headers:
        rel = path.relative_to(inc_root).as_posix()
        if rel not in HEADER_RANK:
            errors.append(f"{rel}: unlisted header (add explicit rank to HEADER_RANK)")
            continue
        rank = HEADER_RANK[rel]
        raw = path.read_text(encoding="utf-8")
        code = strip_comments(raw)

        for m in INCLUDE_RE.finditer(code):
            inc = m.group(2)
            if inc in ALLOWED_STD_HEADERS:
                continue
            if inc in ALLOWED_SLUICE_HEADERS:
                continue
            if inc in HEADER_RANK:
                dep_rank = HEADER_RANK[inc]
                if dep_rank >= rank:
                    errors.append(
                        f"{rel} (rank {rank}): invalid include {inc} (rank {dep_rank}); must be strictly lower rank"
                    )
                continue
            errors.append(f"{rel}: forbidden include <{inc}>")

        scan_code = strip_deleted_decls(code)
        for m in FORBIDDEN_KEYWORDS.finditer(scan_code):
            errors.append(f"{rel}: forbidden keyword '{m.group(1)}' in public header")

    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1

    print(f"PASS: {len(headers)}/{len(headers)} modules/micro public headers clean (DAG + zero-alloc firewall).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
