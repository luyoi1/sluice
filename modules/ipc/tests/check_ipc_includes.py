#!/usr/bin/env python3
"""Header hygiene and DAG check for modules/ipc/include/."""

from __future__ import annotations

import pathlib
import re
import sys

ALLOWED_STD_HEADERS = {
    "atomic",
    "cstddef",
    "cstdint",
    "cstring",
    "type_traits",
    "utility",
}

ALLOWED_SLUICE_HEADERS = {
    "sluice/sluice_c.h",
    "sluice/cxx/committer.hpp",
    "sluice/cxx/cq.hpp",
    "sluice/cxx/error.hpp",
    "sluice/cxx/expected.hpp",
    "sluice/cxx/gate.hpp",
    "sluice/cxx/span.hpp",
    "sluice/cxx/types.hpp",
}

HEADER_RANK = {
    "sluice/ipc/config.hpp": 0,
    "sluice/ipc/shm_region.hpp": 1,
    "sluice/ipc/peer_liveness.hpp": 1,
    "sluice/ipc/handshake.hpp": 1,
    "sluice/ipc/shm_ring.hpp": 2,
    "sluice/ipc/shm_slab.hpp": 2,
    "sluice/ipc/sharded_channel.hpp": 3,
    "sluice/ipc/broadcast_hub.hpp": 3,
    "sluice/ipc/bridge.hpp": 3,
    "sluice/ipc/committer_pump.hpp": 4,
    "sluice/ipc/ring_net_bridge.hpp": 5,
    "sluice/ipc.hpp": 6,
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
    return re.sub(r"=\s*delete\b", "= ", text)


def main() -> int:
    module_root = pathlib.Path(__file__).resolve().parent.parent
    inc_root = module_root / "include"
    headers = sorted(inc_root.rglob("*.hpp"))
    if not headers:
        print("ERROR: no headers found under modules/ipc/include", file=sys.stderr)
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

        usdt_guard_stack: list[bool] = []
        for line in code.splitlines():
            s = line.strip()
            m_if = re.match(r"^#\s*if\b(.*)$", s)
            if m_if:
                cond = m_if.group(1)
                usdt_guard_stack.append(
                    bool(re.search(r"\bdefined\s*\(\s*SLUICE_ENABLE_USDT\s*\)", cond))
                )
                continue
            m_ifdef = re.match(r"^#\s*ifdef\s+(\S+)", s)
            if m_ifdef:
                usdt_guard_stack.append(m_ifdef.group(1) == "SLUICE_ENABLE_USDT")
                continue
            if re.match(r"^#\s*ifndef\b", s):
                usdt_guard_stack.append(False)
                continue
            m_elif = re.match(r"^#\s*elif\b(.*)$", s)
            if m_elif:
                if usdt_guard_stack:
                    cond = m_elif.group(1)
                    usdt_guard_stack[-1] = bool(
                        re.search(r"\bdefined\s*\(\s*SLUICE_ENABLE_USDT\s*\)", cond)
                    )
                continue
            if re.match(r"^#\s*else\b", s):
                if usdt_guard_stack:
                    usdt_guard_stack[-1] = False
                continue
            if re.match(r"^#\s*endif\b", s):
                if usdt_guard_stack:
                    usdt_guard_stack.pop()
                continue

            m_inc = INCLUDE_RE.match(line)
            if not m_inc:
                continue
            inc = m_inc.group(2)
            if inc == "sys/sdt.h" and rel == "sluice/ipc/shm_slab.hpp" and any(usdt_guard_stack):
                continue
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

    print(f"PASS: {len(headers)}/{len(headers)} modules/ipc public headers clean (DAG + zero-alloc firewall).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
