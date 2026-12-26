#!/usr/bin/env python3
"""Static include & zero-heap/no-exception/no-STL-container hygiene gate for modules/control."""

from __future__ import annotations

import pathlib
import re
import sys

MODULE_ROOT = pathlib.Path(__file__).resolve().parent.parent
INCLUDE_ROOT = MODULE_ROOT / "include"

FORBIDDEN_HEADERS_EXACT = {
    "unistd.h",
    "fcntl.h",
    "errno.h",
    "pthread.h",
    "signal.h",
    "poll.h",
    "windows.h",
    "winsock2.h",
    "ws2tcpip.h",
    "exception",
    "stdexcept",
    "system_error",
    "string",
    "string_view",
    "vector",
    "list",
    "deque",
    "map",
    "unordered_map",
    "set",
    "unordered_set",
    "functional",
    "mutex",
    "shared_mutex",
    "thread",
    "condition_variable",
    "future",
    "chrono",
    "stop_token",
    "iostream",
    "sstream",
    "memory",
    "new",
    "random",
}

FORBIDDEN_PREFIXES = (
    "sys/",
    "netinet/",
    "arpa/",
    "os/",
    "sluice/micro",
    "sluice/net",
    "sluice/telemetry",
    "sluice/coro_ext",
    "sluice/ipc",
)

ALLOWED_HEADERS = {
    "sluice/sluice_c.h",
    "sluice/cxx/config.hpp",
    "sluice/cxx/engine.hpp",
    "sluice/cxx/error.hpp",
    "sluice/cxx/expected.hpp",
    "sluice/cxx/gate.hpp",
    "sluice/cxx/lane.hpp",
    "sluice/cxx/types.hpp",
    "array",
    "atomic",
    "cassert",
    "cmath",
    "cstddef",
    "cstdint",
    "cstring",
    "limits",
    "type_traits",
    "utility",
}

FORBIDDEN_KEYWORDS = ("throw", "try", "catch", "dynamic_cast", "typeid")

INCLUDE_RE = re.compile(r'^\s*#\s*include\s*[<"]([^>"]+)[>"]', re.MULTILINE)
BLOCK_COMMENT_RE = re.compile(r"/\*.*?\*/", re.DOTALL)
LINE_COMMENT_RE = re.compile(r"//[^\n]*")
STRING_RE = re.compile(r'"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'')


def strip_comments_and_strings(text: str) -> str:
    text = BLOCK_COMMENT_RE.sub(" ", text)
    text = LINE_COMMENT_RE.sub(" ", text)
    text = STRING_RE.sub('""', text)
    return text


def main() -> int:
    headers = sorted(INCLUDE_ROOT.rglob("*.hpp"))
    if not headers:
        print(f"ERROR: no public headers found under {INCLUDE_ROOT}", file=sys.stderr)
        return 1

    errors: list[str] = []
    graph: dict[str, list[str]] = {}

    for hdr in headers:
        rel = hdr.relative_to(INCLUDE_ROOT).as_posix()
        raw = hdr.read_text(encoding="utf-8")
        cleaned = strip_comments_and_strings(raw)

        for kw in FORBIDDEN_KEYWORDS:
            if re.search(rf"\b{kw}\b", cleaned):
                errors.append(f"{rel}: forbidden keyword '{kw}' found")

        deps: list[str] = []
        usdt_guard_stack: list[bool] = []
        for line in strip_comments_and_strings(raw).splitlines():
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
            inc = m_inc.group(1).strip()
            if inc == "sys/sdt.h" and rel == "sluice/control/detail.hpp" and any(usdt_guard_stack):
                continue
            if inc in FORBIDDEN_HEADERS_EXACT or any(inc.startswith(p) for p in FORBIDDEN_PREFIXES):
                errors.append(f"{rel}: forbidden include <{inc}>")
                continue
            if inc.startswith("sluice/control/") or inc == "sluice/control.hpp":
                deps.append(inc)
                continue
            if inc not in ALLOWED_HEADERS:
                errors.append(f"{rel}: non-allowlisted include <{inc}>")
        graph[rel] = deps

    # Verify acyclic include DAG among modules/control headers
    visiting: set[str] = set()
    visited: set[str] = set()

    def dfs(node: str, stack: list[str]) -> None:
        if node in visiting:
            cycle = " -> ".join(stack[stack.index(node):] + [node])
            errors.append(f"include cycle detected: {cycle}")
            return
        if node in visited:
            return
        visiting.add(node)
        for dep in graph.get(node, ()):
            if dep in graph:
                dfs(dep, stack + [dep])
        visiting.remove(node)
        visited.add(node)

    for node in sorted(graph):
        if node not in visited:
            dfs(node, [node])

    if errors:
        for e in errors:
            print(f"FAIL: {e}", file=sys.stderr)
        return 1

    print(
        f"PASS: check_control_includes verified {len(headers)} headers "
        "(0 OS/STL-heap/exception/cross-module issues, acyclic DAG)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
