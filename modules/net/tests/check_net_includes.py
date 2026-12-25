#!/usr/bin/env python3
"""Static include & no-exception/no-OS-header hygiene gate for modules/net."""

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
    "deque",
    "map",
    "unordered_map",
    "functional",
    "mutex",
    "thread",
    "condition_variable",
    "future",
    "chrono",
    "stop_token",
    "iostream",
    "sstream",
}

FORBIDDEN_PREFIXES = (
    "sys/",
    "netinet/",
    "arpa/",
    "os/",
)

ALLOWED_HEADERS = {
    "sluice/cxx.hpp",
    "sluice/cxx/coro.hpp",
    "sluice/cxx/config.hpp",
    "sluice/cxx/cq.hpp",
    "sluice/cxx/expected.hpp",
    "sluice/cxx/gate.hpp",
    "sluice/cxx/committer.hpp",
    "sluice/cxx/span.hpp",
    "sluice/cxx/timer.hpp",
    "sluice/cxx/types.hpp",
    "atomic",
    "cassert",
    "concepts",
    "coroutine",
    "cstddef",
    "cstdint",
    "cstring",
    "memory",
    "new",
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

        # Check forbidden keywords outside comments/strings
        for kw in FORBIDDEN_KEYWORDS:
            m = re.search(rf"\b{kw}\b", cleaned)
            if m:
                errors.append(f"{rel}: forbidden keyword '{kw}' found")

        deps: list[str] = []
        for m in INCLUDE_RE.finditer(raw):
            inc = m.group(1).strip()
            if inc in FORBIDDEN_HEADERS_EXACT or any(inc.startswith(p) for p in FORBIDDEN_PREFIXES):
                errors.append(f"{rel}: forbidden include <{inc}>")
                continue
            if inc.startswith("sluice/net/") or inc == "sluice/net.hpp":
                deps.append(inc)
                continue
            if inc not in ALLOWED_HEADERS:
                errors.append(f"{rel}: non-allowlisted include <{inc}>")
        graph[rel] = deps

    # Verify acyclic include DAG among modules/net headers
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

    print(f"PASS: check_net_includes verified {len(headers)} headers (0 OS/STL-heap/exception issues, acyclic DAG)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
