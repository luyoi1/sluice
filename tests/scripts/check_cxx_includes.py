#!/usr/bin/env python3
"""
Checks direct #include allowlists, acyclic DAG order, two-tier core vs opt-in
exception header isolation, and absence of unresolved macro #include / forbidden
C++/Asio/OS-network headers across all 18 Sluice C++ public headers.
Standard library internal transitive includes (e.g. inside <span>) are NOT constrained.
"""

import argparse
import pathlib
import re
import sys

INCLUDE_RE = re.compile(r'^\s*#\s*include\s*([<"])([^>"]+)[>"]\s*$')
ANY_INCLUDE_DIRECTIVE_RE = re.compile(r'^\s*#\s*(include|include_next)\b')
DEFINE_HEADER_RE = re.compile(r'^\s*#\s*define\s+[A-Za-z_][A-Za-z0-9_]*(?:\([^)]*\))?')
HASH_ERROR_RE = re.compile(r'^\s*#\s*error\b', re.MULTILINE)
CORE_FORBIDDEN_KW_RE = re.compile(r'\b(throw|try|catch|dynamic_cast|typeid)\b')

_RAW_STRING_PREFIXES = {"R", "uR", "UR", "LR", "u8R"}

# Exact topological rank and direct #include allowlist matching CPP_API_PHASE2_SPEC.md §2.1
CORE_EXPECTED_HEADERS = {
    "include/sluice/cxx/error.hpp": {
        "rank": 0,
        "internal": {"sluice/sluice_c.h"},
        "std": {"cassert", "cstdint", "cstdlib"},
    },
    "include/sluice/cxx/span.hpp": {
        "rank": 0,
        "internal": set(),
        "std": {"array", "cassert", "cstddef", "cstdint", "iterator", "type_traits", "span"},
    },
    "include/sluice/cxx/expected.hpp": {
        "rank": 1,
        "internal": {"sluice/cxx/error.hpp"},
        "std": {"cassert", "memory", "new", "type_traits", "utility"},
    },
    "include/sluice/cxx/types.hpp": {
        "rank": 2,
        "internal": {
            "sluice/cxx/error.hpp",
            "sluice/cxx/expected.hpp",
            "sluice/cxx/span.hpp",
        },
        "std": {"cstddef", "cstdint", "type_traits"},
    },
    "include/sluice/cxx/config.hpp": {
        "rank": 3,
        "internal": {"sluice/cxx/types.hpp"},
        "std": {"cassert", "cstddef", "cstdint", "cstring", "new", "type_traits", "utility"},
    },
    "include/sluice/cxx/op.hpp": {
        "rank": 3,
        "internal": {"sluice/cxx/types.hpp"},
        "std": {
            "atomic",
            "cassert",
            "cstddef",
            "cstdint",
            "memory",
            "new",
            "type_traits",
            "utility",
        },
    },
    "include/sluice/cxx/engine.hpp": {
        "rank": 4,
        "internal": {
            "sluice/cxx/config.hpp",
            "sluice/cxx/op.hpp",
            "sluice/cxx/types.hpp",
        },
        "std": {
            "cassert",
            "cstddef",
            "cstdint",
            "memory",
            "new",
            "type_traits",
            "utility",
        },
    },
    "include/sluice/cxx/gate.hpp": {
        "rank": 5,
        "internal": {
            "sluice/cxx/config.hpp",
            "sluice/cxx/engine.hpp",
            "sluice/cxx/op.hpp",
        },
        "std": {"cassert", "cstddef", "cstdint", "utility"},
    },
    "include/sluice/cxx/lane.hpp": {
        "rank": 5,
        "internal": {
            "sluice/cxx/config.hpp",
            "sluice/cxx/engine.hpp",
            "sluice/cxx/op.hpp",
        },
        "std": {"cassert", "cstddef", "cstdint", "memory", "type_traits", "utility"},
    },
    "include/sluice/cxx/cq.hpp": {
        "rank": 6,
        "internal": {
            "sluice/cxx/config.hpp",
            "sluice/cxx/gate.hpp",
            "sluice/cxx/lane.hpp",
        },
        "std": {"atomic", "cassert", "cstddef", "cstdint", "type_traits", "utility"},
    },
    "include/sluice/cxx/committer.hpp": {
        "rank": 7,
        "internal": {
            "sluice/cxx/cq.hpp",
            "sluice/cxx/engine.hpp",
        },
        "std": {
            "atomic",
            "cassert",
            "cstddef",
            "cstdint",
            "memory",
            "new",
            "type_traits",
            "utility",
        },
    },
    "include/sluice/cxx/group.hpp": {
        "rank": 7,
        "internal": {
            "sluice/cxx/cq.hpp",
            "sluice/cxx/engine.hpp",
            "sluice/cxx/gate.hpp",
            "sluice/cxx/op.hpp",
        },
        "std": {
            "cassert",
            "cstdint",
            "memory",
            "new",
            "type_traits",
            "utility",
        },
    },
    "include/sluice/cxx/timer.hpp": {
        "rank": 7,
        "internal": {
            "sluice/cxx/config.hpp",
            "sluice/cxx/cq.hpp",
            "sluice/cxx/engine.hpp",
            "sluice/cxx/op.hpp",
        },
        "std": {"cstddef", "cstdint", "type_traits", "utility"},
    },
    "include/sluice/cxx.hpp": {
        "rank": 8,
        "internal": {
            "sluice/cxx/error.hpp",
            "sluice/cxx/span.hpp",
            "sluice/cxx/expected.hpp",
            "sluice/cxx/types.hpp",
            "sluice/cxx/config.hpp",
            "sluice/cxx/op.hpp",
            "sluice/cxx/engine.hpp",
            "sluice/cxx/gate.hpp",
            "sluice/cxx/lane.hpp",
            "sluice/cxx/cq.hpp",
            "sluice/cxx/committer.hpp",
            "sluice/cxx/group.hpp",
            "sluice/cxx/timer.hpp",
        },
        "std": set(),
    },
    "include/sluice/cxx/coro/core.hpp": {
        "rank": 9,
        "internal": {
            "sluice/cxx/error.hpp",
            "sluice/cxx/types.hpp",
        },
        "std": {
            "atomic",
            "cassert",
            "coroutine",
            "cstddef",
            "cstdint",
            "memory",
            "new",
            "type_traits",
            "utility",
        },
    },
    "include/sluice/cxx/coro/cancel.hpp": {
        "rank": 10,
        "internal": {
            "sluice/cxx/coro/core.hpp",
        },
        "std": {
            "atomic",
            "cassert",
            "coroutine",
            "cstddef",
            "cstdint",
            "type_traits",
            "utility",
        },
    },
    "include/sluice/cxx/coro/task.hpp": {
        "rank": 11,
        "internal": {
            "sluice/cxx/coro/cancel.hpp",
            "sluice/cxx/engine.hpp",
        },
        "std": {
            "atomic",
            "cassert",
            "coroutine",
            "cstddef",
            "cstdint",
            "memory",
            "new",
            "tuple",
            "type_traits",
            "utility",
        },
    },
    "include/sluice/cxx/coro/schedulers.hpp": {
        "rank": 12,
        "internal": {
            "sluice/cxx/coro/task.hpp",
            "sluice/cxx/cq.hpp",
            "sluice/cxx/engine.hpp",
        },
        "std": {
            "atomic",
            "cassert",
            "coroutine",
            "cstddef",
            "cstdint",
            "type_traits",
            "utility",
        },
    },
    "include/sluice/cxx/coro/awaiters.hpp": {
        "rank": 13,
        "internal": {
            "sluice/cxx/coro/schedulers.hpp",
            "sluice/cxx/committer.hpp",
            "sluice/cxx/gate.hpp",
            "sluice/cxx/group.hpp",
            "sluice/cxx/lane.hpp",
        },
        "std": {
            "atomic",
            "cassert",
            "coroutine",
            "cstddef",
            "cstdint",
            "type_traits",
            "utility",
        },
    },
    "include/sluice/cxx/coro/structured.hpp": {
        "rank": 14,
        "internal": {
            "sluice/cxx/coro/awaiters.hpp",
        },
        "std": {
            "atomic",
            "cassert",
            "coroutine",
            "cstddef",
            "cstdint",
            "memory",
            "new",
            "tuple",
            "type_traits",
            "utility",
        },
    },
    "include/sluice/cxx/coro/manual_pull.hpp": {
        "rank": 14,
        "internal": {
            "sluice/cxx/coro/awaiters.hpp",
            "sluice/cxx/committer.hpp",
        },
        "std": {
            "atomic",
            "cassert",
            "coroutine",
            "cstddef",
            "cstdint",
            "memory",
            "type_traits",
            "utility",
        },
    },
    "include/sluice/cxx/coro/timer.hpp": {
        "rank": 14,
        "internal": {
            "sluice/cxx/coro/awaiters.hpp",
            "sluice/cxx/timer.hpp",
        },
        "std": {
            "atomic",
            "cassert",
            "coroutine",
            "cstddef",
            "cstdint",
            "type_traits",
            "utility",
        },
    },
    "include/sluice/cxx/coro.hpp": {
        "rank": 15,
        "internal": {
            "sluice/cxx.hpp",
            "sluice/cxx/coro/core.hpp",
            "sluice/cxx/coro/cancel.hpp",
            "sluice/cxx/coro/task.hpp",
            "sluice/cxx/coro/schedulers.hpp",
            "sluice/cxx/coro/awaiters.hpp",
            "sluice/cxx/coro/structured.hpp",
            "sluice/cxx/coro/manual_pull.hpp",
            "sluice/cxx/coro/timer.hpp",
        },
        "std": set(),
    },
    "include/sluice/cxx/std_compat.hpp": {
        "rank": 9,
        "internal": {
            "sluice/cxx/expected.hpp",
            "sluice/cxx/span.hpp",
        },
        "std": {
            "expected",
            "ranges",
            "span",
            "type_traits",
            "utility",
            "version",
        },
    },
    "include/sluice/execution/core.hpp": {
        "rank": 9,
        "internal": {
            "sluice/cxx/error.hpp",
            "sluice/cxx/expected.hpp",
            "sluice/cxx/types.hpp",
        },
        "std": {
            "atomic",
            "cassert",
            "cstddef",
            "cstdint",
            "memory",
            "new",
            "tuple",
            "type_traits",
            "utility",
            "version",
        },
    },
    "include/sluice/execution/cq_dispatcher.hpp": {
        "rank": 10,
        "internal": {
            "sluice/cxx/cq.hpp",
            "sluice/execution/core.hpp",
        },
        "std": {
            "atomic",
            "cassert",
            "cstddef",
            "cstdint",
            "utility",
        },
    },
    "include/sluice/execution/senders.hpp": {
        "rank": 11,
        "internal": {
            "sluice/cxx/engine.hpp",
            "sluice/cxx/gate.hpp",
            "sluice/cxx/lane.hpp",
            "sluice/cxx/timer.hpp",
            "sluice/execution/core.hpp",
            "sluice/execution/cq_dispatcher.hpp",
        },
        "std": {
            "cstddef",
            "cstdint",
            "type_traits",
            "utility",
        },
    },
    "include/sluice/execution/combinators.hpp": {
        "rank": 12,
        "internal": {
            "sluice/execution/core.hpp",
            "sluice/execution/senders.hpp",
        },
        "std": {
            "atomic",
            "cassert",
            "cstddef",
            "cstdint",
            "tuple",
            "type_traits",
            "utility",
        },
    },
    "include/sluice/execution/scope.hpp": {
        "rank": 13,
        "internal": {
            "sluice/cxx/group.hpp",
            "sluice/execution/combinators.hpp",
            "sluice/execution/core.hpp",
        },
        "std": {
            "atomic",
            "cassert",
            "cstddef",
            "cstdint",
            "new",
            "type_traits",
            "utility",
        },
    },
    "include/sluice/execution/algorithms.hpp": {
        "rank": 14,
        "internal": {
            "sluice/execution/combinators.hpp",
            "sluice/execution/core.hpp",
            "sluice/execution/senders.hpp",
        },
        "std": {
            "atomic",
            "cstdint",
            "tuple",
            "type_traits",
            "utility",
        },
    },
    "include/sluice/execution.hpp": {
        "rank": 15,
        "internal": {
            "sluice/cxx.hpp",
            "sluice/execution/core.hpp",
            "sluice/execution/cq_dispatcher.hpp",
            "sluice/execution/senders.hpp",
            "sluice/execution/combinators.hpp",
            "sluice/execution/scope.hpp",
            "sluice/execution/algorithms.hpp",
        },
        "std": set(),
    },
    "include/sluice/execution_coro.hpp": {
        "rank": 16,
        "internal": {
            "sluice/cxx/coro/task.hpp",
            "sluice/execution/core.hpp",
        },
        "std": {
            "atomic",
            "coroutine",
            "tuple",
            "type_traits",
            "utility",
        },
    },
}

OPT_IN_EXCEPTION_HEADERS = {
    "include/sluice/cxx/exceptions.hpp": {
        "rank": 2,
        "internal": {
            "sluice/cxx/error.hpp",
            "sluice/cxx/expected.hpp",
        },
        "std": {"new", "string", "system_error", "type_traits", "utility"},
    },
    "include/sluice/cxx/coro_exceptions.hpp": {
        "rank": 16,
        "internal": {
            "sluice/cxx/coro.hpp",
            "sluice/cxx/exceptions.hpp",
        },
        "std": {"cassert", "coroutine", "exception", "type_traits", "utility"},
    },
}

ASIO_DAG_HEADERS = {
    "include/sluice/asio/executor.hpp": {
        "rank": 0,
        "allowed_internal": {"sluice/sluice.hpp", "sluice/cxx/engine.hpp"},
        "forbidden_internal": {"sluice/cxx.hpp"},
    },
    "include/sluice/asio/legacy_ops.hpp": {
        "rank": 1,
        "allowed_internal": {
            "sluice/asio/executor.hpp",
            "sluice/cxx/gate.hpp",
            "sluice/cxx/lane.hpp",
        },
        "forbidden_internal": {"sluice/cxx.hpp"},
    },
    "include/sluice/asio/cq_bridge.hpp": {
        "rank": 2,
        "allowed_internal": {
            "sluice/asio/executor.hpp",
            "sluice/cxx/cq.hpp",
        },
        "forbidden_internal": {"sluice/cxx.hpp"},
    },
    "include/sluice/asio/ops.hpp": {
        "rank": 3,
        "allowed_internal": {
            "sluice/asio/cq_bridge.hpp",
            "sluice/cxx/committer.hpp",
            "sluice/cxx/group.hpp",
        },
        "forbidden_internal": {"sluice/cxx.hpp"},
    },
    "include/sluice/asio/parity.hpp": {
        "rank": 4,
        "allowed_internal": {
            "sluice/asio/ops.hpp",
            "sluice/cxx/timer.hpp",
        },
        "forbidden_internal": {"sluice/cxx.hpp"},
    },
    "include/sluice/asio.hpp": {
        "rank": 5,
        "allowed_internal": {
            "sluice/sluice.hpp",
            "sluice/cxx.hpp",
            "sluice/asio/executor.hpp",
            "sluice/asio/legacy_ops.hpp",
            "sluice/asio/cq_bridge.hpp",
            "sluice/asio/ops.hpp",
            "sluice/asio/parity.hpp",
        },
        "forbidden_internal": set(),
    },
}

COMMON_FORBIDDEN_HEADERS = {
    "string_view",
    "vector",
    "deque",
    "list",
    "map",
    "unordered_map",
    "set",
    "functional",
    "iostream",
    "sstream",
    "fstream",
    "stdexcept",
    "typeinfo",
    "mutex",
    "thread",
    "condition_variable",
    "stop_token",
    "future",
    "chrono",
    "algorithm",
    "optional",
    "variant",
    "any",
    "regex",
    "concepts",
    "asio.hpp",
    "sluice/asio.hpp",
    "sluice/sluice.hpp",
    "windows.h",
    "winsock2.h",
    "ws2tcpip.h",
    "unistd.h",
    "pthread.h",
    "sys/socket.h",
    "netinet/in.h",
    "arpa/inet.h",
}

CORE_FORBIDDEN_HEADERS = COMMON_FORBIDDEN_HEADERS | {
    "exception",
    "string",
    "system_error",
    "sluice/cxx/exceptions.hpp",
    "sluice/cxx/coro_exceptions.hpp",
}

OPT_IN_FORBIDDEN_HEADERS = COMMON_FORBIDDEN_HEADERS

C_STD_ALLOWED_IN_C_HEADER = {"stdbool.h", "stddef.h", "stdint.h"}


def splice_line_continuations(raw_text: str) -> tuple[str, list[int]]:
    """Splice C/C++ backslash-newline continuations while recording physical start line numbers."""
    normalized = raw_text.replace("\r\n", "\n").replace("\r", "\n")
    phys_lines = normalized.split("\n")
    if normalized.endswith("\n") and phys_lines and phys_lines[-1] == "":
        phys_lines.pop()
    logical_lines: list[str] = []
    line_map: list[int] = []
    i = 0
    n = len(phys_lines)
    while i < n:
        start_lineno = i + 1
        acc: list[str] = []
        while i < n:
            cur = phys_lines[i]
            if cur.endswith("\\"):
                acc.append(cur[:-1])
                i += 1
            else:
                acc.append(cur)
                i += 1
                break
        logical_lines.append("".join(acc))
        line_map.append(start_lineno)
    spliced = "\n".join(logical_lines) + ("\n" if logical_lines else "")
    return spliced, line_map


def _consume_pp_number(text: str, start: int) -> int:
    """Advance past a C++14+ preprocessing-number token (including digit separators)."""
    n = len(text)
    j = start
    while j < n:
        c = text[j]
        if c in ("e", "E", "p", "P") and j + 1 < n and text[j + 1] in ("+", "-"):
            j += 2
        elif c == "'" and j + 1 < n and (text[j + 1].isalnum() or text[j + 1] == "_"):
            j += 2
        elif c.isalnum() or c == "_" or c == ".":
            j += 1
        else:
            break
    return j


def _is_valid_raw_delim(delim: str) -> bool:
    if len(delim) > 16:
        return False
    for c in delim:
        if c in ("(", ")", "\\", " ", "\t", "\v", "\f", "\n", "\r"):
            return False
    return True


def lex_cxx_pp_lines(
    text: str, line_map: list[int] | None = None
) -> tuple[list[tuple[int, str, str]], str, str]:
    """
    Single-pass canonical C++ lexer (after line-continuation splicing):
    - Returns (pp_lines, comments_stripped, comments_and_literals_masked), where
      pp_lines is [(start_lineno, stripped_pp_line, masked_pp_line), ...].
    - Newlines inside block comments /* ... */ or raw string literals (R"d(...)d",
      u8R"d(...)d", etc.) only advance physical line mapping and do NOT start a
      new preprocessing directive / logical line boundary.
    - Handles C++14+ pp-numbers (including 0xFF'FFu / 0b1010'0101 / 1.5'0e+1),
      ordinary string literals, and character literals, preserving line counts.
    """
    pp_lines: list[tuple[int, str, str]] = []
    all_stripped: list[str] = []
    all_masked: list[str] = []
    cur_stripped: list[str] = []
    cur_masked: list[str] = []
    spliced_line_idx = 0

    def lineno_for(idx: int) -> int:
        if line_map and idx < len(line_map):
            return line_map[idx]
        if line_map:
            return line_map[-1] + (idx - len(line_map) + 1)
        return idx + 1

    cur_start_lineno = lineno_for(0)

    def append_pair(s: str, m: str) -> None:
        cur_stripped.append(s)
        cur_masked.append(m)
        all_stripped.append(s)
        all_masked.append(m)

    def finish_pp_line(emit_nl: bool) -> None:
        nonlocal spliced_line_idx, cur_start_lineno
        pp_lines.append((cur_start_lineno, "".join(cur_stripped), "".join(cur_masked)))
        cur_stripped.clear()
        cur_masked.clear()
        if emit_nl:
            all_stripped.append("\n")
            all_masked.append("\n")
            spliced_line_idx += 1
            cur_start_lineno = lineno_for(spliced_line_idx)

    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        nxt = text[i + 1] if i + 1 < n else ""

        # Top-level newline: ends current preprocessing directive / logical line
        if ch == "\n":
            finish_pp_line(emit_nl=True)
            i += 1
            continue

        # Block comment /* ... */ (internal newlines do not end directive)
        if ch == "/" and nxt == "*":
            append_pair("  ", "  ")
            i += 2
            while i < n:
                if text[i] == "*" and i + 1 < n and text[i + 1] == "/":
                    append_pair("  ", "  ")
                    i += 2
                    break
                if text[i] == "\n":
                    spliced_line_idx += 1
                    append_pair("\n", "\n")
                else:
                    append_pair(" ", " ")
                i += 1
            continue

        # Line comment // ...
        if ch == "/" and nxt == "/":
            append_pair("  ", "  ")
            i += 2
            while i < n and text[i] != "\n":
                append_pair(" ", " ")
                i += 1
            continue

        # C++14+ preprocessing-number token (consumes digit separators like 0xFF'FFu)
        if ch.isdigit() or (ch == "." and nxt.isdigit()):
            j = _consume_pp_number(text, i)
            tok = text[i:j]
            append_pair(tok, tok)
            i = j
            continue

        # Identifier (or raw string literal prefix R / uR / UR / LR / u8R)
        if ch.isalpha() or ch == "_":
            j = i + 1
            while j < n and (text[j].isalnum() or text[j] == "_"):
                j += 1
            ident = text[i:j]
            if ident in _RAW_STRING_PREFIXES and j < n and text[j] == '"':
                open_paren = text.find("(", j + 1)
                if open_paren != -1:
                    delim = text[j + 1 : open_paren]
                    if _is_valid_raw_delim(delim):
                        end_marker = ")" + delim + '"'
                        end_pos = text.find(end_marker, open_paren + 1)
                        end_idx = n if end_pos == -1 else end_pos + len(end_marker)
                        raw_lit = text[i:end_idx]
                        cur_stripped.append(raw_lit)
                        all_stripped.append(raw_lit)
                        # Preserve prefix (if any except R) + "" + matching newlines
                        mask_head = ident[:-1] + '""'
                        cur_masked.append(mask_head)
                        all_masked.append(mask_head)
                        for c in text[j + 1 : end_idx]:
                            if c == "\n":
                                spliced_line_idx += 1
                                cur_masked.append("\n")
                                all_masked.append("\n")
                            else:
                                cur_masked.append(" ")
                                all_masked.append(" ")
                        i = end_idx
                        continue
            append_pair(ident, ident)
            i = j
            continue

        # Ordinary string or character literal
        if ch == '"' or ch == "'":
            quote = ch
            append_pair(quote, quote)
            i += 1
            while i < n:
                c = text[i]
                if c == "\\" and i + 1 < n:
                    esc = text[i + 1]
                    cur_stripped.append(c)
                    cur_stripped.append(esc)
                    all_stripped.append(c)
                    all_stripped.append(esc)
                    m_c = "\n" if c == "\n" else " "
                    m_esc = "\n" if esc == "\n" else " "
                    cur_masked.append(m_c)
                    cur_masked.append(m_esc)
                    all_masked.append(m_c)
                    all_masked.append(m_esc)
                    if c == "\n":
                        spliced_line_idx += 1
                    if esc == "\n":
                        spliced_line_idx += 1
                    i += 2
                elif c == "\n":
                    # Malformed unescaped newline in ordinary literal; let top-level handle boundary
                    break
                elif c == quote:
                    append_pair(quote, quote)
                    i += 1
                    break
                else:
                    append_pair(c, " ")
                    i += 1
            continue

        append_pair(ch, ch)
        i += 1

    if cur_stripped or cur_masked:
        finish_pp_line(emit_nl=False)

    return pp_lines, "".join(all_stripped), "".join(all_masked)


def lex_cxx_strip_and_mask(text: str) -> tuple[str, str]:
    """
    Single-pass canonical C++ lexer (after line-continuation splicing):
    - Returns (comments_stripped, comments_and_literals_masked).
    """
    _, stripped, masked = lex_cxx_pp_lines(text)
    return stripped, masked


def strip_comments(text: str) -> str:
    """Strip C/C++ block and line comments while preserving line numbers and literals."""
    stripped, _ = lex_cxx_strip_and_mask(text)
    return stripped


def mask_string_and_char_literals(text: str) -> str:
    """Replace contents of C/C++ string (normal/raw) and char literals with spaces, preserving newlines."""
    _, masked = lex_cxx_strip_and_mask(text)
    return masked


def parse_direct_includes(
    rel_path: str, path: pathlib.Path, errors: list[str]
) -> tuple[list[tuple[int, str, str]], str, list[int]]:
    raw_text = path.read_text(encoding="utf-8")
    return parse_direct_includes_from_text(rel_path, raw_text, errors)


_PP_IF_INTEROP_RE = re.compile(r'^\s*#\s*if\s+SLUICE_EXEC_STD_INTEROP\s*$')
_PP_IF_ANY_RE = re.compile(r'^\s*#\s*(if|ifdef|ifndef)\b')
_PP_ELIF_ELSE_RE = re.compile(r'^\s*#\s*(elif|else)\b')
_PP_ENDIF_RE = re.compile(r'^\s*#\s*endif\b')

_EXEC_STD_INTEROP_OPT_IN_INCLUDES = {
    "execution",
    "stdexec/execution.hpp",
    "system_error",
}


def _extract_direct_includes(
    rel_path: str, pp_lines: list[tuple[int, str, str]], errors: list[str]
) -> list[tuple[int, str, str]]:
    out: list[tuple[int, str, str]] = []
    allow_interop_skip = rel_path in {
        "include/sluice/execution/core.hpp",
        "include/sluice/execution/combinators.hpp",
    }
    pp_stack: list[str] = []

    for lineno, line, _ in pp_lines:
        if allow_interop_skip:
            if _PP_IF_INTEROP_RE.match(line):
                pp_stack.append("interop_if")
                continue
            if _PP_IF_ANY_RE.match(line):
                pp_stack.append("other")
                continue
            if _PP_ELIF_ELSE_RE.match(line):
                if pp_stack and pp_stack[-1] == "interop_if":
                    pp_stack[-1] = "interop_else"
                continue
            if _PP_ENDIF_RE.match(line):
                if pp_stack:
                    pp_stack.pop()
                continue

        if ANY_INCLUDE_DIRECTIVE_RE.match(line):
            m = INCLUDE_RE.match(line)
            if not m:
                errors.append(
                    f"{rel_path}:{lineno}: unresolved or non-literal include directive: {line.strip()}"
                )
                continue
            inc = m.group(2)
            if (
                allow_interop_skip
                and "interop_if" in pp_stack
                and m.group(1) == "<"
                and inc in _EXEC_STD_INTEROP_OPT_IN_INCLUDES
            ):
                continue
            out.append((lineno, m.group(1), inc))
    return out


def parse_direct_includes_from_text(
    rel_path: str, raw_text: str, errors: list[str]
) -> tuple[list[tuple[int, str, str]], str, list[int]]:
    spliced, line_map = splice_line_continuations(raw_text)
    pp_lines, stripped, _ = lex_cxx_pp_lines(spliced, line_map)
    out = _extract_direct_includes(rel_path, pp_lines, errors)
    return out, stripped, line_map


def is_forbidden_include(lower_inc: str, forbidden_set: set[str]) -> bool:
    return (
        lower_inc in forbidden_set
        or lower_inc.startswith("asio/")
        or lower_inc.startswith("sys/")
        or lower_inc.startswith("netinet/")
        or lower_inc.startswith("arpa/")
    )


def check_header_text(
    rel_path: str,
    raw_text: str,
    spec: dict,
    all_known_headers: dict[str, dict],
    forbidden_set: set[str],
    *,
    forbid_exception_keywords: bool,
    require_noexcept_guard: bool,
    errors: list[str],
) -> None:
    spliced, line_map = splice_line_continuations(raw_text)
    pp_lines, stripped_text, _ = lex_cxx_pp_lines(spliced, line_map)

    direct_inc = _extract_direct_includes(rel_path, pp_lines, errors)

    seen_internal: set[str] = set()
    seen_std: set[str] = set()

    for lineno, delim, inc in direct_inc:
        if delim != "<":
            errors.append(
                f"{rel_path}:{lineno}: must use angle-bracket include, got \"{inc}\""
            )
        lower_inc = inc.lower()
        if is_forbidden_include(lower_inc, forbidden_set):
            errors.append(
                f"{rel_path}:{lineno}: forbidden direct include <{inc}>"
            )

        if inc.startswith("sluice/"):
            seen_internal.add(inc)
            if (
                inc.startswith("sluice/cxx/")
                or inc == "sluice/cxx.hpp"
                or inc.startswith("sluice/execution/")
                or inc == "sluice/execution.hpp"
            ):
                target_rel = f"include/{inc}"
                if target_rel not in all_known_headers:
                    errors.append(
                        f"{rel_path}:{lineno}: unknown internal header <{inc}>"
                    )
                elif all_known_headers[target_rel]["rank"] >= spec["rank"]:
                    errors.append(
                        f"{rel_path}:{lineno}: DAG rank violation including <{inc}> "
                        f"(rank {all_known_headers[target_rel]['rank']} >= {spec['rank']})"
                    )
        else:
            seen_std.add(inc)

    if seen_internal != spec["internal"]:
        errors.append(
            f"{rel_path}: internal include mismatch: "
            f"extra={sorted(seen_internal - spec['internal'])}, "
            f"missing={sorted(spec['internal'] - seen_internal)}"
        )
    if seen_std != spec["std"]:
        errors.append(
            f"{rel_path}: std include mismatch: "
            f"extra={sorted(seen_std - spec['std'])}, "
            f"missing={sorted(spec['std'] - seen_std)}"
        )

    if forbid_exception_keywords:
        for lineno, _, line in pp_lines:
            if line.lstrip().startswith("#"):
                dm = DEFINE_HEADER_RE.match(line)
                if not dm:
                    continue
                scan_line = line[dm.end():]
            else:
                scan_line = line
            m = CORE_FORBIDDEN_KW_RE.search(scan_line)
            if m:
                errors.append(
                    f"{rel_path}:{lineno}: core no-exception/no-rtti header contains '{m.group(1)}'"
                )

    if require_noexcept_guard:
        if not any(HASH_ERROR_RE.match(s) for _, s, _ in pp_lines):
            errors.append(f"{rel_path}: missing #error guard for -fno-exceptions")
        for macro in ("__cpp_exceptions", "__EXCEPTIONS", "_CPPUNWIND", "_HAS_EXCEPTIONS"):
            if macro not in stripped_text:
                errors.append(
                    f"{rel_path}: missing exception-detection macro '{macro}' in guard"
                )


def check_header_group(
    root: pathlib.Path,
    group_spec: dict[str, dict],
    all_known_headers: dict[str, dict],
    forbidden_set: set[str],
    *,
    forbid_exception_keywords: bool,
    require_noexcept_guard: bool,
    errors: list[str],
) -> None:
    for rel_path, spec in sorted(group_spec.items()):
        full_path = root / rel_path
        if not full_path.is_file():
            errors.append(f"Missing header: {rel_path}")
            continue

        raw_text = full_path.read_text(encoding="utf-8")
        check_header_text(
            rel_path,
            raw_text,
            spec,
            all_known_headers,
            forbidden_set,
            forbid_exception_keywords=forbid_exception_keywords,
            require_noexcept_guard=require_noexcept_guard,
            errors=errors,
        )


def run_self_tests() -> None:
    """In-memory regression checks for C++ lexer (pp-numbers, raw strings) and #define continuations."""
    dummy_spec = {"rank": 0, "internal": set(), "std": set()}
    all_headers = {**CORE_EXPECTED_HEADERS, **OPT_IN_EXCEPTION_HEADERS}

    def run_check(src: str) -> list[str]:
        errs: list[str] = []
        check_header_text(
            "self_test.hpp",
            src,
            dummy_spec,
            all_headers,
            CORE_FORBIDDEN_HEADERS,
            forbid_exception_keywords=True,
            require_noexcept_guard=False,
            errors=errs,
        )
        return errs

    # 1. Paired pp-number digit separators (hex 0xFF'FFu, binary 0b1010'0101, float 1.5'0e+1'2)
    pos_pp = (
        "inline constexpr unsigned kHex = 0xFF'FFu;\n"
        "inline constexpr unsigned kBin = 0b1010'0101u;\n"
        "inline constexpr double kFlt = 1.5'0e+1'2;\n"
        "inline constexpr const char* kMsg = \"must not throw\";\n"
    )
    assert run_check(pos_pp) == [], f"Unexpected error on pp-number positive: {run_check(pos_pp)}"

    neg_pp = pos_pp + "inline void bad() { throw 1; }\n"
    neg_pp_errs = run_check(neg_pp)
    assert len(neg_pp_errs) == 1 and "self_test.hpp:5:" in neg_pp_errs[0] and "'throw'" in neg_pp_errs[0], (
        f"Expected throw after 0xFF'FFu, got: {neg_pp_errs}"
    )

    # 2. Paired raw string literal with embedded quotes and // / /*
    pos_raw = (
        'inline constexpr const char* kRaw1 = R"delim(quote " and // not comment /* throw */)delim";\n'
        'inline constexpr const char* kRaw2 = u8R"x(line1 " // throw\nline2 /* catch */)x";\n'
    )
    assert run_check(pos_raw) == [], f"Unexpected error on raw string positive: {run_check(pos_raw)}"

    neg_raw = pos_raw + "inline void bad_raw() { throw 2; }\n"
    neg_raw_errs = run_check(neg_raw)
    assert len(neg_raw_errs) == 1 and "self_test.hpp:4:" in neg_raw_errs[0] and "'throw'" in neg_raw_errs[0], (
        f"Expected throw after raw string, got: {neg_raw_errs}"
    )

    # 3. #define with backslash line continuation (replacement body checked, directive/signature skipped)
    pos_define = (
        "#define SAFE_MSG(x) \\\n"
        '  "must not throw " #x\n'
    )
    assert run_check(pos_define) == [], f"Unexpected error on safe #define: {run_check(pos_define)}"

    neg_define = (
        "#define FAIL() \\\n"
        "  throw 0\n"
    )
    neg_def_errs = run_check(neg_define)
    assert len(neg_def_errs) == 1 and "self_test.hpp:1:" in neg_def_errs[0] and "'throw'" in neg_def_errs[0], (
        f"Expected throw in #define continuation, got: {neg_def_errs}"
    )

    # 4. Backslash-spliced macro #include directive must still be rejected
    neg_inc = "# \\\n  include MY_HEADER\n"
    neg_inc_errs = run_check(neg_inc)
    assert len(neg_inc_errs) == 1 and "unresolved or non-literal include directive" in neg_inc_errs[0], (
        f"Expected unresolved include error, got: {neg_inc_errs}"
    )

    # 5. Multiline raw string internal newlines must NOT create # directive boundaries
    pos_multiline_raw = (
        'inline constexpr const char* kDoc = R"(\n'
        '#include <vector>\n'
        ')";\n'
        '#define SAFE_RAW(x) \\\n'
        '    do { report(R"(ok:\n'
        ')" #x); } while (false)\n'
    )
    assert run_check(pos_multiline_raw) == [], (
        f"Unexpected error on multiline raw string positive: {run_check(pos_multiline_raw)}"
    )

    neg_multiline_raw_define = (
        '#define FAIL(x) \\\n'
        '    do { report(R"(invalid:\n'
        ')" #x); throw 0; } while (false)\n'
    )
    neg_mraw_errs = run_check(neg_multiline_raw_define)
    assert len(neg_mraw_errs) == 1 and "self_test.hpp:1:" in neg_mraw_errs[0] and "'throw'" in neg_mraw_errs[0], (
        f"Expected throw after multiline raw string in #define, got: {neg_mraw_errs}"
    )

    neg_after_raw_inc = pos_multiline_raw + "#include <vector>\n"
    neg_after_raw_errs = run_check(neg_after_raw_inc)
    assert any(
        "self_test.hpp:7: forbidden direct include <vector>" in e
        for e in neg_after_raw_errs
    ), f"Expected forbidden include after multiline raw string at line 7, got: {neg_after_raw_errs}"

    # 6. Core headers must reject <stop_token> and <exception>
    neg_stop_errs = run_check("#include <stop_token>\n")
    assert any("forbidden direct include <stop_token>" in e for e in neg_stop_errs), (
        f"Expected forbidden direct include <stop_token>, got: {neg_stop_errs}"
    )
    neg_exc_errs = run_check("#include <exception>\n")
    assert any("forbidden direct include <exception>" in e for e in neg_exc_errs), (
        f"Expected forbidden direct include <exception>, got: {neg_exc_errs}"
    )

    # 7. SLUICE_EXEC_STD_INTEROP conditional skip applies ONLY inside
    #    include/sluice/execution/core.hpp and include/sluice/execution/combinators.hpp
    def run_check_as(rel_path: str, src: str, spec_override: dict | None = None) -> list[str]:
        errs: list[str] = []
        check_header_text(
            rel_path,
            src,
            spec_override if spec_override is not None else dummy_spec,
            all_headers,
            CORE_FORBIDDEN_HEADERS,
            forbid_exception_keywords=True,
            require_noexcept_guard=False,
            errors=errs,
        )
        return errs

    interop_pos = (
        "#if SLUICE_EXEC_STD_INTEROP\n"
        "#  if defined(FOO)\n"
        "#    include <execution>\n"
        "#  else\n"
        "#    include <stdexec/execution.hpp>\n"
        "#  endif\n"
        "#  include <system_error>\n"
        "#endif\n"
    )
    for allowed_rel in (
        "include/sluice/execution/core.hpp",
        "include/sluice/execution/combinators.hpp",
    ):
        assert run_check_as(allowed_rel, interop_pos) == [], (
            f"Unexpected error on {allowed_rel} interop block: "
            f"{run_check_as(allowed_rel, interop_pos)}"
        )
    # Same block in any other header (including umbrella execution.hpp and senders.hpp) MUST fail
    for disallowed_rel in (
        "include/sluice/cxx/error.hpp",
        "include/sluice/execution.hpp",
        "include/sluice/execution/senders.hpp",
    ):
        other_errs = run_check_as(disallowed_rel, interop_pos)
        assert any("forbidden direct include <system_error>" in e for e in other_errs), (
            f"Expected forbidden <system_error> in {disallowed_rel}, got: {other_errs}"
        )
    # #else branch of #if SLUICE_EXEC_STD_INTEROP in core.hpp MUST still be checked
    interop_else_neg = (
        "#if SLUICE_EXEC_STD_INTEROP\n"
        "#  include <execution>\n"
        "#else\n"
        "#  include <system_error>\n"
        "#endif\n"
    )
    else_errs = run_check_as("include/sluice/execution/core.hpp", interop_else_neg)
    assert any("forbidden direct include <system_error>" in e for e in else_errs), (
        f"Expected forbidden <system_error> in #else branch, got: {else_errs}"
    )
    # Unallowlisted forbidden include even inside #if SLUICE_EXEC_STD_INTEROP MUST still fail
    interop_bad_neg = (
        "#if SLUICE_EXEC_STD_INTEROP\n"
        "#  include <vector>\n"
        "#endif\n"
    )
    bad_errs = run_check_as("include/sluice/execution/core.hpp", interop_bad_neg)
    assert any("forbidden direct include <vector>" in e for e in bad_errs), (
        f"Expected forbidden <vector> inside interop block, got: {bad_errs}"
    )
    # Outside #if SLUICE_EXEC_STD_INTEROP in core.hpp MUST fail
    outside_neg = interop_pos + "#include <execution>\n#include <system_error>\n"
    outside_errs = run_check_as("include/sluice/execution/core.hpp", outside_neg)
    assert any("forbidden direct include <system_error>" in e for e in outside_errs) and any(
        "std include mismatch" in e and "'execution'" in e for e in outside_errs
    ), f"Expected errors outside interop block, got: {outside_errs}"

    # 8. DAG rank violation across execution/*.hpp MUST be caught
    dag_neg_errs = run_check_as(
        "include/sluice/execution/core.hpp",
        "#include <sluice/execution/senders.hpp>\n",
        spec_override={"rank": 9, "internal": {"sluice/execution/senders.hpp"}, "std": set()},
    )
    assert any("DAG rank violation including <sluice/execution/senders.hpp>" in e for e in dag_neg_errs), (
        f"Expected DAG rank violation for execution/core.hpp -> execution/senders.hpp, got: {dag_neg_errs}"
    )


def check_repo(root: pathlib.Path) -> int:
    errors: list[str] = []

    all_headers = {**CORE_EXPECTED_HEADERS, **OPT_IN_EXCEPTION_HEADERS}
    cxx_dir = root / "include" / "sluice" / "cxx"
    actual_subheaders = {
        str(p.relative_to(root).as_posix())
        for p in sorted(cxx_dir.rglob("*.hpp"))
    }
    expected_subheaders = {
        k for k in all_headers if k.startswith("include/sluice/cxx/")
    }
    if actual_subheaders != expected_subheaders:
        errors.append(
            f"Unexpected subheaders in include/sluice/cxx/: "
            f"extra={sorted(actual_subheaders - expected_subheaders)}, "
            f"missing={sorted(expected_subheaders - actual_subheaders)}"
        )

    exec_dir = root / "include" / "sluice" / "execution"
    actual_exec_subheaders = {
        str(p.relative_to(root).as_posix())
        for p in sorted(exec_dir.rglob("*.hpp"))
    } if exec_dir.is_dir() else set()
    expected_exec_subheaders = {
        k for k in all_headers if k.startswith("include/sluice/execution/")
    }
    if actual_exec_subheaders != expected_exec_subheaders:
        errors.append(
            f"Unexpected subheaders in include/sluice/execution/: "
            f"extra={sorted(actual_exec_subheaders - expected_exec_subheaders)}, "
            f"missing={sorted(expected_exec_subheaders - actual_exec_subheaders)}"
        )

    check_header_group(
        root,
        CORE_EXPECTED_HEADERS,
        all_headers,
        CORE_FORBIDDEN_HEADERS,
        forbid_exception_keywords=True,
        require_noexcept_guard=False,
        errors=errors,
    )
    check_header_group(
        root,
        OPT_IN_EXCEPTION_HEADERS,
        all_headers,
        OPT_IN_FORBIDDEN_HEADERS,
        forbid_exception_keywords=False,
        require_noexcept_guard=True,
        errors=errors,
    )

    # Also check repo-internal transitive chain into sluice/sluice_c.h
    c_header = root / "include" / "sluice" / "sluice_c.h"
    if not c_header.is_file():
        errors.append("Missing include/sluice/sluice_c.h")
    else:
        c_inc, _, _ = parse_direct_includes("include/sluice/sluice_c.h", c_header, errors)
        for lineno, _, inc in c_inc:
            if inc not in C_STD_ALLOWED_IN_C_HEADER:
                errors.append(
                    f"include/sluice/sluice_c.h:{lineno}: unexpected include <{inc}>"
                )

    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1

    print(
        f"C++ include hygiene check passed across {len(all_headers)} headers "
        f"({len(CORE_EXPECTED_HEADERS)} core + {len(OPT_IN_EXCEPTION_HEADERS)} opt-in exception; "
        f"direct allowlist + DAG rank + 0 unresolved/forbidden includes)."
    )
    return 0


def check_asio_dag(root: pathlib.Path) -> int:
    errors: list[str] = []
    asio_dir = root / "include" / "sluice" / "asio"
    actual_sub = {
        str(p.relative_to(root).as_posix())
        for p in sorted(asio_dir.glob("*.hpp"))
    } if asio_dir.is_dir() else set()
    expected_sub = {
        k for k in ASIO_DAG_HEADERS if k.startswith("include/sluice/asio/")
    }
    if actual_sub != expected_sub:
        errors.append(
            f"Unexpected subheaders in include/sluice/asio/: "
            f"extra={sorted(actual_sub - expected_sub)}, "
            f"missing={sorted(expected_sub - actual_sub)}"
        )

    for rel_path, spec in ASIO_DAG_HEADERS.items():
        fpath = root / rel_path
        if not fpath.is_file():
            errors.append(f"Missing {rel_path}")
            continue
        direct_inc, _, _ = parse_direct_includes(rel_path, fpath, errors)
        seen_internal: set[str] = set()
        for lineno, _, inc in direct_inc:
            if inc.startswith("sluice/"):
                seen_internal.add(inc)
                if inc in spec["forbidden_internal"]:
                    errors.append(f"{rel_path}:{lineno}: forbidden include <{inc}>")
                target_key = f"include/{inc}"
                if target_key in ASIO_DAG_HEADERS:
                    if ASIO_DAG_HEADERS[target_key]["rank"] >= spec["rank"]:
                        errors.append(
                            f"{rel_path}:{lineno}: Asio DAG violation: "
                            f"{rel_path} (rank {spec['rank']}) includes {target_key} "
                            f"(rank {ASIO_DAG_HEADERS[target_key]['rank']})"
                        )
        missing_int = spec["allowed_internal"] - seen_internal
        extra_int = seen_internal - spec["allowed_internal"]
        if missing_int or extra_int:
            errors.append(
                f"{rel_path}: internal include mismatch: "
                f"extra={sorted(extra_int)}, missing={sorted(missing_int)}"
            )

    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1

    print(
        f"Asio DAG check passed across {len(ASIO_DAG_HEADERS)} headers "
        f"(5 sub-headers + umbrella; acyclic A0..A5; executor.hpp pruned of <sluice/cxx.hpp>)."
    )
    return 0


def main() -> int:
    default_root = pathlib.Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser(
        description="Verify direct #include allowlist and DAG hygiene of Sluice C++ headers."
    )
    parser.add_argument("--root", type=pathlib.Path, default=default_root)
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run only the built-in lexer and #define continuation self-tests.",
    )
    parser.add_argument(
        "--check-asio-dag",
        action="store_true",
        help="Also verify include/sluice/asio/*.hpp + asio.hpp acyclic DAG and pruning.",
    )
    args = parser.parse_args()
    run_self_tests()
    if args.self_test:
        print("C++ include hygiene script self-tests passed.")
        return 0
    rc = check_repo(args.root.resolve())
    if rc != 0:
        return rc
    if args.check_asio_dag:
        return check_asio_dag(args.root.resolve())
    return 0


if __name__ == "__main__":
    sys.exit(main())
