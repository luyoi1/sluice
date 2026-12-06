#!/usr/bin/env python3
"""
Checks direct #include allowlists, acyclic DAG order, and absence of forbidden
C++/Asio/OS-network headers across all 13 Sluice Phase 1 C++ public headers.
Standard library internal transitive includes (e.g. inside <span>) are NOT constrained.
"""

import argparse
import pathlib
import re
import sys

INCLUDE_RE = re.compile(r'^\s*#\s*include\s*([<"])([^>"]+)[>"]')

# Exact topological rank and direct #include allowlist matching CPP_API_SPEC_v1.md §2.1
EXPECTED_HEADERS = {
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
        "std": {"cassert", "cstddef", "cstdint", "cstring", "type_traits"},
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
        "std": {"cassert", "cstdint", "utility"},
    },
    "include/sluice/cxx/lane.hpp": {
        "rank": 5,
        "internal": {
            "sluice/cxx/config.hpp",
            "sluice/cxx/engine.hpp",
            "sluice/cxx/op.hpp",
        },
        "std": {"cassert", "cstdint", "memory", "type_traits", "utility"},
    },
    "include/sluice/cxx/cq.hpp": {
        "rank": 6,
        "internal": {
            "sluice/cxx/config.hpp",
            "sluice/cxx/gate.hpp",
        },
        "std": {"atomic", "cassert", "cstddef", "cstdint", "utility"},
    },
    "include/sluice/cxx/committer.hpp": {
        "rank": 7,
        "internal": {
            "sluice/cxx/cq.hpp",
            "sluice/cxx/engine.hpp",
        },
        "std": {"cassert", "cstdint", "utility"},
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
        },
        "std": set(),
    },
}

FORBIDDEN_HEADERS = {
    "string",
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
    "system_error",
    "exception",
    "typeinfo",
    "mutex",
    "thread",
    "condition_variable",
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

C_STD_ALLOWED_IN_C_HEADER = {"stdbool.h", "stddef.h", "stdint.h"}


def parse_direct_includes(path: pathlib.Path) -> list[tuple[int, str, str]]:
    out: list[tuple[int, str, str]] = []
    with open(path, "r", encoding="utf-8") as f:
        for lineno, line in enumerate(f, start=1):
            m = INCLUDE_RE.match(line)
            if m:
                out.append((lineno, m.group(1), m.group(2)))
    return out


def check_repo(root: pathlib.Path) -> int:
    errors: list[str] = []

    cxx_dir = root / "include" / "sluice" / "cxx"
    actual_subheaders = {
        f"include/sluice/cxx/{p.name}"
        for p in sorted(cxx_dir.glob("*.hpp"))
    }
    expected_subheaders = {
        k for k in EXPECTED_HEADERS if k.startswith("include/sluice/cxx/")
    }
    if actual_subheaders != expected_subheaders:
        errors.append(
            f"Unexpected subheaders in include/sluice/cxx/: "
            f"extra={sorted(actual_subheaders - expected_subheaders)}, "
            f"missing={sorted(expected_subheaders - actual_subheaders)}"
        )

    for rel_path, spec in sorted(EXPECTED_HEADERS.items()):
        full_path = root / rel_path
        if not full_path.is_file():
            errors.append(f"Missing header: {rel_path}")
            continue

        direct_inc = parse_direct_includes(full_path)
        seen_internal: set[str] = set()
        seen_std: set[str] = set()

        for lineno, delim, inc in direct_inc:
            if delim != "<":
                errors.append(
                    f"{rel_path}:{lineno}: must use angle-bracket include, got \"{inc}\""
                )
            lower_inc = inc.lower()
            if (
                lower_inc in FORBIDDEN_HEADERS
                or lower_inc.startswith("asio/")
                or lower_inc.startswith("sys/")
                or lower_inc.startswith("netinet/")
                or lower_inc.startswith("arpa/")
            ):
                errors.append(
                    f"{rel_path}:{lineno}: forbidden direct include <{inc}>"
                )

            if inc.startswith("sluice/"):
                seen_internal.add(inc)
                if inc.startswith("sluice/cxx/"):
                    target_rel = f"include/{inc}"
                    if target_rel not in EXPECTED_HEADERS:
                        errors.append(
                            f"{rel_path}:{lineno}: unknown internal header <{inc}>"
                        )
                    elif EXPECTED_HEADERS[target_rel]["rank"] >= spec["rank"]:
                        errors.append(
                            f"{rel_path}:{lineno}: DAG rank violation including <{inc}> "
                            f"(rank {EXPECTED_HEADERS[target_rel]['rank']} >= {spec['rank']})"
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

    # Also check repo-internal transitive chain into sluice/sluice_c.h
    c_header = root / "include" / "sluice" / "sluice_c.h"
    if not c_header.is_file():
        errors.append("Missing include/sluice/sluice_c.h")
    else:
        for lineno, _, inc in parse_direct_includes(c_header):
            if inc not in C_STD_ALLOWED_IN_C_HEADER:
                errors.append(
                    f"include/sluice/sluice_c.h:{lineno}: unexpected include <{inc}>"
                )

    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1

    print(
        f"C++ include hygiene check passed across {len(EXPECTED_HEADERS)} headers "
        f"(direct allowlist + DAG rank + 0 forbidden/Asio/OS-network includes)."
    )
    return 0


def main() -> int:
    default_root = pathlib.Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser(
        description="Verify direct #include allowlist and DAG hygiene of Sluice C++ headers."
    )
    parser.add_argument("--root", type=pathlib.Path, default=default_root)
    args = parser.parse_args()
    return check_repo(args.root.resolve())


if __name__ == "__main__":
    sys.exit(main())
