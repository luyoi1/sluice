#!/usr/bin/env python3
"""Zero-dependency CycloneDX 1.5 JSON SBOM generator for luyoi1/sluice.

Reads the canonical project version from CMakeLists.txt, emits a valid
CycloneDX 1.5 BOM declaring Sluice Core, its 6 opt-in modules, language
bindings, MIT license, and zero third-party runtime dependencies.
"""

from __future__ import annotations

import argparse
import datetime
import json
import pathlib
import re
import sys
import uuid


PROJECT_VERSION_RE = re.compile(
    r"project\s*\(\s*sluice\s+VERSION\s+([0-9]+\.[0-9]+\.[0-9]+(?:[-+][0-9A-Za-z.-]+)?)\b"
)

OPT_IN_MODULES = (
    (
        "sluice-micro",
        "Opt-in Sluice::micro sub-microsecond local scheduling and sharded byte cache module",
    ),
    (
        "sluice-net",
        "Opt-in Sluice::net non-blocking TCP/UDP/UDS coroutine I/O module (epoll/io_uring/kqueue/IOCP)",
    ),
    (
        "sluice-telemetry",
        "Opt-in Sluice::telemetry header-only Prometheus, OTLP, and Perfetto exporters",
    ),
    (
        "sluice-coro-ext",
        "Opt-in Sluice::coro_ext extended C++20 coroutine combinators and structured scopes",
    ),
    (
        "sluice-control",
        "Opt-in Sluice::control closed-loop adaptive admission and overload control module",
    ),
    (
        "sluice-ipc",
        "Opt-in Sluice::ipc shared-memory zero-copy SPSC ring and ByteGate/OrderedCommitter IPC bridge",
    ),
)

LANGUAGE_BINDINGS = (
    (
        "sluice-runtime",
        "pkg:pypi/sluice-runtime@{version}",
        "Zero-dependency CPython C11 binding and asyncio bridge for Sluice",
    ),
    (
        "sluice-sys",
        "pkg:cargo/sluice-sys@{version}",
        "Zero-dependency raw C99 FFI bindings for Sluice (SLUICE_1.0..1.10)",
    ),
    (
        "sluice",
        "pkg:cargo/sluice@{version}",
        "Safe RAII, Pin<OpFuture>, and optional Tokio AsyncFd bindings for Sluice",
    ),
    (
        "sluice-ipc",
        "pkg:cargo/sluice-ipc@{version}",
        "Pure-Rust zero-copy shared-memory SPSC ring and slab IPC bindings for Sluice",
    ),
    (
        "sluice-tower",
        "pkg:cargo/sluice-tower@{version}",
        "Tower/Axum ByteGate and TokenLane backpressure middleware layers for Sluice",
    ),
)


def extract_version(repo_root: pathlib.Path) -> str:
    cmake_path = repo_root / "CMakeLists.txt"
    text = cmake_path.read_text(encoding="utf-8")
    match = PROJECT_VERSION_RE.search(text)
    if not match:
        raise ValueError(f"failed to extract project(sluice VERSION ...) from {cmake_path}")
    return match.group(1)


def build_sbom(
    version: str,
    *,
    deterministic: bool = False,
) -> dict[str, object]:
    if deterministic:
        serial = "urn:uuid:00000000-0000-4000-8000-000000000000"
        timestamp = "1970-01-01T00:00:00Z"
    else:
        serial = f"urn:uuid:{uuid.uuid4()}"
        timestamp = (
            datetime.datetime.now(datetime.timezone.utc)
            .replace(microsecond=0)
            .isoformat()
            .replace("+00:00", "Z")
        )

    root_ref = f"pkg:github/luyoi1/sluice@{version}"
    mit_license = [{"license": {"id": "MIT"}}]

    components: list[dict[str, object]] = []
    dependencies: list[dict[str, object]] = [{"ref": root_ref, "dependsOn": []}]

    for mod_name, mod_desc in OPT_IN_MODULES:
        bom_ref = f"pkg:github/luyoi1/sluice@{version}#{mod_name}"
        components.append(
            {
                "type": "library",
                "bom-ref": bom_ref,
                "name": mod_name,
                "version": version,
                "scope": "optional",
                "description": mod_desc,
                "licenses": mit_license,
                "purl": bom_ref,
            }
        )
        dependencies.append({"ref": bom_ref, "dependsOn": [root_ref]})

    for bind_name, purl_tmpl, bind_desc in LANGUAGE_BINDINGS:
        bom_ref = purl_tmpl.format(version=version)
        components.append(
            {
                "type": "library",
                "bom-ref": bom_ref,
                "name": bind_name,
                "version": version,
                "scope": "optional",
                "description": bind_desc,
                "licenses": mit_license,
                "purl": bom_ref,
            }
        )
        dep_list = [root_ref]
        if bind_name == "sluice":
            dep_list.append(f"pkg:cargo/sluice-sys@{version}")
        dependencies.append({"ref": bom_ref, "dependsOn": dep_list})

    return {
        "bomFormat": "CycloneDX",
        "specVersion": "1.5",
        "serialNumber": serial,
        "version": 1,
        "metadata": {
            "timestamp": timestamp,
            "tools": {
                "components": [
                    {
                        "type": "application",
                        "name": "sluice-generate-sbom",
                        "version": version,
                    }
                ]
            },
            "component": {
                "type": "library",
                "bom-ref": root_ref,
                "group": "luyoi1",
                "name": "sluice",
                "version": version,
                "description": (
                    "Deterministic concurrency, hard memory backpressure, and lock-free "
                    "completion queue runtime (C99 ABI + header-only C++17/20 API)"
                ),
                "licenses": mit_license,
                "purl": root_ref,
                "externalReferences": [
                    {
                        "type": "vcs",
                        "url": "https://github.com/luyoi1/sluice",
                    },
                    {
                        "type": "website",
                        "url": "https://github.com/luyoi1/sluice",
                    },
                ],
                "properties": [
                    {
                        "name": "sluice:third_party_runtime_dependencies",
                        "value": "0",
                    },
                    {
                        "name": "sluice:abi_soversion",
                        "value": "1",
                    },
                ],
            },
        },
        "components": components,
        "dependencies": dependencies,
    }


def validate_sbom(doc: dict[str, object], expected_version: str) -> None:
    if doc.get("bomFormat") != "CycloneDX":
        raise AssertionError(f"unexpected bomFormat: {doc.get('bomFormat')!r}")
    if doc.get("specVersion") != "1.5":
        raise AssertionError(f"unexpected specVersion: {doc.get('specVersion')!r}")
    if doc.get("version") != 1:
        raise AssertionError(f"unexpected version: {doc.get('version')!r}")
    serial = doc.get("serialNumber")
    if not isinstance(serial, str) or not serial.startswith("urn:uuid:"):
        raise AssertionError(f"invalid serialNumber: {serial!r}")

    metadata = doc.get("metadata")
    if not isinstance(metadata, dict):
        raise AssertionError("missing metadata object")
    root_comp = metadata.get("component")
    if not isinstance(root_comp, dict):
        raise AssertionError("missing metadata.component")
    if root_comp.get("name") != "sluice" or root_comp.get("version") != expected_version:
        raise AssertionError(f"root component mismatch: {root_comp!r}")
    if root_comp.get("licenses") != [{"license": {"id": "MIT"}}]:
        raise AssertionError(f"unexpected license: {root_comp.get('licenses')!r}")

    deps = doc.get("dependencies")
    if not isinstance(deps, list) or not deps:
        raise AssertionError("missing dependencies graph")
    root_ref = root_comp.get("bom-ref")
    root_dep_entries = [d for d in deps if isinstance(d, dict) and d.get("ref") == root_ref]
    if len(root_dep_entries) != 1 or root_dep_entries[0].get("dependsOn") != []:
        raise AssertionError(f"core must have zero runtime dependencies: {root_dep_entries!r}")

    comps = doc.get("components")
    if not isinstance(comps, list) or len(comps) != len(OPT_IN_MODULES) + len(LANGUAGE_BINDINGS):
        raise AssertionError(f"unexpected component count: {len(comps) if isinstance(comps, list) else None}")


def run_self_test(repo_root: pathlib.Path) -> int:
    ver = extract_version(repo_root)
    doc = build_sbom(ver, deterministic=True)
    raw = json.dumps(doc, indent=2, sort_keys=False)
    parsed = json.loads(raw)
    validate_sbom(parsed, ver)

    # Negative control: mutated non-empty core dependency must be rejected.
    bad_doc = json.loads(raw)
    bad_doc["dependencies"][0]["dependsOn"] = ["pkg:generic/unexpected@1.0.0"]
    caught = False
    try:
        validate_sbom(bad_doc, ver)
    except AssertionError:
        caught = True
    if not caught:
        print("FAIL: self-test negative control did not catch non-empty core dependency", file=sys.stderr)
        return 1

    print(
        f"PASS: generate_sbom.py --self-test (CycloneDX 1.5, version={ver}, "
        f"components={len(parsed['components'])}, core_deps=0)"
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    default_root = pathlib.Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(
        description="Generate a zero-dependency CycloneDX 1.5 JSON SBOM for luyoi1/sluice."
    )
    parser.add_argument(
        "--repo-root",
        type=pathlib.Path,
        default=default_root,
        help="Path to the Sluice repository root",
    )
    parser.add_argument(
        "--version",
        default="",
        help="Override version string (defaults to CMakeLists.txt project VERSION)",
    )
    parser.add_argument(
        "--output",
        default="-",
        help="Output JSON file path, or '-' for stdout (default: '-')",
    )
    parser.add_argument(
        "--deterministic",
        action="store_true",
        help="Use fixed serialNumber and epoch timestamp for reproducible output",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run built-in CycloneDX 1.5 validation and negative-control self-tests",
    )
    args = parser.parse_args(argv)

    repo_root = args.repo_root.resolve()
    if args.self_test:
        return run_self_test(repo_root)

    version = args.version.strip() or extract_version(repo_root)
    doc = build_sbom(version, deterministic=args.deterministic)
    validate_sbom(doc, version)
    payload = json.dumps(doc, indent=2) + "\n"

    if args.output == "-":
        sys.stdout.write(payload)
    else:
        out_path = pathlib.Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(payload, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
