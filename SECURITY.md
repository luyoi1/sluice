# Security Policy

## Supported Versions

Sluice maintains security and memory-safety fixes for the current minor release branch and the upcoming `1.0.x` LTS line once released:

| Version | Supported |
| :--- | :--- |
| `0.13.x` (current stabilization release) | Yes |
| `<= 0.12.x` | No (upgrade to `0.13.x`) |

## Reporting a Vulnerability

Please **do not** report security vulnerabilities (memory safety issues, use-after-free, buffer overflows, integer overflows, HTTP/protocol parser smuggling, ABI corruption, or denial-of-service bugs) via public GitHub Issues or Pull Requests.

Instead, report privately through **GitHub Security Advisories**:

- Open a private report at: https://github.com/luyoi1/sluice/security/advisories/new

Please include as much of the following as possible:

- Affected component (`src/core`, `modules/net`, `modules/telemetry`, `modules/micro`, `modules/coro_ext`, `modules/control`, `bindings/python`, `bindings/rust`, or build/packaging).
- Sluice version / commit SHA, OS, compiler, and CMake flags.
- Minimal reproducer (or libFuzzer crash input / sanitizer stack trace).
- Potential impact and suggested mitigation (if known).

## Response Timeline

- **Acknowledgment**: Within 72 hours of receiving a private report.
- **Triage & Fix Plan**: Within 7 days for confirmed memory-safety or parser vulnerabilities.
- **Coordinated Disclosure**: A fix, regression test, and advisory will be coordinated with the reporter before public disclosure.

## Scope & Security Hardening

Sluice Core (`libsluice`) and all opt-in modules are built with zero third-party runtime dependencies, hardened with:

- AddressSanitizer, UndefinedBehaviorSanitizer, and ThreadSanitizer CI matrices.
- 7 dual-mode libFuzzer / ClusterFuzzLite harnesses (`tests/fuzz/`, `modules/telemetry/fuzz/`, `modules/net/fuzz/`).
- 15 exhaustive BFS state-space model checkers (`formal/`, `modules/*/formal/`).
- Strict symbol visibility (`-fvisibility=hidden`), exact export whitelists (`cmake/exports_whitelist.txt`, `cmake/sluice.lds`, `cmake/sluice.def`), and structural `libabigail` (`abidiff`) ABI checks.
