#ifndef SLUICE_CORE_USDT_PROBES_H
#define SLUICE_CORE_USDT_PROBES_H

/*
 * Opt-in Linux USDT (Userland Statically Defined Tracing) control-plane probes.
 *
 * Activated only when SLUICE_ENABLE_USDT=ON on Linux with <sys/sdt.h> present.
 * Emits zero-overhead .note.stapsdt ELF notes with provider name `sluice` and
 * NO writable `_semaphore` globals (preserving audit_symbols.sh clean .data/.bss
 * and exact 100-symbol ABI whitelist).
 *
 * Placement rule: ONLY on low-frequency control-plane / anomaly paths, never on
 * per-task hot paths.
 */

#if defined(SLUICE_ENABLE_USDT) && defined(__linux__)

#include <cstdint>
#include <sys/sdt.h>

#if defined(__clang__)
#define SLUICE_USDT_DIAG_PUSH _Pragma("clang diagnostic push") \
    _Pragma("clang diagnostic ignored \"-Wc++20-extensions\"") \
    _Pragma("clang diagnostic ignored \"-Wgnu-zero-variadic-macro-arguments\"")
#define SLUICE_USDT_DIAG_POP _Pragma("clang diagnostic pop")
#else
#define SLUICE_USDT_DIAG_PUSH
#define SLUICE_USDT_DIAG_POP
#endif

#define SLUICE_USDT_PROBE1(name, a1)                                              \
    do {                                                                          \
        SLUICE_USDT_DIAG_PUSH                                                     \
        DTRACE_PROBE1(sluice, name, static_cast<uint64_t>(a1));                   \
        SLUICE_USDT_DIAG_POP                                                      \
    } while (0)

#define SLUICE_USDT_PROBE2(name, a1, a2)                                          \
    do {                                                                          \
        SLUICE_USDT_DIAG_PUSH                                                     \
        DTRACE_PROBE2(sluice, name, static_cast<uint64_t>(a1),                    \
                      static_cast<uint64_t>(a2));                                 \
        SLUICE_USDT_DIAG_POP                                                      \
    } while (0)

#define SLUICE_USDT_PROBE3(name, a1, a2, a3)                                      \
    do {                                                                          \
        SLUICE_USDT_DIAG_PUSH                                                     \
        DTRACE_PROBE3(sluice, name, static_cast<uint64_t>(a1),                    \
                      static_cast<uint64_t>(a2), static_cast<uint64_t>(a3));      \
        SLUICE_USDT_DIAG_POP                                                      \
    } while (0)

#define SLUICE_USDT_PROBE4(name, a1, a2, a3, a4)                                  \
    do {                                                                          \
        SLUICE_USDT_DIAG_PUSH                                                     \
        DTRACE_PROBE4(sluice, name, static_cast<uint64_t>(a1),                    \
                      static_cast<uint64_t>(a2), static_cast<uint64_t>(a3),       \
                      static_cast<uint64_t>(a4));                                 \
        SLUICE_USDT_DIAG_POP                                                      \
    } while (0)

#else /* !(defined(SLUICE_ENABLE_USDT) && defined(__linux__)) */

#define SLUICE_USDT_PROBE1(name, a1) ((void)0)
#define SLUICE_USDT_PROBE2(name, a1, a2) ((void)0)
#define SLUICE_USDT_PROBE3(name, a1, a2, a3) ((void)0)
#define SLUICE_USDT_PROBE4(name, a1, a2, a3, a4) ((void)0)

#endif

#endif /* SLUICE_CORE_USDT_PROBES_H */
