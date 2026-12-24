#ifndef SLUICE_CORE_TEST_HOOKS_H
#define SLUICE_CORE_TEST_HOOKS_H

#if defined(SLUICE_ENABLE_TEST_HOOKS)

#include <cstdint>

#if defined(_WIN32)

#include <atomic>
#include <cstring>

#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>

namespace sluice {
namespace core {

template <typename Fn>
inline Fn lookup_win32_test_hook(std::atomic<void*>& cache, const char* name) noexcept {
    void* const not_found = reinterpret_cast<void*>(static_cast<uintptr_t>(1));
    void* raw = cache.load(std::memory_order_acquire);
    if (raw == nullptr) {
        HMODULE host = ::GetModuleHandleW(nullptr);
        FARPROC proc = (host != nullptr) ? ::GetProcAddress(host, name) : nullptr;
        void* resolved = nullptr;
        if (proc != nullptr) {
            static_assert(sizeof(resolved) == sizeof(proc), "FARPROC pointer size mismatch");
            std::memcpy(&resolved, &proc, sizeof(resolved));
        } else {
            resolved = not_found;
        }
        cache.store(resolved, std::memory_order_release);
        raw = resolved;
    }
    if (raw == not_found) {
        return nullptr;
    }
    Fn fn = nullptr;
    static_assert(sizeof(fn) == sizeof(raw), "function pointer size mismatch");
    std::memcpy(&fn, &raw, sizeof(fn));
    return fn;
}

} // namespace core
} // namespace sluice

#define SLUICE_DECLARE_TEST_HOOK(ret_type, name, params)                                   \
    namespace sluice {                                                                     \
    namespace core {                                                                       \
    using hook_fn_##name##_t = ret_type (*) params;                                        \
    inline hook_fn_##name##_t get_hook_##name() noexcept {                                 \
        static std::atomic<void*> s_cache{nullptr};                                        \
        return lookup_win32_test_hook<hook_fn_##name##_t>(s_cache, #name);                 \
    }                                                                                      \
    } /* namespace core */                                                                 \
    } /* namespace sluice */

#define SLUICE_GET_TEST_HOOK(name) (::sluice::core::get_hook_##name())

#else /* !defined(_WIN32) */

#if defined(__APPLE__)
#define SLUICE_WEAK_HOOK __attribute__((weak_import))
#else
#define SLUICE_WEAK_HOOK __attribute__((weak))
#endif

#define SLUICE_DECLARE_TEST_HOOK(ret_type, name, params)                                   \
    extern "C" SLUICE_WEAK_HOOK ret_type name params;

#define SLUICE_GET_TEST_HOOK(name) (&::name)

#endif /* defined(_WIN32) */

/*
 * Dedicated test-only fault-injection hooks shared across core TUs and test drivers.
 * Platform resolution:
 * - Linux/ELF: weak undefined extern "C" symbols resolved from test binary (ENABLE_EXPORTS ON).
 * - macOS: weak_import extern "C" symbols whitelisted via -Wl,-U in cmake/SluiceTestHooks.cmake.
 * - Windows: GetProcAddress(GetModuleHandleW(nullptr), name) against __declspec(dllexport) in test binary.
 */
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_gate_set_budget_after_publish, (void))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_gate_get_stats_mid_read, (void))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_engine_close_before_broadcast, (void))

#endif /* defined(SLUICE_ENABLE_TEST_HOOKS) */

#endif /* SLUICE_CORE_TEST_HOOKS_H */
