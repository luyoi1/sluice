#if !defined(_GNU_SOURCE)
#  define _GNU_SOURCE
#endif

#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>

#if !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
#  if defined(__has_feature)
#    if !__has_feature(address_sanitizer) && !__has_feature(thread_sanitizer)
#      define SLUICE_TEST_INTERPOSE_MALLOC 1
#    endif
#  else
#    define SLUICE_TEST_INTERPOSE_MALLOC 1
#  endif
#endif

#if defined(SLUICE_TEST_INTERPOSE_MALLOC) && defined(__linux__)

#include <dlfcn.h>
#include <pthread.h>

namespace {

using MallocFn = void* (*)(std::size_t);
using CallocFn = void* (*)(std::size_t, std::size_t);
using ReallocFn = void* (*)(void*, std::size_t);
using FreeFn = void (*)(void*);
using PosixMemalignFn = int (*)(void**, std::size_t, std::size_t);
using AlignedAllocFn = void* (*)(std::size_t, std::size_t);

std::atomic<uint64_t> g_malloc_calls{0};
std::atomic<uint64_t> g_free_calls{0};
std::atomic<uint64_t> g_posix_memalign_calls{0};
std::atomic<uint64_t> g_aligned_alloc_calls{0};

MallocFn g_real_malloc = nullptr;
CallocFn g_real_calloc = nullptr;
ReallocFn g_real_realloc = nullptr;
FreeFn g_real_free = nullptr;
PosixMemalignFn g_real_posix_memalign = nullptr;
AlignedAllocFn g_real_aligned_alloc = nullptr;

std::atomic<int> g_init_state{0}; /* 0=uninit, 1=in_progress, 2=ready */
std::atomic_flag g_init_lock = ATOMIC_FLAG_INIT;
pthread_t g_init_owner{};

alignas(16) unsigned char g_bootstrap_buf[8192];
std::atomic<std::size_t> g_bootstrap_used{0};

bool is_bootstrap_ptr(const void* p) noexcept {
    const uintptr_t addr = reinterpret_cast<uintptr_t>(p);
    const uintptr_t base = reinterpret_cast<uintptr_t>(g_bootstrap_buf);
    return addr >= base && addr < (base + sizeof(g_bootstrap_buf));
}

void* bootstrap_alloc(std::size_t sz) noexcept {
    const std::size_t req = (sz == 0u) ? 1u : sz;
    if (req > sizeof(g_bootstrap_buf)) {
        return nullptr;
    }
    const std::size_t aligned = (req + 15u) & ~static_cast<std::size_t>(15u);
    const std::size_t off = g_bootstrap_used.fetch_add(aligned, std::memory_order_relaxed);
    if (off + aligned > sizeof(g_bootstrap_buf)) {
        return nullptr;
    }
    std::memset(&g_bootstrap_buf[off], 0, aligned);
    return &g_bootstrap_buf[off];
}

template <typename Fn>
Fn load_next_sym(const char* name) noexcept {
    void* sym = ::dlsym(RTLD_NEXT, name);
    if (sym == nullptr) {
        std::abort();
    }
    Fn fn = nullptr;
    static_assert(sizeof(fn) == sizeof(sym), "pointer size mismatch");
    std::memcpy(&fn, &sym, sizeof(fn));
    return fn;
}

bool ensure_real_allocators() noexcept {
    if (g_init_state.load(std::memory_order_acquire) == 2) {
        return true;
    }
    if (g_init_state.load(std::memory_order_acquire) == 1 &&
        ::pthread_equal(g_init_owner, ::pthread_self())) {
        return false; /* Re-entrant call from inside dlsym() on the init thread */
    }
    while (g_init_lock.test_and_set(std::memory_order_acquire)) {
    }
    if (g_init_state.load(std::memory_order_relaxed) != 2) {
        g_init_owner = ::pthread_self();
        g_init_state.store(1, std::memory_order_release);
        g_real_malloc = load_next_sym<MallocFn>("malloc");
        g_real_calloc = load_next_sym<CallocFn>("calloc");
        g_real_realloc = load_next_sym<ReallocFn>("realloc");
        g_real_free = load_next_sym<FreeFn>("free");
        g_real_posix_memalign = load_next_sym<PosixMemalignFn>("posix_memalign");
        {
            void* sym = ::dlsym(RTLD_NEXT, "aligned_alloc");
            if (sym != nullptr) {
                std::memcpy(&g_real_aligned_alloc, &sym, sizeof(g_real_aligned_alloc));
            }
        }
        g_init_state.store(2, std::memory_order_release);
    }
    g_init_lock.clear(std::memory_order_release);
    return true;
}

} // namespace

extern "C" void* malloc(std::size_t sz) noexcept {
    g_malloc_calls.fetch_add(1, std::memory_order_relaxed);
    if (!ensure_real_allocators()) {
        return bootstrap_alloc(sz);
    }
    return g_real_malloc(sz);
}

extern "C" void* calloc(std::size_t nmemb, std::size_t sz) noexcept {
    g_malloc_calls.fetch_add(1, std::memory_order_relaxed);
    if (!ensure_real_allocators()) {
        if (nmemb != 0u && sz > SIZE_MAX / nmemb) {
            return nullptr;
        }
        return bootstrap_alloc(nmemb * sz);
    }
    return g_real_calloc(nmemb, sz);
}

extern "C" void* realloc(void* ptr, std::size_t sz) noexcept {
    g_malloc_calls.fetch_add(1, std::memory_order_relaxed);
    if (!ensure_real_allocators()) {
        if (ptr == nullptr) {
            return bootstrap_alloc(sz);
        }
        return nullptr;
    }
    if (is_bootstrap_ptr(ptr)) {
        void* next = g_real_malloc(sz == 0u ? 1u : sz);
        if (next != nullptr && sz > 0u) {
            const uintptr_t off = reinterpret_cast<uintptr_t>(ptr) -
                                  reinterpret_cast<uintptr_t>(g_bootstrap_buf);
            const std::size_t avail = sizeof(g_bootstrap_buf) - static_cast<std::size_t>(off);
            const std::size_t copy_sz = (sz < avail) ? sz : avail;
            std::memcpy(next, ptr, copy_sz);
        }
        return next;
    }
    return g_real_realloc(ptr, sz);
}

extern "C" void free(void* ptr) noexcept {
    if (ptr == nullptr) {
        return;
    }
    g_free_calls.fetch_add(1, std::memory_order_relaxed);
    if (is_bootstrap_ptr(ptr)) {
        return;
    }
    if (!ensure_real_allocators()) {
        return;
    }
    g_real_free(ptr);
}

extern "C" int posix_memalign(void** memptr, std::size_t alignment, std::size_t size) noexcept {
    g_malloc_calls.fetch_add(1, std::memory_order_relaxed);
    g_posix_memalign_calls.fetch_add(1, std::memory_order_relaxed);
    if (!ensure_real_allocators()) {
        return ENOMEM;
    }
    return g_real_posix_memalign(memptr, alignment, size);
}

extern "C" void* aligned_alloc(std::size_t alignment, std::size_t size) noexcept {
    g_malloc_calls.fetch_add(1, std::memory_order_relaxed);
    g_aligned_alloc_calls.fetch_add(1, std::memory_order_relaxed);
    if (!ensure_real_allocators()) {
        errno = ENOMEM;
        return nullptr;
    }
    if (g_real_aligned_alloc != nullptr) {
        return g_real_aligned_alloc(alignment, size);
    }
    void* ptr = nullptr;
    const int rc = g_real_posix_memalign(
        &ptr, alignment < sizeof(void*) ? sizeof(void*) : alignment, size);
    if (rc != 0) {
        errno = rc;
        return nullptr;
    }
    return ptr;
}

extern "C" uint64_t sluice_test_malloc_calls() noexcept {
    return g_malloc_calls.load(std::memory_order_relaxed);
}

extern "C" uint64_t sluice_test_free_calls() noexcept {
    return g_free_calls.load(std::memory_order_relaxed);
}

extern "C" uint64_t sluice_test_posix_memalign_calls() noexcept {
    return g_posix_memalign_calls.load(std::memory_order_relaxed);
}

extern "C" uint64_t sluice_test_aligned_alloc_calls() noexcept {
    return g_aligned_alloc_calls.load(std::memory_order_relaxed);
}

extern "C" int sluice_test_alloc_interpose_active() noexcept {
    static std::atomic<int> s_checked{-1};
    int v = s_checked.load(std::memory_order_acquire);
    if (v >= 0) {
        return v;
    }
    const uint64_t m0 = g_malloc_calls.load(std::memory_order_relaxed);
    void* volatile p = std::malloc(16u);
    const uint64_t m1 = g_malloc_calls.load(std::memory_order_relaxed);
    if (p != nullptr) {
        std::free(p);
    }
    v = (m1 > m0) ? 1 : 0;
    s_checked.store(v, std::memory_order_release);
    return v;
}

#elif defined(SLUICE_TEST_INTERPOSE_MALLOC) && defined(__APPLE__)

namespace {

using MallocLoggerFn = void (*)(uint32_t type,
                                uintptr_t arg1,
                                uintptr_t arg2,
                                uintptr_t arg3,
                                uintptr_t result,
                                uint32_t num_hot_frames_to_skip);

extern "C" MallocLoggerFn malloc_logger;

std::atomic<uint64_t> g_malloc_calls{0};
std::atomic<uint64_t> g_free_calls{0};
MallocLoggerFn g_prev_logger = nullptr;

constexpr uint32_t kMallocLogTypeAlloc = 2u;
constexpr uint32_t kMallocLogTypeDealloc = 4u;
constexpr uint32_t kMallocLogTypeRealloc = kMallocLogTypeAlloc | kMallocLogTypeDealloc;

void darwin_malloc_logger(uint32_t type,
                          uintptr_t arg1,
                          uintptr_t arg2,
                          uintptr_t arg3,
                          uintptr_t result,
                          uint32_t num_hot_frames_to_skip) noexcept {
    const uint32_t op = type & 0x7u;
    if (op == kMallocLogTypeAlloc || op == kMallocLogTypeRealloc) {
        g_malloc_calls.fetch_add(1, std::memory_order_relaxed);
    } else if (op == kMallocLogTypeDealloc) {
        if (arg2 != 0u) {
            g_free_calls.fetch_add(1, std::memory_order_relaxed);
        }
    }
    if (g_prev_logger != nullptr) {
        g_prev_logger(type, arg1, arg2, arg3, result, num_hot_frames_to_skip);
    }
}

struct DarwinMallocLoggerInstaller {
    DarwinMallocLoggerInstaller() noexcept {
        g_prev_logger = malloc_logger;
        malloc_logger = &darwin_malloc_logger;
    }
};

DarwinMallocLoggerInstaller g_darwin_malloc_logger_installer;

} // namespace

extern "C" uint64_t sluice_test_malloc_calls() noexcept {
    return g_malloc_calls.load(std::memory_order_relaxed);
}

extern "C" uint64_t sluice_test_free_calls() noexcept {
    return g_free_calls.load(std::memory_order_relaxed);
}

extern "C" uint64_t sluice_test_posix_memalign_calls() noexcept {
    return 0u;
}

extern "C" uint64_t sluice_test_aligned_alloc_calls() noexcept {
    return 0u;
}

extern "C" int sluice_test_alloc_interpose_active() noexcept {
    static std::atomic<int> s_checked{-1};
    int v = s_checked.load(std::memory_order_acquire);
    if (v >= 0) {
        return v;
    }
    const uint64_t m0 = g_malloc_calls.load(std::memory_order_relaxed);
    void* volatile p = std::malloc(16u);
    const uint64_t m1 = g_malloc_calls.load(std::memory_order_relaxed);
    if (p != nullptr) {
        std::free(p);
    }
    v = (m1 > m0) ? 1 : 0;
    s_checked.store(v, std::memory_order_release);
    return v;
}

#else

extern "C" uint64_t sluice_test_malloc_calls() noexcept {
    return 0u;
}

extern "C" uint64_t sluice_test_free_calls() noexcept {
    return 0u;
}

extern "C" uint64_t sluice_test_posix_memalign_calls() noexcept {
    return 0u;
}

extern "C" uint64_t sluice_test_aligned_alloc_calls() noexcept {
    return 0u;
}

extern "C" int sluice_test_alloc_interpose_active() noexcept {
    return 0;
}

#endif
