#ifndef SLUICE_NET_TEST_HELPERS_HPP
#define SLUICE_NET_TEST_HELPERS_HPP

#include <sluice/net.hpp>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>

#if defined(_WIN32)
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  ifndef NOMINMAX
#    define NOMINMAX
#  endif
#  include <windows.h>
#else
#  include <fcntl.h>
#  include <sys/stat.h>
#  include <unistd.h>
#endif

#define NET_TEST_CHECK(cond)                                                          \
    do {                                                                              \
        if (!(cond)) {                                                                \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);      \
            std::fflush(stderr);                                                      \
            std::abort();                                                             \
        }                                                                             \
    } while (0)

namespace sluice::net::test {

template <typename T>
struct TaskRunner {
    using HandleT = typename cxx::coro::Task<T>::handle_type;
    HandleT handle{};
    cxx::coro::detail::SyncWaitSignal sig{};
    bool started = false;
    bool finished = false;

    TaskRunner() noexcept = default;
    TaskRunner(const TaskRunner&) = delete;
    TaskRunner& operator=(const TaskRunner&) = delete;
    ~TaskRunner() noexcept {
        if (handle) {
            handle.destroy();
            handle = {};
        }
    }

    void start(cxx::coro::Task<T>&& task, const cxx::coro::CoroEnv* env = nullptr) noexcept {
        NET_TEST_CHECK(task.valid());
        handle = cxx::coro::detail::TaskAccess::release_handle(task);
        sig.done.store(0u, std::memory_order_relaxed);
        sig.notifier_retired.store(0u, std::memory_order_relaxed);
        sig.wake_epoch = nullptr;
        if (env != nullptr) {
            handle.promise().set_env(env);
        }
        handle.promise().bind_sync_wait(&sig);
        started = true;
        finished = false;
        handle.resume();
    }

    [[nodiscard]] bool is_done() const noexcept {
        return started &&
               sig.done.load(std::memory_order_acquire) != 0u &&
               sig.notifier_retired.load(std::memory_order_acquire) != 0u;
    }

    T take_result() noexcept {
        NET_TEST_CHECK(is_done());
        finished = true;
        if constexpr (std::is_void_v<T>) {
            handle.destroy();
            handle = {};
            return;
        } else {
            T res = handle.promise().take_result();
            handle.destroy();
            handle = {};
            return res;
        }
    }
};

template <typename T>
inline T drive_task(NetLoop& loop, cxx::coro::Task<T>&& task, int64_t poll_ms = 5) noexcept {
    TaskRunner<T> r;
    r.start(std::move(task));
    while (!r.is_done()) {
        auto p = loop.poll_once(poll_ms);
        NET_TEST_CHECK(p.has_value());
    }
    return r.take_result();
}

inline void make_temp_uds_path(char out[104], const char* tag) noexcept {
#if defined(_WIN32)
    char temp_dir[MAX_PATH]{};
    const DWORD pid = ::GetCurrentProcessId();
    const DWORD tlen = ::GetTempPathA(static_cast<DWORD>(sizeof(temp_dir)), temp_dir);
    char suffix[64]{};
    const int slen = std::snprintf(suffix, sizeof(suffix), "slc_net_%s_%lu.sock",
                                   tag, static_cast<unsigned long>(pid));
    if (tlen > 0u && slen > 0 &&
        static_cast<std::size_t>(tlen) + static_cast<std::size_t>(slen) <= kMaxUnixPathLen) {
        std::snprintf(out, 104u, "%s%s", temp_dir, suffix);
    } else {
        std::snprintf(out, 104u, ".\\%s", suffix);
    }
#else
    std::snprintf(out, 104u, "/tmp/slc_net_%s_%ld.sock", tag, static_cast<long>(::getpid()));
#endif
}

inline void unlink_file_raw(const char* path) noexcept {
#if defined(_WIN32)
    (void)::DeleteFileA(path);
#else
    (void)::unlink(path);
#endif
}

inline bool create_regular_file_raw(const char* path) noexcept {
#if defined(_WIN32)
    HANDLE h = ::CreateFileA(path, GENERIC_WRITE, 0u, nullptr, CREATE_ALWAYS,
                             FILE_ATTRIBUTE_NORMAL, nullptr);
    if (h == INVALID_HANDLE_VALUE) {
        return false;
    }
    return ::CloseHandle(h) != 0;
#else
    const int fd = ::open(path, O_CREAT | O_TRUNC | O_WRONLY, 0600);
    if (fd < 0) {
        return false;
    }
    return ::close(fd) == 0;
#endif
}

inline bool file_exists_raw(const char* path) noexcept {
#if defined(_WIN32)
    return ::GetFileAttributesA(path) != INVALID_FILE_ATTRIBUTES;
#else
    struct stat st{};
    return ::lstat(path, &st) == 0;
#endif
}

} // namespace sluice::net::test

#endif // SLUICE_NET_TEST_HELPERS_HPP
