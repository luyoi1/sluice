#ifndef SLUICE_NET_TEST_HELPERS_HPP
#define SLUICE_NET_TEST_HELPERS_HPP

#include <sluice/net.hpp>

#include <atomic>
#include <cstdio>
#include <cstdlib>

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

    void start(cxx::coro::Task<T>&& task) noexcept {
        NET_TEST_CHECK(task.valid());
        handle = cxx::coro::detail::TaskAccess::release_handle(task);
        sig.done.store(0u, std::memory_order_relaxed);
        sig.notifier_retired.store(0u, std::memory_order_relaxed);
        sig.wake_epoch = nullptr;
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

} // namespace sluice::net::test

#endif // SLUICE_NET_TEST_HELPERS_HPP
