#ifndef ASIO_SYSTEM_EXECUTOR_HPP
#define ASIO_SYSTEM_EXECUTOR_HPP

#include <asio/execution.hpp>
#include <asio/execution_context.hpp>
#include <condition_variable>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <type_traits>
#include <utility>

namespace asio {

class system_context : public execution_context {
public:
    system_context() = default;
    ~system_context() override {
        {
            std::lock_guard<std::mutex> lk(mu_);
            stop_ = true;
        }
        cv_.notify_all();
        if (worker_.joinable()) {
            worker_.join();
        }
    }

    template <typename Fn>
    void post_async(Fn&& fn) {
        {
            std::lock_guard<std::mutex> lk(mu_);
            if (!started_) {
                started_ = true;
                worker_ = std::thread([this]() { run_loop(); });
            }
            auto shared_fn = std::make_shared<std::decay_t<Fn>>(std::forward<Fn>(fn));
            queue_.push_back([shared_fn = std::move(shared_fn)]() mutable { (*shared_fn)(); });
        }
        cv_.notify_one();
    }

private:
    void run_loop() {
        for (;;) {
            std::function<void()> task;
            {
                std::unique_lock<std::mutex> lk(mu_);
                cv_.wait(lk, [this]() { return stop_ || !queue_.empty(); });
                if (queue_.empty() && stop_) {
                    return;
                }
                task = std::move(queue_.front());
                queue_.pop_front();
            }
            if (task) {
                task();
            }
        }
    }

    std::mutex mu_;
    std::condition_variable cv_;
    std::deque<std::function<void()>> queue_;
    bool started_ = false;
    bool stop_ = false;
    std::thread worker_;
};

template <typename Blocking, typename Relationship, typename Allocator>
class basic_system_executor {
public:
    constexpr basic_system_executor() noexcept = default;
    constexpr explicit basic_system_executor(const Allocator& a) noexcept : alloc_(a) {}

    execution_context& context() const noexcept {
        static system_context ctx;
        return ctx;
    }

    execution_context& query(execution::context_t) const noexcept {
        return context();
    }

    static constexpr execution::blocking_t query(execution::blocking_t) noexcept {
        return execution::blocking_t(Blocking{});
    }

    static constexpr execution::relationship_t query(execution::relationship_t) noexcept {
        return execution::relationship_t(Relationship{});
    }

    static constexpr execution::outstanding_work_t query(execution::outstanding_work_t) noexcept {
        return execution::outstanding_work.untracked;
    }

    static constexpr execution::mapping_t query(execution::mapping_t) noexcept {
        return execution::mapping.thread;
    }

    Allocator query(execution::allocator_t<void>) const noexcept { return alloc_; }

    template <typename OtherAlloc>
    Allocator query(const execution::allocator_t<OtherAlloc>&) const noexcept { return alloc_; }

    basic_system_executor<execution::blocking_t::possibly_t, Relationship, Allocator>
    require(execution::blocking_t::possibly_t) const noexcept {
        return basic_system_executor<execution::blocking_t::possibly_t, Relationship, Allocator>(alloc_);
    }

    basic_system_executor<execution::blocking_t::always_t, Relationship, Allocator>
    require(execution::blocking_t::always_t) const noexcept {
        return basic_system_executor<execution::blocking_t::always_t, Relationship, Allocator>(alloc_);
    }

    basic_system_executor<execution::blocking_t::never_t, Relationship, Allocator>
    require(execution::blocking_t::never_t) const noexcept {
        return basic_system_executor<execution::blocking_t::never_t, Relationship, Allocator>(alloc_);
    }

    basic_system_executor<Blocking, execution::relationship_t::fork_t, Allocator>
    require(execution::relationship_t::fork_t) const noexcept {
        return basic_system_executor<Blocking, execution::relationship_t::fork_t, Allocator>(alloc_);
    }

    basic_system_executor<Blocking, execution::relationship_t::continuation_t, Allocator>
    require(execution::relationship_t::continuation_t) const noexcept {
        return basic_system_executor<Blocking, execution::relationship_t::continuation_t, Allocator>(alloc_);
    }

    template <typename OtherAlloc>
    basic_system_executor<Blocking, Relationship, OtherAlloc>
    require(const execution::allocator_t<OtherAlloc>& a) const noexcept {
        return basic_system_executor<Blocking, Relationship, OtherAlloc>(a.value());
    }

    basic_system_executor<Blocking, Relationship, std::allocator<void>>
    require(execution::allocator_t<void>) const noexcept {
        return basic_system_executor<Blocking, Relationship, std::allocator<void>>{};
    }

    basic_system_executor prefer(execution::outstanding_work_t::tracked_t) const noexcept { return *this; }
    basic_system_executor prefer(execution::outstanding_work_t::untracked_t) const noexcept { return *this; }

    template <typename Function>
    void execute(Function&& f) const {
        if constexpr (std::is_same_v<Blocking, execution::blocking_t::never_t>) {
            static_cast<system_context&>(context()).post_async(std::forward<Function>(f));
        } else {
            auto fn = std::forward<Function>(f);
            fn();
        }
    }

    template <typename B2, typename R2, typename A2>
    friend bool operator==(const basic_system_executor&, const basic_system_executor<B2, R2, A2>&) noexcept {
        return true;
    }

    template <typename B2, typename R2, typename A2>
    friend bool operator!=(const basic_system_executor&, const basic_system_executor<B2, R2, A2>&) noexcept {
        return false;
    }

private:
    Allocator alloc_{};
};

using system_executor = basic_system_executor<
    execution::blocking_t::possibly_t,
    execution::relationship_t::fork_t,
    std::allocator<void>>;

} // namespace asio

#endif // ASIO_SYSTEM_EXECUTOR_HPP
