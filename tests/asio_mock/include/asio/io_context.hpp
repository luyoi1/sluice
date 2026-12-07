#ifndef ASIO_IO_CONTEXT_HPP
#define ASIO_IO_CONTEXT_HPP

#include <asio/associated_allocator.hpp>
#include <asio/execution.hpp>
#include <asio/execution_context.hpp>
#include <asio/system_error.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <type_traits>
#include <utility>

namespace asio {

class io_context : public execution_context {
public:
    struct OpBase {
        OpBase* next = nullptr;
        void (*complete)(OpBase*, bool run_handler) = nullptr;
    };

    struct TimerOpBase {
        TimerOpBase* next = nullptr;
        std::chrono::steady_clock::time_point expiry{};
        void* owner_tag = nullptr;
        void (*complete)(TimerOpBase*, const std::error_code& ec, bool invoke) = nullptr;
    };

    template <typename Allocator, std::uintptr_t Bits>
    class basic_executor_type {
    public:
        static constexpr std::uintptr_t kBlockingNever = 1u << 0;
        static constexpr std::uintptr_t kTracked = 1u << 1;

        // Real Standalone Asio io_context::executor_type is NOT default-constructible (P2-B05 guard).
        basic_executor_type() = delete;

        basic_executor_type(io_context* ioc, const Allocator& a = Allocator{}) noexcept
            : ioc_(ioc), alloc_(a) {
            if constexpr ((Bits & kTracked) != 0u) {
                if (ioc_ != nullptr) {
                    ioc_->on_work_started();
                }
            }
        }

        basic_executor_type(const basic_executor_type& other) noexcept
            : ioc_(other.ioc_), alloc_(other.alloc_) {
            if constexpr ((Bits & kTracked) != 0u) {
                if (ioc_ != nullptr) {
                    ioc_->on_work_started();
                }
            }
        }

        basic_executor_type(basic_executor_type&& other) noexcept
            : ioc_(other.ioc_), alloc_(std::move(other.alloc_)) {
            if constexpr ((Bits & kTracked) != 0u) {
                other.ioc_ = nullptr;
            }
        }

        basic_executor_type& operator=(const basic_executor_type& other) noexcept {
            if (this != &other) {
                if constexpr ((Bits & kTracked) != 0u) {
                    if (other.ioc_ != nullptr) {
                        other.ioc_->on_work_started();
                    }
                    if (ioc_ != nullptr) {
                        ioc_->on_work_finished();
                    }
                }
                ioc_ = other.ioc_;
                alloc_ = other.alloc_;
            }
            return *this;
        }

        basic_executor_type& operator=(basic_executor_type&& other) noexcept {
            if (this != &other) {
                if constexpr ((Bits & kTracked) != 0u) {
                    if (ioc_ != nullptr) {
                        ioc_->on_work_finished();
                    }
                    ioc_ = other.ioc_;
                    other.ioc_ = nullptr;
                } else {
                    ioc_ = other.ioc_;
                }
                alloc_ = std::move(other.alloc_);
            }
            return *this;
        }

        ~basic_executor_type() noexcept {
            if constexpr ((Bits & kTracked) != 0u) {
                if (ioc_ != nullptr) {
                    ioc_->on_work_finished();
                }
            }
        }

        io_context& context() const noexcept { return *ioc_; }
        io_context& query(execution::context_t) const noexcept { return *ioc_; }

        static constexpr execution::blocking_t query(execution::blocking_t) noexcept {
            return (Bits & kBlockingNever) != 0u
                ? execution::blocking_t(execution::blocking.never)
                : execution::blocking_t(execution::blocking.possibly);
        }

        static constexpr execution::outstanding_work_t query(execution::outstanding_work_t) noexcept {
            return (Bits & kTracked) != 0u
                ? execution::outstanding_work_t(execution::outstanding_work.tracked)
                : execution::outstanding_work_t(execution::outstanding_work.untracked);
        }

        static constexpr execution::mapping_t query(execution::mapping_t) noexcept {
            return execution::mapping.thread;
        }

        Allocator query(execution::allocator_t<void>) const noexcept { return alloc_; }

        template <typename OtherAlloc>
        Allocator query(const execution::allocator_t<OtherAlloc>&) const noexcept { return alloc_; }

        basic_executor_type<Allocator, Bits | kBlockingNever>
        require(execution::blocking_t::never_t) const noexcept {
            return basic_executor_type<Allocator, Bits | kBlockingNever>(ioc_, alloc_);
        }

        basic_executor_type<Allocator, Bits & ~kBlockingNever>
        require(execution::blocking_t::possibly_t) const noexcept {
            return basic_executor_type<Allocator, Bits & ~kBlockingNever>(ioc_, alloc_);
        }

        basic_executor_type<Allocator, Bits | kTracked>
        require(execution::outstanding_work_t::tracked_t) const noexcept {
            return basic_executor_type<Allocator, Bits | kTracked>(ioc_, alloc_);
        }

        basic_executor_type<Allocator, Bits & ~kTracked>
        require(execution::outstanding_work_t::untracked_t) const noexcept {
            return basic_executor_type<Allocator, Bits & ~kTracked>(ioc_, alloc_);
        }

        basic_executor_type<Allocator, Bits | kTracked>
        prefer(execution::outstanding_work_t::tracked_t) const noexcept {
            return require(execution::outstanding_work.tracked);
        }

        basic_executor_type<Allocator, Bits & ~kTracked>
        prefer(execution::outstanding_work_t::untracked_t) const noexcept {
            return require(execution::outstanding_work.untracked);
        }

        template <typename OtherAlloc>
        basic_executor_type<OtherAlloc, Bits>
        require(const execution::allocator_t<OtherAlloc>& a) const noexcept {
            return basic_executor_type<OtherAlloc, Bits>(ioc_, a.value());
        }

        basic_executor_type<std::allocator<void>, Bits>
        require(execution::allocator_t<void>) const noexcept {
            return basic_executor_type<std::allocator<void>, Bits>(ioc_, std::allocator<void>{});
        }

        template <typename OtherAlloc>
        basic_executor_type<OtherAlloc, Bits>
        prefer(const execution::allocator_t<OtherAlloc>& a) const noexcept {
            return require(a);
        }

        basic_executor_type<std::allocator<void>, Bits>
        prefer(execution::allocator_t<void> a) const noexcept {
            return require(a);
        }

        template <typename Function>
        void execute(Function&& f) const {
            if (ioc_ == nullptr) {
                return;
            }
            if (auto hook = ioc_->test_before_execute_hook_.exchange(nullptr, std::memory_order_acq_rel)) {
                hook(ioc_);
            }
            if (ioc_->test_consume_silent_drop()) {
                auto dropped = std::forward<Function>(f);
                (void)dropped;
                return;
            }
            using DecayFn = std::decay_t<Function>;
            using HandlerAlloc = associated_allocator_t<DecayFn, Allocator>;
            HandlerAlloc h_alloc = get_associated_allocator(f, alloc_);

            if constexpr (std::is_nothrow_move_constructible_v<DecayFn>) {
                struct OpNode final : OpBase {
                    DecayFn fn;
                    HandlerAlloc alloc;
                    OpNode(Function&& f_in, const HandlerAlloc& a_in)
                        : fn(std::forward<Function>(f_in)), alloc(a_in) {}
                };
                using ReboundAlloc = typename std::allocator_traits<HandlerAlloc>::template rebind_alloc<OpNode>;
                using Traits = std::allocator_traits<ReboundAlloc>;
                using NodePtr = typename Traits::pointer;
                ReboundAlloc rebound(h_alloc);
                NodePtr node_p = Traits::allocate(rebound, 1u);
                OpNode* node = std::addressof(*node_p);
                try {
                    Traits::construct(rebound, node, std::forward<Function>(f), h_alloc);
                } catch (...) {
                    Traits::deallocate(rebound, node_p, 1u);
                    throw;
                }
                node->complete = [](OpBase* base, bool run_handler) {
                    auto* n = static_cast<OpNode*>(base);
                    DecayFn local_fn = std::move(n->fn);
                    {
                        ReboundAlloc ra(n->alloc);
                        NodePtr np = std::pointer_traits<NodePtr>::pointer_to(*n);
                        Traits::destroy(ra, n);
                        Traits::deallocate(ra, np, 1u);
                    }
                    if (run_handler) {
                        local_fn();
                    }
                };
                ioc_->enqueue_op(node);
            } else {
                struct IndirectOpNode final : OpBase {
                    std::unique_ptr<DecayFn> fn_ptr;
                    HandlerAlloc alloc;
                    IndirectOpNode(std::unique_ptr<DecayFn> p, const HandlerAlloc& a_in)
                        : fn_ptr(std::move(p)), alloc(a_in) {}
                };
                using ReboundAlloc = typename std::allocator_traits<HandlerAlloc>::template rebind_alloc<IndirectOpNode>;
                using Traits = std::allocator_traits<ReboundAlloc>;
                using NodePtr = typename Traits::pointer;
                ReboundAlloc rebound(h_alloc);
                NodePtr node_p = Traits::allocate(rebound, 1u);
                IndirectOpNode* node = std::addressof(*node_p);
                try {
                    auto p = std::make_unique<DecayFn>(std::forward<Function>(f));
                    Traits::construct(rebound, node, std::move(p), h_alloc);
                } catch (...) {
                    Traits::deallocate(rebound, node_p, 1u);
                    throw;
                }
                node->complete = [](OpBase* base, bool run_handler) {
                    auto* n = static_cast<IndirectOpNode*>(base);
                    std::unique_ptr<DecayFn> local_fn = std::move(n->fn_ptr);
                    {
                        ReboundAlloc ra(n->alloc);
                        NodePtr np = std::pointer_traits<NodePtr>::pointer_to(*n);
                        Traits::destroy(ra, n);
                        Traits::deallocate(ra, np, 1u);
                    }
                    if (run_handler) {
                        (*local_fn)();
                    }
                };
                ioc_->enqueue_op(node);
            }
        }

        template <typename A2, std::uintptr_t B2>
        friend bool operator==(const basic_executor_type& a,
                               const basic_executor_type<A2, B2>& b) noexcept {
            return a.ioc_ == b.ioc_;
        }

        template <typename A2, std::uintptr_t B2>
        friend bool operator!=(const basic_executor_type& a,
                               const basic_executor_type<A2, B2>& b) noexcept {
            return a.ioc_ != b.ioc_;
        }

    private:
        template <typename, std::uintptr_t>
        friend class basic_executor_type;

        io_context* ioc_ = nullptr;
        Allocator alloc_{};
    };

    using executor_type = basic_executor_type<std::allocator<void>, 0u>;

    io_context() = default;
    explicit io_context(int /*concurrency_hint*/) {}
    io_context(const io_context&) = delete;
    io_context& operator=(const io_context&) = delete;

    ~io_context() override {
        // Destroy queued ops & timers in shutdown order before service/member destruction.
        OpBase* head = nullptr;
        TimerOpBase* t_head = nullptr;
        {
            std::lock_guard<std::mutex> lk(mu_);
            stopped_ = true;
            head = ready_head_;
            ready_head_ = nullptr;
            ready_tail_ = nullptr;
            t_head = timer_head_;
            timer_head_ = nullptr;
        }
        while (head != nullptr) {
            OpBase* cur = head;
            head = cur->next;
            cur->complete(cur, /*run_handler=*/false);
        }
        while (t_head != nullptr) {
            TimerOpBase* cur = t_head;
            t_head = cur->next;
            cur->complete(cur, std::error_code{}, /*invoke=*/false);
        }
    }

    executor_type get_executor() noexcept {
        return executor_type(this);
    }

    void on_work_started() noexcept {
        std::lock_guard<std::mutex> lk(mu_);
        ++work_count_;
    }

    void on_work_finished() noexcept {
        std::lock_guard<std::mutex> lk(mu_);
        if (work_count_ > 0u) {
            --work_count_;
        }
        if (work_count_ == 0u && ready_head_ == nullptr && timer_head_ == nullptr) {
            cv_.notify_all();
        }
    }

    void enqueue_op(OpBase* op) noexcept {
        op->next = nullptr;
        {
            std::lock_guard<std::mutex> lk(mu_);
            if (ready_tail_ != nullptr) {
                ready_tail_->next = op;
            } else {
                ready_head_ = op;
            }
            ready_tail_ = op;
        }
        cv_.notify_one();
    }

    void add_timer(TimerOpBase* t) noexcept {
        t->next = nullptr;
        {
            std::lock_guard<std::mutex> lk(mu_);
            t->next = timer_head_;
            timer_head_ = t;
        }
        cv_.notify_all();
    }

    std::size_t cancel_timers(void* owner_tag) noexcept {
        TimerOpBase* cancelled_head = nullptr;
        std::size_t count = 0u;
        {
            std::lock_guard<std::mutex> lk(mu_);
            TimerOpBase** pp = &timer_head_;
            while (*pp != nullptr) {
                TimerOpBase* cur = *pp;
                if (cur->owner_tag == owner_tag) {
                    *pp = cur->next;
                    cur->next = cancelled_head;
                    cancelled_head = cur;
                    ++count;
                } else {
                    pp = &cur->next;
                }
            }
            cv_.notify_all();
        }
        while (cancelled_head != nullptr) {
            TimerOpBase* cur = cancelled_head;
            cancelled_head = cur->next;
            cur->complete(cur, error::make_error_code(error::operation_aborted), /*invoke=*/true);
        }
        return count;
    }

    std::size_t run() {
        std::size_t count = 0u;
        for (;;) {
            OpBase* op = nullptr;
            TimerOpBase* expired = nullptr;
            {
                std::unique_lock<std::mutex> lk(mu_);
                for (;;) {
                    if (stopped_) {
                        return count;
                    }
                    expired = pop_expired_timer_locked();
                    if (expired != nullptr) {
                        break;
                    }
                    if (ready_head_ != nullptr) {
                        op = ready_head_;
                        ready_head_ = op->next;
                        if (ready_head_ == nullptr) {
                            ready_tail_ = nullptr;
                        }
                        break;
                    }
                    if (work_count_ == 0u && timer_head_ == nullptr) {
                        stopped_ = true;
                        cv_.notify_all();
                        return count;
                    }
                    if (timer_head_ != nullptr) {
                        auto earliest = earliest_timer_expiry_locked();
                        cv_.wait_until(lk, earliest);
                    } else {
                        cv_.wait(lk);
                    }
                }
            }
            if (expired != nullptr) {
                expired->complete(expired, std::error_code{}, /*invoke=*/true);
                ++count;
            } else if (op != nullptr) {
                op->complete(op, /*run_handler=*/true);
                ++count;
            }
        }
    }

    std::size_t run_one() {
        OpBase* op = nullptr;
        TimerOpBase* expired = nullptr;
        {
            std::unique_lock<std::mutex> lk(mu_);
            for (;;) {
                if (stopped_) {
                    return 0u;
                }
                expired = pop_expired_timer_locked();
                if (expired != nullptr) {
                    break;
                }
                if (ready_head_ != nullptr) {
                    op = ready_head_;
                    ready_head_ = op->next;
                    if (ready_head_ == nullptr) {
                        ready_tail_ = nullptr;
                    }
                    break;
                }
                if (work_count_ == 0u && timer_head_ == nullptr) {
                    stopped_ = true;
                    cv_.notify_all();
                    return 0u;
                }
                if (timer_head_ != nullptr) {
                    auto earliest = earliest_timer_expiry_locked();
                    cv_.wait_until(lk, earliest);
                } else {
                    cv_.wait(lk);
                }
            }
        }
        if (expired != nullptr) {
            expired->complete(expired, std::error_code{}, /*invoke=*/true);
            return 1u;
        }
        if (op != nullptr) {
            op->complete(op, /*run_handler=*/true);
            return 1u;
        }
        return 0u;
    }

    std::size_t poll() {
        std::size_t count = 0u;
        while (poll_one() > 0u) {
            ++count;
        }
        return count;
    }

    std::size_t poll_one() {
        OpBase* op = nullptr;
        TimerOpBase* expired = nullptr;
        {
            std::lock_guard<std::mutex> lk(mu_);
            if (stopped_) {
                return 0u;
            }
            expired = pop_expired_timer_locked();
            if (expired == nullptr && ready_head_ != nullptr) {
                op = ready_head_;
                ready_head_ = op->next;
                if (ready_head_ == nullptr) {
                    ready_tail_ = nullptr;
                }
            }
        }
        if (expired != nullptr) {
            expired->complete(expired, std::error_code{}, /*invoke=*/true);
            return 1u;
        }
        if (op != nullptr) {
            op->complete(op, /*run_handler=*/true);
            return 1u;
        }
        return 0u;
    }

    void stop() noexcept {
        {
            std::lock_guard<std::mutex> lk(mu_);
            stopped_ = true;
        }
        cv_.notify_all();
    }

    bool stopped() const noexcept {
        std::lock_guard<std::mutex> lk(mu_);
        return stopped_;
    }

    void restart() noexcept {
        std::lock_guard<std::mutex> lk(mu_);
        stopped_ = false;
    }

    void test_set_silent_drop_next(int n) noexcept {
        test_silent_drop_remaining_.store(n, std::memory_order_release);
    }

    void test_set_before_execute_hook(void (*fn)(io_context*)) noexcept {
        test_before_execute_hook_.store(fn, std::memory_order_release);
    }

    bool test_consume_silent_drop() noexcept {
        int cur = test_silent_drop_remaining_.load(std::memory_order_acquire);
        while (cur > 0) {
            if (test_silent_drop_remaining_.compare_exchange_weak(
                    cur, cur - 1, std::memory_order_acq_rel)) {
                return true;
            }
        }
        return false;
    }

private:
    TimerOpBase* pop_expired_timer_locked() noexcept {
        if (timer_head_ == nullptr) {
            return nullptr;
        }
        const auto now = std::chrono::steady_clock::now();
        TimerOpBase** pp = &timer_head_;
        while (*pp != nullptr) {
            if ((*pp)->expiry <= now) {
                TimerOpBase* cur = *pp;
                *pp = cur->next;
                cur->next = nullptr;
                return cur;
            }
            pp = &(*pp)->next;
        }
        return nullptr;
    }

    std::chrono::steady_clock::time_point earliest_timer_expiry_locked() const noexcept {
        auto best = timer_head_->expiry;
        for (TimerOpBase* p = timer_head_->next; p != nullptr; p = p->next) {
            if (p->expiry < best) {
                best = p->expiry;
            }
        }
        return best;
    }

    mutable std::mutex mu_;
    std::condition_variable cv_;
    OpBase* ready_head_ = nullptr;
    OpBase* ready_tail_ = nullptr;
    TimerOpBase* timer_head_ = nullptr;
    std::size_t work_count_ = 0u;
    bool stopped_ = false;
    std::atomic<int> test_silent_drop_remaining_{0};
    std::atomic<void (*)(io_context*)> test_before_execute_hook_{nullptr};
};

} // namespace asio

#endif // ASIO_IO_CONTEXT_HPP
