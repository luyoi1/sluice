#ifndef ASIO_STRAND_HPP
#define ASIO_STRAND_HPP

#include <asio/associated_allocator.hpp>
#include <asio/execution.hpp>
#include <asio/prefer.hpp>
#include <asio/query.hpp>
#include <asio/require.hpp>

#include <memory>
#include <mutex>
#include <type_traits>
#include <utility>

namespace asio {

namespace detail {

struct StrandOpBase {
    StrandOpBase* next = nullptr;
    void (*complete)(StrandOpBase*, bool run_handler) = nullptr;
};

struct StrandImpl {
    std::mutex mu;
    StrandOpBase* head = nullptr;
    StrandOpBase* tail = nullptr;
    bool running = false;

    static const StrandImpl*& current_tls() noexcept {
        thread_local const StrandImpl* cur = nullptr;
        return cur;
    }

    struct ScopedCurrent {
        const StrandImpl* prev;
        explicit ScopedCurrent(const StrandImpl* self) noexcept : prev(current_tls()) {
            current_tls() = self;
        }
        ~ScopedCurrent() noexcept { current_tls() = prev; }
    };

    ~StrandImpl() noexcept {
        StrandOpBase* p = head;
        head = nullptr;
        tail = nullptr;
        while (p != nullptr) {
            StrandOpBase* cur = p;
            p = cur->next;
            cur->complete(cur, /*run_handler=*/false);
        }
    }

    bool push(StrandOpBase* op) noexcept {
        op->next = nullptr;
        std::lock_guard<std::mutex> lk(mu);
        if (tail != nullptr) {
            tail->next = op;
        } else {
            head = op;
        }
        tail = op;
        if (!running) {
            running = true;
            return true;
        }
        return false;
    }

    StrandOpBase* pop_or_stop() noexcept {
        std::lock_guard<std::mutex> lk(mu);
        if (head == nullptr) {
            running = false;
            return nullptr;
        }
        StrandOpBase* cur = head;
        head = cur->next;
        if (head == nullptr) {
            tail = nullptr;
        }
        return cur;
    }

    // p1-F1: Called on exception exit from a handler. Resets running=false if empty,
    // or leaves running=true and returns true so caller re-submits a successor drain.
    bool finish_or_has_more() noexcept {
        std::lock_guard<std::mutex> lk(mu);
        if (head == nullptr) {
            running = false;
            return false;
        }
        return true;
    }

    // Removes `target` from the queue if still present without dropping other concurrently
    // accepted ops. Returns true if other queued ops remain (leaving running=true), or
    // false if the queue is now empty (resetting running=false).
    bool unlink_on_fail(StrandOpBase* target, bool& removed) noexcept {
        removed = false;
        std::lock_guard<std::mutex> lk(mu);
        StrandOpBase* prev = nullptr;
        StrandOpBase* cur = head;
        while (cur != nullptr) {
            if (cur == target) {
                if (prev != nullptr) {
                    prev->next = cur->next;
                } else {
                    head = cur->next;
                }
                if (tail == cur) {
                    tail = prev;
                }
                cur->next = nullptr;
                removed = true;
                break;
            }
            prev = cur;
            cur = cur->next;
        }
        if (head == nullptr) {
            running = false;
            return false;
        }
        return true;
    }

    static bool*& tls_drain_drop_flag() noexcept {
        thread_local bool* flag = nullptr;
        return flag;
    }

    struct ScopedDrainDropProbe {
        bool* prev = nullptr;
        explicit ScopedDrainDropProbe(bool* out) noexcept : prev(tls_drain_drop_flag()) {
            *out = false;
            tls_drain_drop_flag() = out;
        }
        ~ScopedDrainDropProbe() noexcept {
            tls_drain_drop_flag() = prev;
        }
    };
};

template <typename InnerEx, typename AllocT>
struct StrandDrainInvoker {
    using allocator_type = AllocT;
    std::shared_ptr<StrandImpl> impl;
    InnerEx inner;
    AllocT alloc;

    StrandDrainInvoker(std::shared_ptr<StrandImpl> i, InnerEx ex, AllocT a) noexcept(
        std::is_nothrow_move_constructible_v<InnerEx> &&
        std::is_nothrow_move_constructible_v<AllocT>)
        : impl(std::move(i)), inner(std::move(ex)), alloc(std::move(a)) {}
    StrandDrainInvoker(StrandDrainInvoker&&) noexcept(
        std::is_nothrow_move_constructible_v<InnerEx> &&
        std::is_nothrow_move_constructible_v<AllocT>) = default;
    StrandDrainInvoker(const StrandDrainInvoker&) = delete;
    StrandDrainInvoker& operator=(const StrandDrainInvoker&) = delete;
    StrandDrainInvoker& operator=(StrandDrainInvoker&&) = delete;

    ~StrandDrainInvoker() noexcept {
        if (impl != nullptr && StrandImpl::tls_drain_drop_flag() != nullptr) {
            *(StrandImpl::tls_drain_drop_flag()) = true;
        }
    }

    allocator_type get_allocator() const noexcept { return alloc; }

    void operator()() {
        auto local_impl = std::move(impl);
        auto local_inner = std::move(inner);
        // p1-F1: If op->complete() throws, unwind ScopedCurrent first, then under lock
        // either reset running=false (if queue empty) or post a successor drain (if non-empty)
        // before rethrowing so queued and future strand tasks are never permanently wedged.
        struct ExceptionResumeGuard {
            std::shared_ptr<StrandImpl>& impl_ref;
            InnerEx& inner_ref;
            bool active = true;
            ~ExceptionResumeGuard() noexcept {
                if (!active) {
                    return;
                }
                if (impl_ref->finish_or_has_more()) {
                    bool dropped = false;
                    try {
                        StrandImpl::ScopedDrainDropProbe drop_probe(&dropped);
                        inner_ref.execute(
                            StrandDrainInvoker<InnerEx, std::allocator<void>>(
                                impl_ref, inner_ref, std::allocator<void>{}));
                    } catch (...) {
                        dropped = true;
                    }
                    if (dropped) {
                        while (StrandOpBase* rem = impl_ref->pop_or_stop()) {
                            rem->complete(rem, /*run_handler=*/false);
                        }
                    }
                }
            }
        } resume_guard{local_impl, local_inner, true};
        StrandImpl::ScopedCurrent guard(local_impl.get());
        while (StrandOpBase* op = local_impl->pop_or_stop()) {
            op->complete(op, /*run_handler=*/true);
        }
        resume_guard.active = false;
    }
};

} // namespace detail

template <typename Executor>
class strand {
public:
    using inner_executor_type = Executor;

    strand() : inner_(), impl_(std::make_shared<detail::StrandImpl>()) {}

    explicit strand(const Executor& ex)
        : inner_(ex), impl_(std::make_shared<detail::StrandImpl>()) {}

    template <typename OtherExecutor>
    strand(const strand<OtherExecutor>& other)
        : inner_(other.get_inner_executor()), impl_(other.impl_) {}

    strand(const strand&) noexcept = default;
    strand(strand&&) noexcept = default;
    strand& operator=(const strand&) noexcept = default;
    strand& operator=(strand&&) noexcept = default;
    ~strand() noexcept = default;

    inner_executor_type get_inner_executor() const noexcept { return inner_; }
    const std::shared_ptr<detail::StrandImpl>& detail_impl() const noexcept { return impl_; }

    bool running_in_this_thread() const noexcept {
        return impl_ != nullptr && detail::StrandImpl::current_tls() == impl_.get();
    }

    auto context() const noexcept -> decltype(std::declval<const Executor&>().context()) {
        return inner_.context();
    }

    template <typename Property, typename = std::enable_if_t<can_query_v<const Executor&, Property>>>
    auto query(const Property& p) const
        noexcept(noexcept(::asio::query(std::declval<const Executor&>(), p)))
        -> decltype(::asio::query(std::declval<const Executor&>(), p)) {
        return ::asio::query(inner_, p);
    }

    template <typename Property, typename = std::enable_if_t<can_require_v<const Executor&, Property>>>
    auto require(const Property& p) const
        noexcept(noexcept(::asio::require(std::declval<const Executor&>(), p)))
        -> strand<std::decay_t<decltype(::asio::require(std::declval<const Executor&>(), p))>> {
        using NewEx = std::decay_t<decltype(::asio::require(inner_, p))>;
        return strand<NewEx>(::asio::require(inner_, p), impl_);
    }

    template <typename Property>
    auto prefer(const Property& p) const
        noexcept(noexcept(::asio::prefer(std::declval<const Executor&>(), p)))
        -> strand<std::decay_t<decltype(::asio::prefer(std::declval<const Executor&>(), p))>> {
        using NewEx = std::decay_t<decltype(::asio::prefer(inner_, p))>;
        return strand<NewEx>(::asio::prefer(inner_, p), impl_);
    }

    template <typename Function>
    void execute(Function&& f) const {
        using DecayFn = std::decay_t<Function>;
        using HandlerAlloc = associated_allocator_t<DecayFn>;
        HandlerAlloc h_alloc = get_associated_allocator(f);

        detail::StrandOpBase* base_op = nullptr;
        if constexpr (std::is_nothrow_move_constructible_v<DecayFn>) {
            struct OpNode final : detail::StrandOpBase {
                DecayFn fn;
                HandlerAlloc alloc;
                OpNode(Function&& f_in, const HandlerAlloc& a_in)
                    : fn(std::forward<Function>(f_in)), alloc(a_in) {}
            };
            using ReboundAlloc = typename std::allocator_traits<HandlerAlloc>::template rebind_alloc<OpNode>;
            using Traits = std::allocator_traits<ReboundAlloc>;
            ReboundAlloc rebound(h_alloc);
            OpNode* node = Traits::allocate(rebound, 1u);
            try {
                Traits::construct(rebound, node, std::forward<Function>(f), h_alloc);
            } catch (...) {
                Traits::deallocate(rebound, node, 1u);
                throw;
            }
            node->complete = [](detail::StrandOpBase* b, bool run_handler) {
                auto* n = static_cast<OpNode*>(b);
                DecayFn local_fn = std::move(n->fn);
                {
                    ReboundAlloc ra(n->alloc);
                    Traits::destroy(ra, n);
                    Traits::deallocate(ra, n, 1u);
                }
                if (run_handler) {
                    local_fn();
                }
            };
            base_op = node;
        } else {
            struct IndirectOpNode final : detail::StrandOpBase {
                std::unique_ptr<DecayFn> fn_ptr;
                HandlerAlloc alloc;
                IndirectOpNode(std::unique_ptr<DecayFn> p, const HandlerAlloc& a_in)
                    : fn_ptr(std::move(p)), alloc(a_in) {}
            };
            using ReboundAlloc = typename std::allocator_traits<HandlerAlloc>::template rebind_alloc<IndirectOpNode>;
            using Traits = std::allocator_traits<ReboundAlloc>;
            ReboundAlloc rebound(h_alloc);
            IndirectOpNode* node = Traits::allocate(rebound, 1u);
            try {
                auto p = std::make_unique<DecayFn>(std::forward<Function>(f));
                Traits::construct(rebound, node, std::move(p), h_alloc);
            } catch (...) {
                Traits::deallocate(rebound, node, 1u);
                throw;
            }
            node->complete = [](detail::StrandOpBase* b, bool run_handler) {
                auto* n = static_cast<IndirectOpNode*>(b);
                std::unique_ptr<DecayFn> local_fn = std::move(n->fn_ptr);
                {
                    ReboundAlloc ra(n->alloc);
                    Traits::destroy(ra, n);
                    Traits::deallocate(ra, n, 1u);
                }
                if (run_handler) {
                    (*local_fn)();
                }
            };
            base_op = node;
        }

        if (impl_->push(base_op)) {
            auto rollback_base_op = [&]() noexcept {
                bool removed = false;
                const bool has_more = impl_->unlink_on_fail(base_op, removed);
                if (removed) {
                    base_op->complete(base_op, /*run_handler=*/false);
                }
                if (has_more) {
                    bool fallback_dropped = false;
                    try {
                        detail::StrandImpl::ScopedDrainDropProbe fb_probe(&fallback_dropped);
                        inner_.execute(
                            detail::StrandDrainInvoker<Executor, std::allocator<void>>(
                                impl_, inner_, std::allocator<void>{}));
                    } catch (...) {
                        fallback_dropped = true;
                    }
                    if (fallback_dropped) {
                        while (detail::StrandOpBase* op = impl_->pop_or_stop()) {
                            op->complete(op, /*run_handler=*/false);
                        }
                    }
                }
            };
            bool drain_dropped = false;
            try {
                detail::StrandImpl::ScopedDrainDropProbe drop_probe(&drain_dropped);
                inner_.execute(detail::StrandDrainInvoker<Executor, HandlerAlloc>(impl_, inner_, h_alloc));
            } catch (...) {
                rollback_base_op();
                throw;
            }
            if (drain_dropped) {
                rollback_base_op();
            }
        }
    }

    friend bool operator==(const strand& a, const strand& b) noexcept {
        return a.impl_ == b.impl_;
    }

    friend bool operator!=(const strand& a, const strand& b) noexcept {
        return a.impl_ != b.impl_;
    }

private:
    template <typename>
    friend class strand;

    strand(const Executor& ex, std::shared_ptr<detail::StrandImpl> impl) noexcept
        : inner_(ex), impl_(std::move(impl)) {}

    Executor inner_;
    std::shared_ptr<detail::StrandImpl> impl_;
};

template <typename Executor>
inline strand<Executor> make_strand(const Executor& ex) {
    return strand<Executor>(ex);
}

template <typename ExecutionContext,
          typename = std::enable_if_t<std::is_convertible_v<ExecutionContext&, execution_context&>>>
inline strand<typename ExecutionContext::executor_type> make_strand(ExecutionContext& ctx) {
    return strand<typename ExecutionContext::executor_type>(ctx.get_executor());
}

} // namespace asio

#endif // ASIO_STRAND_HPP
