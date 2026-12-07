#ifndef ASIO_STEADY_TIMER_HPP
#define ASIO_STEADY_TIMER_HPP

#include <asio/associated_allocator.hpp>
#include <asio/associated_executor.hpp>
#include <asio/io_context.hpp>
#include <asio/strand.hpp>
#include <asio/system_error.hpp>

#include <chrono>
#include <cstddef>
#include <memory>
#include <type_traits>
#include <utility>

namespace asio {

class steady_timer {
public:
    using clock_type = std::chrono::steady_clock;
    using duration = clock_type::duration;
    using time_point = clock_type::time_point;

    explicit steady_timer(io_context& ioc)
        : ioc_(&ioc) {}

    template <typename Alloc, std::uintptr_t Bits>
    explicit steady_timer(const io_context::basic_executor_type<Alloc, Bits>& ex)
        : ioc_(&ex.context()) {}

    template <typename Alloc, std::uintptr_t Bits>
    explicit steady_timer(const strand<io_context::basic_executor_type<Alloc, Bits>>& st)
        : ioc_(&st.context()) {
        // Re-bind to the exact strand instance by storing a type-erased invoker without std::function
        strand_holder_ = std::make_shared<StrandDispatch<strand<io_context::basic_executor_type<Alloc, Bits>>>>(st);
    }

    steady_timer(const steady_timer&) = delete;
    steady_timer& operator=(const steady_timer&) = delete;

    ~steady_timer() noexcept {
        cancel();
    }

    std::size_t expires_after(duration d) {
        std::size_t n = cancel();
        expiry_ = clock_type::now() + d;
        return n;
    }

    std::size_t cancel() noexcept {
        if (ioc_ == nullptr) {
            return 0u;
        }
        return ioc_->cancel_timers(this);
    }

    template <typename WaitHandler>
    void async_wait(WaitHandler&& handler) {
        using DecayH = std::decay_t<WaitHandler>;
        using HandlerAlloc = associated_allocator_t<DecayH>;
        HandlerAlloc h_alloc = get_associated_allocator(handler);

        struct TimerNode final : io_context::TimerOpBase {
            DecayH handler;
            HandlerAlloc alloc;
            io_context* ioc;
            std::shared_ptr<StrandDispatchBase> strand_disp;

            TimerNode(WaitHandler&& h_in, const HandlerAlloc& a_in,
                      io_context* i, std::shared_ptr<StrandDispatchBase> sd)
                : handler(std::forward<WaitHandler>(h_in)),
                  alloc(a_in),
                  ioc(i),
                  strand_disp(std::move(sd)) {}
        };
        using ReboundAlloc = typename std::allocator_traits<HandlerAlloc>::template rebind_alloc<TimerNode>;
        using Traits = std::allocator_traits<ReboundAlloc>;
        ReboundAlloc rebound(h_alloc);
        TimerNode* node = Traits::allocate(rebound, 1u);
        try {
            Traits::construct(rebound, node, std::forward<WaitHandler>(handler), h_alloc, ioc_, strand_holder_);
        } catch (...) {
            Traits::deallocate(rebound, node, 1u);
            throw;
        }
        node->expiry = expiry_;
        node->owner_tag = this;
        node->complete = [](io_context::TimerOpBase* base, const std::error_code& ec, bool invoke) {
            auto* n = static_cast<TimerNode*>(base);
            DecayH local_h = std::move(n->handler);
            HandlerAlloc local_a = std::move(n->alloc);
            io_context* local_ioc = n->ioc;
            auto local_sd = std::move(n->strand_disp);
            {
                ReboundAlloc ra(local_a);
                Traits::destroy(ra, n);
                Traits::deallocate(ra, n, 1u);
            }
            if (!invoke) {
                return;
            }
            struct ReadyCall {
                using allocator_type = HandlerAlloc;
                DecayH h;
                std::error_code ec;
                HandlerAlloc alloc;

                allocator_type get_allocator() const noexcept { return alloc; }
                void operator()() { std::move(h)(ec); }
            };
            if (local_sd) {
                local_sd->execute_erased(local_ioc, ReadyCall{std::move(local_h), ec, local_a});
            } else if (local_ioc != nullptr) {
                local_ioc->get_executor().execute(ReadyCall{std::move(local_h), ec, local_a});
            }
        };
        ioc_->add_timer(node);
    }

private:
    struct StrandDispatchBase {
        virtual ~StrandDispatchBase() = default;
        virtual std::shared_ptr<detail::StrandImpl> get_impl() const noexcept = 0;

        template <typename Fn>
        void execute_erased(io_context* ioc, Fn&& f) {
            using DecayFn = std::decay_t<Fn>;
            using HandlerAlloc = associated_allocator_t<DecayFn>;
            HandlerAlloc h_alloc = get_associated_allocator(f);
            struct OpNode final : detail::StrandOpBase {
                DecayFn fn;
                HandlerAlloc alloc;
                OpNode(Fn&& f_in, const HandlerAlloc& a_in)
                    : fn(std::forward<Fn>(f_in)), alloc(a_in) {}
            };
            using ReboundAlloc = typename std::allocator_traits<HandlerAlloc>::template rebind_alloc<OpNode>;
            using Traits = std::allocator_traits<ReboundAlloc>;
            ReboundAlloc rebound(h_alloc);
            OpNode* node = Traits::allocate(rebound, 1u);
            try {
                Traits::construct(rebound, node, std::forward<Fn>(f), h_alloc);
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
            auto impl = get_impl();
            auto ioc_ex = ioc->get_executor();
            using IocEx = decltype(ioc_ex);
            if (impl && impl->push(node)) {
                auto rollback_node = [&]() noexcept {
                    bool removed = false;
                    const bool has_more = impl->unlink_on_fail(node, removed);
                    if (removed) {
                        node->complete(node, /*run_handler=*/false);
                    }
                    if (has_more) {
                        bool fallback_dropped = false;
                        try {
                            detail::StrandImpl::ScopedDrainDropProbe fb_probe(&fallback_dropped);
                            ioc_ex.execute(
                                detail::StrandDrainInvoker<IocEx, std::allocator<void>>(
                                    impl, ioc_ex, std::allocator<void>{}));
                        } catch (...) {
                            fallback_dropped = true;
                        }
                        if (fallback_dropped) {
                            while (detail::StrandOpBase* op = impl->pop_or_stop()) {
                                op->complete(op, /*run_handler=*/false);
                            }
                        }
                    }
                };
                bool drain_dropped = false;
                try {
                    detail::StrandImpl::ScopedDrainDropProbe drop_probe(&drain_dropped);
                    ioc_ex.execute(detail::StrandDrainInvoker<IocEx, HandlerAlloc>(impl, ioc_ex, h_alloc));
                } catch (...) {
                    rollback_node();
                    throw;
                }
                if (drain_dropped) {
                    rollback_node();
                }
            }
        }
    };

    template <typename StrandEx>
    struct StrandDispatch final : StrandDispatchBase {
        StrandEx st;
        explicit StrandDispatch(const StrandEx& s) : st(s) {}

        std::shared_ptr<detail::StrandImpl> get_impl() const noexcept override {
            return st.detail_impl();
        }
    };

    io_context* ioc_ = nullptr;
    std::shared_ptr<StrandDispatchBase> strand_holder_{};
    time_point expiry_{};
};

} // namespace asio

#endif // ASIO_STEADY_TIMER_HPP
