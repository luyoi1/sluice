#ifndef ASIO_ANY_IO_EXECUTOR_HPP
#define ASIO_ANY_IO_EXECUTOR_HPP

#include <asio/associated_allocator.hpp>
#include <asio/execution.hpp>
#include <asio/execution_context.hpp>
#include <asio/prefer.hpp>
#include <asio/query.hpp>
#include <asio/require.hpp>
#include <asio/system_executor.hpp>

#include <memory>
#include <type_traits>
#include <utility>
#if !defined(ASIO_NO_TYPEID)
#  include <typeinfo>
#endif

namespace asio {

class any_io_executor {
public:
    any_io_executor() noexcept = default;
    any_io_executor(std::nullptr_t) noexcept {}
    any_io_executor(const any_io_executor&) noexcept = default;
    any_io_executor(any_io_executor&&) noexcept = default;
    any_io_executor& operator=(const any_io_executor&) noexcept = default;
    any_io_executor& operator=(any_io_executor&&) noexcept = default;
    ~any_io_executor() noexcept = default;

    template <typename Executor,
              typename DecayEx = std::decay_t<Executor>,
              typename = std::enable_if_t<
                  !std::is_same_v<DecayEx, any_io_executor> &&
                  !std::is_same_v<DecayEx, std::nullptr_t>>>
    any_io_executor(Executor&& ex)
        : impl_(std::make_shared<Model<DecayEx>>(std::forward<Executor>(ex))) {}

    explicit operator bool() const noexcept { return static_cast<bool>(impl_); }

#if !defined(ASIO_NO_TYPEID)
    const std::type_info& target_type() const noexcept {
        return impl_ ? impl_->target_type() : typeid(void);
    }

    template <typename T>
    const T* target() const noexcept {
        if (!impl_ || impl_->target_type() != typeid(T)) {
            return nullptr;
        }
        return static_cast<const T*>(impl_->target_ptr());
    }

    template <typename T>
    T* target() noexcept {
        if (!impl_ || impl_->target_type() != typeid(T)) {
            return nullptr;
        }
        return static_cast<T*>(impl_->target_ptr());
    }
#endif

    execution_context& context() const noexcept {
        if (impl_) {
            return impl_->context();
        }
        return system_executor{}.context();
    }

    execution_context& query(execution::context_t) const noexcept {
        return context();
    }

    execution::outstanding_work_t query(execution::outstanding_work_t) const noexcept {
        if (impl_) {
            return impl_->query_work();
        }
        return execution::outstanding_work.untracked;
    }

    any_io_executor require(execution::outstanding_work_t::tracked_t) const {
        if (!impl_) {
            return {};
        }
        any_io_executor out;
        out.impl_ = impl_->prefer_tracked();
        return out;
    }

    any_io_executor require(execution::outstanding_work_t::untracked_t) const {
        if (!impl_) {
            return {};
        }
        any_io_executor out;
        out.impl_ = impl_->prefer_untracked();
        return out;
    }

    any_io_executor prefer(execution::outstanding_work_t::tracked_t) const {
        return require(execution::outstanding_work.tracked);
    }

    any_io_executor prefer(execution::outstanding_work_t::untracked_t) const {
        return require(execution::outstanding_work.untracked);
    }

    any_io_executor require(execution::blocking_t::never_t) const { return *this; }
    any_io_executor require(execution::blocking_t::possibly_t) const { return *this; }
    any_io_executor prefer(execution::blocking_t::never_t) const { return *this; }
    any_io_executor prefer(execution::blocking_t::possibly_t) const { return *this; }

    any_io_executor prefer(execution::allocator_t<void>) const {
        if (!impl_) {
            return {};
        }
        any_io_executor out;
        out.impl_ = impl_->prefer_default_allocator();
        return out;
    }

    template <typename Function>
    void execute(Function&& f) const {
        if (!impl_) {
            return;
        }
        using DecayFn = std::decay_t<Function>;
        using HandlerAlloc = associated_allocator_t<DecayFn>;
        HandlerAlloc h_alloc = get_associated_allocator(f);

        struct TaskNode final : ErasedTask {
            DecayFn fn;
            HandlerAlloc alloc;
            TaskNode(Function&& f_in, const HandlerAlloc& a_in)
                : fn(std::forward<Function>(f_in)), alloc(a_in) {}
        };
        using ReboundAlloc = typename std::allocator_traits<HandlerAlloc>::template rebind_alloc<TaskNode>;
        using Traits = std::allocator_traits<ReboundAlloc>;
        ReboundAlloc rebound(h_alloc);
        TaskNode* node = Traits::allocate(rebound, 1u);
        try {
            Traits::construct(rebound, node, std::forward<Function>(f), h_alloc);
        } catch (...) {
            Traits::deallocate(rebound, node, 1u);
            throw;
        }
        node->run = [](ErasedTask* base, bool invoke) {
            auto* n = static_cast<TaskNode*>(base);
            if constexpr (std::is_nothrow_move_constructible_v<DecayFn>) {
                DecayFn local_fn = std::move(n->fn);
                {
                    ReboundAlloc ra(n->alloc);
                    Traits::destroy(ra, n);
                    Traits::deallocate(ra, n, 1u);
                }
                if (invoke) {
                    local_fn();
                }
            } else {
                struct Guard {
                    TaskNode* ptr;
                    ~Guard() noexcept {
                        ReboundAlloc ra(ptr->alloc);
                        Traits::destroy(ra, ptr);
                        Traits::deallocate(ra, ptr, 1u);
                    }
                } g{n};
                if (invoke) {
                    n->fn();
                }
            }
        };
        impl_->execute_task(node);
    }

    friend bool operator==(const any_io_executor& a, const any_io_executor& b) noexcept {
        if (a.impl_ == b.impl_) {
            return true;
        }
        if (!a.impl_ || !b.impl_) {
            return false;
        }
        return a.impl_->equals(*b.impl_);
    }

    friend bool operator!=(const any_io_executor& a, const any_io_executor& b) noexcept {
        return !(a == b);
    }

private:
    struct ErasedTask {
        void (*run)(ErasedTask*, bool invoke) = nullptr;
    };

    struct ErasedTaskHandle {
        ErasedTask* ptr = nullptr;
        explicit ErasedTaskHandle(ErasedTask* p) noexcept : ptr(p) {}
        ErasedTaskHandle(const ErasedTaskHandle&) = delete;
        ErasedTaskHandle& operator=(const ErasedTaskHandle&) = delete;
        ErasedTaskHandle(ErasedTaskHandle&& o) noexcept : ptr(o.ptr) { o.ptr = nullptr; }
        ErasedTaskHandle& operator=(ErasedTaskHandle&& o) noexcept {
            if (this != &o) {
                reset();
                ptr = o.ptr;
                o.ptr = nullptr;
            }
            return *this;
        }
        ~ErasedTaskHandle() noexcept { reset(); }
        void reset() noexcept {
            if (ptr != nullptr) {
                ErasedTask* p = ptr;
                ptr = nullptr;
                p->run(p, false);
            }
        }
        void operator()() {
            if (ptr != nullptr) {
                ErasedTask* p = ptr;
                ptr = nullptr;
                p->run(p, true);
            }
        }
    };

    struct Concept {
        virtual ~Concept() = default;
        virtual execution_context& context() const noexcept = 0;
        virtual execution::outstanding_work_t query_work() const noexcept = 0;
        virtual std::shared_ptr<Concept> prefer_tracked() const = 0;
        virtual std::shared_ptr<Concept> prefer_untracked() const = 0;
        virtual std::shared_ptr<Concept> prefer_default_allocator() const = 0;
        virtual void execute_task(ErasedTask* task) const = 0;
        virtual bool equals(const Concept& other) const noexcept = 0;
#if !defined(ASIO_NO_TYPEID)
        virtual const std::type_info& target_type() const noexcept = 0;
        virtual void* target_ptr() noexcept = 0;
        virtual const void* target_ptr() const noexcept = 0;
#endif
    };

    template <typename Ex>
    struct Model final : Concept {
        Ex ex;

        explicit Model(Ex e) : ex(std::move(e)) {}

        execution_context& context() const noexcept override {
            if constexpr (can_query_v<const Ex&, execution::context_t>) {
                return ::asio::query(ex, execution::context);
            } else {
                return system_executor{}.context();
            }
        }

        execution::outstanding_work_t query_work() const noexcept override {
            if constexpr (can_query_v<const Ex&, execution::outstanding_work_t>) {
                return ::asio::query(ex, execution::outstanding_work);
            } else {
                return execution::outstanding_work.untracked;
            }
        }

        std::shared_ptr<Concept> prefer_tracked() const override {
            auto next = ::asio::prefer(ex, execution::outstanding_work.tracked);
            using NextEx = std::decay_t<decltype(next)>;
            return std::make_shared<Model<NextEx>>(std::move(next));
        }

        std::shared_ptr<Concept> prefer_untracked() const override {
            auto next = ::asio::prefer(ex, execution::outstanding_work.untracked);
            using NextEx = std::decay_t<decltype(next)>;
            return std::make_shared<Model<NextEx>>(std::move(next));
        }

        std::shared_ptr<Concept> prefer_default_allocator() const override {
            auto next = ::asio::prefer(ex, execution::allocator);
            using NextEx = std::decay_t<decltype(next)>;
            return std::make_shared<Model<NextEx>>(std::move(next));
        }

        void execute_task(ErasedTask* task) const override {
            ex.execute(ErasedTaskHandle(task));
        }

        bool equals(const Concept& other) const noexcept override {
#if !defined(ASIO_NO_TYPEID)
            if (other.target_type() != typeid(Ex)) {
                return false;
            }
            return ex == *static_cast<const Ex*>(other.target_ptr());
#else
            return this == &other;
#endif
        }

#if !defined(ASIO_NO_TYPEID)
        const std::type_info& target_type() const noexcept override { return typeid(Ex); }
        void* target_ptr() noexcept override { return &ex; }
        const void* target_ptr() const noexcept override { return &ex; }
#endif
    };

    std::shared_ptr<Concept> impl_{};
};

namespace execution {
template <typename... SupportableProperties>
class any_executor : public ::asio::any_io_executor {
public:
    using ::asio::any_io_executor::any_io_executor;
};
} // namespace execution

} // namespace asio

#endif // ASIO_ANY_IO_EXECUTOR_HPP
