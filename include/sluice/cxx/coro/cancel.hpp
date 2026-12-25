#ifndef SLUICE_CXX_CORO_CANCEL_HPP
#define SLUICE_CXX_CORO_CANCEL_HPP

#include <sluice/cxx/coro/core.hpp>

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace sluice {
namespace cxx {
namespace coro {

// ============================================================================
// 1. Zero-Polling Cancellation Protocol (CancelSource / CancelToken / StopTokenBridge)
// ============================================================================

class CancelToken {
public:
    constexpr CancelToken() noexcept = default;
    constexpr CancelToken(std::nullptr_t) noexcept {}

    [[nodiscard]] constexpr bool valid() const noexcept { return source_ != nullptr; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return valid(); }
    [[nodiscard]] inline bool is_cancelled() const noexcept;
    [[nodiscard]] inline Error reason() const noexcept;
    [[nodiscard]] inline Status status() const noexcept;

private:
    friend class CancelSource;
    friend class CancelCallbackNode;
    constexpr explicit CancelToken(CancelSource* s) noexcept : source_(s) {}
    CancelSource* source_ = nullptr;
};

static_assert(sizeof(CancelToken) == sizeof(void*), "CancelToken must be pointer-sized");
static_assert(std::is_trivially_copyable_v<CancelToken>, "CancelToken must be trivially copyable");

class CancelCallbackNode {
public:
    using CallbackFn = void (*)(void* ctx) noexcept;

    CancelCallbackNode() noexcept = default;
    CancelCallbackNode(const CancelCallbackNode&) = delete;
    CancelCallbackNode& operator=(const CancelCallbackNode&) = delete;
    CancelCallbackNode(CancelCallbackNode&&) = delete;
    CancelCallbackNode& operator=(CancelCallbackNode&&) = delete;
    ~CancelCallbackNode() noexcept { unregister_impl(true); }

    [[nodiscard]] inline bool try_register(CancelToken token, CallbackFn fn, void* ctx) noexcept;
    inline void unregister() noexcept { unregister_impl(false); }

private:
    friend class CancelSource;
    inline void unregister_impl(bool is_dtor) noexcept;
    CancelSource*       source_ = nullptr;
    CancelCallbackNode* prev_   = nullptr;
    CancelCallbackNode* next_   = nullptr;
    CallbackFn          fn_     = nullptr;
    void*               ctx_    = nullptr;
    // 0 = idle, 1 = linked in CancelSource::head_/tail_, 2 = linked in CancelSource::unretired_head_.
    uint8_t             linked_ = 0u;
};

static_assert(sizeof(CancelCallbackNode) == 48u || sizeof(void*) != 8u,
              "CancelCallbackNode must be 48B on 64-bit platforms");

namespace detail {

struct ActiveCancelScope {
    ActiveCancelScope*        prev   = nullptr;
    const CancelSource*       source = nullptr;
    const CancelCallbackNode* node   = nullptr;

    static ActiveCancelScope*& tls_head() noexcept {
        thread_local ActiveCancelScope* head = nullptr;
        return head;
    }

    ActiveCancelScope(const CancelSource* s, const CancelCallbackNode* n) noexcept
        : prev(tls_head()), source(s), node(n) {
        tls_head() = this;
    }

    ActiveCancelScope(const ActiveCancelScope&) = delete;
    ActiveCancelScope& operator=(const ActiveCancelScope&) = delete;

    ~ActiveCancelScope() noexcept {
        tls_head() = prev;
    }

    static bool is_running_on_this_thread(const CancelSource* s,
                                          const CancelCallbackNode* target) noexcept {
        for (ActiveCancelScope* cur = tls_head(); cur != nullptr; cur = cur->prev) {
            if (cur->source == s && cur->node == target) {
                return true;
            }
        }
        return false;
    }
};

} // namespace detail

class CancelSource {
public:
    CancelSource() noexcept = default;
    CancelSource(const CancelSource&) = delete;
    CancelSource& operator=(const CancelSource&) = delete;
    CancelSource(CancelSource&&) = delete;
    CancelSource& operator=(CancelSource&&) = delete;

    ~CancelSource() noexcept {
        detail::SpinLockGuard lk(lock_);
        if (head_ != nullptr || active_cancels_ != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("CancelSource", Error::busy);
        }
        // P1-B3: Detach any already-fired, unretired nodes whose callbacks have completed so
        // outer-scope CancelCallbackNode destructors never dereference a destroyed CancelSource.
        while (unretired_head_ != nullptr) {
            CancelCallbackNode* const n = unretired_head_;
            unretired_head_ = n->next_;
            n->prev_ = nullptr;
            n->next_ = nullptr;
            n->linked_ = 0u;
            n->source_ = nullptr;
            n->fn_ = nullptr;
            n->ctx_ = nullptr;
        }
    }

    [[nodiscard]] CancelToken token() noexcept { return CancelToken(this); }
    [[nodiscard]] bool is_cancelled() const noexcept {
        return state_.load(std::memory_order_acquire) < 0;
    }

    [[nodiscard]] Error reason() const noexcept {
        const int32_t s = state_.load(std::memory_order_acquire);
        return (s < 0) ? from_raw_error(s) : Error::cancelled;
    }

    bool request_cancel(Error reason = Error::cancelled) noexcept {
        int32_t expected = 0;
        const int32_t raw_r = to_raw(reason);
        const int32_t code = (raw_r < 0) ? raw_r : SLC_ERR_CANCELLED;
        if (!state_.compare_exchange_strong(
                expected, code, std::memory_order_acq_rel, std::memory_order_acquire)) {
            return false;
        }

        while (lock_.test_and_set(std::memory_order_acquire)) {
            detail::cpu_relax();
        }
        ++active_cancels_;

        for (;;) {
            CancelCallbackNode* const node = head_;
            if (node == nullptr) {
                --active_cancels_;
                lock_.clear(std::memory_order_release);
                return true;
            }
            head_ = node->next_;
            if (head_ != nullptr) {
                head_->prev_ = nullptr;
            } else {
                tail_ = nullptr;
            }
            // P1-B3: Move dequeued node to unretired_head_ under lock_ before running callback.
            node->prev_ = nullptr;
            node->next_ = unretired_head_;
            if (unretired_head_ != nullptr) {
                unretired_head_->prev_ = node;
            }
            unretired_head_ = node;
            node->linked_ = 2u;

            const CancelCallbackNode::CallbackFn fn = node->fn_;
            void* const ctx = node->ctx_;
            running_node_ = node;
            lock_.clear(std::memory_order_release);

            // Hard rule: never dereference `node` after releasing lock_!
            {
                detail::ActiveCancelScope scope(this, node);
                if (fn != nullptr) {
                    fn(ctx);
                }
            }

            while (lock_.test_and_set(std::memory_order_acquire)) {
                detail::cpu_relax();
            }
            running_node_ = nullptr;
            cb_done_epoch_.fetch_add(1u, std::memory_order_release);
            lock_.clear(std::memory_order_release);

            detail::cq_wake_notify_all_u32(cb_done_epoch_);

            while (lock_.test_and_set(std::memory_order_acquire)) {
                detail::cpu_relax();
            }
        }
    }

private:
    friend class CancelCallbackNode;

    std::atomic<int32_t>  state_{0};
    std::atomic_flag      lock_ = ATOMIC_FLAG_INIT;
    CancelCallbackNode*   head_ = nullptr;
    CancelCallbackNode*   tail_ = nullptr;
    CancelCallbackNode*   unretired_head_ = nullptr;
    CancelCallbackNode*   running_node_ = nullptr;
    uint32_t              active_cancels_ = 0u;
    std::atomic<uint32_t> cb_done_epoch_{0u};
};

static_assert(sizeof(CancelSource) == 48u || sizeof(void*) != 8u,
              "CancelSource must be 48B on 64-bit platforms");

inline bool CancelToken::is_cancelled() const noexcept {
    return source_ != nullptr && source_->is_cancelled();
}

inline Error CancelToken::reason() const noexcept {
    return (source_ != nullptr) ? source_->reason() : Error::cancelled;
}

inline Status CancelToken::status() const noexcept {
    return is_cancelled() ? Status(reason()) : Status::ok();
}

inline bool CancelCallbackNode::try_register(CancelToken token, CallbackFn fn, void* ctx) noexcept {
    if (!token.valid() || fn == nullptr) {
        return true;
    }
    assert(source_ == nullptr && "CancelCallbackNode::try_register called before retirement");
    CancelSource* const src = token.source_;
    detail::SpinLockGuard lk(src->lock_);
    if (src->state_.load(std::memory_order_acquire) < 0) {
        return false;
    }
    source_ = src;
    fn_ = fn;
    ctx_ = ctx;
    linked_ = 1u;
    prev_ = src->tail_;
    next_ = nullptr;
    if (src->tail_ != nullptr) {
        src->tail_->next_ = this;
    } else {
        src->head_ = this;
    }
    src->tail_ = this;
    return true;
}

inline void CancelCallbackNode::unregister_impl(bool is_dtor) noexcept {
    CancelSource* const src = source_;
    if (src == nullptr) {
        return;
    }
    for (;;) {
        while (src->lock_.test_and_set(std::memory_order_acquire)) {
            detail::cpu_relax();
        }
        if (linked_ == 1u) {
            // Branch A: still linked in pending list (not yet dequeued by request_cancel).
            if (prev_ != nullptr) {
                prev_->next_ = next_;
            } else {
                src->head_ = next_;
            }
            if (next_ != nullptr) {
                next_->prev_ = prev_;
            } else {
                src->tail_ = prev_;
            }
            prev_ = nullptr;
            next_ = nullptr;
            linked_ = 0u;
            source_ = nullptr;
            fn_ = nullptr;
            ctx_ = nullptr;
            src->lock_.clear(std::memory_order_release);
            return;
        }
        if (src->running_node_ != this) {
            // Branch B: callback has already completed and retired.
            if (linked_ == 2u) {
                if (prev_ != nullptr) {
                    prev_->next_ = next_;
                } else {
                    src->unretired_head_ = next_;
                }
                if (next_ != nullptr) {
                    next_->prev_ = prev_;
                }
            }
            prev_ = nullptr;
            next_ = nullptr;
            linked_ = 0u;
            source_ = nullptr;
            fn_ = nullptr;
            ctx_ = nullptr;
            src->lock_.clear(std::memory_order_release);
            return;
        }
        // Branch C: callback is currently running for this node.
        if (detail::ActiveCancelScope::is_running_on_this_thread(src, this)) {
            if (is_dtor) {
                // P1-B3: Node is being destroyed inside its own callback on this thread;
                // unlink from unretired_head_ so ~CancelSource() never touches freed memory.
                if (linked_ == 2u) {
                    if (prev_ != nullptr) {
                        prev_->next_ = next_;
                    } else {
                        src->unretired_head_ = next_;
                    }
                    if (next_ != nullptr) {
                        next_->prev_ = prev_;
                    }
                }
                prev_ = nullptr;
                next_ = nullptr;
                linked_ = 0u;
                source_ = nullptr;
                fn_ = nullptr;
                ctx_ = nullptr;
            }
            // B03-R2-01: For explicit unregister() (is_dtor == false), do NOT clear source_
            // on same-thread reentrant self-unregister! If ownership is handed off to another
            // thread before fn(ctx) returns, the other thread must still wait until
            // running_node_ != this.
            src->lock_.clear(std::memory_order_release);
            return;
        }
        const uint32_t epoch = src->cb_done_epoch_.load(std::memory_order_acquire);
        src->lock_.clear(std::memory_order_release);
#if SLUICE_CXX_HAS_LOCKFREE_WAKE_NOTIFY
        src->cb_done_epoch_.wait(epoch, std::memory_order_acquire);
#else
        while (src->cb_done_epoch_.load(std::memory_order_acquire) == epoch) {
            detail::cpu_relax();
        }
#endif
    }
}

// Optional user customization point; coro.hpp never includes <stop_token> or modifies namespace std.
template <typename StopTokenT, typename CallbackFn>
struct StopCallbackTraits;

template <typename StopTokenT, template <typename> class StopCallbackTmpl>
class StopTokenBridge {
    struct Forwarder {
        CancelSource* src;
        Error         reason;
        void operator()() const noexcept {
            (void)src->request_cancel(reason);
        }
    };
    using CallbackT = StopCallbackTmpl<Forwarder>;

public:
    explicit StopTokenBridge(StopTokenT stop_tok, Error reason = Error::cancelled) noexcept
        : cb_(std::move(stop_tok), Forwarder{&source_, reason}) {}

    StopTokenBridge(const StopTokenBridge&) = delete;
    StopTokenBridge& operator=(const StopTokenBridge&) = delete;
    StopTokenBridge(StopTokenBridge&&) = delete;
    StopTokenBridge& operator=(StopTokenBridge&&) = delete;
    ~StopTokenBridge() noexcept = default; // Destroys cb_ before source_.

    [[nodiscard]] CancelToken token() noexcept { return source_.token(); }
    [[nodiscard]] CancelSource& source() noexcept { return source_; }

private:
    CancelSource source_{};
    CallbackT    cb_;
};

template <template <typename> class StopCallbackTmpl, typename StopTokenT>
[[nodiscard]] StopTokenBridge<std::decay_t<StopTokenT>, StopCallbackTmpl>
make_stop_token_bridge(StopTokenT&& tok, Error reason = Error::cancelled) noexcept {
    return StopTokenBridge<std::decay_t<StopTokenT>, StopCallbackTmpl>(
        std::forward<StopTokenT>(tok), reason);
}

// ============================================================================
// 2. Zero-TLS CoroEnv & CurrentEnvTag
// ============================================================================

struct CoroEnv {
    GroupRef          group{};
    uint32_t          ordinal = 0u;
    CancelToken       cancel{};
    EngineScheduler*  engine_sched = nullptr;
    CoroCqDispatcher* cq_disp = nullptr;
};

namespace detail {

struct CurrentEnvTag {};

// Track 3A (v0.8.2): Opt-in empty tag allowing awaiters to auto-inherit parent CoroEnv
// (e.g. CancelToken) without TLS or heap allocation.
struct EnvAwareTag {};

struct CurrentEnvAwaiter {
    const CoroEnv* env_ptr = nullptr;

    [[nodiscard]] constexpr bool await_ready() const noexcept { return true; }
    constexpr void await_suspend(std::coroutine_handle<>) const noexcept {}
    [[nodiscard]] const CoroEnv& await_resume() const noexcept {
        static constexpr CoroEnv kDefaultEnv{};
        return env_ptr != nullptr ? *env_ptr : kDefaultEnv;
    }
};

} // namespace detail

[[nodiscard]] constexpr detail::CurrentEnvTag current_env() noexcept {
    return {};
}


} // namespace coro
} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_CORO_CANCEL_HPP
