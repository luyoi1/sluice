#ifndef SLUICE_EXECUTION_SCOPE_HPP
#define SLUICE_EXECUTION_SCOPE_HPP

// Sluice P3149 counting_scope: ScopeSlab, counting_scope, nest, associate,
// SpawnSlot, spawn_in, spawn, and join.

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <new>
#include <type_traits>
#include <utility>

#include <sluice/cxx/group.hpp>
#include <sluice/execution/combinators.hpp>
#include <sluice/execution/core.hpp>

namespace sluice {
namespace execution {

// ============================================================================
// 7. P3149 counting_scope (Zero-Alloc nest / associate / spawn_in / spawn(slab) / join)
// ============================================================================

template <std::size_t SlotBytes = 1024u, std::size_t SlotCount = 32u>
class ScopeSlab {
    static_assert(SlotBytes >= sizeof(void*) && (SlotBytes % 64u) == 0u,
                  "ScopeSlab SlotBytes must be a multiple of 64B");
    static_assert(SlotCount >= 1u, "ScopeSlab SlotCount must be >= 1");

public:
    static constexpr std::size_t kAlignment = 64u;

    ScopeSlab() noexcept {
        for (std::size_t i = SlotCount; i > 0u; --i) {
            unsigned char* const slot = storage_ + (i - 1u) * SlotBytes;
            ::new (static_cast<void*>(slot)) void*(free_head_);
            free_head_ = slot;
        }
    }

    ScopeSlab(const ScopeSlab&) = delete;
    ScopeSlab& operator=(const ScopeSlab&) = delete;
    ScopeSlab(ScopeSlab&&) = delete;
    ScopeSlab& operator=(ScopeSlab&&) = delete;

    ~ScopeSlab() noexcept {
        detail::SpinLockGuard lk(lock_);
        if (in_use_ != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("ScopeSlab", Error::busy);
        }
    }

    [[nodiscard]] void* allocate(std::size_t bytes) noexcept {
        if (bytes > SlotBytes) {
            return nullptr;
        }
        detail::SpinLockGuard lk(lock_);
        if (free_head_ == nullptr) {
            return nullptr;
        }
        void* const p = free_head_;
        free_head_ = *static_cast<void**>(p);
        ++in_use_;
        return p;
    }

    void deallocate(void* ptr) noexcept {
        if (ptr == nullptr) {
            return;
        }
        detail::SpinLockGuard lk(lock_);
        assert(in_use_ > 0u && "ScopeSlab::deallocate underflow");
        ::new (ptr) void*(free_head_);
        free_head_ = ptr;
        --in_use_;
    }

    [[nodiscard]] std::size_t in_use() const noexcept {
        detail::SpinLockGuard lk(lock_);
        return in_use_;
    }

    [[nodiscard]] static constexpr std::size_t slot_bytes() noexcept { return SlotBytes; }
    [[nodiscard]] static constexpr std::size_t capacity() noexcept { return SlotCount; }

private:
    alignas(64) unsigned char storage_[SlotCount * SlotBytes]{};
    mutable std::atomic_flag  lock_ = ATOMIC_FLAG_INIT;
    void*                     free_head_ = nullptr;
    std::size_t               in_use_ = 0u;
};

class counting_scope {
public:
    struct JoinWaiter {
        using CompleteFn = void (*)(JoinWaiter* self) noexcept;
        CompleteFn complete = nullptr;
    };

    enum class JoinAttach : uint8_t {
        immediate = 0u,
        pending   = 1u,
        busy      = 2u,
    };

    class token {
    public:
        constexpr token() noexcept = default;

        [[nodiscard]] bool valid() const noexcept { return scope_ != nullptr; }
        [[nodiscard]] bool try_associate() const noexcept {
            return scope_ != nullptr && scope_->try_associate();
        }
        void disassociate() const noexcept {
            if (scope_ != nullptr) {
                scope_->disassociate();
            }
        }
        [[nodiscard]] inplace_stop_token stop_token() const noexcept {
            return (scope_ != nullptr) ? scope_->stop_token() : inplace_stop_token{};
        }
        [[nodiscard]] GroupRef group() const noexcept {
            return (scope_ != nullptr) ? scope_->group() : GroupRef{};
        }
        [[nodiscard]] counting_scope* scope() const noexcept { return scope_; }

        template <sender S>
        [[nodiscard]] auto associate(S&& sndr) const noexcept;

    private:
        friend class counting_scope;
        constexpr explicit token(counting_scope* s) noexcept : scope_(s) {}
        counting_scope* scope_ = nullptr;
    };

    template <typename Rcvr>
    class JoinOp {
    public:
        using operation_state_concept = operation_state_t;

        JoinOp(counting_scope* scope, Rcvr&& rcvr) noexcept
            : scope_(scope), rcvr_(std::move(rcvr)) {}

        JoinOp(const JoinOp&) = delete;
        JoinOp& operator=(const JoinOp&) = delete;
        JoinOp(JoinOp&&) = delete;
        JoinOp& operator=(JoinOp&&) = delete;

        void start() noexcept {
            if (scope_ == nullptr) {
                set_error(std::move(rcvr_), Error::invalid_arg);
                return;
            }
            waiter_.owner = this;
            waiter_.complete = &JoinOp::on_joined;
            const JoinAttach res = scope_->try_attach_joiner(&waiter_);
            if (res == JoinAttach::immediate) {
                set_value(std::move(rcvr_));
            } else if (res == JoinAttach::busy) {
                set_error(std::move(rcvr_), Error::busy);
            }
        }

    private:
        struct OwnedWaiter : JoinWaiter {
            JoinOp* owner = nullptr;
        };

        static void on_joined(JoinWaiter* w) noexcept {
            auto* self = static_cast<OwnedWaiter*>(w)->owner;
            set_value(std::move(self->rcvr_));
        }

        counting_scope* scope_ = nullptr;
        OwnedWaiter     waiter_{};
        Rcvr            rcvr_;
    };

    class JoinSender {
    public:
        using sender_concept = sender_t;

        constexpr explicit JoinSender(counting_scope* scope) noexcept : scope_(scope) {}

        [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
            -> completion_signatures<set_value_t(), set_error_t(Error), set_stopped_t()> {
            return {};
        }

        template <typename Env>
        [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
            -> completion_signatures<set_value_t(), set_error_t(Error), set_stopped_t()> {
            return {};
        }

        template <receiver R>
        [[nodiscard]] JoinOp<std::remove_cvref_t<R>> connect(R&& r) const noexcept {
            return JoinOp<std::remove_cvref_t<R>>(scope_, std::forward<R>(r));
        }

    private:
        counting_scope* scope_ = nullptr;
    };

    counting_scope() noexcept = default;
    explicit counting_scope(cxx::ScopedTaskGroup& sg) noexcept : group_(sg.ref()) {}
    explicit counting_scope(GroupRef group) noexcept : group_(group) {}

    counting_scope(const counting_scope&) = delete;
    counting_scope& operator=(const counting_scope&) = delete;
    counting_scope(counting_scope&&) = delete;
    counting_scope& operator=(counting_scope&&) = delete;

    ~counting_scope() noexcept {
        detail::SpinLockGuard lk(lock_);
        if (count_ != 0u ||
            state_ == kOpen ||
            state_ == kOpenAndJoining ||
            state_ == kClosedAndJoining) {
            ::sluice::cxx::detail::fatal_dtor_error("counting_scope", Error::busy);
        }
    }

    [[nodiscard]] token get_token() noexcept { return token(this); }
    [[nodiscard]] inplace_stop_token stop_token() noexcept { return stop_src_.get_token(); }
    [[nodiscard]] GroupRef group() const noexcept { return group_; }

    void close() noexcept {
        detail::SpinLockGuard lk(lock_);
        if (state_ == kUnused || state_ == kOpen) {
            state_ = kClosed;
        } else if (state_ == kOpenAndJoining) {
            state_ = kClosedAndJoining;
        }
    }

    bool request_stop() noexcept {
        if (group_.valid()) {
            (void)slc_group_request_cancel(group_.native_handle(), 0u, SLC_ERR_CANCELLED);
        }
        return stop_src_.request_stop();
    }

    [[nodiscard]] JoinSender join() noexcept { return JoinSender(this); }

    [[nodiscard]] bool try_associate() noexcept {
        detail::SpinLockGuard lk(lock_);
        if (state_ == kUnused || state_ == kOpen || state_ == kOpenAndJoining) {
            if (state_ == kUnused) {
                state_ = kOpen;
            }
            ++count_;
            return true;
        }
        return false;
    }

    void disassociate() noexcept {
        JoinWaiter* waiter = nullptr;
        {
            detail::SpinLockGuard lk(lock_);
            assert(count_ > 0u && "counting_scope::disassociate underflow");
            --count_;
            if (count_ == 0u && (state_ == kOpenAndJoining || state_ == kClosedAndJoining)) {
                state_ = kJoined;
                waiter = join_waiter_;
                join_waiter_ = nullptr;
            }
        }
        if (waiter != nullptr && waiter->complete != nullptr) {
            waiter->complete(waiter);
        }
    }

    [[nodiscard]] std::size_t count() const noexcept {
        detail::SpinLockGuard lk(lock_);
        return count_;
    }

    [[nodiscard]] bool is_closed() const noexcept {
        detail::SpinLockGuard lk(lock_);
        return state_ == kClosed || state_ == kClosedAndJoining || state_ == kJoined;
    }

private:
    static constexpr uint8_t kUnused           = 0u;
    static constexpr uint8_t kOpen             = 1u;
    static constexpr uint8_t kOpenAndJoining   = 2u;
    static constexpr uint8_t kClosed           = 3u;
    static constexpr uint8_t kClosedAndJoining = 4u;
    static constexpr uint8_t kJoined           = 5u;

    [[nodiscard]] JoinAttach try_attach_joiner(JoinWaiter* waiter) noexcept {
        detail::SpinLockGuard lk(lock_);
        if (count_ == 0u) {
            state_ = kJoined;
            return JoinAttach::immediate;
        }
        if (join_waiter_ != nullptr) {
            return JoinAttach::busy;
        }
        if (state_ == kOpen || state_ == kUnused) {
            state_ = kOpenAndJoining;
        } else if (state_ == kClosed) {
            state_ = kClosedAndJoining;
        }
        join_waiter_ = waiter;
        return JoinAttach::pending;
    }

    mutable std::atomic_flag lock_ = ATOMIC_FLAG_INIT;
    uint8_t                  state_ = kUnused;
    std::size_t              count_ = 0u;
    JoinWaiter*              join_waiter_ = nullptr;
    GroupRef                 group_{};
    inplace_stop_source      stop_src_{};
};

namespace detail {

template <typename Sndr, typename Rcvr>
class NestOp {
    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ChildEnv  = OverrideStopTokenEnv<ParentEnv>;

    struct NestReceiver {
        using receiver_concept = receiver_t;
        NestOp* op;

        [[nodiscard]] constexpr ChildEnv get_env() const noexcept {
            return ChildEnv{
                op->scope_->stop_token(),
                ::sluice::execution::get_env(op->rcvr_)};
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            counting_scope* const sc = op->scope_;
            sc->disassociate();
            ::sluice::execution::set_value(std::move(op->rcvr_), std::forward<Args>(args)...);
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            counting_scope* const sc = op->scope_;
            sc->disassociate();
            ::sluice::execution::set_error(std::move(op->rcvr_), std::forward<E>(e));
        }

        void set_stopped() && noexcept {
            counting_scope* const sc = op->scope_;
            sc->disassociate();
            ::sluice::execution::set_stopped(std::move(op->rcvr_));
        }
    };

    using InnerOp = decltype(connect(std::declval<Sndr>(), std::declval<NestReceiver>()));

public:
    using operation_state_concept = operation_state_t;

    NestOp(Sndr&& sndr, counting_scope* scope, Rcvr&& rcvr) noexcept
        : scope_(scope),
          rcvr_(std::move(rcvr)),
          inner_(connect(std::move(sndr), NestReceiver{this})) {}

    NestOp(const NestOp&) = delete;
    NestOp& operator=(const NestOp&) = delete;
    NestOp(NestOp&&) = delete;
    NestOp& operator=(NestOp&&) = delete;

    void start() noexcept {
        if (scope_ == nullptr || !scope_->try_associate()) {
            set_stopped(std::move(rcvr_));
            return;
        }
        ::sluice::execution::start(inner_);
    }

private:
    counting_scope* scope_ = nullptr;
    Rcvr            rcvr_;
    InnerOp         inner_;
};

template <typename Sndr>
class NestSender {
public:
    using sender_concept = sender_t;

    NestSender(Sndr sndr, counting_scope* scope) noexcept(
        std::is_nothrow_move_constructible_v<Sndr>)
        : sndr_(std::move(sndr)), scope_(scope) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using ChildEnv = OverrideStopTokenEnv<std::remove_cvref_t<Env>>;
        return CompletionSigsOf<Sndr, ChildEnv>{};
    }

    template <receiver R>
    [[nodiscard]] NestOp<Sndr, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return NestOp<Sndr, std::remove_cvref_t<R>>(
            std::move(sndr_), scope_, std::forward<R>(r));
    }

private:
    Sndr            sndr_;
    counting_scope* scope_ = nullptr;
};

template <typename... Args>
inline void discard_values(Args&&... args) noexcept {
    if constexpr (sizeof...(Args) > 0u) {
        auto sink = std::tuple<std::decay_t<Args>...>(std::forward<Args>(args)...);
        (void)sink;
    }
}

template <typename SlabT, typename Sndr>
class SlabSpawnOp {
    struct Receiver {
        using receiver_concept = receiver_t;
        SlabSpawnOp* op;

        [[nodiscard]] prop<get_stop_token_t, inplace_stop_token> get_env() const noexcept {
            return prop<get_stop_token_t, inplace_stop_token>{get_stop_token, op->scope_->stop_token()};
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            discard_values(std::forward<Args>(args)...);
            op->destroy_and_disassociate();
        }

        template <typename E>
        void set_error(E&&) && noexcept {
            op->destroy_and_disassociate();
        }

        void set_stopped() && noexcept {
            op->destroy_and_disassociate();
        }
    };

    using InnerOp = decltype(connect(std::declval<Sndr>(), std::declval<Receiver>()));

public:
    SlabSpawnOp(counting_scope* scope, SlabT* slab, Sndr&& sndr) noexcept
        : scope_(scope),
          slab_(slab),
          inner_(connect(std::move(sndr), Receiver{this})) {}

    SlabSpawnOp(const SlabSpawnOp&) = delete;
    SlabSpawnOp& operator=(const SlabSpawnOp&) = delete;
    SlabSpawnOp(SlabSpawnOp&&) = delete;
    SlabSpawnOp& operator=(SlabSpawnOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(inner_);
    }

private:
    void destroy_and_disassociate() noexcept {
        counting_scope* const sc = scope_;
        SlabT* const sl = slab_;
        void* const mem = this;
        this->~SlabSpawnOp();
        sl->deallocate(mem);
        sc->disassociate();
    }

    counting_scope* scope_ = nullptr;
    SlabT*          slab_ = nullptr;
    InnerOp         inner_;
};

#if !SLUICE_CXX_HEAP_ALLOC_FORBIDDEN
template <typename Sndr>
class HeapSpawnOp {
    struct Receiver {
        using receiver_concept = receiver_t;
        HeapSpawnOp* op;

        [[nodiscard]] prop<get_stop_token_t, inplace_stop_token> get_env() const noexcept {
            return prop<get_stop_token_t, inplace_stop_token>{get_stop_token, op->scope_->stop_token()};
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            discard_values(std::forward<Args>(args)...);
            op->destroy_and_disassociate();
        }

        template <typename E>
        void set_error(E&&) && noexcept {
            op->destroy_and_disassociate();
        }

        void set_stopped() && noexcept {
            op->destroy_and_disassociate();
        }
    };

    using InnerOp = decltype(connect(std::declval<Sndr>(), std::declval<Receiver>()));

public:
    HeapSpawnOp(counting_scope* scope, Sndr&& sndr) noexcept
        : scope_(scope),
          inner_(connect(std::move(sndr), Receiver{this})) {}

    HeapSpawnOp(const HeapSpawnOp&) = delete;
    HeapSpawnOp& operator=(const HeapSpawnOp&) = delete;
    HeapSpawnOp(HeapSpawnOp&&) = delete;
    HeapSpawnOp& operator=(HeapSpawnOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(inner_);
    }

private:
    void destroy_and_disassociate() noexcept {
        counting_scope* const sc = scope_;
        void* const mem = this;
        this->~HeapSpawnOp();
        if constexpr (alignof(HeapSpawnOp) > __STDCPP_DEFAULT_NEW_ALIGNMENT__) {
            ::operator delete(mem, std::align_val_t{alignof(HeapSpawnOp)});
        } else {
            ::operator delete(mem);
        }
        sc->disassociate();
    }

    counting_scope* scope_ = nullptr;
    InnerOp         inner_;
};
#endif // !SLUICE_CXX_HEAP_ALLOC_FORBIDDEN

} // namespace detail

template <sender S>
[[nodiscard]] inline detail::NestSender<std::remove_cvref_t<S>> nest(
    S&& sndr, counting_scope::token tok) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
    return detail::NestSender<std::remove_cvref_t<S>>(std::forward<S>(sndr), tok.scope());
}

namespace detail {

template <typename Sndr, typename Rcvr>
class AssociateOp {
    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ChildEnv  = OverrideStopTokenEnv<ParentEnv>;

    struct AssocReceiver {
        using receiver_concept = receiver_t;
        AssociateOp* op;

        [[nodiscard]] constexpr ChildEnv get_env() const noexcept {
            return ChildEnv{
                (op->scope_ != nullptr) ? op->scope_->stop_token() : inplace_stop_token{},
                ::sluice::execution::get_env(op->rcvr_)};
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            counting_scope* const sc = op->release_scope();
            if (sc != nullptr) {
                sc->disassociate();
            }
            ::sluice::execution::set_value(std::move(op->rcvr_), std::forward<Args>(args)...);
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            counting_scope* const sc = op->release_scope();
            if (sc != nullptr) {
                sc->disassociate();
            }
            ::sluice::execution::set_error(std::move(op->rcvr_), std::forward<E>(e));
        }

        void set_stopped() && noexcept {
            counting_scope* const sc = op->release_scope();
            if (sc != nullptr) {
                sc->disassociate();
            }
            ::sluice::execution::set_stopped(std::move(op->rcvr_));
        }
    };

    using InnerOp = decltype(connect(std::declval<Sndr>(), std::declval<AssocReceiver>()));

public:
    using operation_state_concept = operation_state_t;

    AssociateOp(Sndr&& sndr, counting_scope* scope, bool associated, Rcvr&& rcvr) noexcept
        : scope_(associated ? scope : nullptr),
          rcvr_(std::move(rcvr)),
          inner_(connect(std::move(sndr), AssocReceiver{this})) {}

    AssociateOp(const AssociateOp&) = delete;
    AssociateOp& operator=(const AssociateOp&) = delete;
    AssociateOp(AssociateOp&&) = delete;
    AssociateOp& operator=(AssociateOp&&) = delete;

    ~AssociateOp() noexcept {
        counting_scope* const sc = release_scope();
        if (sc != nullptr) {
            sc->disassociate();
        }
    }

    void start() noexcept {
        if (scope_ == nullptr) {
            set_stopped(std::move(rcvr_));
            return;
        }
        ::sluice::execution::start(inner_);
    }

private:
    counting_scope* release_scope() noexcept {
        counting_scope* const sc = scope_;
        scope_ = nullptr;
        return sc;
    }

    counting_scope* scope_ = nullptr;
    Rcvr            rcvr_;
    InnerOp         inner_;
};

template <typename Sndr>
class AssociateSender {
public:
    using sender_concept = sender_t;

    AssociateSender(Sndr sndr, counting_scope* scope) noexcept(
        std::is_nothrow_move_constructible_v<Sndr>)
        : sndr_(std::move(sndr)),
          scope_(scope),
          associated_(scope != nullptr && scope->try_associate()) {}

    AssociateSender(const AssociateSender&) = delete;
    AssociateSender& operator=(const AssociateSender&) = delete;

    AssociateSender(AssociateSender&& other) noexcept(
        std::is_nothrow_move_constructible_v<Sndr>)
        : sndr_(std::move(other.sndr_)),
          scope_(other.scope_),
          associated_(other.associated_) {
        other.scope_ = nullptr;
        other.associated_ = false;
    }

    AssociateSender& operator=(AssociateSender&&) = delete;

    ~AssociateSender() noexcept {
        if (associated_ && scope_ != nullptr) {
            scope_->disassociate();
        }
    }

    [[nodiscard]] bool associated() const noexcept { return associated_; }

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using ChildEnv = OverrideStopTokenEnv<std::remove_cvref_t<Env>>;
        using Sigs = CompletionSigsOf<Sndr, ChildEnv>;
        return typename SigListAppendUnique<Sigs, set_stopped_t()>::type{};
    }

    template <receiver R>
    [[nodiscard]] AssociateOp<Sndr, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        counting_scope* const sc = scope_;
        const bool assoc = associated_;
        scope_ = nullptr;
        associated_ = false;
        return AssociateOp<Sndr, std::remove_cvref_t<R>>(
            std::move(sndr_), sc, assoc, std::forward<R>(r));
    }

private:
    Sndr            sndr_;
    counting_scope* scope_ = nullptr;
    bool            associated_ = false;
};

} // namespace detail

template <sender S>
[[nodiscard]] inline detail::AssociateSender<std::remove_cvref_t<S>> associate(
    S&& sndr, counting_scope::token tok) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
    return detail::AssociateSender<std::remove_cvref_t<S>>(std::forward<S>(sndr), tok.scope());
}

template <sender S>
[[nodiscard]] inline auto counting_scope::token::associate(S&& sndr) const noexcept {
    return ::sluice::execution::associate(std::forward<S>(sndr), *this);
}

template <sender S>
class SpawnSlot {
    struct Receiver {
        using receiver_concept = receiver_t;
        SpawnSlot* slot;

        [[nodiscard]] prop<get_stop_token_t, inplace_stop_token> get_env() const noexcept {
            return prop<get_stop_token_t, inplace_stop_token>{get_stop_token, slot->scope_->stop_token()};
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            detail::discard_values(std::forward<Args>(args)...);
            slot->finish();
        }

        template <typename E>
        void set_error(E&&) && noexcept {
            slot->finish();
        }

        void set_stopped() && noexcept {
            slot->finish();
        }
    };

    using InnerOp = decltype(connect(std::declval<S>(), std::declval<Receiver>()));

public:
    SpawnSlot() noexcept = default;
    SpawnSlot(const SpawnSlot&) = delete;
    SpawnSlot& operator=(const SpawnSlot&) = delete;
    SpawnSlot(SpawnSlot&&) = delete;
    SpawnSlot& operator=(SpawnSlot&&) = delete;

    ~SpawnSlot() noexcept {
        if (busy_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("SpawnSlot", Error::busy);
        }
    }

    [[nodiscard]] bool is_idle() const noexcept {
        return busy_.load(std::memory_order_acquire) == 0u;
    }

    template <typename SArg>
    [[nodiscard]] Status try_start(SArg&& sndr, counting_scope::token tok) noexcept {
        if (!tok.valid()) {
            return Status(Error::invalid_arg);
        }
        uint8_t expected = 0u;
        if (!busy_.compare_exchange_strong(
                expected, 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
            return Status(Error::busy);
        }
        if (!tok.try_associate()) {
            busy_.store(0u, std::memory_order_release);
            return Status(Error::busy);
        }
        scope_ = tok.scope();
        op_.emplace_with([&]() noexcept {
            return connect(std::forward<SArg>(sndr), Receiver{this});
        });
        ::sluice::execution::start(op_.get());
        return Status::ok();
    }

private:
    void finish() noexcept {
        counting_scope* const sc = scope_;
        scope_ = nullptr;
        op_.reset();
        busy_.store(0u, std::memory_order_release);
        sc->disassociate();
    }

    counting_scope*              scope_ = nullptr;
    detail::SlotStorage<InnerOp> op_{};
    std::atomic<uint8_t>         busy_{0u};
};

template <sender S>
[[nodiscard]] inline Status spawn_in(
    SpawnSlot<std::remove_cvref_t<S>>& slot,
    S&& sndr,
    counting_scope::token tok) noexcept {
    return slot.try_start(std::forward<S>(sndr), tok);
}

template <sender S, std::size_t SlotBytes, std::size_t SlotCount>
[[nodiscard]] inline Status spawn(
    S&& sndr,
    counting_scope::token tok,
    ScopeSlab<SlotBytes, SlotCount>& slab) noexcept {
    using SlabT = ScopeSlab<SlotBytes, SlotCount>;
    using OpT   = detail::SlabSpawnOp<SlabT, std::remove_cvref_t<S>>;
    static_assert(sizeof(OpT) <= SlabT::slot_bytes(),
                  "ScopeSlab SlotBytes is too small for spawned operation state");
    static_assert(alignof(OpT) <= SlabT::kAlignment,
                  "ScopeSlab alignment is too small for spawned operation state");
    if (!tok.valid()) {
        return Status(Error::invalid_arg);
    }
    if (!tok.try_associate()) {
        return Status(Error::busy);
    }
    void* const mem = slab.allocate(sizeof(OpT));
    if (mem == nullptr) {
        tok.disassociate();
        return Status(Error::no_mem);
    }
    auto* const op = ::new (mem) OpT(tok.scope(), &slab, std::forward<S>(sndr));
    op->start();
    return Status::ok();
}

#if !SLUICE_CXX_HEAP_ALLOC_FORBIDDEN
template <sender S>
[[nodiscard]] inline Status spawn(S&& sndr, counting_scope::token tok) noexcept {
    using OpT = detail::HeapSpawnOp<std::remove_cvref_t<S>>;
    if (!tok.valid()) {
        return Status(Error::invalid_arg);
    }
    if (!tok.try_associate()) {
        return Status(Error::busy);
    }
    void* mem = nullptr;
    if constexpr (alignof(OpT) > __STDCPP_DEFAULT_NEW_ALIGNMENT__) {
        mem = ::operator new(sizeof(OpT), std::align_val_t{alignof(OpT)}, std::nothrow);
    } else {
        mem = ::operator new(sizeof(OpT), std::nothrow);
    }
    if (mem == nullptr) {
        tok.disassociate();
        return Status(Error::no_mem);
    }
    auto* const op = ::new (mem) OpT(tok.scope(), std::forward<S>(sndr));
    op->start();
    return Status::ok();
}
#endif // !SLUICE_CXX_HEAP_ALLOC_FORBIDDEN


} // namespace execution
} // namespace sluice

#endif // SLUICE_EXECUTION_SCOPE_HPP
