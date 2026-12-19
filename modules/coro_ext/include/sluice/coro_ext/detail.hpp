#ifndef SLUICE_CORO_EXT_DETAIL_HPP
#define SLUICE_CORO_EXT_DETAIL_HPP

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

#include <sluice/cxx/coro.hpp>

namespace sluice {
namespace coro_ext {
namespace detail {

inline void cpu_relax() noexcept {
#if (defined(__GNUC__) || defined(__clang__)) && (defined(__x86_64__) || defined(__i386__))
    __builtin_ia32_pause();
#elif (defined(__GNUC__) || defined(__clang__)) && (defined(__aarch64__) || defined(__arm__))
    asm volatile("yield" ::: "memory");
#else
    std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

class SpinLockGuard {
public:
    explicit SpinLockGuard(std::atomic_flag& flag) noexcept : flag_(flag) {
        while (flag_.test_and_set(std::memory_order_acquire)) {
            cpu_relax();
        }
    }
    SpinLockGuard(const SpinLockGuard&) = delete;
    SpinLockGuard& operator=(const SpinLockGuard&) = delete;
    ~SpinLockGuard() noexcept {
        flag_.clear(std::memory_order_release);
    }

private:
    std::atomic_flag& flag_;
};

template <typename T>
class SlotStorage {
public:
    constexpr SlotStorage() noexcept = default;
    SlotStorage(const SlotStorage&) = delete;
    SlotStorage& operator=(const SlotStorage&) = delete;
    SlotStorage(SlotStorage&&) = delete;
    SlotStorage& operator=(SlotStorage&&) = delete;

    ~SlotStorage() noexcept {
        reset();
    }

    template <typename... Args>
    void emplace(Args&&... args) noexcept(std::is_nothrow_constructible_v<T, Args&&...>) {
        assert(!constructed_ && "SlotStorage::emplace on already-constructed slot");
        ::new (static_cast<void*>(buf_)) T(std::forward<Args>(args)...);
        constructed_ = true;
    }

    void reset() noexcept(std::is_nothrow_destructible_v<T>) {
        if (constructed_) {
            constructed_ = false;
            std::launder(reinterpret_cast<T*>(buf_))->~T();
        }
    }

    [[nodiscard]] bool has_value() const noexcept { return constructed_; }

    [[nodiscard]] T& get() & noexcept {
        assert(constructed_ && "SlotStorage::get on empty slot");
        return *std::launder(reinterpret_cast<T*>(buf_));
    }

    [[nodiscard]] const T& get() const& noexcept {
        assert(constructed_ && "SlotStorage::get on empty slot");
        return *std::launder(reinterpret_cast<const T*>(buf_));
    }

    [[nodiscard]] T take() noexcept(
        std::is_nothrow_move_constructible_v<T> && std::is_nothrow_destructible_v<T>) {
        assert(constructed_ && "SlotStorage::take on empty slot");
        T tmp(std::move(*std::launder(reinterpret_cast<T*>(buf_))));
        reset();
        return tmp;
    }

private:
    alignas(T) unsigned char buf_[sizeof(T)]{};
    bool constructed_ = false;
};

template <typename HandleT>
class ScopedCoroDestroy {
public:
    explicit ScopedCoroDestroy(HandleT h) noexcept : h_(h) {}
    ScopedCoroDestroy(const ScopedCoroDestroy&) = delete;
    ScopedCoroDestroy& operator=(const ScopedCoroDestroy&) = delete;
    ~ScopedCoroDestroy() noexcept {
        if (h_) {
            h_.destroy();
        }
    }
    HandleT release() noexcept {
        return std::exchange(h_, HandleT{});
    }

private:
    HandleT h_{};
};

inline void resume_coro_trampoline(uint32_t, void*, void* coro_addr) noexcept {
    std::coroutine_handle<>::from_address(coro_addr).resume();
}

template <typename Owner>
struct OwnedCqRecord : ::sluice::cxx::coro::CoroCqRecord {
    Owner* owner = nullptr;
};

class CqUsageGuard {
public:
    constexpr CqUsageGuard() noexcept = default;
    CqUsageGuard(const CqUsageGuard&) = delete;
    CqUsageGuard& operator=(const CqUsageGuard&) = delete;
    CqUsageGuard(CqUsageGuard&& other) noexcept : disp_(std::exchange(other.disp_, nullptr)) {}
    CqUsageGuard& operator=(CqUsageGuard&& other) noexcept {
        if (this != &other) {
            release();
            disp_ = std::exchange(other.disp_, nullptr);
        }
        return *this;
    }
    ~CqUsageGuard() noexcept { release(); }

    [[nodiscard]] bool acquire(::sluice::cxx::coro::CoroCqDispatcher* disp) noexcept {
        release();
        if (disp != nullptr && disp->try_acquire_user()) {
            disp_ = disp;
            return true;
        }
        return false;
    }

    void release() noexcept {
        if (disp_ != nullptr) {
            ::sluice::cxx::coro::CoroCqDispatcher* const d = std::exchange(disp_, nullptr);
            d->release_user();
        }
    }

    [[nodiscard]] bool active() const noexcept { return disp_ != nullptr; }

private:
    ::sluice::cxx::coro::CoroCqDispatcher* disp_ = nullptr;
};

template <typename Backend>
struct ExtTimerBackendHolder {
    Backend* ptr = nullptr;
    constexpr explicit ExtTimerBackendHolder(Backend& b) noexcept : ptr(&b) {}
    constexpr Backend* get() const noexcept { return ptr; }
    [[nodiscard]] constexpr bool valid() const noexcept { return ptr != nullptr; }
};

template <>
struct ExtTimerBackendHolder<::sluice::cxx::EngineRef> {
    ::sluice::cxx::EngineRef val{};
    constexpr explicit ExtTimerBackendHolder(::sluice::cxx::EngineRef b) noexcept : val(b) {}
    constexpr ::sluice::cxx::EngineRef* get() noexcept { return &val; }
    [[nodiscard]] constexpr bool valid() const noexcept { return val.valid(); }
};

template <typename Arena>
inline void arena_dealloc_trampoline(void* ctx, void* ptr, std::size_t total_sz) noexcept {
    static_cast<Arena*>(ctx)->deallocate(ptr, total_sz);
}

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
inline void heap_dealloc_trampoline(void*, void* ptr, std::size_t /*total_sz*/) noexcept {
    ::operator delete(ptr, std::align_val_t{::sluice::cxx::coro::kMaxFrameAlignment});
}
#endif

template <typename Arena>
[[nodiscard]] inline void* alloc_frame_from_arena(std::size_t sz, Arena& arena) noexcept {
    using Hdr = ::sluice::cxx::coro::detail::FrameDeallocHeader;
    constexpr std::size_t kMaxAlign = ::sluice::cxx::coro::kMaxFrameAlignment;
    constexpr std::size_t kOverhead = alignof(Hdr) + sizeof(Hdr);
    if (sz > (static_cast<std::size_t>(-1) - kOverhead)) {
        return nullptr;
    }
    const std::size_t footer_off = ::sluice::cxx::coro::detail::frame_footer_offset(sz);
    const std::size_t total = footer_off + sizeof(Hdr);
    void* const raw = arena.allocate(total);
    if (raw == nullptr) {
        return nullptr;
    }
    if ((reinterpret_cast<std::uintptr_t>(raw) & (kMaxAlign - 1u)) != 0u) {
        arena.deallocate(raw, total);
        return nullptr;
    }
    auto* const hdr = reinterpret_cast<Hdr*>(static_cast<unsigned char*>(raw) + footer_off);
    ::new (static_cast<void*>(hdr)) Hdr{&arena_dealloc_trampoline<Arena>, &arena};
    return raw;
}

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
[[nodiscard]] inline void* alloc_frame_from_heap(std::size_t sz) noexcept {
    using Hdr = ::sluice::cxx::coro::detail::FrameDeallocHeader;
    constexpr std::size_t kMaxAlign = ::sluice::cxx::coro::kMaxFrameAlignment;
    constexpr std::size_t kOverhead = alignof(Hdr) + sizeof(Hdr);
    if (sz > (static_cast<std::size_t>(-1) - kOverhead)) {
        return nullptr;
    }
    const std::size_t footer_off = ::sluice::cxx::coro::detail::frame_footer_offset(sz);
    const std::size_t total = footer_off + sizeof(Hdr);
    void* const raw = ::operator new(total, std::align_val_t{kMaxAlign}, std::nothrow);
    if (raw == nullptr) {
        return nullptr;
    }
    auto* const hdr = reinterpret_cast<Hdr*>(static_cast<unsigned char*>(raw) + footer_off);
    ::new (static_cast<void*>(hdr)) Hdr{&heap_dealloc_trampoline, nullptr};
    return raw;
}
#endif

inline void free_frame(void* ptr, std::size_t sz) noexcept {
    if (ptr == nullptr) {
        return;
    }
    using Hdr = ::sluice::cxx::coro::detail::FrameDeallocHeader;
    const std::size_t footer_off = ::sluice::cxx::coro::detail::frame_footer_offset(sz);
    const std::size_t total = footer_off + sizeof(Hdr);
    auto* const hdr = std::launder(
        reinterpret_cast<Hdr*>(static_cast<unsigned char*>(ptr) + footer_off));
    const Hdr::FreeFn fn = hdr->free_fn;
    void* const ctx = hdr->ctx;
    hdr->~Hdr();
    fn(ctx, ptr, total);
}

inline void post_engine_resume(slc_engine_t eng,
                               ::sluice::cxx::TaskNode& node,
                               const ::sluice::cxx::coro::EngineScheduler& sched,
                               std::coroutine_handle<> coro) noexcept {
    const slc_priority_t raw_prio = ::sluice::cxx::to_raw_priority(
        sched.priority,
        sched.flags | ::sluice::cxx::PriorityFlags::completion_drain |
            ::sluice::cxx::PriorityFlags::scoped_slot);
    const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(sched.lane_class);
    void* const coro_addr = coro.address();
    slc_task_node_t* const node_raw = node.raw();
    const slc_err_t post_rc = slc_engine_post_node(
        eng, node_raw, raw_prio, raw_cls, &resume_coro_trampoline, coro_addr, nullptr);
    (void)slc_engine_track_op_end(eng);
    if (post_rc != SLC_OK && post_rc != SLC_ERR_FORK_POISONED) {
        ::sluice::cxx::detail::fatal_dtor_error(
            "coro_ext::dispatch_resume", ::sluice::cxx::from_raw_error(post_rc));
    }
}

} // namespace detail
} // namespace coro_ext
} // namespace sluice

#endif // SLUICE_CORO_EXT_DETAIL_HPP
