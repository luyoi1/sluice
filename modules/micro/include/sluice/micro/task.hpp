#ifndef SLUICE_MICRO_TASK_HPP
#define SLUICE_MICRO_TASK_HPP

#include <sluice/micro/config.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace sluice {
namespace micro {

using MicroTaskFn = void (*)(void* ctx) noexcept;

struct MicroTask {
    MicroTaskFn fn = nullptr;
    void* ctx = nullptr;

    [[nodiscard]] constexpr bool valid() const noexcept { return fn != nullptr; }
};

static_assert((sizeof(void*) == 8u && sizeof(MicroTask) == 16u && alignof(MicroTask) == 8u) ||
              (sizeof(void*) == 4u && sizeof(MicroTask) == 8u && alignof(MicroTask) == 4u),
              "MicroTask must be 16B/8B-aligned on 64-bit or 8B/4B-aligned on 32-bit");
static_assert(std::is_trivially_copyable_v<MicroTask>,
              "MicroTask must be trivially copyable");

struct MicroTaskNode {
    static constexpr uint32_t kIdle = 0x4D49444Cu;  // "MIDL"
    static constexpr uint32_t kArmed = 0x4D41524Du; // "MARM"

    std::atomic<MicroTaskNode*> next{nullptr};
    std::atomic<uint32_t> state{kIdle};
    uint32_t reserved0{0u};
    MicroTaskFn fn{nullptr};
    void* ctx{nullptr};
};

static_assert((sizeof(void*) == 8u && sizeof(MicroTaskNode) == 32u && alignof(MicroTaskNode) == 8u) ||
              (sizeof(void*) == 4u && sizeof(MicroTaskNode) == 20u && alignof(MicroTaskNode) == 4u),
              "MicroTaskNode must be 32B/8B-aligned on 64-bit or 20B/4B-aligned on 32-bit");
static_assert(std::is_standard_layout_v<MicroTaskNode>,
              "MicroTaskNode must be standard layout");
static_assert(std::atomic<MicroTaskNode*>::is_always_lock_free,
              "atomic<MicroTaskNode*> must be lock-free");
static_assert(std::atomic<uint32_t>::is_always_lock_free,
              "atomic<uint32_t> must be lock-free");

namespace detail {
struct MicroPoolImpl;
} // namespace detail

// Cache-line isolated latch for fork-join and wait_helping().
// NOTE: On Apple Silicon kMicroCacheLineBytes is 128B (exceeds cxx::coro::kMaxFrameAlignment=64B).
// Do not place MicroLatch as a local variable inside a C++20 coroutine frame.
class SLUICE_MICRO_API MicroLatch {
public:
    static constexpr uint32_t kWaiterBit = uint32_t{1u} << 31;
    static constexpr uint32_t kWakingBit = uint32_t{1u} << 30;
    static constexpr uint32_t kCountMask = ~(kWaiterBit | kWakingBit);

    explicit MicroLatch(uint32_t initial_count = 0u) noexcept
        : state_(initial_count & kCountMask) {}

    MicroLatch(const MicroLatch&) = delete;
    MicroLatch& operator=(const MicroLatch&) = delete;
    MicroLatch(MicroLatch&&) = delete;
    MicroLatch& operator=(MicroLatch&&) = delete;

    void reset(uint32_t count) noexcept {
        state_.store(count & kCountMask, std::memory_order_release);
    }

    [[nodiscard]] uint32_t count() const noexcept {
        return state_.load(std::memory_order_acquire) & kCountMask;
    }

    [[nodiscard]] bool done() const noexcept {
        return state_.load(std::memory_order_acquire) == 0u;
    }

    void count_down(uint32_t n = 1u) noexcept;
    void wait() noexcept;

private:
    friend class MicroPool;
    friend class MicroPoolRef;
    friend struct detail::MicroPoolImpl;

#if defined(_MSC_VER)
#  pragma warning(push)
#  pragma warning(disable : 4251)
#endif
    alignas(kMicroCacheLineBytes) std::atomic<uint32_t> state_{0u};
#if defined(_MSC_VER)
#  pragma warning(pop)
#endif
};

static_assert(alignof(MicroLatch) >= kMicroCacheLineBytes,
              "MicroLatch must be cache-line aligned");

} // namespace micro
} // namespace sluice

#endif // SLUICE_MICRO_TASK_HPP
