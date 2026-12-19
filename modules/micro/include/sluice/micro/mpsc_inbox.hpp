#ifndef SLUICE_MICRO_MPSC_INBOX_HPP
#define SLUICE_MICRO_MPSC_INBOX_HPP

#include <sluice/micro/config.hpp>
#include <sluice/micro/task.hpp>

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace sluice {
namespace micro {

struct alignas(32) MpscSlot {
    std::atomic<uint64_t> seq{0u};
    MicroTask task{};
};

static_assert(sizeof(MpscSlot) == 32u && alignof(MpscSlot) == 32u,
              "MpscSlot must be 32 bytes and 32-byte aligned");
static_assert(std::atomic<uint64_t>::is_always_lock_free,
              "atomic<uint64_t> must be lock-free");

namespace detail {

inline void mpsc_cpu_relax() noexcept {
#if defined(__aarch64__) || defined(__arm64__)
#  if defined(__APPLE__)
    __asm__ __volatile__("isb" ::: "memory");
#  elif defined(_MSC_VER)
    __yield();
#  else
    __asm__ __volatile__("yield" ::: "memory");
#  endif
#elif defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
#  if defined(_MSC_VER)
    _mm_pause();
#  else
    __asm__ __volatile__("pause" ::: "memory");
#  endif
#else
    std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

} // namespace detail

// Bounded Vyukov sequence-slot MPSC ring with single-CAS batch reservation.
class BoundedMpscInbox {
public:
    void init(MpscSlot* slots, uint32_t capacity) noexcept {
        assert(slots != nullptr);
        assert(is_power_of_two_u32(capacity));
        slots_ = slots;
        cap_ = static_cast<uint64_t>(capacity);
        mask_ = cap_ - 1u;
        for (uint32_t i = 0u; i < capacity; ++i) {
            slots_[i].seq.store(static_cast<uint64_t>(i), std::memory_order_relaxed);
            slots_[i].task = MicroTask{};
        }
        enqueue_pos_.store(0u, std::memory_order_relaxed);
        dequeue_pos_.store(0u, std::memory_order_relaxed);
    }

    [[nodiscard]] bool try_push(MicroTask task) noexcept {
        assert(task.fn != nullptr);
        uint64_t pos = enqueue_pos_.load(std::memory_order_relaxed);
        for (;;) {
            MpscSlot& slot = slots_[pos & mask_];
            const uint64_t seq = slot.seq.load(std::memory_order_acquire);
            const uint64_t diff = seq - pos;
            if (diff == 0u) {
                if (enqueue_pos_.compare_exchange_weak(
                        pos, pos + 1u, std::memory_order_relaxed, std::memory_order_relaxed)) {
                    slot.task = task;
                    slot.seq.store(pos + 1u, std::memory_order_release);
                    return true;
                }
            } else if ((diff >> 63) != 0u) {
                // Reload enqueue_pos_ before reporting full (prevents stale-pos false full)
                const uint64_t pos_now = enqueue_pos_.load(std::memory_order_relaxed);
                if (pos_now != pos) {
                    pos = pos_now;
                    continue;
                }
                return false;
            } else {
                pos = enqueue_pos_.load(std::memory_order_relaxed);
            }
        }
    }

    // Atomic batch reservation with single CAS per accepted chunk.
    // Includes M-2 stale-pos reload fix preventing unsigned underflow false-full on empty inbox.
    [[nodiscard]] std::size_t try_push_batch(const MicroTask* tasks, std::size_t count) noexcept {
        if (count == 0u || tasks == nullptr) {
            return 0u;
        }
        uint64_t pos = enqueue_pos_.load(std::memory_order_relaxed);
        for (;;) {
            std::size_t k = (count > static_cast<std::size_t>(cap_))
                                ? static_cast<std::size_t>(cap_)
                                : count;
            uint64_t last_idx = pos + static_cast<uint64_t>(k - 1u);
            uint64_t seq = slots_[last_idx & mask_].seq.load(std::memory_order_acquire);
            uint64_t diff = seq - last_idx;
            if ((diff >> 63) != 0u) {
                const uint64_t d = dequeue_pos_.load(std::memory_order_acquire);
                const uint64_t used = pos - d;
                if (used >= cap_) {
                    // M-2 fix: check whether pos was stale (consumer advanced past stale pos -> underflow)
                    const uint64_t pos_now = enqueue_pos_.load(std::memory_order_relaxed);
                    if (pos_now != pos) {
                        pos = pos_now;
                        continue;
                    }
                    return 0u;
                }
                const std::size_t avail = static_cast<std::size_t>(cap_ - used);
                k = (count < avail) ? count : avail;
                if (k == 0u) {
                    const uint64_t pos_now = enqueue_pos_.load(std::memory_order_relaxed);
                    if (pos_now != pos) {
                        pos = pos_now;
                        continue;
                    }
                    return 0u;
                }
                last_idx = pos + static_cast<uint64_t>(k - 1u);
                seq = slots_[last_idx & mask_].seq.load(std::memory_order_acquire);
                diff = seq - last_idx;
                if ((diff >> 63) != 0u) {
                    // M-2 fix: reload pos before declaring transiently full
                    const uint64_t pos_now = enqueue_pos_.load(std::memory_order_relaxed);
                    if (pos_now != pos) {
                        pos = pos_now;
                        continue;
                    }
                    return 0u;
                }
            }
            if (diff == 0u) {
                if (enqueue_pos_.compare_exchange_weak(
                        pos,
                        pos + static_cast<uint64_t>(k),
                        std::memory_order_relaxed,
                        std::memory_order_relaxed)) {
                    for (std::size_t i = 0u; i < k; ++i) {
                        assert(tasks[i].fn != nullptr);
                        const uint64_t slot_pos = pos + static_cast<uint64_t>(i);
                        MpscSlot& s = slots_[slot_pos & mask_];
                        s.task = tasks[i];
                        s.seq.store(slot_pos + 1u, std::memory_order_release);
                    }
                    return k;
                }
            } else {
                pos = enqueue_pos_.load(std::memory_order_relaxed);
            }
        }
    }

    // Single-consumer drain. Sets out_transient_gap = true if producer won CAS but has not stored seq yet.
    [[nodiscard]] std::size_t drain_batch(MicroTask* out,
                                          std::size_t max_items,
                                          bool& out_transient_gap) noexcept {
        out_transient_gap = false;
        if (max_items == 0u || out == nullptr) {
            return 0u;
        }
        uint64_t pos = dequeue_pos_.load(std::memory_order_relaxed);
        std::size_t drained = 0u;
        while (drained < max_items) {
            MpscSlot& slot = slots_[pos & mask_];
            uint64_t seq = slot.seq.load(std::memory_order_acquire);
            if (seq == pos + 1u) {
                out[drained++] = slot.task;
                slot.seq.store(pos + cap_, std::memory_order_release);
                ++pos;
                continue;
            }
            if (enqueue_pos_.load(std::memory_order_acquire) == pos) {
                break;
            }
            // Brief spin for mid-publish producer
            bool ready = false;
            for (int spin = 0; spin < 16; ++spin) {
                detail::mpsc_cpu_relax();
                seq = slot.seq.load(std::memory_order_acquire);
                if (seq == pos + 1u) {
                    ready = true;
                    break;
                }
            }
            if (ready) {
                out[drained++] = slot.task;
                slot.seq.store(pos + cap_, std::memory_order_release);
                ++pos;
            } else {
                out_transient_gap = true;
                break;
            }
        }
        if (drained > 0u) {
            dequeue_pos_.store(pos, std::memory_order_release);
        }
        return drained;
    }

    // Exact non-empty check for Dekker rescan (true even during mid-publish transient gap).
    [[nodiscard]] bool has_pending_acquire() const noexcept {
        const uint64_t d = dequeue_pos_.load(std::memory_order_acquire);
        const uint64_t e = enqueue_pos_.load(std::memory_order_acquire);
        return e != d;
    }

    [[nodiscard]] uint64_t capacity() const noexcept { return cap_; }

    static constexpr bool verify_layout() noexcept {
        return offsetof(BoundedMpscInbox, enqueue_pos_) >= kMicroCacheLineBytes &&
               (offsetof(BoundedMpscInbox, enqueue_pos_) % kMicroCacheLineBytes) == 0u &&
               offsetof(BoundedMpscInbox, dequeue_pos_) >=
                   offsetof(BoundedMpscInbox, enqueue_pos_) + kMicroCacheLineBytes &&
               (offsetof(BoundedMpscInbox, dequeue_pos_) % kMicroCacheLineBytes) == 0u;
    }

private:
    MpscSlot* slots_ = nullptr;
    uint64_t mask_ = 0u;
    uint64_t cap_ = 0u;

    alignas(kMicroCacheLineBytes) std::atomic<uint64_t> enqueue_pos_{0u};
    alignas(kMicroCacheLineBytes) std::atomic<uint64_t> dequeue_pos_{0u};
};

static_assert(std::is_standard_layout_v<BoundedMpscInbox>,
              "BoundedMpscInbox must be standard layout");
static_assert(BoundedMpscInbox::verify_layout(),
              "BoundedMpscInbox zones must be cache-line isolated");

// Unbounded intrusive Vyukov stub-node MPSC inbox (zero heap allocations).
class IntrusiveMpscInbox {
public:
    void init() noexcept {
        stub_.next.store(nullptr, std::memory_order_relaxed);
        stub_.state.store(MicroTaskNode::kArmed, std::memory_order_relaxed);
        stub_.fn = nullptr;
        stub_.ctx = nullptr;
        head_.store(&stub_, std::memory_order_relaxed);
        enq_seq_.store(0u, std::memory_order_relaxed);
        tail_ = &stub_;
        deq_seq_.store(0u, std::memory_order_relaxed);
    }

    // Returns false if node is already armed (in-flight).
    [[nodiscard]] bool push_node(MicroTaskNode* node) noexcept {
        if (node == nullptr || node->fn == nullptr) {
            return false;
        }
        uint32_t expected = MicroTaskNode::kIdle;
        if (!node->state.compare_exchange_strong(
                expected,
                MicroTaskNode::kArmed,
                std::memory_order_acq_rel,
                std::memory_order_relaxed)) {
            return false;
        }
        node->next.store(nullptr, std::memory_order_relaxed);
        enq_seq_.fetch_add(1u, std::memory_order_acq_rel);
        MicroTaskNode* prev = head_.exchange(node, std::memory_order_acq_rel);
        prev->next.store(node, std::memory_order_release);
        return true;
    }

    // O(1) push of a pre-armed singly-linked chain [first .. last] (last->next == nullptr).
    void push_armed_chain(MicroTaskNode* first, MicroTaskNode* last, std::size_t count) noexcept {
        assert(first != nullptr && last != nullptr && count > 0u);
        last->next.store(nullptr, std::memory_order_relaxed);
        enq_seq_.fetch_add(static_cast<uint64_t>(count), std::memory_order_acq_rel);
        MicroTaskNode* prev = head_.exchange(last, std::memory_order_acq_rel);
        prev->next.store(first, std::memory_order_release);
    }

    // Single-consumer pop. Retires node->state to kIdle strictly before caller invokes out_task.fn.
    [[nodiscard]] bool pop(MicroTask& out_task, bool& out_transient_gap) noexcept {
        out_transient_gap = false;
        MicroTaskNode* tail = tail_;
        MicroTaskNode* next = tail->next.load(std::memory_order_acquire);

        if (tail == &stub_) {
            if (next == nullptr) {
                if (head_.load(std::memory_order_acquire) != &stub_) {
                    out_transient_gap = true;
                }
                return false;
            }
            tail_ = next;
            tail = next;
            next = tail->next.load(std::memory_order_acquire);
        }

        if (next != nullptr) {
            tail_ = next;
            out_task.fn = tail->fn;
            out_task.ctx = tail->ctx;
            tail->next.store(nullptr, std::memory_order_relaxed);
            tail->state.store(MicroTaskNode::kIdle, std::memory_order_release);
            deq_seq_.store(deq_seq_.load(std::memory_order_relaxed) + 1u, std::memory_order_release);
            return true;
        }

        MicroTaskNode* head = head_.load(std::memory_order_acquire);
        if (tail != head) {
            out_transient_gap = true;
            return false;
        }

        // Only node remaining is tail: re-push stub_ so tail is 100% detached before retiring
        stub_.next.store(nullptr, std::memory_order_relaxed);
        MicroTaskNode* prev = head_.exchange(&stub_, std::memory_order_acq_rel);
        prev->next.store(&stub_, std::memory_order_release);

        next = tail->next.load(std::memory_order_acquire);
        if (next != nullptr) {
            tail_ = next;
            out_task.fn = tail->fn;
            out_task.ctx = tail->ctx;
            tail->next.store(nullptr, std::memory_order_relaxed);
            tail->state.store(MicroTaskNode::kIdle, std::memory_order_release);
            deq_seq_.store(deq_seq_.load(std::memory_order_relaxed) + 1u, std::memory_order_release);
            return true;
        }

        out_transient_gap = true;
        return false;
    }

    // Remote-safe non-empty check (never dereferences user node pointers).
    [[nodiscard]] bool has_pending_acquire() const noexcept {
        const uint64_t d = deq_seq_.load(std::memory_order_acquire);
        const uint64_t e = enq_seq_.load(std::memory_order_acquire);
        return e != d;
    }

    static constexpr bool verify_layout() noexcept {
        return offsetof(IntrusiveMpscInbox, head_) >= kMicroCacheLineBytes &&
               (offsetof(IntrusiveMpscInbox, head_) % kMicroCacheLineBytes) == 0u &&
               offsetof(IntrusiveMpscInbox, tail_) >=
                   offsetof(IntrusiveMpscInbox, head_) + kMicroCacheLineBytes &&
               (offsetof(IntrusiveMpscInbox, tail_) % kMicroCacheLineBytes) == 0u;
    }

private:
    [[maybe_unused]] uint64_t pad0_{0u}; // keep head_ off offset 0

    alignas(kMicroCacheLineBytes) std::atomic<MicroTaskNode*> head_{nullptr};
    std::atomic<uint64_t> enq_seq_{0u};
    alignas(kMicroCacheLineBytes) MicroTaskNode* tail_ = nullptr;
    std::atomic<uint64_t> deq_seq_{0u};
    MicroTaskNode stub_{};
};

static_assert(std::is_standard_layout_v<IntrusiveMpscInbox>,
              "IntrusiveMpscInbox must be standard layout");
static_assert(IntrusiveMpscInbox::verify_layout(),
              "IntrusiveMpscInbox zones must be cache-line isolated");

} // namespace micro
} // namespace sluice

#endif // SLUICE_MICRO_MPSC_INBOX_HPP
