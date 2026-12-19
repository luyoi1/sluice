#include <sluice/micro/deque.hpp>
#include <sluice/micro/mpsc_inbox.hpp>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <vector>

#define REQ(cond)                                                              \
    do {                                                                       \
        if (!(cond)) {                                                         \
            std::fprintf(stderr, "FAIL at %s:%d: %s\n", __FILE__, __LINE__, #cond); \
            std::abort();                                                      \
        }                                                                      \
    } while (0)

using namespace sluice::micro;

namespace {

void count_task(void* ctx) noexcept {
    auto* counter = static_cast<std::atomic<uint64_t>*>(ctx);
    counter->fetch_add(1u, std::memory_order_relaxed);
}

void noop_task(void*) noexcept {}

void test_deque_basic_and_wraparound() {
    alignas(kMicroCacheLineBytes) AtomicMicroSlot slots[64]{};
    BoundedChaseLevDeque dq;
    dq.init(slots, 64u);

    REQ(dq.capacity() == 64u);
    REQ(dq.empty_acquire());
    REQ(dq.approx_size() == 0u);

    MicroTask out{};
    REQ(!dq.try_pop(out));
    REQ(dq.steal(out) == StealStatus::empty);

    // Push to full, verify overflow returns false
    for (uint64_t i = 0u; i < 64u; ++i) {
        REQ(dq.try_push(MicroTask{&noop_task, reinterpret_cast<void*>(i + 1u)}));
    }
    REQ(!dq.try_push(MicroTask{&noop_task, nullptr}));
    REQ(dq.approx_size() == 64u);

    // LIFO pop order
    for (uint64_t i = 64u; i >= 1u; --i) {
        REQ(dq.try_pop(out));
        REQ(reinterpret_cast<uint64_t>(out.ctx) == i);
    }
    REQ(!dq.try_pop(out));
    REQ(dq.empty_acquire());

    // Batch push & FIFO steal order across 8x wraparound
    for (uint64_t round = 0u; round < 8u; ++round) {
        MicroTask batch[24]{};
        for (uint64_t i = 0u; i < 24u; ++i) {
            batch[i] = MicroTask{&noop_task, reinterpret_cast<void*>(round * 100u + i + 1u)};
        }
        REQ(dq.try_push_batch(batch, 24u) == 24u);
        MicroTask stolen[16]{};
        const std::size_t ns = dq.steal_batch(stolen, 16u);
        REQ(ns == 12u); // avail / 2 = 24 / 2 = 12
        for (std::size_t i = 0u; i < ns; ++i) {
            REQ(reinterpret_cast<uint64_t>(stolen[i].ctx) == round * 100u + i + 1u);
        }
        // Remaining 12 popped LIFO
        for (std::size_t i = 24u; i > ns; --i) {
            REQ(dq.try_pop(out));
            REQ(reinterpret_cast<uint64_t>(out.ctx) == round * 100u + i);
        }
        REQ(dq.empty_acquire());
    }
}

void test_deque_multi_thief_stress() {
    constexpr uint32_t kCap = 256u;
    constexpr uint64_t kTotal = 20000u;
    alignas(kMicroCacheLineBytes) AtomicMicroSlot slots[kCap]{};
    BoundedChaseLevDeque dq;
    dq.init(slots, kCap);

    std::vector<std::atomic<uint32_t>> seen(kTotal);
    for (auto& s : seen) {
        s.store(0u, std::memory_order_relaxed);
    }
    std::atomic<uint64_t> done{0u};
    std::atomic<bool> producer_done{false};

    auto record_task = [&](const MicroTask& t) {
        const uint64_t id = reinterpret_cast<uint64_t>(t.ctx);
        REQ(id < kTotal);
        const uint32_t prev = seen[static_cast<std::size_t>(id)].fetch_add(1u, std::memory_order_relaxed);
        REQ(prev == 0u);
        done.fetch_add(1u, std::memory_order_release);
    };

    std::vector<std::thread> thieves;
    for (int ti = 0; ti < 4; ++ti) {
        thieves.emplace_back([&]() {
            MicroTask buf[8]{};
            for (;;) {
                const std::size_t n = dq.steal_batch(buf, 8u);
                if (n > 0u) {
                    for (std::size_t i = 0u; i < n; ++i) {
                        record_task(buf[i]);
                    }
                    continue;
                }
                if (producer_done.load(std::memory_order_acquire) && dq.empty_acquire()) {
                    if (done.load(std::memory_order_acquire) >= kTotal) {
                        break;
                    }
                }
                std::this_thread::yield();
            }
        });
    }

    uint64_t next = 0u;
    while (next < kTotal) {
        if (dq.try_push(MicroTask{&noop_task, reinterpret_cast<void*>(next)})) {
            ++next;
            if ((next & 3u) == 0u) {
                MicroTask t{};
                if (dq.try_pop(t)) {
                    record_task(t);
                }
            }
        } else {
            MicroTask t{};
            if (dq.try_pop(t)) {
                record_task(t);
            } else {
                std::this_thread::yield();
            }
        }
    }
    producer_done.store(true, std::memory_order_release);

    MicroTask t{};
    while (dq.try_pop(t)) {
        record_task(t);
    }

    for (auto& th : thieves) {
        th.join();
    }

    REQ(done.load(std::memory_order_acquire) == kTotal);
    for (uint64_t i = 0u; i < kTotal; ++i) {
        REQ(seen[static_cast<std::size_t>(i)].load(std::memory_order_relaxed) == 1u);
    }
}

void test_bounded_mpsc_batch_and_contention() {
    constexpr uint32_t kCap = 64u;
    alignas(kMicroCacheLineBytes) MpscSlot slots[kCap]{};
    BoundedMpscInbox inbox;
    inbox.init(slots, kCap);

    REQ(!inbox.has_pending_acquire());

    MicroTask batch[80]{};
    std::atomic<uint64_t> counter{0u};
    for (int i = 0; i < 80; ++i) {
        batch[i] = MicroTask{&count_task, &counter};
    }
    // Larger than capacity: accepts exactly kCap
    REQ(inbox.try_push_batch(batch, 80u) == kCap);
    REQ(inbox.has_pending_acquire());
    REQ(inbox.try_push(batch[0]) == false);
    REQ(inbox.try_push_batch(batch, 4u) == 0u);

    MicroTask out[32]{};
    bool gap = false;
    REQ(inbox.drain_batch(out, 32u, gap) == 32u);
    REQ(!gap);
    REQ(inbox.drain_batch(out, 32u, gap) == 32u);
    REQ(!gap);
    REQ(!inbox.has_pending_acquire());

    // Multi-producer batch contention (exercises M-2 stale-pos reload path)
    constexpr int kProducers = 4;
    constexpr uint64_t kPerProducer = 5000u;
    constexpr uint64_t kExpected = static_cast<uint64_t>(kProducers) * kPerProducer;
    std::atomic<uint64_t> consumed{0u};
    std::atomic<bool> producers_done{false};

    std::thread consumer([&]() {
        MicroTask local[16]{};
        while (!producers_done.load(std::memory_order_acquire) || inbox.has_pending_acquire() ||
               consumed.load(std::memory_order_relaxed) < kExpected) {
            bool local_gap = false;
            const std::size_t n = inbox.drain_batch(local, 16u, local_gap);
            for (std::size_t i = 0u; i < n; ++i) {
                local[i].fn(local[i].ctx);
                consumed.fetch_add(1u, std::memory_order_relaxed);
            }
            if (n == 0u) {
                std::this_thread::yield();
            }
        }
    });

    std::vector<std::thread> producers;
    for (int p = 0; p < kProducers; ++p) {
        producers.emplace_back([&]() {
            MicroTask pbatch[8]{};
            for (int i = 0; i < 8; ++i) {
                pbatch[i] = MicroTask{&count_task, &counter};
            }
            uint64_t sent = 0u;
            while (sent < kPerProducer) {
                const uint64_t rem = kPerProducer - sent;
                const std::size_t want = (rem < 8u) ? static_cast<std::size_t>(rem) : 8u;
                const std::size_t n = inbox.try_push_batch(pbatch, want);
                if (n > 0u) {
                    sent += n;
                } else {
                    std::this_thread::yield();
                }
            }
        });
    }
    for (auto& pr : producers) {
        pr.join();
    }
    producers_done.store(true, std::memory_order_release);
    consumer.join();

    REQ(consumed.load(std::memory_order_relaxed) == kExpected);
    REQ(counter.load(std::memory_order_relaxed) == kExpected);
}

void test_intrusive_mpsc_inbox() {
    IntrusiveMpscInbox inbox;
    inbox.init();
    REQ(!inbox.has_pending_acquire());

    MicroTaskNode n1{}, n2{}, n3{};
    std::atomic<uint64_t> counter{0u};
    n1.fn = &count_task; n1.ctx = &counter;
    n2.fn = &count_task; n2.ctx = &counter;
    n3.fn = &count_task; n3.ctx = &counter;

    REQ(inbox.push_node(&n1));
    REQ(!inbox.push_node(&n1)); // duplicate in-flight rejected
    REQ(inbox.has_pending_acquire());

    // Chain push of n2 -> n3
    REQ(n2.state.exchange(MicroTaskNode::kArmed, std::memory_order_acq_rel) == MicroTaskNode::kIdle);
    REQ(n3.state.exchange(MicroTaskNode::kArmed, std::memory_order_acq_rel) == MicroTaskNode::kIdle);
    n2.next.store(&n3, std::memory_order_relaxed);
    n3.next.store(nullptr, std::memory_order_relaxed);
    inbox.push_armed_chain(&n2, &n3, 2u);

    int popped = 0;
    while (popped < 3) {
        MicroTask out{};
        bool gap = false;
        if (inbox.pop(out, gap)) {
            out.fn(out.ctx);
            ++popped;
        } else {
            REQ(gap);
        }
    }
    REQ(counter.load(std::memory_order_relaxed) == 3u);
    REQ(n1.state.load(std::memory_order_acquire) == MicroTaskNode::kIdle);
    REQ(n2.state.load(std::memory_order_acquire) == MicroTaskNode::kIdle);
    REQ(n3.state.load(std::memory_order_acquire) == MicroTaskNode::kIdle);
    REQ(!inbox.has_pending_acquire());

    // Verify immediate reuse of popped node
    REQ(inbox.push_node(&n1));
    MicroTask out{};
    bool gap = false;
    REQ(inbox.pop(out, gap));
    out.fn(out.ctx);
    REQ(counter.load(std::memory_order_relaxed) == 4u);
    REQ(!inbox.has_pending_acquire());
}

} // namespace

int main() {
    test_deque_basic_and_wraparound();
    test_deque_multi_thief_stress();
    test_bounded_mpsc_batch_and_contention();
    test_intrusive_mpsc_inbox();
    std::printf("PASS: test_micro_deque\n");
    return 0;
}
