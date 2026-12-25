#ifndef SLUICE_MICRO_EXECUTION_SCHEDULER_HPP
#define SLUICE_MICRO_EXECUTION_SCHEDULER_HPP

// C++20 P2300 Scheduler adapter for Sluice::micro::MicroPool.
// Zero heap allocation (embedded MicroTaskNode), -fno-exceptions -fno-rtti clean,
// 0 <coroutine> dependency, 0 extra CMake link dependency.

#include <sluice/cxx/error.hpp>
#include <sluice/execution.hpp>
#include <sluice/micro/config.hpp>
#include <sluice/micro/micro_pool.hpp>
#include <sluice/micro/task.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace sluice {
namespace micro {

class MicroScheduleSender;

template <typename Rcvr>
class MicroScheduleOp {
public:
    using operation_state_concept = execution::operation_state_t;

    MicroScheduleOp(MicroPoolRef pool, Rcvr rcvr) noexcept
        : pool_(pool), rcvr_(std::move(rcvr)) {}

    MicroScheduleOp(const MicroScheduleOp&) = delete;
    MicroScheduleOp& operator=(const MicroScheduleOp&) = delete;
    MicroScheduleOp(MicroScheduleOp&&) = delete;
    MicroScheduleOp& operator=(MicroScheduleOp&&) = delete;

    void start() & noexcept {
        if (!pool_.valid()) {
            execution::set_error(std::move(rcvr_), cxx::Error::invalid_arg);
            return;
        }
        auto st = execution::get_stop_token(execution::get_env(rcvr_));
        if (st.stop_requested()) {
            execution::set_stopped(std::move(rcvr_));
            return;
        }
        node_.fn = &MicroScheduleOp::on_run;
        node_.ctx = this;
        const cxx::Status rc = pool_.post_node(node_);
        if (!rc.has_value()) {
            execution::set_error(std::move(rcvr_), rc.error());
        }
    }

private:
    static void on_run(void* raw) noexcept {
        auto* self = static_cast<MicroScheduleOp*>(raw);
        auto st = execution::get_stop_token(execution::get_env(self->rcvr_));
        if (st.stop_requested()) {
            execution::set_stopped(std::move(self->rcvr_));
        } else {
            execution::set_value(std::move(self->rcvr_));
        }
    }

    MicroPoolRef pool_{};
    MicroTaskNode node_{};
    Rcvr rcvr_;
};

class MicroScheduler {
public:
    using scheduler_concept = execution::scheduler_t;

    constexpr MicroScheduler() noexcept = default;
    constexpr explicit MicroScheduler(MicroPoolRef pool) noexcept : pool_(pool) {}
    explicit MicroScheduler(const MicroPool& pool) noexcept : pool_(pool.ref()) {}

    [[nodiscard]] inline constexpr MicroScheduleSender schedule() const noexcept;

    [[nodiscard]] constexpr execution::forward_progress_guarantee query(
        execution::get_forward_progress_guarantee_t) const noexcept {
        return execution::forward_progress_guarantee::parallel;
    }

    [[nodiscard]] constexpr bool valid() const noexcept { return pool_.valid(); }
    [[nodiscard]] constexpr MicroPoolRef pool() const noexcept { return pool_; }

    [[nodiscard]] constexpr bool operator==(const MicroScheduler& other) const noexcept {
        return pool_ == other.pool_;
    }

    [[nodiscard]] constexpr bool operator!=(const MicroScheduler& other) const noexcept {
        return !(pool_ == other.pool_);
    }

private:
    MicroPoolRef pool_{};
};

class MicroScheduleSender {
public:
    using sender_concept = execution::sender_t;

    constexpr explicit MicroScheduleSender(MicroPoolRef pool) noexcept : pool_(pool) {}

    [[nodiscard]] constexpr auto get_env() const noexcept {
        return execution::prop{execution::get_completion_scheduler<execution::set_value_t>,
                               MicroScheduler{pool_}};
    }

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> execution::completion_signatures<execution::set_value_t(),
                                            execution::set_error_t(cxx::Error),
                                            execution::set_stopped_t()> {
        return {};
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
        -> execution::completion_signatures<execution::set_value_t(),
                                            execution::set_error_t(cxx::Error),
                                            execution::set_stopped_t()> {
        return {};
    }

    template <execution::receiver R>
    [[nodiscard]] MicroScheduleOp<std::remove_cvref_t<R>> connect(R&& r) const noexcept {
        return MicroScheduleOp<std::remove_cvref_t<R>>(pool_, std::forward<R>(r));
    }

private:
    MicroPoolRef pool_{};
};

inline constexpr MicroScheduleSender MicroScheduler::schedule() const noexcept {
    return MicroScheduleSender(pool_);
}

// Zero-heap fixed-shard parallel bulk sender dispatching up to MaxShards chunks via
// MicroPoolRef::post_batch_nodes() (O(1) fan-out across all workers).
template <std::size_t MaxShards, typename Fn, typename Rcvr>
class MicroBulkOp {
    static_assert(MaxShards >= 1u && MaxShards <= kMaxMicroWorkers,
                  "MaxShards must be in [1, kMaxMicroWorkers]");

public:
    using operation_state_concept = execution::operation_state_t;

    MicroBulkOp(MicroPoolRef pool, std::size_t shape, Fn fn, Rcvr rcvr) noexcept
        : pool_(pool), shape_(shape), fn_(std::move(fn)), rcvr_(std::move(rcvr)) {}

    MicroBulkOp(const MicroBulkOp&) = delete;
    MicroBulkOp& operator=(const MicroBulkOp&) = delete;
    MicroBulkOp(MicroBulkOp&&) = delete;
    MicroBulkOp& operator=(MicroBulkOp&&) = delete;

    void start() & noexcept {
        if (!pool_.valid()) {
            execution::set_error(std::move(rcvr_), cxx::Error::invalid_arg);
            return;
        }
        auto st = execution::get_stop_token(execution::get_env(rcvr_));
        if (st.stop_requested()) {
            execution::set_stopped(std::move(rcvr_));
            return;
        }
        if (shape_ == 0u) {
            execution::set_value(std::move(rcvr_));
            return;
        }
        const std::size_t n_shards = (shape_ < MaxShards) ? shape_ : MaxShards;
        const std::size_t base = shape_ / n_shards;
        const std::size_t rem = shape_ % n_shards;
        remaining_.store(static_cast<uint32_t>(n_shards), std::memory_order_relaxed);

        std::size_t begin = 0u;
        for (std::size_t i = 0u; i < n_shards; ++i) {
            const std::size_t len = base + (i < rem ? 1u : 0u);
            shards_[i].op = this;
            shards_[i].begin = begin;
            shards_[i].end = begin + len;
            begin += len;
            nodes_[i].fn = &MicroBulkOp::run_shard;
            nodes_[i].ctx = &shards_[i];
            nodes_[i].next.store((i + 1u < n_shards) ? &nodes_[i + 1u] : nullptr,
                                 std::memory_order_relaxed);
        }

        const cxx::Status rc = pool_.post_batch_nodes(&nodes_[0], &nodes_[n_shards - 1u], n_shards);
        if (!rc.has_value()) {
            execution::set_error(std::move(rcvr_), rc.error());
        }
    }

private:
    struct ShardArg {
        MicroBulkOp* op = nullptr;
        std::size_t begin = 0u;
        std::size_t end = 0u;
    };

    static void run_shard(void* raw) noexcept {
        auto* arg = static_cast<ShardArg*>(raw);
        MicroBulkOp* self = arg->op;
        auto st = execution::get_stop_token(execution::get_env(self->rcvr_));
        if (!st.stop_requested()) {
            for (std::size_t idx = arg->begin; idx < arg->end; ++idx) {
                self->fn_(idx);
            }
        }
        if (self->remaining_.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
            if (st.stop_requested()) {
                execution::set_stopped(std::move(self->rcvr_));
            } else {
                execution::set_value(std::move(self->rcvr_));
            }
        }
    }

    MicroPoolRef pool_{};
    std::size_t shape_ = 0u;
    Fn fn_;
    Rcvr rcvr_;
    std::atomic<uint32_t> remaining_{0u};
    ShardArg shards_[MaxShards]{};
    MicroTaskNode nodes_[MaxShards]{};
};

template <std::size_t MaxShards, typename Fn>
class MicroBulkSender {
public:
    using sender_concept = execution::sender_t;

    MicroBulkSender(MicroPoolRef pool, std::size_t shape, Fn fn) noexcept
        : pool_(pool), shape_(shape), fn_(std::move(fn)) {}

    [[nodiscard]] constexpr auto get_env() const noexcept {
        return execution::prop{execution::get_completion_scheduler<execution::set_value_t>,
                               MicroScheduler{pool_}};
    }

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> execution::completion_signatures<execution::set_value_t(),
                                            execution::set_error_t(cxx::Error),
                                            execution::set_stopped_t()> {
        return {};
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
        -> execution::completion_signatures<execution::set_value_t(),
                                            execution::set_error_t(cxx::Error),
                                            execution::set_stopped_t()> {
        return {};
    }

    template <execution::receiver R>
    [[nodiscard]] MicroBulkOp<MaxShards, Fn, std::remove_cvref_t<R>> connect(R&& r) const& noexcept {
        return MicroBulkOp<MaxShards, Fn, std::remove_cvref_t<R>>(
            pool_, shape_, fn_, std::forward<R>(r));
    }

    template <execution::receiver R>
    [[nodiscard]] MicroBulkOp<MaxShards, Fn, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return MicroBulkOp<MaxShards, Fn, std::remove_cvref_t<R>>(
            pool_, shape_, std::move(fn_), std::forward<R>(r));
    }

private:
    MicroPoolRef pool_{};
    std::size_t shape_ = 0u;
    Fn fn_;
};

template <std::size_t MaxShards = 16u, typename Fn>
[[nodiscard]] inline MicroBulkSender<MaxShards, std::decay_t<Fn>> micro_bulk(
    MicroPoolRef pool, std::size_t shape, Fn&& fn) noexcept {
    return MicroBulkSender<MaxShards, std::decay_t<Fn>>(pool, shape, std::forward<Fn>(fn));
}

} // namespace micro
} // namespace sluice

#endif // SLUICE_MICRO_EXECUTION_SCHEDULER_HPP
