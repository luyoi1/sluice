#ifndef SLUICE_MICRO_EXECUTION_SCHEDULER_HPP
#define SLUICE_MICRO_EXECUTION_SCHEDULER_HPP

// C++20 P2300 Scheduler adapter for Sluice::micro::MicroPool.
// Zero heap allocation (embedded MicroTaskNode + slc_op_storage_t),
// -fno-exceptions -fno-rtti clean, 0 <coroutine> dependency, 0 extra threads,
// 0 extra CMake link dependency.

#include <sluice/cxx/engine.hpp>
#include <sluice/cxx/error.hpp>
#include <sluice/execution/core.hpp>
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
class MicroScheduleAfterSender;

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

// Zero-extra-thread delayed schedule operation reusing Core's single slc-timer
// thread via slc_timer_arm_op() and resuming user completion on MicroPool workers.
template <typename Rcvr>
class MicroScheduleAfterOp
    : private execution::detail::ExecOpLifecycle<
          execution::stop_token_of_t<execution::env_of_t<Rcvr>>,
          MicroScheduleAfterOp<Rcvr>> {
    using Lifecycle = execution::detail::ExecOpLifecycle<
        execution::stop_token_of_t<execution::env_of_t<Rcvr>>,
        MicroScheduleAfterOp<Rcvr>>;
    friend Lifecycle;

public:
    using operation_state_concept = execution::operation_state_t;

    MicroScheduleAfterOp(MicroPoolRef pool,
                         slc_engine_t timer_eng,
                         uint64_t target_value,
                         uint32_t arm_mode,
                         Rcvr rcvr) noexcept
        : pool_(pool),
          timer_eng_(timer_eng),
          target_value_(target_value),
          arm_mode_(arm_mode),
          rcvr_(std::move(rcvr)) {}

    MicroScheduleAfterOp(const MicroScheduleAfterOp&) = delete;
    MicroScheduleAfterOp& operator=(const MicroScheduleAfterOp&) = delete;
    MicroScheduleAfterOp(MicroScheduleAfterOp&&) = delete;
    MicroScheduleAfterOp& operator=(MicroScheduleAfterOp&&) = delete;

    void start() & noexcept {
        if (!pool_.valid() || timer_eng_ == nullptr) {
            execution::set_error(std::move(rcvr_), cxx::Error::invalid_arg);
            return;
        }
        const auto st = execution::get_stop_token(execution::get_env(rcvr_));
        if (this->precheck_stop(st)) {
            execution::set_stopped(std::move(rcvr_));
            return;
        }
        if (!this->arm_and_register_stop(st)) {
            execution::set_stopped(std::move(rcvr_));
            return;
        }
        slc_op_attrs_t raw_attrs{};
        (void)slc_op_attrs_init(&raw_attrs, sizeof(raw_attrs));
        slc_op_t raw_op = nullptr;
        const slc_err_t rc = slc_timer_arm_op(
            timer_eng_,
            target_value_,
            arm_mode_,
            &raw_attrs,
            &timer_storage_,
            &MicroScheduleAfterOp::on_timer_fire,
            this,
            &raw_op);
        if (rc != SLC_PENDING) {
            this->finish_sync_l0();
            pending_ec_ = rc;
            dispatch_finalize();
            return;
        }
        if (this->commit_pending_and_release_initiator(raw_op)) {
            dispatch_finalize();
        }
    }

private:
    static void on_micro_resume(void* raw) noexcept {
        auto* self = static_cast<MicroScheduleAfterOp*>(raw);
        self->reset_stop_cb();
        auto st = execution::get_stop_token(execution::get_env(self->rcvr_));
        if (st.stop_requested()) {
            execution::set_stopped(std::move(self->rcvr_));
        } else {
            execution::set_value(std::move(self->rcvr_));
        }
    }

    void dispatch_finalize() noexcept {
        if (pending_ec_ == SLC_OK) {
            micro_node_.fn = &MicroScheduleAfterOp::on_micro_resume;
            micro_node_.ctx = this;
            const cxx::Status post_rc = pool_.post_node(micro_node_);
            if (!post_rc.has_value()) {
                this->reset_stop_cb();
                execution::set_error(std::move(rcvr_), post_rc.error());
            }
            return;
        }
        this->reset_stop_cb();
        if (pending_ec_ == SLC_ERR_CANCELLED) {
            execution::set_stopped(std::move(rcvr_));
        } else {
            execution::set_error(std::move(rcvr_), cxx::from_raw_error(pending_ec_));
        }
    }

    void dispatch_finalize_from_cancel() noexcept {
        dispatch_finalize();
    }

    static void on_timer_fire(void* ctx, slc_err_t ec, uint64_t /*user_tag*/) noexcept {
        auto* self = static_cast<MicroScheduleAfterOp*>(ctx);
        self->pending_ec_ = ec;
        if (self->complete_from_l0()) {
            self->dispatch_finalize();
        }
    }

    MicroPoolRef     pool_{};
    slc_engine_t     timer_eng_ = nullptr;
    uint64_t         target_value_ = 0u;
    uint32_t         arm_mode_ = SLC_TIMER_ARM_RELATIVE_MS;
    slc_op_storage_t timer_storage_{};
    MicroTaskNode    micro_node_{};
    slc_err_t        pending_ec_ = SLC_OK;
    Rcvr             rcvr_;
};

class MicroScheduler {
public:
    using scheduler_concept = execution::scheduler_t;

    constexpr MicroScheduler() noexcept = default;
    constexpr explicit MicroScheduler(MicroPoolRef pool) noexcept : pool_(pool) {}
    explicit MicroScheduler(const MicroPool& pool) noexcept : pool_(pool.ref()) {}

    [[nodiscard]] inline constexpr MicroScheduleSender schedule() const noexcept;

    [[nodiscard]] inline MicroScheduleAfterSender schedule_after(
        cxx::EngineRef timer_engine, uint64_t delay_ms) const noexcept;

    [[nodiscard]] inline MicroScheduleAfterSender schedule_at(
        cxx::EngineRef timer_engine, uint64_t abs_deadline_ns) const noexcept;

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

class MicroScheduleAfterSender {
public:
    using sender_concept = execution::sender_t;

    constexpr MicroScheduleAfterSender(MicroPoolRef pool,
                                       slc_engine_t timer_eng,
                                       uint64_t target_value,
                                       uint32_t arm_mode) noexcept
        : pool_(pool),
          timer_eng_(timer_eng),
          target_value_(target_value),
          arm_mode_(arm_mode) {}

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
    [[nodiscard]] MicroScheduleAfterOp<std::remove_cvref_t<R>> connect(R&& r) const noexcept {
        return MicroScheduleAfterOp<std::remove_cvref_t<R>>(
            pool_, timer_eng_, target_value_, arm_mode_, std::forward<R>(r));
    }

private:
    MicroPoolRef pool_{};
    slc_engine_t timer_eng_ = nullptr;
    uint64_t     target_value_ = 0u;
    uint32_t     arm_mode_ = SLC_TIMER_ARM_RELATIVE_MS;
};

inline constexpr MicroScheduleSender MicroScheduler::schedule() const noexcept {
    return MicroScheduleSender(pool_);
}

inline MicroScheduleAfterSender MicroScheduler::schedule_after(
    cxx::EngineRef timer_engine, uint64_t delay_ms) const noexcept {
    return MicroScheduleAfterSender(
        pool_, timer_engine.native_handle(), delay_ms, SLC_TIMER_ARM_RELATIVE_MS);
}

inline MicroScheduleAfterSender MicroScheduler::schedule_at(
    cxx::EngineRef timer_engine, uint64_t abs_deadline_ns) const noexcept {
    return MicroScheduleAfterSender(
        pool_, timer_engine.native_handle(), abs_deadline_ns, SLC_TIMER_ARM_ABSOLUTE_NS);
}

// Zero-heap fixed-shard parallel bulk sender dispatching up to MaxShards chunks via
// MicroPoolRef::post_batch_nodes() (O(1) fan-out across all workers) with
// per-iteration cooperative cancellation.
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
        stopped_flag_.store(false, std::memory_order_relaxed);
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
        if (st.stop_requested()) {
            self->stopped_flag_.store(true, std::memory_order_relaxed);
        } else {
            for (std::size_t idx = arg->begin; idx < arg->end; ++idx) {
                if (st.stop_requested()) {
                    self->stopped_flag_.store(true, std::memory_order_relaxed);
                    break;
                }
                self->fn_(idx);
            }
        }
        if (self->remaining_.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
            if (self->stopped_flag_.load(std::memory_order_relaxed) || st.stop_requested()) {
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
    std::atomic<bool> stopped_flag_{false};
    ShardArg shards_[MaxShards]{};
    MicroTaskNode nodes_[MaxShards]{};
};

// Piped zero-heap fixed-shard bulk operation state chaining an upstream sender into
// MicroPoolRef::post_batch_nodes() with per-iteration cooperative cancellation.
template <std::size_t MaxShards, typename PrevSndr, typename Fn, typename Rcvr>
class MicroBulkPipeOp {
    static_assert(MaxShards >= 1u && MaxShards <= kMaxMicroWorkers,
                  "MaxShards must be in [1, kMaxMicroWorkers]");

    using ParentEnv = std::remove_cvref_t<execution::env_of_t<Rcvr>>;
    using ValTuple  = execution::detail::ValueTupleOf<PrevSndr, ParentEnv>;
    static constexpr bool kHasValues = (std::tuple_size_v<ValTuple> > 0u);

    struct EmptyValSlot {};
    using ValSlotT = std::conditional_t<
        kHasValues,
        execution::detail::SlotStorage<ValTuple>,
        EmptyValSlot>;

    struct PrevReceiver {
        using receiver_concept = execution::receiver_t;
        MicroBulkPipeOp* op;

        [[nodiscard]] constexpr execution::env_of_t<Rcvr> get_env() const noexcept {
            return execution::get_env(op->rcvr_);
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            if constexpr (kHasValues) {
                op->val_slot_.emplace(std::forward<Args>(args)...);
            }
            op->launch_bulk();
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            execution::set_error(std::move(op->rcvr_), std::forward<E>(e));
        }

        void set_stopped() && noexcept {
            execution::set_stopped(std::move(op->rcvr_));
        }
    };

    using PrevOp = decltype(execution::connect(
        std::declval<PrevSndr>(), std::declval<PrevReceiver>()));

public:
    using operation_state_concept = execution::operation_state_t;

    MicroBulkPipeOp(PrevSndr prev, MicroPoolRef pool, std::size_t shape, Fn fn, Rcvr rcvr) noexcept
        : pool_(pool),
          shape_(shape),
          fn_(std::move(fn)),
          rcvr_(std::move(rcvr)),
          prev_op_(execution::connect(std::move(prev), PrevReceiver{this})) {}

    MicroBulkPipeOp(const MicroBulkPipeOp&) = delete;
    MicroBulkPipeOp& operator=(const MicroBulkPipeOp&) = delete;
    MicroBulkPipeOp(MicroBulkPipeOp&&) = delete;
    MicroBulkPipeOp& operator=(MicroBulkPipeOp&&) = delete;

    void start() & noexcept {
        execution::start(prev_op_);
    }

private:
    struct ShardArg {
        MicroBulkPipeOp* op = nullptr;
        std::size_t begin = 0u;
        std::size_t end = 0u;
    };

    void deliver_value() noexcept {
        if constexpr (kHasValues) {
            auto vals = val_slot_.take();
            std::apply(
                [&](auto&&... vs) noexcept {
                    execution::set_value(std::move(rcvr_), std::forward<decltype(vs)>(vs)...);
                },
                std::move(vals));
        } else {
            execution::set_value(std::move(rcvr_));
        }
    }

    void launch_bulk() noexcept {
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
            deliver_value();
            return;
        }
        const std::size_t n_shards = (shape_ < MaxShards) ? shape_ : MaxShards;
        const std::size_t base = shape_ / n_shards;
        const std::size_t rem = shape_ % n_shards;
        stopped_flag_.store(false, std::memory_order_relaxed);
        remaining_.store(static_cast<uint32_t>(n_shards), std::memory_order_relaxed);

        std::size_t begin = 0u;
        for (std::size_t i = 0u; i < n_shards; ++i) {
            const std::size_t len = base + (i < rem ? 1u : 0u);
            shards_[i].op = this;
            shards_[i].begin = begin;
            shards_[i].end = begin + len;
            begin += len;
            nodes_[i].fn = &MicroBulkPipeOp::run_shard;
            nodes_[i].ctx = &shards_[i];
            nodes_[i].next.store((i + 1u < n_shards) ? &nodes_[i + 1u] : nullptr,
                                 std::memory_order_relaxed);
        }

        const cxx::Status rc = pool_.post_batch_nodes(&nodes_[0], &nodes_[n_shards - 1u], n_shards);
        if (!rc.has_value()) {
            execution::set_error(std::move(rcvr_), rc.error());
        }
    }

    static void run_shard(void* raw) noexcept {
        auto* arg = static_cast<ShardArg*>(raw);
        MicroBulkPipeOp* self = arg->op;
        auto st = execution::get_stop_token(execution::get_env(self->rcvr_));
        if (st.stop_requested()) {
            self->stopped_flag_.store(true, std::memory_order_relaxed);
        } else {
            for (std::size_t idx = arg->begin; idx < arg->end; ++idx) {
                if (st.stop_requested()) {
                    self->stopped_flag_.store(true, std::memory_order_relaxed);
                    break;
                }
                if constexpr (std::is_invocable_v<Fn&, std::size_t>) {
                    self->fn_(idx);
                } else if constexpr (kHasValues) {
                    std::apply(
                        [&](auto&... vs) noexcept { self->fn_(idx, vs...); },
                        self->val_slot_.get());
                }
            }
        }
        if (self->remaining_.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
            if (self->stopped_flag_.load(std::memory_order_relaxed) || st.stop_requested()) {
                execution::set_stopped(std::move(self->rcvr_));
            } else {
                self->deliver_value();
            }
        }
    }

    MicroPoolRef pool_{};
    std::size_t shape_ = 0u;
    Fn fn_;
    Rcvr rcvr_;
    SLUICE_EXEC_NO_UNIQUE_ADDRESS ValSlotT val_slot_{};
    std::atomic<uint32_t> remaining_{0u};
    std::atomic<bool> stopped_flag_{false};
    ShardArg shards_[MaxShards]{};
    MicroTaskNode nodes_[MaxShards]{};
    PrevOp prev_op_;
};

template <std::size_t MaxShards, typename PrevSndr, typename Fn>
class MicroBulkPipeSender {
public:
    using sender_concept = execution::sender_t;

    MicroBulkPipeSender(PrevSndr prev, MicroPoolRef pool, std::size_t shape, Fn fn) noexcept
        : prev_(std::move(prev)), pool_(pool), shape_(shape), fn_(std::move(fn)) {}

    [[nodiscard]] constexpr auto get_env() const noexcept {
        return execution::prop{execution::get_completion_scheduler<execution::set_value_t>,
                               MicroScheduler{pool_}};
    }

    template <typename Env = execution::empty_env>
    [[nodiscard]] static constexpr auto get_completion_signatures(const Env& = {}) noexcept {
        using ValTuple = execution::detail::ValueTupleOf<PrevSndr, Env>;
        return typename execution::detail::TupleToValueSig<ValTuple>::type{};
    }

    template <execution::receiver R>
    [[nodiscard]] MicroBulkPipeOp<MaxShards, PrevSndr, Fn, std::remove_cvref_t<R>> connect(
        R&& r) && noexcept {
        return MicroBulkPipeOp<MaxShards, PrevSndr, Fn, std::remove_cvref_t<R>>(
            std::move(prev_), pool_, shape_, std::move(fn_), std::forward<R>(r));
    }

    template <execution::receiver R>
        requires std::is_copy_constructible_v<PrevSndr> && std::is_copy_constructible_v<Fn>
    [[nodiscard]] MicroBulkPipeOp<MaxShards, PrevSndr, Fn, std::remove_cvref_t<R>> connect(
        R&& r) const& noexcept {
        return MicroBulkPipeOp<MaxShards, PrevSndr, Fn, std::remove_cvref_t<R>>(
            prev_, pool_, shape_, fn_, std::forward<R>(r));
    }

private:
    PrevSndr prev_;
    MicroPoolRef pool_{};
    std::size_t shape_ = 0u;
    Fn fn_;
};

template <std::size_t MaxShards, typename Fn>
class MicroBulkPipeAdaptor
    : public execution::sender_adaptor_closure<MicroBulkPipeAdaptor<MaxShards, Fn>> {
public:
    MicroBulkPipeAdaptor(std::size_t shape, Fn fn) noexcept
        : shape_(shape), fn_(std::move(fn)) {}

    template <execution::sender PrevSndr>
        requires requires(const PrevSndr& s) {
            {
                execution::get_completion_scheduler<execution::set_value_t>(execution::get_env(s))
            } -> execution::detail::same_as<MicroScheduler>;
        }
    [[nodiscard]] MicroBulkPipeSender<MaxShards, std::remove_cvref_t<PrevSndr>, Fn> operator()(
        PrevSndr&& prev) && noexcept {
        const MicroScheduler sch =
            execution::get_completion_scheduler<execution::set_value_t>(execution::get_env(prev));
        return MicroBulkPipeSender<MaxShards, std::remove_cvref_t<PrevSndr>, Fn>(
            std::forward<PrevSndr>(prev), sch.pool(), shape_, std::move(fn_));
    }

    template <execution::sender PrevSndr>
        requires std::is_copy_constructible_v<Fn> &&
                 requires(const PrevSndr& s) {
                     {
                         execution::get_completion_scheduler<execution::set_value_t>(
                             execution::get_env(s))
                     } -> execution::detail::same_as<MicroScheduler>;
                 }
    [[nodiscard]] MicroBulkPipeSender<MaxShards, std::remove_cvref_t<PrevSndr>, Fn> operator()(
        PrevSndr&& prev) const& noexcept {
        const MicroScheduler sch =
            execution::get_completion_scheduler<execution::set_value_t>(execution::get_env(prev));
        return MicroBulkPipeSender<MaxShards, std::remove_cvref_t<PrevSndr>, Fn>(
            std::forward<PrevSndr>(prev), sch.pool(), shape_, fn_);
    }

private:
    std::size_t shape_ = 0u;
    Fn fn_;
};

template <std::size_t MaxShards, typename Fn>
class MicroBulkSender
    : public execution::sender_adaptor_closure<MicroBulkSender<MaxShards, Fn>> {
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

    // Explicit-pool pipe adaptor overload: `upstream_sender | micro_bulk<N>(pool, shape, fn)`
    template <execution::sender PrevSndr>
    [[nodiscard]] MicroBulkPipeSender<MaxShards, std::remove_cvref_t<PrevSndr>, Fn> operator()(
        PrevSndr&& prev) && noexcept {
        return MicroBulkPipeSender<MaxShards, std::remove_cvref_t<PrevSndr>, Fn>(
            std::forward<PrevSndr>(prev), pool_, shape_, std::move(fn_));
    }

    template <execution::sender PrevSndr>
        requires std::is_copy_constructible_v<Fn>
    [[nodiscard]] MicroBulkPipeSender<MaxShards, std::remove_cvref_t<PrevSndr>, Fn> operator()(
        PrevSndr&& prev) const& noexcept {
        return MicroBulkPipeSender<MaxShards, std::remove_cvref_t<PrevSndr>, Fn>(
            std::forward<PrevSndr>(prev), pool_, shape_, fn_);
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

template <std::size_t MaxShards = 16u, typename Fn>
[[nodiscard]] inline MicroBulkPipeAdaptor<MaxShards, std::decay_t<Fn>> micro_bulk(
    std::size_t shape, Fn&& fn) noexcept {
    return MicroBulkPipeAdaptor<MaxShards, std::decay_t<Fn>>(shape, std::forward<Fn>(fn));
}

} // namespace micro
} // namespace sluice

#endif // SLUICE_MICRO_EXECUTION_SCHEDULER_HPP
