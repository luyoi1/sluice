#ifndef SLUICE_TELEMETRY_LIVE_ANALYZER_HPP
#define SLUICE_TELEMETRY_LIVE_ANALYZER_HPP

#include <sluice/sluice_c.h>
#include <sluice/telemetry/hdr_histogram.hpp>

#include <array>
#include <cstddef>
#include <cstdint>

namespace sluice {
namespace telemetry {

struct LiveAnalyzerConfig {
    uint64_t hol_stall_threshold_ns = 10'000'000ULL;  ///< Committer HOL stall alert threshold (default 10 ms).
    uint64_t wait_p99_threshold_ns  = 50'000'000ULL;  ///< Per-WaitReason P99 alert threshold (0 disables).
    uint64_t cancel_storm_threshold = 32u;            ///< Cancel fan-out per cause_id threshold (0 disables).
};

enum class LiveAlertKind : uint32_t {
    none            = 0u,
    hol_stall       = 1u << 0u,
    wait_p99_breach = 1u << 1u,
    cancel_storm    = 1u << 2u,
};

struct CommitterHolReport {
    bool     stalled = false;
    uint32_t obj_id = 0u;
    uint64_t ordinal = 0u;
    uint64_t ticket_id = 0u;
    uint64_t stall_ns = 0u;
    uint64_t blocked_waiters = 0u;
};

struct CancelStormEntry {
    uint64_t cause_id = 0u;
    uint64_t count = 0u;
};

struct LiveAlertEvent {
    uint32_t           reason_mask = 0u;
    uint64_t           ts_ns = 0u;
    uint8_t            worst_wait_reason = SLC_WAIT_REASON_NONE;
    uint64_t           worst_wait_p99_ns = 0u;
    CommitterHolReport hol{};
    CancelStormEntry   top_cancel{};
};

/// Flight-recorder alert hook.
/// Runs synchronously on the caller's thread (zero background threads, zero heap).
struct AlertHook {
    void (*callback)(const LiveAlertEvent& ev, void* user_ctx) noexcept = nullptr;
    void*        user_ctx = nullptr;
    slc_engine_t flight_recorder_engine = nullptr;         ///< Optional engine to auto-switch trace mask.
    uint32_t     capture_trace_mask = SLC_TRACE_MASK_WAIT_DIAG;
    bool         auto_arm_once = true;                     ///< Arm flight recorder once per reset/disarm.
};

struct LiveAnalysisSnapshot {
    static constexpr std::size_t kWaitReasonCount = 8u;
    static constexpr std::size_t kTopCancelCount  = 8u;

    uint64_t events_processed = 0u;
    uint64_t table_evictions = 0u;
    bool     alert_triggered = false;
    uint32_t alert_reason_mask = 0u;
    std::array<uint64_t, kWaitReasonCount> wait_reason_p99_us{};
    std::array<uint64_t, kWaitReasonCount> wait_reason_samples{};
    CommitterHolReport committer_hol{};
    std::size_t cancel_storm_len = 0u;
    std::array<CancelStormEntry, kTopCancelCount> cancel_storm_top{};
};

/**
 * Zero-heap-allocation, open-addressing incremental trace analyzer & flight-recorder trigger.
 *
 * Strictly caller-driven (0 hidden background threads, 0 dynamic memory allocations,
 * `-fno-exceptions -fno-rtti` clean, safe under `SLUICE_CXX_FORBID_HEAP_ALLOC=1`).
 */
template <std::size_t TableCap = 1024u>
class LiveTraceAnalyzer {
public:
    static_assert((TableCap & (TableCap - 1u)) == 0u && TableCap >= 16u,
                  "LiveTraceAnalyzer TableCap must be a power of two >= 16");

    static constexpr std::size_t kTableCap = TableCap;
    static constexpr std::size_t kTableMask = TableCap - 1u;
    static constexpr std::size_t kCancelCap = (TableCap >= 256u) ? 256u : TableCap;
    static constexpr std::size_t kCancelMask = kCancelCap - 1u;
    static constexpr std::size_t kWaitReasonCount = LiveAnalysisSnapshot::kWaitReasonCount;

    LiveTraceAnalyzer() noexcept = default;
    explicit LiveTraceAnalyzer(const LiveAnalyzerConfig& cfg) noexcept : cfg_(cfg) {}

    void set_config(const LiveAnalyzerConfig& cfg) noexcept { cfg_ = cfg; }
    [[nodiscard]] const LiveAnalyzerConfig& config() const noexcept { return cfg_; }

    void set_alert_hook(const AlertHook& hook) noexcept {
        hook_ = hook;
        flight_recorder_armed_ = false;
    }

    void disarm_flight_recorder() noexcept { flight_recorder_armed_ = false; }

    void reset() noexcept {
        for (auto& s : wait_table_) {
            s = WaitSlot{};
        }
        for (auto& c : cancel_table_) {
            c = CancelSlot{};
        }
        for (auto& h : wait_hists_) {
            h.reset();
        }
        events_processed_ = 0u;
        table_evictions_ = 0u;
        last_ts_ns_ = 0u;
        alert_triggered_ = false;
        alert_reason_mask_ = 0u;
        flight_recorder_armed_ = false;
    }

    /// Incrementally ingests a single 64-byte `slc_trace_event_t` (O(1) bounded probe, 0 heap).
    void ingest_one(const slc_trace_event_t& ev) noexcept {
        ++events_processed_;
        if (ev.ts_ns > last_ts_ns_) {
            last_ts_ns_ = ev.ts_ns;
        }

        switch (ev.kind) {
            case SLC_TRACE_EV_WAITING:
                on_waiting(ev);
                break;
            case SLC_TRACE_EV_WOKEN:
            case SLC_TRACE_EV_FINISHED:
                on_woken(ev);
                break;
            case SLC_TRACE_EV_CANCEL_TRIGGER:
            case SLC_TRACE_EV_CANCELLED:
                on_cancel(ev);
                if (ev.kind == SLC_TRACE_EV_CANCELLED && ev.ticket_id != 0u) {
                    on_woken(ev);
                }
                break;
            default:
                break;
        }
    }

    /// Incrementally ingests a contiguous array of trace events and evaluates alert hooks.
    std::size_t ingest(const slc_trace_event_t* events, std::size_t count) noexcept {
        if (events == nullptr || count == 0u) {
            return 0u;
        }
        for (std::size_t i = 0u; i < count; ++i) {
            ingest_one(events[i]);
        }
        evaluate_alerts(last_ts_ns_);
        return count;
    }

    /// Drains live events directly from `slc_engine_t` using a fixed stack buffer (0 heap).
    slc_err_t drain_engine(
        slc_engine_t engine,
        std::size_t max_batches = 4u,
        std::size_t* out_consumed = nullptr,
        uint64_t* out_dropped_total = nullptr,
        uint32_t* out_last_flags = nullptr) noexcept {
        if (out_consumed != nullptr) {
            *out_consumed = 0u;
        }
        if (engine == nullptr) {
            return SLC_ERR_INVALID_ARG;
        }
        slc_trace_event_t buf[64]{};
        std::size_t total = 0u;
        uint64_t dropped = 0u;
        uint32_t last_flags = 0u;
        uint32_t sticky_flags = 0u;
        constexpr uint32_t kStickyMask =
            SLC_TRACE_DRAIN_FLAG_TRANSIENT_GAP | SLC_TRACE_DRAIN_FLAG_OVERWRITTEN;
        for (std::size_t b = 0u; b < max_batches; ++b) {
            std::size_t n = 0u;
            uint32_t batch_flags = 0u;
            const slc_err_t rc = slc_engine_drain_trace(
                engine, buf, 64u, &n, &dropped, &batch_flags);
            sticky_flags |= (batch_flags & kStickyMask);
            last_flags = batch_flags | sticky_flags;
            if (rc != SLC_OK) {
                if (out_consumed != nullptr) *out_consumed = total;
                if (out_dropped_total != nullptr) *out_dropped_total = dropped;
                if (out_last_flags != nullptr) *out_last_flags = last_flags;
                return rc;
            }
            if (n == 0u) {
                break;
            }
            total += ingest(buf, n);
            if ((batch_flags & SLC_TRACE_DRAIN_FLAG_MORE) == 0u) {
                break;
            }
        }
        if (out_consumed != nullptr) *out_consumed = total;
        if (out_dropped_total != nullptr) *out_dropped_total = dropped;
        if (out_last_flags != nullptr) *out_last_flags = last_flags;
        return SLC_OK;
    }

    [[nodiscard]] const HdrHistogram<3u, 36u>& wait_reason_hist(uint8_t reason) const noexcept {
        const std::size_t idx = (reason < kWaitReasonCount) ? static_cast<std::size_t>(reason) : 0u;
        return wait_hists_[idx];
    }

    [[nodiscard]] uint64_t wait_reason_p99_us(uint8_t reason) const noexcept {
        const auto& h = wait_reason_hist(reason);
        return (h.count() > 0u) ? (h.percentile(0.99) / 1000ULL) : 0u;
    }

    [[nodiscard]] LiveAnalysisSnapshot snapshot(uint64_t now_ns = 0u) const noexcept {
        const uint64_t ref_ns = (now_ns > last_ts_ns_) ? now_ns : last_ts_ns_;
        LiveAnalysisSnapshot out{};
        out.events_processed = events_processed_;
        out.table_evictions = table_evictions_;
        out.alert_triggered = alert_triggered_;
        out.alert_reason_mask = alert_reason_mask_;

        for (std::size_t r = 0u; r < kWaitReasonCount; ++r) {
            out.wait_reason_samples[r] = wait_hists_[r].count();
            out.wait_reason_p99_us[r] =
                (wait_hists_[r].count() > 0u) ? (wait_hists_[r].percentile(0.99) / 1000ULL) : 0u;
        }

        out.committer_hol = compute_committer_hol(ref_ns);
        out.cancel_storm_len = compute_top_cancels(out.cancel_storm_top);
        return out;
    }

private:
    static constexpr uint8_t kSlotEmpty     = 0u;
    static constexpr uint8_t kSlotOccupied  = 1u;
    static constexpr uint8_t kSlotTombstone = 2u;
    static constexpr std::size_t kMaxProbe  = 16u;

    struct WaitSlot {
        uint64_t ticket_id = 0u;
        uint64_t wait_start_ns = 0u;
        uint64_t ordinal = 0u;
        uint32_t obj_id = 0u;
        uint8_t  primitive = 0u;
        uint8_t  wait_reason = 0u;
        uint8_t  state = kSlotEmpty;
    };

    struct CancelSlot {
        uint64_t cause_id = 0u;
        uint64_t count = 0u;
        uint8_t  state = kSlotEmpty;
    };

    static uint64_t hash_u64(uint64_t x) noexcept {
        x = (x ^ (x >> 30u)) * 0xBF58476D1CE4E5B9ULL;
        x = (x ^ (x >> 27u)) * 0x94D049BB133111EBULL;
        return x ^ (x >> 31u);
    }

    static uint64_t extract_ordinal(const slc_trace_event_t& ev) noexcept {
        if ((ev.flags & SLC_TRACE_FLAG_ORD64_IN_TRACE_ID) != 0u) {
            return ev.trace_id;
        }
        return static_cast<uint64_t>(ev.ordinal);
    }

    void on_waiting(const slc_trace_event_t& ev) noexcept {
        if (ev.ticket_id == 0u) {
            return;
        }
        const std::size_t start = static_cast<std::size_t>(hash_u64(ev.ticket_id)) & kTableMask;
        std::size_t target = kTableCap;
        std::size_t oldest_idx = start;
        uint64_t oldest_ts = wait_table_[start].wait_start_ns;

        for (std::size_t p = 0u; p < kMaxProbe; ++p) {
            const std::size_t idx = (start + p) & kTableMask;
            WaitSlot& s = wait_table_[idx];
            if (s.state == kSlotOccupied && s.ticket_id == ev.ticket_id) {
                target = idx;
                break;
            }
            if (s.state != kSlotOccupied && target == kTableCap) {
                target = idx;
                if (s.state == kSlotEmpty) {
                    break;
                }
            }
            if (s.state == kSlotOccupied && s.wait_start_ns < oldest_ts) {
                oldest_ts = s.wait_start_ns;
                oldest_idx = idx;
            }
        }
        if (target == kTableCap) {
            target = oldest_idx;
            ++table_evictions_;
        }
        WaitSlot& dst = wait_table_[target];
        dst.ticket_id = ev.ticket_id;
        dst.wait_start_ns = ev.ts_ns;
        dst.ordinal = extract_ordinal(ev);
        dst.obj_id = ev.obj_id;
        dst.primitive = ev.primitive;
        dst.wait_reason = ev.wait_reason;
        dst.state = kSlotOccupied;
    }

    void on_woken(const slc_trace_event_t& ev) noexcept {
        if (ev.ticket_id == 0u) {
            return;
        }
        const std::size_t start = static_cast<std::size_t>(hash_u64(ev.ticket_id)) & kTableMask;
        for (std::size_t p = 0u; p < kMaxProbe; ++p) {
            const std::size_t idx = (start + p) & kTableMask;
            WaitSlot& s = wait_table_[idx];
            if (s.state == kSlotEmpty) {
                return;
            }
            if (s.state == kSlotOccupied && s.ticket_id == ev.ticket_id) {
                const uint64_t dur_ns =
                    (ev.ts_ns >= s.wait_start_ns) ? (ev.ts_ns - s.wait_start_ns) : 0u;
                const std::size_t r =
                    (s.wait_reason < kWaitReasonCount) ? static_cast<std::size_t>(s.wait_reason) : 0u;
                wait_hists_[r].record(dur_ns);
                s.state = kSlotTombstone;
                return;
            }
        }
    }

    void on_cancel(const slc_trace_event_t& ev) noexcept {
        const uint64_t cid = (ev.cause_id != 0u) ? ev.cause_id : ev.ticket_id;
        if (cid == 0u) {
            return;
        }
        const std::size_t start = static_cast<std::size_t>(hash_u64(cid)) & kCancelMask;
        std::size_t target = kCancelCap;
        std::size_t min_idx = start;
        uint64_t min_cnt = cancel_table_[start].count;

        for (std::size_t p = 0u; p < kMaxProbe; ++p) {
            const std::size_t idx = (start + p) & kCancelMask;
            CancelSlot& s = cancel_table_[idx];
            if (s.state == kSlotOccupied && s.cause_id == cid) {
                ++s.count;
                return;
            }
            if (s.state == kSlotEmpty && target == kCancelCap) {
                target = idx;
                break;
            }
            if (s.state == kSlotOccupied && s.count < min_cnt) {
                min_cnt = s.count;
                min_idx = idx;
            }
        }
        if (target == kCancelCap) {
            target = min_idx;
        }
        cancel_table_[target].cause_id = cid;
        cancel_table_[target].count = 1u;
        cancel_table_[target].state = kSlotOccupied;
    }

    [[nodiscard]] CommitterHolReport compute_committer_hol(uint64_t now_ns) const noexcept {
        CommitterHolReport rep{};
        bool found = false;
        for (const auto& s : wait_table_) {
            if (s.state != kSlotOccupied) {
                continue;
            }
            const bool is_committer_wait =
                (s.primitive == SLC_TRACE_PRIM_COMMITTER) ||
                (s.wait_reason == SLC_WAIT_REASON_COMMITTER_REORDER_GAP) ||
                (s.wait_reason == SLC_WAIT_REASON_COMMITTER_WINDOW);
            if (!is_committer_wait) {
                continue;
            }
            ++rep.blocked_waiters;
            const uint64_t stall = (now_ns >= s.wait_start_ns) ? (now_ns - s.wait_start_ns) : 0u;
            if (!found || stall > rep.stall_ns || (stall == rep.stall_ns && s.ordinal < rep.ordinal)) {
                found = true;
                rep.obj_id = s.obj_id;
                rep.ordinal = s.ordinal;
                rep.ticket_id = s.ticket_id;
                rep.stall_ns = stall;
            }
        }
        if (found && rep.stall_ns >= cfg_.hol_stall_threshold_ns) {
            rep.stalled = true;
        }
        return rep;
    }

    [[nodiscard]] std::size_t compute_top_cancels(
        std::array<CancelStormEntry, LiveAnalysisSnapshot::kTopCancelCount>& out) const noexcept {
        std::size_t len = 0u;
        for (const auto& s : cancel_table_) {
            if (s.state != kSlotOccupied || s.count == 0u) {
                continue;
            }
            std::size_t pos = len;
            while (pos > 0u && s.count > out[pos - 1u].count) {
                if (pos < out.size()) {
                    out[pos] = out[pos - 1u];
                }
                --pos;
            }
            if (pos < out.size()) {
                out[pos] = CancelStormEntry{s.cause_id, s.count};
                if (len < out.size()) {
                    ++len;
                }
            }
        }
        return len;
    }

    void evaluate_alerts(uint64_t now_ns) noexcept {
        uint32_t mask = 0u;
        LiveAlertEvent ev{};
        ev.ts_ns = now_ns;

        ev.hol = compute_committer_hol(now_ns);
        if (ev.hol.stalled) {
            mask |= static_cast<uint32_t>(LiveAlertKind::hol_stall);
        }

        if (cfg_.wait_p99_threshold_ns > 0u) {
            for (std::size_t r = 1u; r < kWaitReasonCount; ++r) {
                if (wait_hists_[r].count() == 0u) {
                    continue;
                }
                const uint64_t p99 = wait_hists_[r].percentile(0.99);
                if (p99 >= cfg_.wait_p99_threshold_ns && p99 > ev.worst_wait_p99_ns) {
                    ev.worst_wait_p99_ns = p99;
                    ev.worst_wait_reason = static_cast<uint8_t>(r);
                    mask |= static_cast<uint32_t>(LiveAlertKind::wait_p99_breach);
                }
            }
        }

        if (cfg_.cancel_storm_threshold > 0u) {
            std::array<CancelStormEntry, LiveAnalysisSnapshot::kTopCancelCount> top{};
            const std::size_t n = compute_top_cancels(top);
            if (n > 0u && top[0].count >= cfg_.cancel_storm_threshold) {
                ev.top_cancel = top[0];
                mask |= static_cast<uint32_t>(LiveAlertKind::cancel_storm);
            }
        }

        if (mask != 0u) {
            alert_triggered_ = true;
            alert_reason_mask_ |= mask;
            ev.reason_mask = mask;

            if (hook_.flight_recorder_engine != nullptr &&
                (!hook_.auto_arm_once || !flight_recorder_armed_)) {
                (void)slc_engine_set_trace_mask(
                    hook_.flight_recorder_engine, hook_.capture_trace_mask);
                flight_recorder_armed_ = true;
            }
            if (hook_.callback != nullptr) {
                hook_.callback(ev, hook_.user_ctx);
            }
        }
    }

    LiveAnalyzerConfig                                cfg_{};
    AlertHook                                         hook_{};
    std::array<WaitSlot, TableCap>                    wait_table_{};
    std::array<CancelSlot, kCancelCap>                cancel_table_{};
    std::array<HdrHistogram<3u, 36u>, kWaitReasonCount> wait_hists_{};
    uint64_t                                          events_processed_ = 0u;
    uint64_t                                          table_evictions_ = 0u;
    uint64_t                                          last_ts_ns_ = 0u;
    uint32_t                                          alert_reason_mask_ = 0u;
    bool                                              alert_triggered_ = false;
    bool                                              flight_recorder_armed_ = false;
};

} // namespace telemetry
} // namespace sluice

#endif // SLUICE_TELEMETRY_LIVE_ANALYZER_HPP
