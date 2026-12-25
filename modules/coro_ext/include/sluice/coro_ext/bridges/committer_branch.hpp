#ifndef SLUICE_CORO_EXT_BRIDGES_COMMITTER_BRANCH_HPP
#define SLUICE_CORO_EXT_BRIDGES_COMMITTER_BRANCH_HPP

#include <atomic>
#include <cstdint>

#include <sluice/coro_ext/select.hpp>
#include <sluice/sluice_c.h>

namespace sluice {
namespace coro_ext {
namespace bridges {

/// Zero-coupling select() branch watching for an OrderedCommitter window slot
/// at `target_ordinal` to open, backed directly by C99 `slc_committer_watch_window_ex`
/// and `slc_committer_cancel_window_watch`.
struct CommitterWindowBranch {
    slc_committer_t committer = nullptr;
    slc_cq_t        cq        = nullptr;
    uint64_t        target_ordinal = 0u;
    uint64_t        user_tag       = 0u;
};

[[nodiscard]] inline CommitterWindowBranch committer_window_ready(
    slc_committer_t committer,
    slc_cq_t cq,
    uint64_t target_ordinal,
    uint64_t user_tag = 0u) noexcept {
    return CommitterWindowBranch{committer, cq, target_ordinal, user_tag};
}

} // namespace bridges

template <>
struct SelectBranchTraits<bridges::CommitterWindowBranch> {
    using Branch = bridges::CommitterWindowBranch;
    using result_type = ::sluice::cxx::Status;
    static constexpr bool kIsDefaultBranch = false;

    struct state_type {
        slc_cq_node_t            node{};
        slc_window_watch_token_t token = 0u;
        SelectContext            ctx{};
        slc_err_t                result_ec = SLC_OK;
        std::atomic<uint8_t>     claimed{0u};
        bool                     armed = false;
    };

    static void on_cq_event(state_type* st, slc_err_t ec) noexcept {
        if (st == nullptr) {
            return;
        }
        uint8_t expected = 0u;
        if (!st->claimed.compare_exchange_strong(
                expected, 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
            return;
        }
        st->result_ec = ec;
        if (st->ctx.try_claim_win()) {
            st->ctx.notify_won();
        } else {
            st->ctx.notify_lost();
        }
    }

    static bool validate(const Branch& b, slc_err_t& out_ec) noexcept {
        if (b.committer == nullptr || b.cq == nullptr) {
            out_ec = SLC_ERR_INVALID_ARG;
            return false;
        }
        return true;
    }

    static bool try_poll_ready(Branch& b, state_type& st) noexcept {
        slc_committer_stats_t stats{};
        stats.struct_size = sizeof(stats);
        const slc_err_t rc = slc_committer_get_stats(b.committer, &stats);
        if (rc != SLC_OK) {
            st.result_ec = rc;
            return true;
        }
        const uint64_t win = static_cast<uint64_t>(stats.window_size);
        const uint64_t limit =
            (stats.next_commit_ord_64 > (UINT64_MAX - win))
                ? UINT64_MAX
                : (stats.next_commit_ord_64 + win);
        if (b.target_ordinal < limit || stats.failed != 0u || stats.done != 0u) {
            st.result_ec = (stats.failed != 0u) ? SLC_ERR_CANCELLED : SLC_OK;
            return true;
        }
        return false;
    }

    static SelectArmStatus arm(Branch& b, state_type& st, SelectContext ctx) noexcept {
        st.ctx = ctx;
        st.token = 0u;
        st.result_ec = SLC_OK;
        st.claimed.store(0u, std::memory_order_relaxed);
        st.armed = false;

        if (ctx.is_already_claimed()) {
            return SelectArmStatus::aborted_lost;
        }

        const slc_err_t rc = slc_committer_watch_window_ex(
            b.committer,
            b.target_ordinal,
            b.cq,
            &st.node,
            &st,
            b.user_tag,
            &st.token);
        if (rc == SLC_PENDING) {
            st.armed = true;
            return SelectArmStatus::armed;
        }
        st.result_ec = rc;
        if (ctx.try_claim_win()) {
            return SelectArmStatus::completed_won;
        }
        return SelectArmStatus::aborted_lost;
    }

    static bool try_cancel(Branch& b, state_type& st) noexcept {
        if (!st.armed || st.token == 0u) {
            return false;
        }
        bool cancelled = false;
        const slc_err_t rc = slc_committer_cancel_window_watch(b.committer, st.token, &cancelled);
        if (rc == SLC_OK && cancelled) {
            uint8_t expected = 0u;
            if (st.claimed.compare_exchange_strong(
                    expected, 2u, std::memory_order_acq_rel, std::memory_order_acquire)) {
                st.armed = false;
                return true;
            }
        }
        return false;
    }

    static void retire(Branch&, state_type& st) noexcept {
        st.armed = false;
    }

    static result_type take_result(state_type& st) noexcept {
        return (st.result_ec == SLC_OK)
                   ? ::sluice::cxx::Status::ok()
                   : ::sluice::cxx::from_raw_error(st.result_ec);
    }
};

} // namespace coro_ext
} // namespace sluice

#endif // SLUICE_CORO_EXT_BRIDGES_COMMITTER_BRANCH_HPP
