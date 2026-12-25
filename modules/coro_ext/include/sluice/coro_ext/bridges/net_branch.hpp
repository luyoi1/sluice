#ifndef SLUICE_CORO_EXT_BRIDGES_NET_BRANCH_HPP
#define SLUICE_CORO_EXT_BRIDGES_NET_BRANCH_HPP

#include <atomic>
#include <cstdint>
#include <type_traits>

#include <sluice/coro_ext/select.hpp>

namespace sluice {
namespace coro_ext {
namespace bridges {

/// Duck-typed, zero-CMake-dependency select() branch for Sluice::net readiness/IO wait.
///
/// `NetAdapter` is any caller-supplied handle/adapter exposing:
///   - `bool valid() const noexcept`
///   - `bool try_poll_ready(uint32_t events_mask, uint32_t& out_events, slc_err_t& out_ec) noexcept`
///   - `slc_err_t arm_select(uint32_t events_mask, void (*cb)(void*, uint32_t, slc_err_t) noexcept,
///                          void* ctx, uint64_t& out_token) noexcept`
///   - `bool cancel_select(uint64_t token) noexcept`
template <typename NetAdapter>
struct NetIoBranch {
    NetAdapter* adapter     = nullptr;
    uint32_t    events_mask = 0u;
};

template <typename NetAdapter>
[[nodiscard]] inline NetIoBranch<NetAdapter> net_io_ready(
    NetAdapter& adapter, uint32_t events_mask) noexcept {
    return NetIoBranch<NetAdapter>{&adapter, events_mask};
}

} // namespace bridges

template <typename NetAdapter>
struct SelectBranchTraits<bridges::NetIoBranch<NetAdapter>> {
    using Branch = bridges::NetIoBranch<NetAdapter>;
    using result_type = ::sluice::cxx::Expected<uint32_t, ::sluice::cxx::Error>;
    static constexpr bool kIsDefaultBranch = false;

    struct state_type {
        SelectContext        ctx{};
        uint64_t             token = 0u;
        uint32_t             ready_events = 0u;
        slc_err_t            result_ec = SLC_OK;
        std::atomic<uint8_t> claimed{0u};
        bool                 armed = false;
    };

    static void on_io_ready(void* raw, uint32_t ready_events, slc_err_t ec) noexcept {
        auto* st = static_cast<state_type*>(raw);
        if (st == nullptr) {
            return;
        }
        uint8_t expected = 0u;
        if (!st->claimed.compare_exchange_strong(
                expected, 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
            return;
        }
        st->ready_events = ready_events;
        st->result_ec = ec;
        if (st->ctx.try_claim_win()) {
            st->ctx.notify_won();
        } else {
            st->ctx.notify_lost();
        }
    }

    static bool validate(const Branch& b, slc_err_t& out_ec) noexcept {
        if (b.adapter == nullptr || !b.adapter->valid()) {
            out_ec = SLC_ERR_INVALID_ARG;
            return false;
        }
        return true;
    }

    static bool try_poll_ready(Branch& b, state_type& st) noexcept {
        uint32_t ev = 0u;
        slc_err_t ec = SLC_OK;
        if (b.adapter->try_poll_ready(b.events_mask, ev, ec)) {
            st.ready_events = ev;
            st.result_ec = ec;
            return true;
        }
        return false;
    }

    static SelectArmStatus arm(Branch& b, state_type& st, SelectContext ctx) noexcept {
        st.ctx = ctx;
        st.token = 0u;
        st.ready_events = 0u;
        st.result_ec = SLC_OK;
        st.claimed.store(0u, std::memory_order_relaxed);
        st.armed = false;

        if (ctx.is_already_claimed()) {
            return SelectArmStatus::aborted_lost;
        }

        const slc_err_t rc = b.adapter->arm_select(
            b.events_mask, &on_io_ready, &st, st.token);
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
        if (b.adapter->cancel_select(st.token)) {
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
        if (st.result_ec != SLC_OK) {
            return ::sluice::cxx::from_raw_error(st.result_ec);
        }
        return st.ready_events;
    }
};

} // namespace coro_ext
} // namespace sluice

#endif // SLUICE_CORO_EXT_BRIDGES_NET_BRANCH_HPP
