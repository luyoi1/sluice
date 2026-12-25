#ifndef SLUICE_CORO_EXT_BRIDGES_IPC_BRANCH_HPP
#define SLUICE_CORO_EXT_BRIDGES_IPC_BRANCH_HPP

#include <atomic>
#include <cstddef>
#include <cstdint>

#include <sluice/coro_ext/select.hpp>

namespace sluice {
namespace coro_ext {
namespace bridges {

/// Duck-typed, zero-CMake-dependency select() branch for Sluice::ipc shared-memory ring receive.
///
/// `IpcRingAdapter` is any caller-supplied ring/adapter exposing:
///   - `bool valid() const noexcept`
///   - `bool try_recv_into(void* dst, std::size_t cap, std::size_t& out_len, slc_err_t& out_ec) noexcept`
///   - `slc_err_t arm_recv_select(void* dst, std::size_t cap,
///                                void (*cb)(void*, std::size_t, slc_err_t) noexcept,
///                                void* ctx, uint64_t& out_token) noexcept`
///   - `bool cancel_recv_select(uint64_t token) noexcept`
template <typename IpcRingAdapter>
struct IpcRingRecvBranch {
    IpcRingAdapter* ring = nullptr;
    void*           dst  = nullptr;
    std::size_t     cap  = 0u;
};

template <typename IpcRingAdapter>
[[nodiscard]] inline IpcRingRecvBranch<IpcRingAdapter> ipc_ring_recv(
    IpcRingAdapter& ring, void* dst, std::size_t cap) noexcept {
    return IpcRingRecvBranch<IpcRingAdapter>{&ring, dst, cap};
}

} // namespace bridges

template <typename IpcRingAdapter>
struct SelectBranchTraits<bridges::IpcRingRecvBranch<IpcRingAdapter>> {
    using Branch = bridges::IpcRingRecvBranch<IpcRingAdapter>;
    using result_type = ::sluice::cxx::Expected<std::size_t, ::sluice::cxx::Error>;
    static constexpr bool kIsDefaultBranch = false;

    struct state_type {
        SelectContext        ctx{};
        uint64_t             token = 0u;
        std::size_t          received_bytes = 0u;
        slc_err_t            result_ec = SLC_OK;
        std::atomic<uint8_t> claimed{0u};
        bool                 armed = false;
    };

    static void on_recv_ready(void* raw, std::size_t nbytes, slc_err_t ec) noexcept {
        auto* st = static_cast<state_type*>(raw);
        if (st == nullptr) {
            return;
        }
        uint8_t expected = 0u;
        if (!st->claimed.compare_exchange_strong(
                expected, 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
            return;
        }
        st->received_bytes = nbytes;
        st->result_ec = ec;
        if (st->ctx.try_claim_win()) {
            st->ctx.notify_won();
        } else {
            st->ctx.notify_lost();
        }
    }

    static bool validate(const Branch& b, slc_err_t& out_ec) noexcept {
        if (b.ring == nullptr || !b.ring->valid() || (b.cap > 0u && b.dst == nullptr)) {
            out_ec = SLC_ERR_INVALID_ARG;
            return false;
        }
        return true;
    }

    static bool try_poll_ready(Branch& b, state_type& st) noexcept {
        std::size_t nbytes = 0u;
        slc_err_t ec = SLC_OK;
        if (b.ring->try_recv_into(b.dst, b.cap, nbytes, ec)) {
            st.received_bytes = nbytes;
            st.result_ec = ec;
            return true;
        }
        return false;
    }

    static SelectArmStatus arm(Branch& b, state_type& st, SelectContext ctx) noexcept {
        st.ctx = ctx;
        st.token = 0u;
        st.received_bytes = 0u;
        st.result_ec = SLC_OK;
        st.claimed.store(0u, std::memory_order_relaxed);
        st.armed = false;

        if (ctx.is_already_claimed()) {
            return SelectArmStatus::aborted_lost;
        }

        const slc_err_t rc = b.ring->arm_recv_select(
            b.dst, b.cap, &on_recv_ready, &st, st.token);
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
        if (b.ring->cancel_recv_select(st.token)) {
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
        return st.received_bytes;
    }
};

} // namespace coro_ext
} // namespace sluice

#endif // SLUICE_CORO_EXT_BRIDGES_IPC_BRANCH_HPP
