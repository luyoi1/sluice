#ifndef SLUICE_IPC_BRIDGE_HPP
#define SLUICE_IPC_BRIDGE_HPP

#include <sluice/ipc/config.hpp>
#include <sluice/ipc/shm_ring.hpp>

#include <sluice/cxx/committer.hpp>
#include <sluice/cxx/cq.hpp>
#include <sluice/cxx/error.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/span.hpp>
#include <sluice/cxx/types.hpp>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <utility>

namespace sluice {
namespace ipc {

/**
 * 16-byte wire envelope carried at the front of ShmRing frames sent via IpcGateBridge.
 */
struct IpcEnvelope {
    uint64_t ordinal = 0u;
    uint32_t payload_bytes = 0u;
    uint32_t flags = 0u;
};

static_assert(sizeof(IpcEnvelope) == 16u, "IpcEnvelope must be exactly 16 bytes");

struct IpcPumpResult {
    std::size_t frames_read = 0u;
    std::size_t committed = 0u;
    std::size_t pending_remaining = 0u;
    bool eof = false;
    bool window_full = false;
};

/**
 * Zero-allocation bridge helpers coupling ShmRing with Sluice::cxx ByteGate
 * backpressure and SLUICE_1.9 OrderedCommitter batched/window-watched commits.
 */
class IpcGateBridge {
public:
    /**
     * RAII zero-copy leased reservation holding both a ByteGate Lease and an
     * uncommitted ShmRing::Reservation. Allows callers to write directly into
     * `payload()` in place and then call `commit()` (which writes the 16-byte
     * IpcEnvelope, commits the ring frame, and transfers ownership of the Lease).
     * If destroyed or cancelled before commit(), the reservation is discarded
     * without advancing write_pos and the ByteGate Lease is automatically released.
     */
    class LeasedReservation {
    public:
        LeasedReservation() noexcept = default;
        LeasedReservation(const LeasedReservation&) = delete;
        LeasedReservation& operator=(const LeasedReservation&) = delete;

        LeasedReservation(LeasedReservation&& other) noexcept
            : ring_(other.ring_),
              lease_(std::move(other.lease_)),
              res_(other.res_),
              env_(other.env_) {
            other.ring_ = nullptr;
            other.res_.active = false;
        }

        LeasedReservation& operator=(LeasedReservation&& other) noexcept {
            if (this != &other) {
                cancel();
                ring_ = other.ring_;
                lease_ = std::move(other.lease_);
                res_ = other.res_;
                env_ = other.env_;
                other.ring_ = nullptr;
                other.res_.active = false;
            }
            return *this;
        }

        ~LeasedReservation() noexcept {
            cancel();
        }

        [[nodiscard]] bool valid() const noexcept {
            return ring_ != nullptr && res_.valid() && lease_.valid();
        }
        [[nodiscard]] explicit operator bool() const noexcept { return valid(); }

        [[nodiscard]] cxx::Span<std::byte> payload() noexcept {
            if (!valid() || res_.payload.size() < sizeof(IpcEnvelope)) {
                return {};
            }
            return cxx::Span<std::byte>(
                res_.payload.data() + sizeof(IpcEnvelope),
                res_.payload.size() - sizeof(IpcEnvelope));
        }

        [[nodiscard]] cxx::Span<const std::byte> payload() const noexcept {
            if (!valid() || res_.payload.size() < sizeof(IpcEnvelope)) {
                return {};
            }
            return cxx::Span<const std::byte>(
                res_.payload.data() + sizeof(IpcEnvelope),
                res_.payload.size() - sizeof(IpcEnvelope));
        }

        [[nodiscard]] const IpcEnvelope& envelope() const noexcept { return env_; }
        [[nodiscard]] cxx::Lease& lease() noexcept { return lease_; }
        [[nodiscard]] const cxx::Lease& lease() const noexcept { return lease_; }

        /// Write the IpcEnvelope header, commit the ring frame, and transfer the Lease to caller.
        /// Returns an invalid Lease if this reservation was already committed or cancelled.
        [[nodiscard]] cxx::Lease commit() noexcept {
            if (!valid()) {
                return {};
            }
            std::memcpy(res_.payload.data(), &env_, sizeof(env_));
            ring_->commit(res_);
            ring_ = nullptr;
            return std::move(lease_);
        }

        /// Discard the uncommitted reservation and immediately release the ByteGate Lease.
        void cancel() noexcept {
            if (lease_.valid()) {
                (void)lease_.reset();
            }
            res_.active = false;
            ring_ = nullptr;
        }

    private:
        friend class IpcGateBridge;

        LeasedReservation(ShmRing* ring,
                          cxx::Lease&& lease,
                          ShmRing::Reservation res,
                          const IpcEnvelope& env) noexcept
            : ring_(ring), lease_(std::move(lease)), res_(res), env_(env) {}

        ShmRing* ring_ = nullptr;
        cxx::Lease lease_{};
        ShmRing::Reservation res_{};
        IpcEnvelope env_{};
    };

    /// Acquire a ByteGate lease for (sizeof(IpcEnvelope) + payload_bytes) and reserve a
    /// contiguous ShmRing frame for zero-copy in-place payload construction.
    /// If the ring is full, the lease is immediately released and Error::busy is returned.
    [[nodiscard]] static cxx::Expected<LeasedReservation, cxx::Error> reserve_leased(
        ShmRing& ring,
        cxx::GateRef gate,
        cxx::LaneClass cls,
        uint32_t payload_bytes,
        uint64_t ordinal,
        uint32_t flags = 0u) noexcept {
        if (!ring.valid() || !gate.valid()) {
            return cxx::Error::invalid_arg;
        }
        const uint64_t total_payload =
            static_cast<uint64_t>(sizeof(IpcEnvelope)) + static_cast<uint64_t>(payload_bytes);
        if (total_payload > static_cast<uint64_t>(UINT32_MAX)) {
            return cxx::Error::invalid_arg;
        }
        const auto frame_len = static_cast<uint32_t>(total_payload);

        auto lease_exp = gate.try_acquire(cls, static_cast<int64_t>(frame_len));
        if (!lease_exp.has_value()) {
            return lease_exp.error();
        }
        cxx::Lease lease = std::move(*lease_exp);

        auto res_exp = ring.try_reserve(frame_len, flags);
        if (!res_exp.has_value()) {
            (void)lease.reset();
            return res_exp.error();
        }

        IpcEnvelope env{};
        env.ordinal = ordinal;
        env.payload_bytes = payload_bytes;
        env.flags = flags;
        return LeasedReservation(&ring, std::move(lease), std::move(*res_exp), env);
    }

    [[nodiscard]] static cxx::Expected<LeasedReservation, cxx::Error> reserve_leased(
        ShmRing& ring,
        cxx::ByteGate& gate,
        cxx::LaneClass cls,
        uint32_t payload_bytes,
        uint64_t ordinal,
        uint32_t flags = 0u) noexcept {
        return reserve_leased(ring, gate.ref(), cls, payload_bytes, ordinal, flags);
    }

    /// Acquire a ByteGate lease for (sizeof(IpcEnvelope) + payload.size()), reserve a
    /// contiguous ShmRing frame, write envelope + payload zero-copy, and commit.
    /// If the ring is full, the lease is immediately released and Error::busy is returned.
    /// On success, returns the acquired Lease so caller can hold/shrink/release it on egress.
    [[nodiscard]] static cxx::Expected<cxx::Lease, cxx::Error> send_leased(
        ShmRing& ring,
        cxx::GateRef gate,
        cxx::LaneClass cls,
        cxx::Span<const std::byte> payload,
        uint64_t ordinal,
        uint32_t flags = 0u) noexcept {
        if (payload.size() > static_cast<std::size_t>(UINT32_MAX)) {
            return cxx::Error::invalid_arg;
        }
        auto lres_exp = reserve_leased(
            ring, gate, cls, static_cast<uint32_t>(payload.size()), ordinal, flags);
        if (!lres_exp.has_value()) {
            return lres_exp.error();
        }
        if (!payload.empty()) {
            std::memcpy(lres_exp->payload().data(), payload.data(), payload.size());
        }
        return lres_exp->commit();
    }

    [[nodiscard]] static cxx::Expected<cxx::Lease, cxx::Error> send_leased(
        ShmRing& ring,
        cxx::ByteGate& gate,
        cxx::LaneClass cls,
        cxx::Span<const std::byte> payload,
        uint64_t ordinal,
        uint32_t flags = 0u) noexcept {
        return send_leased(ring, gate.ref(), cls, payload, ordinal, flags);
    }

    /// Decode an IpcEnvelope + payload view from a peeked ShmRing::FrameView.
    [[nodiscard]] static cxx::Expected<IpcEnvelope, cxx::Error> decode_envelope(
        const ShmRing::FrameView& fv,
        cxx::Span<const std::byte>& out_payload) noexcept {
        if (!fv.valid() || fv.payload.size() < sizeof(IpcEnvelope)) {
            return cxx::Error::internal;
        }
        IpcEnvelope env{};
        std::memcpy(&env, fv.payload.data(), sizeof(env));
        if (static_cast<std::size_t>(env.payload_bytes) !=
            fv.payload.size() - sizeof(IpcEnvelope)) {
            return cxx::Error::internal;
        }
        out_payload = cxx::Span<const std::byte>(
            fv.payload.data() + sizeof(IpcEnvelope), env.payload_bytes);
        return env;
    }
};

/**
 * Zero-allocation stateful pump that drains frames from a response ShmRing and submits
 * them to an OrderedCommitter in batches via SLUICE_1.9 complete_batch().
 *
 * v1.2 Anti-HOL design:
 * - Maintains `pending_[0..count_)` sorted ascending by `ordinal` (0 heap allocation).
 * - Even when `pending_[0]` is blocked on the reorder window (`Error::busy`), `pump()`
 *   continues draining up to `MaxBatch - count_` additional frames from `resp_ring` so
 *   earlier missing ordinals behind a future ordinal are inserted at index 0 and
 *   immediately unblock OrderedCommitter progress.
 * - `next_blocked_ordinal()` and `arm_window_watch()` always target `pending_[0]`.
 */
template <std::size_t MaxBatch = 32u>
class IpcCommitterPump {
    static_assert(MaxBatch >= 1u && MaxBatch <= 1024u,
                  "IpcCommitterPump MaxBatch must be in [1, 1024]");

public:
    IpcCommitterPump() noexcept = default;

    [[nodiscard]] bool has_pending() const noexcept { return count_ > 0u; }
    [[nodiscard]] std::size_t pending_count() const noexcept { return count_; }
    [[nodiscard]] static constexpr std::size_t pending_capacity() noexcept { return MaxBatch; }

    /// Smallest buffered ordinal currently blocked on the committer reorder window.
    [[nodiscard]] uint64_t next_blocked_ordinal() const noexcept {
        return has_pending() ? pending_[0].ordinal : 0u;
    }

    /// Drain pending items (if any) and up to `MaxBatch - count_` new frames from `resp_ring`,
    /// converting each frame via `make_artifact(const IpcEnvelope&, Span<const std::byte>)`
    /// -> `cxx::Expected<void*, cxx::Error>`, then submit via SLUICE_1.9 complete_batch().
    template <typename ArtifactFactory>
    [[nodiscard]] cxx::Expected<IpcPumpResult, cxx::Error> pump(
        ShmRing& resp_ring,
        cxx::OrderedCommitter& committer,
        ArtifactFactory&& make_artifact) noexcept {
        IpcPumpResult result{};
        bool saw_busy = false;

        // 1. Flush any previously buffered lowest ordinals first to free buffer slots.
        if (count_ > 0u) {
            const cxx::Status flush_st = flush_pending(committer, result);
            if (!flush_st) {
                if (flush_st.error() == cxx::Error::busy) {
                    saw_busy = true;
                } else {
                    return flush_st.error();
                }
            }
        }

        // 2. Anti-HOL drain: continue reading from resp_ring while pending_ has room so
        //    earlier missing ordinals behind a blocked future ordinal can leapfrog to index 0.
        std::size_t newly_read = 0u;
        while (count_ < MaxBatch) {
            auto fv_exp = resp_ring.try_peek();
            if (!fv_exp.has_value()) {
                if (fv_exp.error() == cxx::Error::busy) {
                    break;
                }
                if (fv_exp.error() == cxx::Error::engine_closing) {
                    result.eof = true;
                    break;
                }
                return fv_exp.error();
            }
            ShmRing::FrameView fv = std::move(*fv_exp);
            cxx::Span<const std::byte> body{};
            auto env_exp = IpcGateBridge::decode_envelope(fv, body);
            if (!env_exp.has_value()) {
                return env_exp.error();
            }

            auto art_exp = make_artifact(*env_exp, body);
            if (!art_exp.has_value()) {
                return art_exp.error();
            }

            PendingItem item{};
            item.ordinal = env_exp->ordinal;
            item.artifact = *art_exp;
            insert_sorted(item);
            resp_ring.consume(fv);
            ++result.frames_read;
            ++newly_read;
        }

        // 3. Submit sorted pending items if new items arrived or step 1 did not hit busy.
        if (count_ > 0u && (newly_read > 0u || !saw_busy)) {
            const cxx::Status sub_st = flush_pending(committer, result);
            if (!sub_st) {
                if (sub_st.error() == cxx::Error::busy) {
                    result.window_full = true;
                    result.pending_remaining = count_;
                    return result;
                }
                return sub_st.error();
            }
        } else if (count_ > 0u && saw_busy) {
            result.window_full = true;
        }

        result.pending_remaining = count_;
        return result;
    }

#if defined(SLC_ABI_VERSION_1_9)
    /// Arm a SLUICE_1.9 multi-slot window watch for the smallest buffered blocked ordinal.
    [[nodiscard]] cxx::Expected<cxx::WindowWatchResult, cxx::Error> arm_window_watch(
        cxx::OrderedCommitter& committer,
        cxx::CqRef cq,
        cxx::CqNode& node,
        void* user_ctx = nullptr,
        uint64_t user_tag = 0u) const noexcept {
        if (!has_pending()) {
            return cxx::WindowWatchResult{true, 0u};
        }
        return committer.watch_window_ex(pending_[0].ordinal, cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] cxx::Expected<cxx::WindowWatchResult, cxx::Error> arm_window_watch(
        cxx::OrderedCommitter& committer,
        cxx::CompletionQueue& cq,
        cxx::CqNode& node,
        void* user_ctx = nullptr,
        uint64_t user_tag = 0u) const noexcept {
        return arm_window_watch(committer, cq.ref(), node, user_ctx, user_tag);
    }
#endif

    /// Release any unsubmitted buffered artifacts via `destroy_fn` (e.g. on teardown/cancel).
    template <typename DestroyFn>
    void discard_pending(DestroyFn&& destroy_fn) noexcept {
        for (std::size_t i = 0u; i < count_; ++i) {
            destroy_fn(pending_[i].artifact);
        }
        count_ = 0u;
    }

private:
#if defined(SLC_ABI_VERSION_1_9)
    using PendingItem = slc_committer_batch_item_t;
#else
    struct PendingItem {
        uint64_t ordinal = 0u;
        void* artifact = nullptr;
    };
#endif

    void insert_sorted(const PendingItem& item) noexcept {
        std::size_t pos = count_;
        while (pos > 0u && pending_[pos - 1u].ordinal > item.ordinal) {
            pending_[pos] = pending_[pos - 1u];
            --pos;
        }
        pending_[pos] = item;
        ++count_;
    }

    [[nodiscard]] cxx::Status flush_pending(
        cxx::OrderedCommitter& committer, IpcPumpResult& result) noexcept {
        std::size_t submitted = 0u;
#if defined(SLC_ABI_VERSION_1_9)
        const cxx::Status st = committer.complete_batch(
            cxx::Span<const slc_committer_batch_item_t>(pending_, count_), submitted);
#else
        cxx::Status st = cxx::Status::ok();
        for (std::size_t i = 0u; i < count_; ++i) {
            st = committer.try_submit(pending_[i].ordinal, pending_[i].artifact);
            if (!st) {
                break;
            }
            ++submitted;
        }
#endif
        if (submitted > 0u) {
            result.committed += submitted;
            const std::size_t remaining = count_ - submitted;
            for (std::size_t i = 0u; i < remaining; ++i) {
                pending_[i] = pending_[i + submitted];
            }
            count_ = remaining;
        }
        return st;
    }

    PendingItem pending_[MaxBatch]{};
    std::size_t count_ = 0u;
};

} // namespace ipc
} // namespace sluice

#endif // SLUICE_IPC_BRIDGE_HPP
