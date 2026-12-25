#ifndef SLUICE_NET_ORDERED_EGRESS_HPP
#define SLUICE_NET_ORDERED_EGRESS_HPP

#include <sluice/cxx/committer.hpp>
#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/span.hpp>
#include <sluice/net/bio_transport.hpp>
#include <sluice/net/io_uring_zc.hpp>
#include <sluice/net/net_loop.hpp>
#include <sluice/net/stream_socket.hpp>

#include <atomic>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <type_traits>
#include <utility>

namespace sluice {
namespace net {

/**
 * Framed ordered egress pump built on SLUICE_1.5 CoroManualPullBridge (MANUAL_PULL mode).
 *
 * FrameT must provide:
 *   cxx::Span<const std::byte> wire_bytes() const noexcept;
 *
 * Optional for io_uring FIXED_BUF + SEND_ZC large-frame pipeline:
 *   uint16_t fixed_buf_index() const noexcept;
 *
 * Deleter must be stateless (empty), nothrow default-constructible, and nothrow destructible
 * (Erratum N4; store any pool pointer inside FrameT itself or use std::default_delete<FrameT>).
 */
template <typename FrameT, typename Deleter = std::default_delete<FrameT>, AsyncByteStream Stream = StreamSocket>
class OrderedFrameWriter {
public:
    using pointer_type = std::unique_ptr<FrameT, Deleter>;
    using handoff_type = cxx::ArtifactHandoff<FrameT, Deleter>;

    OrderedFrameWriter() noexcept = default;
    OrderedFrameWriter(const OrderedFrameWriter&) = delete;
    OrderedFrameWriter& operator=(const OrderedFrameWriter&) = delete;
    OrderedFrameWriter(OrderedFrameWriter&&) = delete;
    OrderedFrameWriter& operator=(OrderedFrameWriter&&) = delete;

    ~OrderedFrameWriter() noexcept {
        if (egress_active_.load(std::memory_order_acquire)) {
            cxx::detail::fatal_dtor_error("OrderedFrameWriter", cxx::Error::busy);
        }
        active_frame_.reset();
        active_offset_ = 0u;
    }

    // Opt-in threshold for large-frame io_uring SEND_ZC (+ FIXED_BUF when FrameT exposes fixed_buf_index()).
    // 0 disables SEND_ZC override (default, preserves legacy try_write/async_write path).
    void set_send_zc_threshold(std::size_t threshold_bytes) noexcept {
        send_zc_threshold_ = threshold_bytes;
    }
    [[nodiscard]] std::size_t send_zc_threshold() const noexcept { return send_zc_threshold_; }

    // Erratum N4: passes both ready_disp and done_disp to CoroManualPullBridge::start.
    [[nodiscard]] cxx::Status start(
        cxx::Engine& eng,
        NetLoop& loop,
        const cxx::ManualPullConfig& cfg,
        uint64_t ready_tag = 0u,
        uint64_t done_tag = 0u) noexcept {
        if (egress_active_.load(std::memory_order_acquire) ||
            (started_ && !bridge_.is_retired())) {
            return cxx::Error::busy;
        }
        retiring_.store(false, std::memory_order_release);
        active_frame_.reset();
        active_offset_ = 0u;
        stream_ = nullptr;
        loop_ = &loop;
        const cxx::Status st = bridge_.template start<&OrderedFrameWriter::on_pull_sink_trampoline>(
            eng, loop.cq_dispatcher(), loop.cq_dispatcher(), cfg, this, ready_tag, done_tag);
        if (st.has_value()) {
            started_ = true;
        }
        return st;
    }

    // Thread-safe from any Engine worker thread (0 heap alloc; Error::busy if window full).
    [[nodiscard]] cxx::Status try_submit(uint64_t ordinal, pointer_type& frame) noexcept {
        return bridge_.try_submit(ordinal, frame);
    }

    [[nodiscard]] cxx::Status try_submit(uint64_t ordinal, pointer_type&& frame) noexcept {
        return bridge_.try_submit(ordinal, std::move(frame));
    }

    [[nodiscard]] cxx::Status finish(uint64_t final_total_items) noexcept {
        return bridge_.finish(final_total_items);
    }

#define SLUICE_NET_ORDERED_EGRESS_LOOP_BODY                                                  \
    if (egress_active_.exchange(true, std::memory_order_acq_rel)) {                          \
        co_return cxx::Error::busy;                                                          \
    }                                                                                        \
    struct EgressScopeGuard {                                                                \
        OrderedFrameWriter* self;                                                            \
        ~EgressScopeGuard() noexcept {                                                       \
            self->active_frame_.reset();                                                     \
            self->active_offset_ = 0u;                                                       \
            self->stream_ = nullptr;                                                         \
            self->egress_active_.store(false, std::memory_order_release);                    \
        }                                                                                    \
    } guard{this};                                                                           \
    if (drain_batch == 0u) {                                                                 \
        drain_batch = 16u;                                                                   \
    }                                                                                        \
    stream_ = &stream;                                                                       \
    loop_ = &loop;                                                                           \
    for (;;) {                                                                               \
        if (retiring_.load(std::memory_order_acquire)) {                                     \
            co_return cxx::Error::cancelled;                                                 \
        }                                                                                    \
        if (cancel.valid() && cancel.is_cancelled()) {                                       \
            co_return cancel.reason();                                                       \
        }                                                                                    \
        const cxx::CommitterDrainResult res = bridge_.drain_ready(drain_batch);              \
        /* Move handed-off frame into coroutine local so its lifetime strictly covers */     \
        /* async_write/WriteZcAwaiter until completion (incl. SEND_ZC NOTIF) or cancel. */   \
        if (active_frame_ != nullptr) {                                                      \
            pointer_type in_flight = std::move(active_frame_);                               \
            std::size_t off = active_offset_;                                                \
            active_offset_ = 0u;                                                             \
            const cxx::Span<const std::byte> full = in_flight->wire_bytes();                 \
            cxx::Status flush_st = cxx::Status::ok();                                        \
            const bool use_zc_path = should_use_send_zc(full.size());                        \
            while (off < full.size()) {                                                      \
                cxx::Expected<std::size_t, cxx::Error> wr = cxx::Error::internal;            \
                if constexpr (std::is_base_of_v<StreamSocket, Stream>) {                     \
                    if (use_zc_path) {                                                       \
                        if constexpr (requires(const FrameT& f) {                            \
                                          { f.fixed_buf_index() } noexcept                   \
                                              -> std::convertible_to<uint16_t>;              \
                                      }) {                                                   \
                            if (loop.reactor().uring_capabilities().has_fixed_buffers) {     \
                                wr = co_await WriteZcAwaiter(                                \
                                    stream, full.subspan(off),                               \
                                    static_cast<uint16_t>(in_flight->fixed_buf_index()),     \
                                    cancel);                                                 \
                            } else {                                                         \
                                wr = co_await WriteZcAwaiter(                                \
                                    stream, full.subspan(off), cancel);                      \
                            }                                                                \
                        } else {                                                             \
                            wr = co_await WriteZcAwaiter(                                    \
                                stream, full.subspan(off), cancel);                          \
                        }                                                                    \
                    } else {                                                                 \
                        wr = co_await stream.async_write(full.subspan(off), cancel);         \
                    }                                                                        \
                } else {                                                                     \
                    wr = co_await stream.async_write(full.subspan(off), cancel);             \
                }                                                                            \
                if (!wr) {                                                                   \
                    flush_st = wr.error();                                                   \
                    break;                                                                   \
                }                                                                            \
                if (*wr == 0u) {                                                             \
                    flush_st = cxx::Error::cancelled;                                        \
                    break;                                                                   \
                }                                                                            \
                off += *wr;                                                                  \
            }                                                                                \
            if (flush_st.has_value() && use_zc_path) {                                       \
                ++send_zc_flush_count_;                                                      \
            }                                                                                \
            in_flight.reset();                                                               \
            if (!flush_st) {                                                                 \
                co_return flush_st.error();                                                  \
            }                                                                                \
            /* Mandatory BUSY continuation: do NOT park on wait_ready()! */                  \
            continue;                                                                        \
        }                                                                                    \
        /* Fatal transport error returned by sink. */                                        \
        if (!res.status.has_value() && res.status.error() != cxx::Error::busy) {             \
            co_return res.status.error();                                                    \
        }                                                                                    \
        /* Mandatory truncation continuation (sluice_c.h:1115-1120). */                      \
        if (res.status.has_value() && res.drained == drain_batch) {                          \
            continue;                                                                        \
        }                                                                                    \
        if (bridge_.is_done()) {                                                             \
            co_return bridge_.done_status();                                                 \
        }                                                                                    \
        const auto ws = co_await bridge_.wait_ready(loop.cq_dispatcher(), cancel);           \
        if (!ws) {                                                                           \
            if (bridge_.is_done() && ws.error() == cxx::Error::cancelled) {                  \
                co_return bridge_.done_status();                                             \
            }                                                                                \
            co_return ws.error();                                                            \
        }                                                                                    \
        if (ws->is_done) {                                                                   \
            co_return ws->done_status;                                                       \
        }                                                                                    \
    }

    template <typename Arena>
    [[nodiscard]] cxx::coro::StatusTask run_egress_loop(
        std::allocator_arg_t, Arena& /*arena*/,
        Stream& stream,
        NetLoop& loop,
        cxx::coro::CancelToken cancel = {},
        uint32_t drain_batch = 16u) noexcept {
        SLUICE_NET_ORDERED_EGRESS_LOOP_BODY
    }

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    [[nodiscard]] cxx::coro::StatusTask run_egress_loop(
        Stream& stream,
        NetLoop& loop,
        cxx::coro::CancelToken cancel = {},
        uint32_t drain_batch = 16u) noexcept {
        SLUICE_NET_ORDERED_EGRESS_LOOP_BODY
    }
#endif

#undef SLUICE_NET_ORDERED_EGRESS_LOOP_BODY

    [[nodiscard]] cxx::Status close_and_begin_retire() noexcept {
        retiring_.store(true, std::memory_order_release);
        if (!egress_active_.load(std::memory_order_acquire)) {
            active_frame_.reset();
            active_offset_ = 0u;
            stream_ = nullptr;
        }
        return bridge_.close_and_begin_retire();
    }

    [[nodiscard]] bool is_egress_active() const noexcept {
        return egress_active_.load(std::memory_order_acquire);
    }
    [[nodiscard]] bool is_retired() const noexcept {
        return !egress_active_.load(std::memory_order_acquire) && bridge_.is_retired();
    }
    [[nodiscard]] bool is_done() const noexcept { return bridge_.is_done(); }
    [[nodiscard]] cxx::Status done_status() const noexcept { return bridge_.done_status(); }
    [[nodiscard]] uint64_t fast_flush_count() const noexcept { return fast_flush_count_; }
    [[nodiscard]] uint64_t ownership_handoff_count() const noexcept { return ownership_handoff_count_; }
    [[nodiscard]] uint64_t busy_retain_count() const noexcept { return busy_retain_count_; }
    [[nodiscard]] uint64_t send_zc_flush_count() const noexcept { return send_zc_flush_count_; }
    [[nodiscard]] cxx::coro::CoroManualPullBridge<FrameT, Deleter>& bridge() noexcept { return bridge_; }

private:
    [[nodiscard]] bool should_use_send_zc(std::size_t frame_bytes) const noexcept {
        if constexpr (std::is_base_of_v<StreamSocket, Stream>) {
            return send_zc_threshold_ > 0u &&
                   frame_bytes >= send_zc_threshold_ &&
                   loop_ != nullptr &&
                   loop_->reactor().uring_capabilities().has_send_zc;
        } else {
            (void)frame_bytes;
            return false;
        }
    }

    static cxx::Status on_pull_sink_trampoline(
        uint64_t ordinal, handoff_type& handoff, OrderedFrameWriter* self) noexcept {
        return self->on_pull_sink(ordinal, handoff);
    }

    cxx::Status on_pull_sink(uint64_t /*ordinal*/, handoff_type& handoff) noexcept {
        // 1. Backpressure guard: retain head ordinal unchanged (SLC_ERR_BUSY).
        if (active_frame_ != nullptr) {
            ++busy_retain_count_;
            return cxx::Error::busy;
        }
        if (retiring_.load(std::memory_order_acquire) ||
            stream_ == nullptr || !stream_->valid()) {
            return cxx::Error::cancelled;
        }

        const cxx::Span<const std::byte> bytes = handoff.value().wire_bytes();

        // Large-frame io_uring SEND_ZC pipeline: hand off frame to coroutine loop so
        // WriteZcAwaiter keeps FrameT alive across primary + NOTIF CQE barrier.
        if (should_use_send_zc(bytes.size())) {
            active_frame_ = handoff.take();
            active_offset_ = 0u;
            ++ownership_handoff_count_;
            return cxx::Status::ok();
        }

        auto wr = stream_->try_write(bytes);

        // 2. Fast-path synchronous flush (includes 0-byte frame per N-5).
        if (wr.has_value() && *wr == bytes.size()) {
            ++fast_flush_count_;
            return cxx::Status::ok();
        }

        // 3. Partial write or EAGAIN -> take ownership (SLC_COMMIT_OWNERSHIP_TAKEN).
        if ((wr.has_value() && *wr < bytes.size()) ||
            (!wr.has_value() && wr.error() == cxx::Error::busy)) {
            active_frame_ = handoff.take();
            active_offset_ = wr.has_value() ? *wr : 0u;
            ++ownership_handoff_count_;
            return cxx::Status::ok();
        }

        // 4. Fatal transport error (do NOT call handoff.take()).
        return wr.error();
    }

    cxx::coro::CoroManualPullBridge<FrameT, Deleter> bridge_{};
    Stream*                                          stream_ = nullptr;
    NetLoop*                                         loop_ = nullptr;
    pointer_type                                     active_frame_{};
    std::size_t                                      active_offset_ = 0u;
    std::size_t                                      send_zc_threshold_ = 0u;
    uint64_t                                         fast_flush_count_ = 0u;
    uint64_t                                         ownership_handoff_count_ = 0u;
    uint64_t                                         busy_retain_count_ = 0u;
    uint64_t                                         send_zc_flush_count_ = 0u;
    std::atomic<bool>                                egress_active_{false};
    std::atomic<bool>                                retiring_{false};
    bool                                             started_ = false;
};

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_ORDERED_EGRESS_HPP
