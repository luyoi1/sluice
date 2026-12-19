#ifndef SLUICE_NET_ORDERED_EGRESS_HPP
#define SLUICE_NET_ORDERED_EGRESS_HPP

#include <sluice/cxx/committer.hpp>
#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/span.hpp>
#include <sluice/net/net_loop.hpp>
#include <sluice/net/stream_socket.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>

namespace sluice {
namespace net {

/**
 * Framed ordered egress pump built on SLUICE_1.5 CoroManualPullBridge (MANUAL_PULL mode).
 *
 * FrameT must provide:
 *   cxx::Span<const std::byte> wire_bytes() const noexcept;
 *
 * Deleter must be stateless (empty), nothrow default-constructible, and nothrow destructible
 * (Erratum N4; store any pool pointer inside FrameT itself or use std::default_delete<FrameT>).
 */
template <typename FrameT, typename Deleter = std::default_delete<FrameT>>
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
        active_frame_.reset();
        active_offset_ = 0u;
    }

    // Erratum N4: passes both ready_disp and done_disp to CoroManualPullBridge::start.
    [[nodiscard]] cxx::Status start(
        cxx::Engine& eng,
        NetLoop& loop,
        const cxx::ManualPullConfig& cfg,
        uint64_t ready_tag = 0u,
        uint64_t done_tag = 0u) noexcept {
        active_frame_.reset();
        active_offset_ = 0u;
        stream_ = nullptr;
        return bridge_.template start<&OrderedFrameWriter::on_pull_sink_trampoline>(
            eng, loop.cq_dispatcher(), loop.cq_dispatcher(), cfg, this, ready_tag, done_tag);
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

    template <typename Arena>
    [[nodiscard]] cxx::coro::StatusTask run_egress_loop(
        std::allocator_arg_t, Arena& /*arena*/,
        StreamSocket& stream,
        NetLoop& loop,
        cxx::coro::CancelToken cancel = {},
        uint32_t drain_batch = 16u) noexcept {
        if (drain_batch == 0u) {
            drain_batch = 16u;
        }
        stream_ = &stream;
        for (;;) {
            if (cancel.valid() && cancel.is_cancelled()) {
                active_frame_.reset();
                active_offset_ = 0u;
                stream_ = nullptr;
                co_return cancel.reason();
            }

            const cxx::CommitterDrainResult res = bridge_.drain_ready(drain_batch);

            // If sink handed off ownership (SLC_COMMIT_OWNERSHIP_TAKEN), flush remaining bytes
            // strictly in order before attempting another drain_ready (mandatory BUSY continuation).
            if (active_frame_ != nullptr) {
                const cxx::Span<const std::byte> full = active_frame_->wire_bytes();
                std::size_t off = active_offset_;
                cxx::Status flush_st = cxx::Status::ok();
                while (off < full.size()) {
                    auto wr = co_await stream.async_write(full.subspan(off), cancel);
                    if (!wr) {
                        flush_st = wr.error();
                        break;
                    }
                    if (*wr == 0u) {
                        flush_st = cxx::Error::cancelled;
                        break;
                    }
                    off += *wr;
                }
                active_frame_.reset();
                active_offset_ = 0u;
                if (!flush_st) {
                    stream_ = nullptr;
                    co_return flush_st.error();
                }
                // Mandatory BUSY continuation: do NOT park on wait_ready()!
                continue;
            }

            // Fatal transport error returned by sink.
            if (!res.status.has_value() && res.status.error() != cxx::Error::busy) {
                stream_ = nullptr;
                co_return res.status.error();
            }

            // Mandatory truncation continuation (sluice_c.h:1115-1120).
            if (res.status.has_value() && res.drained == drain_batch) {
                continue;
            }

            if (bridge_.is_done()) {
                stream_ = nullptr;
                co_return bridge_.done_status();
            }

            const auto ws = co_await bridge_.wait_ready(loop.cq_dispatcher(), cancel);
            if (!ws) {
                if (bridge_.is_done() && ws.error() == cxx::Error::cancelled) {
                    stream_ = nullptr;
                    co_return bridge_.done_status();
                }
                active_frame_.reset();
                active_offset_ = 0u;
                stream_ = nullptr;
                co_return ws.error();
            }
            if (ws->is_done) {
                stream_ = nullptr;
                co_return ws->done_status;
            }
        }
    }

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    [[nodiscard]] cxx::coro::StatusTask run_egress_loop(
        StreamSocket& stream,
        NetLoop& loop,
        cxx::coro::CancelToken cancel = {},
        uint32_t drain_batch = 16u) noexcept {
        if (drain_batch == 0u) {
            drain_batch = 16u;
        }
        stream_ = &stream;
        for (;;) {
            if (cancel.valid() && cancel.is_cancelled()) {
                active_frame_.reset();
                active_offset_ = 0u;
                stream_ = nullptr;
                co_return cancel.reason();
            }

            const cxx::CommitterDrainResult res = bridge_.drain_ready(drain_batch);

            if (active_frame_ != nullptr) {
                const cxx::Span<const std::byte> full = active_frame_->wire_bytes();
                std::size_t off = active_offset_;
                cxx::Status flush_st = cxx::Status::ok();
                while (off < full.size()) {
                    auto wr = co_await stream.async_write(full.subspan(off), cancel);
                    if (!wr) {
                        flush_st = wr.error();
                        break;
                    }
                    if (*wr == 0u) {
                        flush_st = cxx::Error::cancelled;
                        break;
                    }
                    off += *wr;
                }
                active_frame_.reset();
                active_offset_ = 0u;
                if (!flush_st) {
                    stream_ = nullptr;
                    co_return flush_st.error();
                }
                continue;
            }

            if (!res.status.has_value() && res.status.error() != cxx::Error::busy) {
                stream_ = nullptr;
                co_return res.status.error();
            }

            if (res.status.has_value() && res.drained == drain_batch) {
                continue;
            }

            if (bridge_.is_done()) {
                stream_ = nullptr;
                co_return bridge_.done_status();
            }

            const auto ws = co_await bridge_.wait_ready(loop.cq_dispatcher(), cancel);
            if (!ws) {
                if (bridge_.is_done() && ws.error() == cxx::Error::cancelled) {
                    stream_ = nullptr;
                    co_return bridge_.done_status();
                }
                active_frame_.reset();
                active_offset_ = 0u;
                stream_ = nullptr;
                co_return ws.error();
            }
            if (ws->is_done) {
                stream_ = nullptr;
                co_return ws->done_status;
            }
        }
    }
#endif

    [[nodiscard]] cxx::Status close_and_begin_retire() noexcept {
        active_frame_.reset();
        active_offset_ = 0u;
        stream_ = nullptr;
        return bridge_.close_and_begin_retire();
    }

    [[nodiscard]] bool is_retired() const noexcept { return bridge_.is_retired(); }
    [[nodiscard]] bool is_done() const noexcept { return bridge_.is_done(); }
    [[nodiscard]] cxx::Status done_status() const noexcept { return bridge_.done_status(); }
    [[nodiscard]] uint64_t fast_flush_count() const noexcept { return fast_flush_count_; }
    [[nodiscard]] uint64_t ownership_handoff_count() const noexcept { return ownership_handoff_count_; }
    [[nodiscard]] uint64_t busy_retain_count() const noexcept { return busy_retain_count_; }
    [[nodiscard]] cxx::coro::CoroManualPullBridge<FrameT, Deleter>& bridge() noexcept { return bridge_; }

private:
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
        if (stream_ == nullptr || !stream_->valid()) {
            return cxx::Error::cancelled;
        }

        const cxx::Span<const std::byte> bytes = handoff.value().wire_bytes();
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
    StreamSocket*                                    stream_ = nullptr;
    pointer_type                                     active_frame_{};
    std::size_t                                      active_offset_ = 0u;
    uint64_t                                         fast_flush_count_ = 0u;
    uint64_t                                         ownership_handoff_count_ = 0u;
    uint64_t                                         busy_retain_count_ = 0u;
};

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_ORDERED_EGRESS_HPP
