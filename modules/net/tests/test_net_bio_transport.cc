#include "test_net_helpers.hpp"

#include <sluice/net/bio_transport.hpp>
#include <sluice/net/framed.hpp>
#include <sluice/net/ordered_egress.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <vector>

using namespace sluice;
using namespace sluice::net;
using namespace sluice::net::test;

namespace {

// Zero-dependency Memory-BIO codec stub (2-byte handshake + XOR keystream + 0xFF close_notify).
class XorLoopbackBioCodec {
public:
    explicit XorLoopbackBioCodec(bool is_server, uint8_t key = 0x5Au) noexcept
        : is_server_(is_server), key_(key) {}

    [[nodiscard]] bool needs_handshake() const noexcept { return !hs_done_; }

    [[nodiscard]] cxx::Expected<BioStepResult, cxx::Error> handshake_step() noexcept {
        BioStepResult res{};
        if (hs_done_) {
            return res;
        }
        if (!is_server_) {
            // Client: send 2-byte "CH", wait for 2-byte "SH"
            if (!hs_sent_) {
                out_ct_.push_back(std::byte{'C'});
                out_ct_.push_back(std::byte{'H'});
                hs_sent_ = true;
                res.want_write = true;
                res.want_read = true;
                return res;
            }
            if (in_ct_.size() >= 2u) {
                if (in_ct_[0] != std::byte{'S'} || in_ct_[1] != std::byte{'H'}) {
                    return cxx::Error::invalid_arg;
                }
                in_ct_.erase(in_ct_.begin(), in_ct_.begin() + 2);
                hs_done_ = true;
                return res;
            }
            res.want_read = true;
            return res;
        } else {
            // Server: wait for 2-byte "CH", send 2-byte "SH"
            if (in_ct_.size() < 2u) {
                res.want_read = true;
                return res;
            }
            if (in_ct_[0] != std::byte{'C'} || in_ct_[1] != std::byte{'H'}) {
                return cxx::Error::invalid_arg;
            }
            in_ct_.erase(in_ct_.begin(), in_ct_.begin() + 2);
            out_ct_.push_back(std::byte{'S'});
            out_ct_.push_back(std::byte{'H'});
            hs_sent_ = true;
            hs_done_ = true;
            res.want_write = true;
            return res;
        }
    }

    [[nodiscard]] cxx::Expected<BioStepResult, cxx::Error> encrypt_write(
        cxx::Span<const std::byte> pt) noexcept {
        if (!hs_done_) {
            return cxx::Error::busy;
        }
        ++encrypt_write_calls_;
        BioStepResult res{};
        if (force_want_write_once_) {
            force_want_write_once_ = false;
            // Emit synthetic 0x02 control bytes so async_flush_pending() overwrites tx_stage_
            // before the caller retries encrypt_write().
            for (std::size_t i = 0u; i < 64u; ++i) {
                out_ct_.push_back(std::byte{0x02});
            }
            res.bytes = 0u;
            res.want_write = true;
            return res;
        }
        const std::size_t take =
            (max_encrypt_chunk_ > 0u && pt.size() > max_encrypt_chunk_) ? max_encrypt_chunk_ : pt.size();
        for (std::size_t i = 0u; i < take; ++i) {
            out_ct_.push_back(std::byte{0x01}); // data tag
            out_ct_.push_back(static_cast<std::byte>(static_cast<uint8_t>(pt[i]) ^ key_));
        }
        res.bytes = take;
        res.want_write = !out_ct_.empty();
        return res;
    }

    [[nodiscard]] cxx::Expected<BioStepResult, cxx::Error> decrypt_read(
        cxx::Span<std::byte> dst) noexcept {
        if (!hs_done_) {
            return cxx::Error::busy;
        }
        BioStepResult res{};
        if (peer_eof_) {
            res.eof = true;
            return res;
        }
        std::size_t out_n = 0u;
        while (out_n < dst.size() && !in_ct_.empty()) {
            const uint8_t tag = static_cast<uint8_t>(in_ct_[0]);
            if (tag == 0x02u) {
                in_ct_.erase(in_ct_.begin());
                continue;
            }
            if (tag == 0xFFu) {
                in_ct_.erase(in_ct_.begin());
                peer_eof_ = true;
                res.eof = (out_n == 0u);
                break;
            }
            if (tag != 0x01u) {
                return cxx::Error::invalid_arg;
            }
            if (in_ct_.size() < 2u) {
                break;
            }
            dst[out_n++] = static_cast<std::byte>(static_cast<uint8_t>(in_ct_[1]) ^ key_);
            in_ct_.erase(in_ct_.begin(), in_ct_.begin() + 2);
        }
        res.bytes = out_n;
        res.want_read = (out_n == 0u && !res.eof);
        return res;
    }

    [[nodiscard]] cxx::Expected<std::size_t, cxx::Error> feed_ciphertext(
        cxx::Span<const std::byte> ct) noexcept {
        in_ct_.insert(in_ct_.end(), ct.data(), ct.data() + ct.size());
        return ct.size();
    }

    [[nodiscard]] std::size_t take_pending_ciphertext(cxx::Span<std::byte> dst) noexcept {
        const std::size_t n = std::min(dst.size(), out_ct_.size());
        if (n > 0u) {
            std::memcpy(dst.data(), out_ct_.data(), n);
            out_ct_.erase(out_ct_.begin(), out_ct_.begin() + static_cast<std::ptrdiff_t>(n));
        }
        return n;
    }

    [[nodiscard]] cxx::Status shutdown_notify() noexcept {
        out_ct_.push_back(std::byte{0xFF});
        return cxx::Status::ok();
    }

    [[nodiscard]] std::size_t pending_out_ct() const noexcept { return out_ct_.size(); }
    [[nodiscard]] uint64_t encrypt_write_calls() const noexcept { return encrypt_write_calls_; }
    void reset_encrypt_write_calls() noexcept { encrypt_write_calls_ = 0u; }
    void set_max_encrypt_chunk(std::size_t max_chunk) noexcept { max_encrypt_chunk_ = max_chunk; }
    void arm_force_want_write_once() noexcept { force_want_write_once_ = true; }

private:
    bool                   is_server_ = false;
    uint8_t                key_ = 0x5Au;
    bool                   hs_sent_ = false;
    bool                   hs_done_ = false;
    bool                   peer_eof_ = false;
    uint64_t               encrypt_write_calls_ = 0u;
    std::size_t            max_encrypt_chunk_ = 0u;
    bool                   force_want_write_once_ = false;
    std::vector<std::byte> in_ct_{};
    std::vector<std::byte> out_ct_{};
};

static_assert(BioCodec<XorLoopbackBioCodec>, "XorLoopbackBioCodec must satisfy BioCodec");
static_assert(AsyncByteStream<BioTransportAdapter<XorLoopbackBioCodec>>,
              "BioTransportAdapter must satisfy AsyncByteStream");

// Mock AsyncByteStream that simulates short writes (max 3 bytes/call) and alternating EAGAIN.
class PartialEagainStream {
public:
    [[nodiscard]] bool valid() const noexcept { return open_; }

    [[nodiscard]] cxx::Expected<std::size_t, cxx::Error> try_read(
        cxx::Span<std::byte> /*buf*/) noexcept {
        return cxx::Error::busy;
    }

    [[nodiscard]] cxx::Expected<std::size_t, cxx::Error> try_write(
        cxx::Span<const std::byte> buf) noexcept {
        if (shutdown_called_) {
            return cxx::Error::cancelled;
        }
        ++write_calls_;
        if ((write_calls_ % 2u) == 0u) {
            return cxx::Error::busy; // Inject EAGAIN every other call
        }
        const std::size_t take = std::min<std::size_t>(buf.size(), 3u);
        wire_.insert(wire_.end(), buf.data(), buf.data() + take);
        return take;
    }

    [[nodiscard]] cxx::Status shutdown_write() noexcept {
        shutdown_called_ = true;
        return cxx::Status::ok();
    }

    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_read(
        cxx::Span<std::byte> /*buf*/, cxx::coro::CancelToken /*cancel*/ = {}) noexcept {
        co_return std::size_t{0u};
    }

    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_write(
        cxx::Span<const std::byte> buf, cxx::coro::CancelToken /*cancel*/ = {}) noexcept {
        if (shutdown_called_) {
            co_return cxx::Error::cancelled;
        }
        const std::size_t take = std::min<std::size_t>(buf.size(), 5u);
        wire_.insert(wire_.end(), buf.data(), buf.data() + take);
        co_return take;
    }

    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_writev(
        cxx::Span<const IoVec> iovs, cxx::coro::CancelToken cancel = {}) noexcept {
        std::size_t total = 0u;
        for (std::size_t i = 0u; i < iovs.size(); ++i) {
            auto r = co_await async_write(
                cxx::Span<const std::byte>(static_cast<const std::byte*>(iovs[i].base), iovs[i].len),
                cancel);
            if (!r) {
                co_return r.error();
            }
            total += *r;
        }
        co_return total;
    }

    std::vector<std::byte> wire_{};
    uint64_t               write_calls_ = 0u;
    bool                   open_ = true;
    bool                   shutdown_called_ = false;
};

static_assert(AsyncByteStream<PartialEagainStream>,
              "PartialEagainStream must satisfy AsyncByteStream");

// Test 1: Ciphertext zero-loss under EAGAIN / partial try_write() and shutdown_write() close_notify.
void test_bio_zero_ciphertext_loss_under_eagain() {
    PartialEagainStream mock{};
    XorLoopbackBioCodec client_codec(/*is_server=*/false, 0x3Cu);
    XorLoopbackBioCodec peer_codec(/*is_server=*/true, 0x3Cu);

    // Complete handshake in-memory between codecs.
    auto hs1 = client_codec.handshake_step();
    NET_TEST_CHECK(hs1.has_value());
    std::byte tmp[16]{};
    std::size_t n = client_codec.take_pending_ciphertext(cxx::Span<std::byte>(tmp, sizeof(tmp)));
    NET_TEST_CHECK(n == 2u);
    NET_TEST_CHECK(peer_codec.feed_ciphertext(cxx::Span<const std::byte>(tmp, n)).has_value());
    auto hs2 = peer_codec.handshake_step();
    NET_TEST_CHECK(hs2.has_value());
    n = peer_codec.take_pending_ciphertext(cxx::Span<std::byte>(tmp, sizeof(tmp)));
    NET_TEST_CHECK(n == 2u);
    NET_TEST_CHECK(client_codec.feed_ciphertext(cxx::Span<const std::byte>(tmp, n)).has_value());
    auto hs3 = client_codec.handshake_step();
    NET_TEST_CHECK(hs3.has_value() && !client_codec.needs_handshake());

    BioTransportAdapter<XorLoopbackBioCodec, PartialEagainStream, 256u> bio(mock, client_codec);

    const char msg[] = "Zero-loss TLS record ciphertext under EAGAIN and partial writes!";
    const std::size_t msg_len = std::strlen(msg);
    auto wr = bio.try_write(cxx::Span<const std::byte>(
        reinterpret_cast<const std::byte*>(msg), msg_len));
    NET_TEST_CHECK(wr.has_value() && *wr == msg_len);
    // Because PartialEagainStream only accepted 3 bytes and returned EAGAIN on the next call,
    // residual ciphertext MUST be preserved in tx_stage_!
    NET_TEST_CHECK(bio.pending_tx_bytes() > 0u);

    // Also send close_notify via shutdown_write(): must DEFER underlying SHUT_WR while
    // residual ciphertext is still staged in tx_stage_ (preventing EPIPE on async_flush!).
    NET_TEST_CHECK(bio.shutdown_write().has_value());
    NET_TEST_CHECK(!mock.shutdown_called_);

    // Now drain all remaining staged + codec ciphertext asynchronously; underlying
    // shutdown_write() fires only AFTER all ciphertext + close_notify are flushed.
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());
    auto flush_fn = [&]() -> cxx::coro::ExpectedTask<void> {
        co_return co_await bio.async_flush();
    };
    auto fl = drive_task(loop, flush_fn());
    NET_TEST_CHECK(fl.has_value());
    NET_TEST_CHECK(mock.shutdown_called_);
    NET_TEST_CHECK(bio.pending_tx_bytes() == 0u);
    NET_TEST_CHECK(client_codec.pending_out_ct() == 0u);
    NET_TEST_CHECK(loop.shutdown().has_value());

    // Feed ALL wire bytes to peer_codec and verify 100% plaintext + clean close_notify EOF!
    NET_TEST_CHECK(peer_codec.feed_ciphertext(
        cxx::Span<const std::byte>(mock.wire_.data(), mock.wire_.size())).has_value());
    std::byte decoded[128]{};
    auto dr = peer_codec.decrypt_read(cxx::Span<std::byte>(decoded, sizeof(decoded)));
    NET_TEST_CHECK(dr.has_value());
    NET_TEST_CHECK(dr->bytes == msg_len);
    NET_TEST_CHECK(std::memcmp(decoded, msg, msg_len) == 0);

    auto dr_eof = peer_codec.decrypt_read(cxx::Span<std::byte>(decoded, sizeof(decoded)));
    NET_TEST_CHECK(dr_eof.has_value() && dr_eof->bytes == 0u && dr_eof->eof);

    std::printf("  [PASS] test_bio_zero_ciphertext_loss_under_eagain\n");
}

// Test 2: Full handshake + bidirectional streaming + FramedStream<BioTransportAdapter> over TCP loopback.
void test_bio_loopback_handshake_and_framed() {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto listener_exp = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener_exp.has_value());
    TcpListener listener = std::move(*listener_exp);
    auto local_ep = listener.local_endpoint();
    NET_TEST_CHECK(local_ep.has_value());

    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng_exp = cxx::Engine::create(ecfg);
    NET_TEST_CHECK(eng_exp.has_value());
    cxx::GateConfig gcfg{};
    gcfg.total_bytes = 65536;
    auto gate_exp = cxx::ByteGate::create_ex(*eng_exp, gcfg);
    NET_TEST_CHECK(gate_exp.has_value());
    FixedSlabPool<1024u, 8u> pool;

    auto srv_fn = [&]() -> cxx::coro::StatusTask {
        auto acc = co_await listener.async_accept();
        if (!acc) {
            co_return acc.error();
        }
        TcpStream srv = std::move(*acc);
        XorLoopbackBioCodec srv_codec(/*is_server=*/true, 0xA7u);
        BioTransportAdapter<XorLoopbackBioCodec, TcpStream> bio(srv, srv_codec);

        auto hs = co_await bio.async_handshake();
        if (!hs) {
            co_return hs.error();
        }

        // Test FramedStream<BioTransportAdapter<...>> length-prefixed echo!
        CarryBuffer<512u> carry{};
        FramedStream framed(bio, carry.span());
        LengthPrefixedConfig lpcfg{};
        lpcfg.format = LengthPrefixFormat::u32_be;
        lpcfg.max_frame_bytes = 1024u;
        auto fr = co_await framed.async_read_length_prefixed_leased(
            loop, gate_exp->ref(), pool, lpcfg);
        if (!fr) {
            co_return fr.error();
        }
        NET_TEST_CHECK(!fr->eof && fr->frame_len == 19u);
        auto wr = co_await framed.async_write_length_prefixed(
            LengthPrefixFormat::u32_be, fr->buf.readable_span());
        if (!wr) {
            co_return wr.error();
        }
        // Wait for clean close_notify EOF
        std::byte eof_buf[16]{};
        auto rr = co_await bio.async_read(cxx::Span<std::byte>(eof_buf, sizeof(eof_buf)));
        if (!rr) {
            co_return rr.error();
        }
        NET_TEST_CHECK(*rr == 0u);
        co_return cxx::Status::ok();
    };

    auto cli_fn = [&]() -> cxx::coro::StatusTask {
        auto conn = co_await TcpStream::async_connect(loop, *local_ep);
        if (!conn) {
            co_return conn.error();
        }
        TcpStream cli = std::move(*conn);
        XorLoopbackBioCodec cli_codec(/*is_server=*/false, 0xA7u);
        BioTransportAdapter<XorLoopbackBioCodec, TcpStream> bio(cli, cli_codec);

        CarryBuffer<512u> carry{};
        FramedStream framed(bio, carry.span());

        const char payload[] = "hello-encrypted-bio";
        auto wr = co_await framed.async_write_length_prefixed(
            LengthPrefixFormat::u32_be,
            cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(payload), 19u));
        if (!wr) {
            co_return wr.error();
        }

        LengthPrefixedConfig lpcfg{};
        lpcfg.format = LengthPrefixFormat::u32_be;
        lpcfg.max_frame_bytes = 1024u;
        auto fr = co_await framed.async_read_length_prefixed_leased(
            loop, gate_exp->ref(), pool, lpcfg);
        if (!fr) {
            co_return fr.error();
        }
        NET_TEST_CHECK(!fr->eof && fr->frame_len == 19u);
        NET_TEST_CHECK(std::memcmp(fr->buf.readable_span().data(), payload, 19u) == 0);
        NET_TEST_CHECK(bio.shutdown_write().has_value());
        NET_TEST_CHECK((co_await bio.async_flush()).has_value());
        co_return cxx::Status::ok();
    };

    TaskRunner<cxx::Status> srv_runner;
    TaskRunner<cxx::Status> cli_runner;
    srv_runner.start(srv_fn());
    cli_runner.start(cli_fn());

    while (!srv_runner.is_done() || !cli_runner.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    NET_TEST_CHECK(srv_runner.take_result().has_value());
    NET_TEST_CHECK(cli_runner.take_result().has_value());

    NET_TEST_CHECK(listener.close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
    std::printf("  [PASS] test_bio_loopback_handshake_and_framed\n");
}

// Test 3: Cancellation during BIO handshake via CancelSource.
void test_bio_handshake_cancel() {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto listener_exp = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener_exp.has_value());
    TcpListener listener = std::move(*listener_exp);
    auto local_ep = listener.local_endpoint();
    NET_TEST_CHECK(local_ep.has_value());

    cxx::coro::CancelSource cs;
    TcpStream held_peer;

    auto srv_fn = [&]() -> cxx::coro::StatusTask {
        auto acc = co_await listener.async_accept();
        if (!acc) {
            co_return acc.error();
        }
        held_peer = std::move(*acc); // Never responds to handshake
        co_return cxx::Status::ok();
    };

    auto cli_fn = [&]() -> cxx::coro::StatusTask {
        auto conn = co_await TcpStream::async_connect(loop, *local_ep);
        if (!conn) {
            co_return conn.error();
        }
        TcpStream cli = std::move(*conn);
        XorLoopbackBioCodec cli_codec(/*is_server=*/false, 0x11u);
        BioTransportAdapter<XorLoopbackBioCodec, TcpStream> bio(cli, cli_codec);
        auto hs = co_await bio.async_handshake(cs.token());
        co_return hs.has_value() ? cxx::Status::ok() : cxx::Status(hs.error());
    };

    TaskRunner<cxx::Status> srv_runner;
    TaskRunner<cxx::Status> cli_runner;
    srv_runner.start(srv_fn());
    cli_runner.start(cli_fn());

    while (!srv_runner.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    NET_TEST_CHECK(srv_runner.take_result().has_value());
    // Poll once so client sends CH and parks in async_read, then cancel.
    NET_TEST_CHECK(loop.poll_once(5).has_value());
    (void)cs.request_cancel(cxx::Error::timeout);
    while (!cli_runner.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    cxx::Status cst = cli_runner.take_result();
    NET_TEST_CHECK(!cst.has_value() && cst.error() == cxx::Error::timeout);

    NET_TEST_CHECK(held_peer.close().has_value());
    NET_TEST_CHECK(listener.close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
    std::printf("  [PASS] test_bio_handshake_cancel\n");
}

void connect_loopback_pair(NetLoop& loop, TcpListener& listener, TcpStream& srv, TcpStream& cli) noexcept {
    auto ep = listener.local_endpoint();
    NET_TEST_CHECK(ep.has_value());
    auto acc_fn = [&]() -> cxx::coro::ExpectedTask<TcpStream> {
        co_return co_await listener.async_accept();
    };
    auto con_fn = [&]() -> cxx::coro::ExpectedTask<TcpStream> {
        co_return co_await TcpStream::async_connect(loop, *ep);
    };
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc;
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con;
    acc.start(acc_fn());
    con.start(con_fn());
    while (!acc.is_done() || !con.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto sr = acc.take_result();
    auto cr = con.take_result();
    NET_TEST_CHECK(sr.has_value() && cr.has_value());
    srv = std::move(*sr);
    cli = std::move(*cr);
}

// Test 4: Hard assertion that StageBytes=4096 BioTransportAdapter coroutines fit in a
// 1024 B fixed CoroFramePool (strictly < StageBytes, 0 heap fallback).
void test_bio_coro_frame_size_under_stage_bytes() {
    // Slot budget strictly < StageBytes; returns nullptr on oversize or exhaustion.
    // MSVC x64 does not overlap sequential co_await awaiter storage in coroutine frames
    // (and cl 19.51 expands async_writev_all's frame above 3584 B), so scale StageBytes
    // on MSVC x64 while preserving the hard invariant coro_frame < StageBytes (0 stage copy).
#if defined(_MSC_VER) && defined(_WIN64)
    constexpr std::size_t kStageBytes = 8192u;
    constexpr std::size_t kSmallPoolSlotBytes = 6144u;
#else
    constexpr std::size_t kStageBytes = 4096u;
    constexpr std::size_t kSmallPoolSlotBytes = 1024u;
#endif
    using BioT = BioTransportAdapter<XorLoopbackBioCodec, TcpStream, kStageBytes>;
    static_assert(sizeof(BioT) >= 2u * kStageBytes,
                  "BioTransportAdapter must store tx_stage_ and rx_stage_ as object members");
    static_assert(kSmallPoolSlotBytes < kStageBytes,
                  "CoroFramePool slot must remain strictly smaller than StageBytes");

    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());
    auto listener_exp = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener_exp.has_value());
    TcpListener listener = std::move(*listener_exp);

    TcpStream srv_tcp;
    TcpStream cli_tcp;
    connect_loopback_pair(loop, listener, srv_tcp, cli_tcp);

    XorLoopbackBioCodec srv_codec(/*is_server=*/true, 0x6Du);
    XorLoopbackBioCodec cli_codec(/*is_server=*/false, 0x6Du);
    BioT srv_bio(srv_tcp, srv_codec);
    BioT cli_bio(cli_tcp, cli_codec);

    cxx::coro::CoroFramePool<kSmallPoolSlotBytes, 32u> small_pool;

    // 1. Handshake using strictly small_pool frames.
    {
        auto srv_hs = srv_bio.async_handshake(std::allocator_arg, small_pool);
        auto cli_hs = cli_bio.async_handshake(std::allocator_arg, small_pool);
        NET_TEST_CHECK(srv_hs.valid());
        NET_TEST_CHECK(cli_hs.valid());
        TaskRunner<cxx::Expected<void, cxx::Error>> srv_r;
        TaskRunner<cxx::Expected<void, cxx::Error>> cli_r;
        srv_r.start(std::move(srv_hs));
        cli_r.start(std::move(cli_hs));
        while (!srv_r.is_done() || !cli_r.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        NET_TEST_CHECK(srv_r.take_result().has_value());
        NET_TEST_CHECK(cli_r.take_result().has_value());
        NET_TEST_CHECK(small_pool.in_use() == 0u);
    }

    // 2. async_writev_all + async_read using strictly small_pool frames.
    std::vector<std::byte> expected(896u);
    for (std::size_t i = 0u; i < expected.size(); ++i) {
        expected[i] = static_cast<std::byte>((i * 37u + 13u) & 0xFFu);
    }
    const IoVec iovs[3]{
        IoVec{expected.data(), 128u},
        IoVec{expected.data() + 128u, 256u},
        IoVec{expected.data() + 384u, 512u},
    };
    cli_codec.reset_encrypt_write_calls();

    auto wr_task = cli_bio.async_writev_all(
        std::allocator_arg, small_pool, cxx::Span<const IoVec>(iovs, 3u));
    NET_TEST_CHECK(wr_task.valid());
    TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wr_runner;
    wr_runner.start(std::move(wr_task));

    std::vector<std::byte> got(896u);
    std::size_t got_off = 0u;
    while (got_off < got.size() || !wr_runner.is_done()) {
        if (got_off < got.size()) {
            auto rd_task = srv_bio.async_read(
                std::allocator_arg, small_pool,
                cxx::Span<std::byte>(got.data() + got_off, got.size() - got_off));
            NET_TEST_CHECK(rd_task.valid());
            TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rd_runner;
            rd_runner.start(std::move(rd_task));
            while (!rd_runner.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            auto rr = rd_runner.take_result();
            NET_TEST_CHECK(rr.has_value() && *rr > 0u);
            got_off += *rr;
        } else {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
    }
    auto wr_res = wr_runner.take_result();
    NET_TEST_CHECK(wr_res.has_value() && *wr_res == 896u);
    NET_TEST_CHECK(cli_codec.encrypt_write_calls() == 1u);
    NET_TEST_CHECK(std::memcmp(got.data(), expected.data(), expected.size()) == 0);
    NET_TEST_CHECK(small_pool.in_use() == 0u);

    NET_TEST_CHECK(srv_tcp.close().has_value());
    NET_TEST_CHECK(cli_tcp.close().has_value());
    NET_TEST_CHECK(listener.close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
    std::printf("  [PASS] test_bio_coro_frame_size_under_stage_bytes\n");
}

// Test 5: async_writev / async_writev_all zero-extra-memory TLS record coalescing,
// partial cross-IoVec progress, want_write refill retry, and >=StageBytes zero-copy fast path.
void test_bio_writev_coalescing() {
    using BioT = BioTransportAdapter<XorLoopbackBioCodec, TcpStream, 4096u>;

    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());
    auto listener_exp = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener_exp.has_value());
    TcpListener listener = std::move(*listener_exp);

    TcpStream srv_tcp;
    TcpStream cli_tcp;
    connect_loopback_pair(loop, listener, srv_tcp, cli_tcp);

    XorLoopbackBioCodec srv_codec(/*is_server=*/true, 0x93u);
    XorLoopbackBioCodec cli_codec(/*is_server=*/false, 0x93u);
    BioT srv_bio(srv_tcp, srv_codec);
    BioT cli_bio(cli_tcp, cli_codec);

    // Complete handshake first.
    {
        TaskRunner<cxx::Expected<void, cxx::Error>> sr;
        TaskRunner<cxx::Expected<void, cxx::Error>> cr;
        sr.start(srv_bio.async_handshake());
        cr.start(cli_bio.async_handshake());
        while (!sr.is_done() || !cr.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        NET_TEST_CHECK(sr.take_result().has_value());
        NET_TEST_CHECK(cr.take_result().has_value());
    }

    auto read_exact_bio = [&](std::size_t n) -> std::vector<std::byte> {
        std::vector<std::byte> out(n);
        auto fn = [&]() -> cxx::coro::StatusTask {
            std::size_t off = 0u;
            while (off < n) {
                auto rr = co_await srv_bio.async_read(
                    cxx::Span<std::byte>(out.data() + off, n - off));
                if (!rr || *rr == 0u) {
                    co_return rr ? cxx::Error::cancelled : rr.error();
                }
                off += *rr;
            }
            co_return cxx::Status::ok();
        };
        NET_TEST_CHECK(drive_task(loop, fn()).has_value());
        return out;
    };

    // Sub-case A: All-empty IoVecs return 0 with 0 encrypt_write calls.
    {
        cli_codec.reset_encrypt_write_calls();
        const IoVec empty_iovs[2]{IoVec{nullptr, 0u}, IoVec{nullptr, 0u}};
        auto wr = drive_task(loop, cli_bio.async_writev_all(cxx::Span<const IoVec>(empty_iovs, 2u)));
        NET_TEST_CHECK(wr.has_value() && *wr == 0u);
        NET_TEST_CHECK(cli_codec.encrypt_write_calls() == 0u);
    }

    // Prepare 896 B test pattern split into 3 small IoVecs (128 + 256 + 512) + interleaved 0-len IoVec.
    std::vector<std::byte> small_pat(896u);
    for (std::size_t i = 0u; i < small_pat.size(); ++i) {
        small_pat[i] = static_cast<std::byte>((i * 53u + 7u) & 0xFFu);
    }
    const IoVec small_iovs[4]{
        IoVec{small_pat.data(), 128u},
        IoVec{nullptr, 0u},
        IoVec{small_pat.data() + 128u, 256u},
        IoVec{small_pat.data() + 384u, 512u},
    };

    // Sub-case B: 3 small IoVecs coalesce into EXACTLY 1 encrypt_write() call.
    {
        cli_codec.reset_encrypt_write_calls();
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wr_r;
        wr_r.start(cli_bio.async_writev_all(cxx::Span<const IoVec>(small_iovs, 4u)));
        std::vector<std::byte> got = read_exact_bio(small_pat.size());
        while (!wr_r.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        auto wr = wr_r.take_result();
        NET_TEST_CHECK(wr.has_value() && *wr == small_pat.size());
        NET_TEST_CHECK(cli_codec.encrypt_write_calls() == 1u);
        NET_TEST_CHECK(std::memcmp(got.data(), small_pat.data(), small_pat.size()) == 0);
    }

    // Sub-case C: Partial encryption across IoVec boundaries (max_encrypt_chunk = 200 B).
    {
        cli_codec.reset_encrypt_write_calls();
        cli_codec.set_max_encrypt_chunk(200u);
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wr_r;
        wr_r.start(cli_bio.async_writev_all(cxx::Span<const IoVec>(small_iovs, 4u)));
        std::vector<std::byte> got = read_exact_bio(small_pat.size());
        while (!wr_r.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        auto wr = wr_r.take_result();
        NET_TEST_CHECK(wr.has_value() && *wr == small_pat.size());
        NET_TEST_CHECK(cli_codec.encrypt_write_calls() == 5u);
        NET_TEST_CHECK(std::memcmp(got.data(), small_pat.data(), small_pat.size()) == 0);

        // Also verify single-shot async_writev returns partial encrypted count (200 B).
        cli_codec.reset_encrypt_write_calls();
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wr1_r;
        wr1_r.start(cli_bio.async_writev(cxx::Span<const IoVec>(small_iovs, 4u)));
        std::vector<std::byte> got200 = read_exact_bio(200u);
        while (!wr1_r.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        auto wr1 = wr1_r.take_result();
        NET_TEST_CHECK(wr1.has_value() && *wr1 == 200u);
        NET_TEST_CHECK(cli_codec.encrypt_write_calls() == 1u);
        NET_TEST_CHECK(std::memcmp(got200.data(), small_pat.data(), 200u) == 0);
        cli_codec.set_max_encrypt_chunk(0u);
    }

    // Sub-case D: want_write one-shot retry must refill tx_stage_ from iovs (not use overwritten ciphertext).
    {
        cli_codec.reset_encrypt_write_calls();
        cli_codec.arm_force_want_write_once();
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wr_r;
        wr_r.start(cli_bio.async_writev_all(cxx::Span<const IoVec>(small_iovs, 4u)));
        std::vector<std::byte> got = read_exact_bio(small_pat.size());
        while (!wr_r.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        auto wr = wr_r.take_result();
        NET_TEST_CHECK(wr.has_value() && *wr == small_pat.size());
        NET_TEST_CHECK(cli_codec.encrypt_write_calls() == 2u);
        NET_TEST_CHECK(std::memcmp(got.data(), small_pat.data(), small_pat.size()) == 0);
    }

    // Sub-case E: Single IoVec >= StageBytes (6144 B > 4096 B) takes zero-copy fast path in 1 call.
    {
        std::vector<std::byte> large_pat(6144u);
        for (std::size_t i = 0u; i < large_pat.size(); ++i) {
            large_pat[i] = static_cast<std::byte>((i * 19u + 101u) & 0xFFu);
        }
        const IoVec large_iov[1]{IoVec{large_pat.data(), large_pat.size()}};
        cli_codec.reset_encrypt_write_calls();
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wr_r;
        wr_r.start(cli_bio.async_writev_all(cxx::Span<const IoVec>(large_iov, 1u)));
        std::vector<std::byte> got = read_exact_bio(large_pat.size());
        while (!wr_r.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        auto wr = wr_r.take_result();
        NET_TEST_CHECK(wr.has_value() && *wr == large_pat.size());
        NET_TEST_CHECK(cli_codec.encrypt_write_calls() == 1u);
        NET_TEST_CHECK(std::memcmp(got.data(), large_pat.data(), large_pat.size()) == 0);
    }

    NET_TEST_CHECK(srv_tcp.close().has_value());
    NET_TEST_CHECK(cli_tcp.close().has_value());
    NET_TEST_CHECK(listener.close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
    std::printf("  [PASS] test_bio_writev_coalescing\n");
}

} // namespace

int main() {
    std::printf("Running test_net_bio_transport (backend=%s)...\n", Reactor::backend_name());
    test_bio_zero_ciphertext_loss_under_eagain();
    test_bio_loopback_handshake_and_framed();
    test_bio_handshake_cancel();
    test_bio_coro_frame_size_under_stage_bytes();
    test_bio_writev_coalescing();
    std::printf("PASS: test_net_bio_transport\n");
    return 0;
}
