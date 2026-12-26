// Optional zero-core-dependency OpenSSL BIO_pair reference example for Sluice::net.
//
// Demonstrates integrating an external TLS engine (OpenSSL SSL* + BIO_new_bio_pair)
// with sluice::net::BioTransportAdapter<OpenSslBioCodec> and BasicHttpEndpointServer
// without linking libssl/libcrypto into libsluice or libsluice_net.

#include <sluice/net.hpp>

#include <climits>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <utility>

#include <openssl/bio.h>
#include <openssl/evp.h>
#include <openssl/rsa.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

namespace {

using namespace sluice;
using namespace sluice::net;

[[nodiscard]] int clamp_to_int(std::size_t n) noexcept {
    constexpr std::size_t kMaxInt = static_cast<std::size_t>(INT_MAX);
    return static_cast<int>(n > kMaxInt ? kMaxInt : n);
}

/**
 * Minimal OpenSSL BIO_pair adapter satisfying sluice::net::BioCodec.
 *
 * Ownership:
 * - `ssl_` owns the internal BIO (`int_bio`) via SSL_set_bio().
 * - `net_bio_` is the external half of the BIO pair driven by feed_ciphertext()
 *   and take_pending_ciphertext(), and is freed by ~OpenSslBioCodec().
 */
class OpenSslBioCodec {
public:
    OpenSslBioCodec() noexcept = default;
    OpenSslBioCodec(const OpenSslBioCodec&) = delete;
    OpenSslBioCodec& operator=(const OpenSslBioCodec&) = delete;

    OpenSslBioCodec(OpenSslBioCodec&& other) noexcept
        : ssl_(other.ssl_), net_bio_(other.net_bio_), hs_done_(other.hs_done_) {
        other.ssl_ = nullptr;
        other.net_bio_ = nullptr;
        other.hs_done_ = false;
    }

    OpenSslBioCodec& operator=(OpenSslBioCodec&& other) noexcept {
        if (this != &other) {
            reset();
            ssl_ = other.ssl_;
            net_bio_ = other.net_bio_;
            hs_done_ = other.hs_done_;
            other.ssl_ = nullptr;
            other.net_bio_ = nullptr;
            other.hs_done_ = false;
        }
        return *this;
    }

    ~OpenSslBioCodec() noexcept { reset(); }

    void reset() noexcept {
        if (net_bio_ != nullptr) {
            BIO_free(net_bio_);
            net_bio_ = nullptr;
        }
        if (ssl_ != nullptr) {
            SSL_free(ssl_);
            ssl_ = nullptr;
        }
        hs_done_ = false;
    }

    [[nodiscard]] cxx::Status init(
        SSL_CTX* ctx, bool is_server, std::size_t bio_buf_bytes = 16384u) noexcept {
        reset();
        if (ctx == nullptr || bio_buf_bytes < 1024u) {
            return cxx::Error::invalid_arg;
        }
        ssl_ = SSL_new(ctx);
        if (ssl_ == nullptr) {
            return cxx::Error::no_mem;
        }
        BIO* int_bio = nullptr;
        if (BIO_new_bio_pair(&int_bio, bio_buf_bytes, &net_bio_, bio_buf_bytes) != 1) {
            reset();
            return cxx::Error::no_mem;
        }
        SSL_set_bio(ssl_, int_bio, int_bio);
        if (is_server) {
            SSL_set_accept_state(ssl_);
        } else {
            SSL_set_connect_state(ssl_);
        }
        return cxx::Status::ok();
    }

    [[nodiscard]] bool needs_handshake() const noexcept { return !hs_done_; }

    [[nodiscard]] cxx::Expected<BioStepResult, cxx::Error> handshake_step() noexcept {
        if (ssl_ == nullptr || net_bio_ == nullptr) {
            return cxx::Error::invalid_arg;
        }
        BioStepResult res{};
        if (hs_done_) {
            return res;
        }
        const int rc = SSL_do_handshake(ssl_);
        res.want_write = (BIO_ctrl_pending(net_bio_) > 0u);
        if (rc == 1) {
            hs_done_ = true;
            return res;
        }
        const int err = SSL_get_error(ssl_, rc);
        if (err == SSL_ERROR_WANT_READ) {
            res.want_read = true;
            return res;
        }
        if (err == SSL_ERROR_WANT_WRITE) {
            res.want_write = true;
            return res;
        }
        return cxx::Error::internal;
    }

    [[nodiscard]] cxx::Expected<BioStepResult, cxx::Error> encrypt_write(
        cxx::Span<const std::byte> pt) noexcept {
        if (ssl_ == nullptr || net_bio_ == nullptr) {
            return cxx::Error::invalid_arg;
        }
        if (!hs_done_) {
            return cxx::Error::busy;
        }
        BioStepResult res{};
        if (pt.empty()) {
            return res;
        }
        const int rc = SSL_write(ssl_, pt.data(), clamp_to_int(pt.size()));
        res.want_write = (BIO_ctrl_pending(net_bio_) > 0u);
        if (rc > 0) {
            res.bytes = static_cast<std::size_t>(rc);
            return res;
        }
        const int err = SSL_get_error(ssl_, rc);
        if (err == SSL_ERROR_WANT_WRITE) {
            res.want_write = true;
            return res;
        }
        if (err == SSL_ERROR_WANT_READ) {
            res.want_read = true;
            return res;
        }
        return cxx::Error::internal;
    }

    [[nodiscard]] cxx::Expected<BioStepResult, cxx::Error> decrypt_read(
        cxx::Span<std::byte> dst) noexcept {
        if (ssl_ == nullptr || net_bio_ == nullptr) {
            return cxx::Error::invalid_arg;
        }
        if (!hs_done_) {
            return cxx::Error::busy;
        }
        BioStepResult res{};
        if (dst.empty()) {
            return res;
        }
        const int rc = SSL_read(ssl_, dst.data(), clamp_to_int(dst.size()));
        res.want_write = (BIO_ctrl_pending(net_bio_) > 0u);
        if (rc > 0) {
            res.bytes = static_cast<std::size_t>(rc);
            return res;
        }
        const int err = SSL_get_error(ssl_, rc);
        if (err == SSL_ERROR_ZERO_RETURN) {
            res.eof = true;
            return res;
        }
        if (err == SSL_ERROR_WANT_READ) {
            res.want_read = true;
            return res;
        }
        if (err == SSL_ERROR_WANT_WRITE) {
            res.want_write = true;
            return res;
        }
        return cxx::Error::internal;
    }

    [[nodiscard]] cxx::Expected<std::size_t, cxx::Error> feed_ciphertext(
        cxx::Span<const std::byte> ct) noexcept {
        if (net_bio_ == nullptr) {
            return cxx::Error::invalid_arg;
        }
        if (ct.empty()) {
            return std::size_t{0u};
        }
        const int rc = BIO_write(net_bio_, ct.data(), clamp_to_int(ct.size()));
        if (rc > 0) {
            return static_cast<std::size_t>(rc);
        }
        if (BIO_should_retry(net_bio_)) {
            return std::size_t{0u};
        }
        return cxx::Error::internal;
    }

    [[nodiscard]] std::size_t take_pending_ciphertext(cxx::Span<std::byte> dst) noexcept {
        if (net_bio_ == nullptr || dst.empty()) {
            return 0u;
        }
        const int rc = BIO_read(net_bio_, dst.data(), clamp_to_int(dst.size()));
        return (rc > 0) ? static_cast<std::size_t>(rc) : 0u;
    }

    [[nodiscard]] cxx::Status shutdown_notify() noexcept {
        if (ssl_ == nullptr || net_bio_ == nullptr) {
            return cxx::Error::invalid_arg;
        }
        const int rc = SSL_shutdown(ssl_);
        if (rc >= 0) {
            return cxx::Status::ok();
        }
        const int err = SSL_get_error(ssl_, rc);
        if (err == SSL_ERROR_WANT_READ || err == SSL_ERROR_WANT_WRITE) {
            return cxx::Status::ok();
        }
        return cxx::Error::internal;
    }

private:
    SSL* ssl_ = nullptr;
    BIO* net_bio_ = nullptr;
    bool hs_done_ = false;
};

static_assert(BioCodec<OpenSslBioCodec>, "OpenSslBioCodec must satisfy sluice::net::BioCodec");
static_assert(AsyncByteStream<BioTransportAdapter<OpenSslBioCodec, TcpStream>>,
              "BioTransportAdapter<OpenSslBioCodec, TcpStream> must satisfy AsyncByteStream");

// Generates an ephemeral self-signed X.509 certificate + RSA-2048 key in memory (no disk I/O).
[[nodiscard]] bool make_ephemeral_self_signed_cert(EVP_PKEY** out_key, X509** out_cert) noexcept {
    *out_key = nullptr;
    *out_cert = nullptr;

    EVP_PKEY_CTX* pctx = EVP_PKEY_CTX_new_id(EVP_PKEY_RSA, nullptr);
    if (pctx == nullptr) {
        return false;
    }
    EVP_PKEY* pkey = nullptr;
    bool ok = (EVP_PKEY_keygen_init(pctx) == 1) &&
              (EVP_PKEY_CTX_set_rsa_keygen_bits(pctx, 2048) > 0) &&
              (EVP_PKEY_keygen(pctx, &pkey) == 1);
    EVP_PKEY_CTX_free(pctx);
    if (!ok || pkey == nullptr) {
        EVP_PKEY_free(pkey);
        return false;
    }

    X509* cert = X509_new();
    if (cert == nullptr) {
        EVP_PKEY_free(pkey);
        return false;
    }
    ok = (X509_set_version(cert, 2L) == 1) &&
         (ASN1_INTEGER_set(X509_get_serialNumber(cert), 1L) == 1) &&
         (X509_gmtime_adj(X509_getm_notBefore(cert), 0L) != nullptr) &&
         (X509_gmtime_adj(X509_getm_notAfter(cert), 3600L) != nullptr) &&
         (X509_set_pubkey(cert, pkey) == 1);
    if (ok) {
        X509_NAME* name = X509_NAME_new();
        ok = (name != nullptr) &&
             (X509_NAME_add_entry_by_txt(
                  name, "CN", MBSTRING_ASC,
                  reinterpret_cast<const unsigned char*>("localhost"), -1, -1, 0) == 1) &&
             (X509_set_subject_name(cert, name) == 1) &&
             (X509_set_issuer_name(cert, name) == 1) &&
             (X509_sign(cert, pkey, EVP_sha256()) > 0);
        X509_NAME_free(name);
    }
    if (!ok) {
        X509_free(cert);
        EVP_PKEY_free(pkey);
        return false;
    }
    *out_key = pkey;
    *out_cert = cert;
    return true;
}

using HttpsStream = BioTransportAdapter<OpenSslBioCodec, TcpStream>;
using HeaderPool = FixedSlabPool<4096u, 8u>;

cxx::coro::StatusTask run_https_server(
    TcpListener& listener,
    NetLoop& loop,
    cxx::Engine& eng,
    cxx::GateRef gate,
    HeaderPool& hdr_pool,
    SSL_CTX* srv_ctx) noexcept {
    auto acc = co_await listener.async_accept();
    if (!acc) {
        co_return acc.error();
    }
    TcpStream tcp = std::move(*acc);
    OpenSslBioCodec codec{};
    const cxx::Status cst = codec.init(srv_ctx, /*is_server=*/true);
    if (!cst) {
        (void)tcp.close();
        co_return cst.error();
    }
    HttpsStream tls_stream(tcp, codec);
    auto hs = co_await tls_stream.async_handshake();
    if (!hs) {
        (void)tcp.close();
        co_return hs.error();
    }

    MetricsHealthRouter router{};
    HttpServerConfig hcfg{};
    hcfg.max_concurrent_conns = 4u;
    hcfg.max_header_bytes = 4096u;
    hcfg.max_response_bytes = 4096u;
    hcfg.enable_keep_alive = false;
    BasicHttpEndpointServer<HttpsStream> server(hcfg, &MetricsHealthRouter::handle, &router);

    std::byte resp_buf[4096]{};
    co_return co_await server.serve_connection(
        std::move(tls_stream), loop, gate, hdr_pool, eng,
        cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)));
}

cxx::coro::StatusTask run_https_client(
    NetLoop& loop, Endpoint ep, SSL_CTX* cli_ctx) noexcept {
    auto conn = co_await TcpStream::async_connect(loop, ep);
    if (!conn) {
        co_return conn.error();
    }
    TcpStream tcp = std::move(*conn);
    OpenSslBioCodec codec{};
    const cxx::Status cst = codec.init(cli_ctx, /*is_server=*/false);
    if (!cst) {
        (void)tcp.close();
        co_return cst.error();
    }
    HttpsStream tls_stream(tcp, codec);
    auto hs = co_await tls_stream.async_handshake();
    if (!hs) {
        (void)tcp.close();
        co_return hs.error();
    }

    const char req[] =
        "GET /healthz HTTP/1.1\r\n"
        "Host: localhost\r\n"
        "Connection: close\r\n\r\n";
    auto wr = co_await tls_stream.async_write_all(
        cxx::Span<const std::byte>(
            reinterpret_cast<const std::byte*>(req), std::strlen(req)));
    if (!wr) {
        (void)tcp.close();
        co_return wr.error();
    }

    char resp[1024]{};
    std::size_t got = 0u;
    while (got + 1u < sizeof(resp)) {
        auto rr = co_await tls_stream.async_read(
            cxx::Span<std::byte>(
                reinterpret_cast<std::byte*>(resp + got), sizeof(resp) - 1u - got));
        if (!rr) {
            (void)tcp.close();
            co_return rr.error();
        }
        if (*rr == 0u) {
            break;
        }
        got += *rr;
    }
    resp[got] = '\0';
    (void)tls_stream.shutdown_write();
    (void)co_await tls_stream.async_flush();
    (void)tcp.close();

    if (std::strstr(resp, "HTTP/1.1 200 OK") == nullptr ||
        std::strstr(resp, "\r\n\r\nok\n") == nullptr) {
        std::fprintf(stderr, "Unexpected HTTPS response:\n%s\n", resp);
        co_return cxx::Error::internal;
    }
    co_return cxx::Status::ok();
}

} // namespace

int main() {
    EVP_PKEY* pkey = nullptr;
    X509* cert = nullptr;
    if (!make_ephemeral_self_signed_cert(&pkey, &cert)) {
        std::fprintf(stderr, "Failed to generate ephemeral TLS certificate\n");
        return 1;
    }

    SSL_CTX* srv_ctx = SSL_CTX_new(TLS_server_method());
    SSL_CTX* cli_ctx = SSL_CTX_new(TLS_client_method());
    if (srv_ctx == nullptr || cli_ctx == nullptr) {
        SSL_CTX_free(srv_ctx);
        SSL_CTX_free(cli_ctx);
        X509_free(cert);
        EVP_PKEY_free(pkey);
        std::fprintf(stderr, "SSL_CTX_new failed\n");
        return 1;
    }
    if (SSL_CTX_use_certificate(srv_ctx, cert) != 1 ||
        SSL_CTX_use_PrivateKey(srv_ctx, pkey) != 1 ||
        SSL_CTX_check_private_key(srv_ctx) != 1) {
        SSL_CTX_free(srv_ctx);
        SSL_CTX_free(cli_ctx);
        X509_free(cert);
        EVP_PKEY_free(pkey);
        std::fprintf(stderr, "Failed to configure server SSL_CTX\n");
        return 1;
    }
    // Ephemeral self-signed loopback demo: disable peer cert verification on the demo client.
    SSL_CTX_set_verify(cli_ctx, SSL_VERIFY_NONE, nullptr);

    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng_res = cxx::Engine::create(ecfg);
    if (!eng_res) {
        std::fprintf(stderr, "Engine::create failed\n");
        SSL_CTX_free(srv_ctx);
        SSL_CTX_free(cli_ctx);
        X509_free(cert);
        EVP_PKEY_free(pkey);
        return 1;
    }

    cxx::GateConfig gcfg{};
    gcfg.total_bytes = 65536;
    auto gate_res = cxx::ByteGate::create_ex(*eng_res, gcfg);
    if (!gate_res) {
        std::fprintf(stderr, "ByteGate::create_ex failed\n");
        SSL_CTX_free(srv_ctx);
        SSL_CTX_free(cli_ctx);
        X509_free(cert);
        EVP_PKEY_free(pkey);
        return 1;
    }

    NetLoop loop;
    if (!loop.init()) {
        std::fprintf(stderr, "NetLoop::init failed\n");
        SSL_CTX_free(srv_ctx);
        SSL_CTX_free(cli_ctx);
        X509_free(cert);
        EVP_PKEY_free(pkey);
        return 1;
    }

    auto listener_res = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    if (!listener_res) {
        std::fprintf(stderr, "TcpListener::bind failed\n");
        (void)loop.shutdown();
        SSL_CTX_free(srv_ctx);
        SSL_CTX_free(cli_ctx);
        X509_free(cert);
        EVP_PKEY_free(pkey);
        return 1;
    }
    auto ep_res = listener_res->local_endpoint();
    if (!ep_res) {
        std::fprintf(stderr, "local_endpoint failed\n");
        (void)listener_res->close();
        (void)loop.shutdown();
        SSL_CTX_free(srv_ctx);
        SSL_CTX_free(cli_ctx);
        X509_free(cert);
        EVP_PKEY_free(pkey);
        return 1;
    }

    static HeaderPool hdr_pool;
    auto srv_task = run_https_server(*listener_res, loop, *eng_res, gate_res->ref(), hdr_pool, srv_ctx);
    auto cli_task = run_https_client(loop, *ep_res, cli_ctx);

    auto srv_h = cxx::coro::detail::TaskAccess::release_handle(srv_task);
    auto cli_h = cxx::coro::detail::TaskAccess::release_handle(cli_task);
    cxx::coro::detail::SyncWaitSignal srv_sig{};
    cxx::coro::detail::SyncWaitSignal cli_sig{};
    srv_h.promise().bind_sync_wait(&srv_sig);
    cli_h.promise().bind_sync_wait(&cli_sig);
    srv_h.resume();
    cli_h.resume();

    auto is_done = [](const cxx::coro::detail::SyncWaitSignal& sig) noexcept {
        return sig.done.load(std::memory_order_acquire) != 0u &&
               sig.notifier_retired.load(std::memory_order_acquire) != 0u;
    };
    while (!is_done(srv_sig) || !is_done(cli_sig)) {
        if (!loop.poll_once(10)) {
            std::fprintf(stderr, "poll_once failed\n");
            break;
        }
    }

    const cxx::Status srv_st = srv_h.promise().take_result();
    const cxx::Status cli_st = cli_h.promise().take_result();
    srv_h.destroy();
    cli_h.destroy();

    (void)listener_res->close();
    (void)loop.shutdown();
    SSL_CTX_free(srv_ctx);
    SSL_CTX_free(cli_ctx);
    X509_free(cert);
    EVP_PKEY_free(pkey);

    if (!srv_st || !cli_st) {
        std::fprintf(stderr, "HTTPS loopback failed: srv=%d cli=%d\n",
                     srv_st ? 0 : static_cast<int>(srv_st.error()),
                     cli_st ? 0 : static_cast<int>(cli_st.error()));
        return 1;
    }
    std::printf("net_openssl_bio_example HTTPS loopback OK\n");
    return 0;
}
