#include <sluice/ipc/ring_net_bridge.hpp>

#include <cstddef>
#include <cstdint>
#include <cstring>

#if defined(_WIN32)
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  ifndef NOMINMAX
#    define NOMINMAX
#  endif
#  include <windows.h>
#else
#  include <cerrno>
#  include <fcntl.h>
#  include <poll.h>
#  include <unistd.h>
#endif

namespace sluice {
namespace ipc {
namespace {

#if defined(_WIN32)
[[nodiscard]] bool build_win_event_name(const char* name, wchar_t* out, std::size_t cap) noexcept {
    if (name == nullptr || name[0] == '\0') {
        return false;
    }
    const char* trimmed = (name[0] == '/') ? (name + 1) : name;
    const std::size_t len = std::strlen(trimmed);
    static constexpr wchar_t kPrefix[] = L"Local\\";
    constexpr std::size_t kPrefixLen = 6u;
    if (len == 0u || len > 240u || kPrefixLen + len + 1u > cap) {
        return false;
    }
    for (std::size_t i = 0u; i < kPrefixLen; ++i) {
        out[i] = kPrefix[i];
    }
    for (std::size_t i = 0u; i < len; ++i) {
        const unsigned char c = static_cast<unsigned char>(trimmed[i]);
        if (c < 0x20u || c >= 0x80u || c == '\\' || c == '/' ||
            (c == '.' && i + 1u < len && trimmed[i + 1u] == '.')) {
            return false;
        }
        out[kPrefixLen + i] = static_cast<wchar_t>(c);
    }
    out[kPrefixLen + len] = L'\0';
    return true;
}
#else
[[nodiscard]] bool set_nonblock_cloexec(int fd) noexcept {
    const int fd_flags = ::fcntl(fd, F_GETFD);
    if (fd_flags < 0 || ::fcntl(fd, F_SETFD, fd_flags | FD_CLOEXEC) < 0) {
        return false;
    }
    const int fl = ::fcntl(fd, F_GETFL);
    if (fl < 0 || ::fcntl(fd, F_SETFL, fl | O_NONBLOCK) < 0) {
        return false;
    }
    return true;
}
#endif

} // namespace

cxx::Expected<NativeWakeEvent, cxx::Error>
NativeWakeEvent::open_named_win32(const char* name) noexcept {
#if defined(_WIN32)
    wchar_t wname[260]{};
    if (!build_win_event_name(name, wname, sizeof(wname) / sizeof(wname[0]))) {
        return cxx::Error::invalid_arg;
    }
    HANDLE ev = ::CreateEventW(nullptr, FALSE, FALSE, wname);
    if (ev == nullptr) {
        return cxx::Error::internal;
    }
    return NativeWakeEvent(ev, -1, -1);
#else
    (void)name;
    return cxx::Error::invalid_arg;
#endif
}

cxx::Status NativeWakeEvent::open_ring_pair_win32(const char* shm_name,
                                                  NativeWakeEvent& out_prod,
                                                  NativeWakeEvent& out_cons) noexcept {
#if defined(_WIN32)
    if (shm_name == nullptr || shm_name[0] == '\0') {
        return cxx::Error::invalid_arg;
    }
    const char* trimmed = (shm_name[0] == '/') ? (shm_name + 1) : shm_name;
    const std::size_t len = std::strlen(trimmed);
    if (len == 0u || len > 230u) {
        return cxx::Error::invalid_arg;
    }
    for (std::size_t i = 0u; i < len; ++i) {
        const unsigned char c = static_cast<unsigned char>(trimmed[i]);
        if (c < 0x20u || c >= 0x80u || c == '\\' || c == '/' ||
            (c == '.' && i + 1u < len && trimmed[i + 1u] == '.')) {
            return cxx::Error::invalid_arg;
        }
    }

    char prod_name[240]{};
    char cons_name[240]{};
    std::memcpy(prod_name, trimmed, len);
    std::memcpy(prod_name + len, ".prod", 6u); // includes NUL
    std::memcpy(cons_name, trimmed, len);
    std::memcpy(cons_name + len, ".cons", 6u); // includes NUL

    auto prod_exp = open_named_win32(prod_name);
    if (!prod_exp.has_value()) {
        return prod_exp.error();
    }
    auto cons_exp = open_named_win32(cons_name);
    if (!cons_exp.has_value()) {
        return cons_exp.error();
    }
    out_prod = std::move(*prod_exp);
    out_cons = std::move(*cons_exp);
    return cxx::Status::ok();
#else
    (void)shm_name;
    (void)out_prod;
    (void)out_cons;
    return cxx::Error::invalid_arg;
#endif
}

cxx::Expected<NativeWakeEvent, cxx::Error>
NativeWakeEvent::create_posix_pipe() noexcept {
#if defined(_WIN32)
    return cxx::Error::invalid_arg;
#else
    int fds[2] = {-1, -1};
    if (::pipe(fds) != 0) {
        return cxx::Error::internal;
    }
    if (!set_nonblock_cloexec(fds[0]) || !set_nonblock_cloexec(fds[1])) {
        (void)::close(fds[0]);
        (void)::close(fds[1]);
        return cxx::Error::internal;
    }
    return NativeWakeEvent(nullptr, fds[0], fds[1]);
#endif
}

void NativeWakeEvent::signal() const noexcept {
#if defined(_WIN32)
    if (handle_ != nullptr) {
        (void)::SetEvent(static_cast<HANDLE>(handle_));
    }
#else
    if (fd_write_ >= 0) {
        const uint8_t b = 1u;
        ssize_t rc = 0;
        do {
            rc = ::write(fd_write_, &b, sizeof(b));
        } while (rc < 0 && errno == EINTR);
        (void)rc;
    }
#endif
}

cxx::Status NativeWakeEvent::wait(uint64_t timeout_ns) const noexcept {
#if defined(_WIN32)
    if (handle_ == nullptr) {
        return cxx::Error::invalid_arg;
    }
    const DWORD ms = (timeout_ns == 0u)
                         ? 0u
                         : static_cast<DWORD>(
                               (timeout_ns >= 0xFFFFFFFEULL * 1000000ULL)
                                   ? 0xFFFFFFFEu
                                   : ((timeout_ns + 999999ULL) / 1000000ULL));
    const DWORD rc = ::WaitForSingleObject(static_cast<HANDLE>(handle_), ms);
    if (rc == WAIT_OBJECT_0) {
        return cxx::Status::ok();
    }
    if (rc == WAIT_TIMEOUT) {
        return cxx::Error::timeout;
    }
    return cxx::Error::internal;
#else
    if (fd_read_ < 0) {
        return cxx::Error::invalid_arg;
    }
    struct pollfd pfd{};
    pfd.fd = fd_read_;
    pfd.events = POLLIN;
    constexpr uint64_t kMaxPollMs = static_cast<uint64_t>(INT32_MAX);
    int ms = 0;
    if (timeout_ns > 0u) {
        const uint64_t whole_ms = timeout_ns / 1000000ULL;
        const uint64_t rem_ns = timeout_ns % 1000000ULL;
        const uint64_t ceil_ms = whole_ms + (rem_ns > 0u ? 1u : 0u);
        ms = (ceil_ms >= kMaxPollMs) ? INT32_MAX : static_cast<int>(ceil_ms);
    }
    int rc = 0;
    do {
        rc = ::poll(&pfd, 1, ms);
    } while (rc < 0 && errno == EINTR);
    if (rc > 0) {
        uint8_t scratch[64]{};
        for (;;) {
            const ssize_t dr = ::read(fd_read_, scratch, sizeof(scratch));
            if (dr > 0 || (dr < 0 && errno == EINTR)) {
                continue;
            }
            break;
        }
        return cxx::Status::ok();
    }
    return (rc == 0) ? cxx::Error::timeout : cxx::Error::internal;
#endif
}

void NativeWakeEvent::close() noexcept {
#if defined(_WIN32)
    if (handle_ != nullptr) {
        (void)::CloseHandle(static_cast<HANDLE>(handle_));
        handle_ = nullptr;
    }
#else
    if (fd_read_ >= 0) {
        (void)::close(fd_read_);
    }
    if (fd_write_ >= 0 && fd_write_ != fd_read_) {
        (void)::close(fd_write_);
    }
    fd_read_ = -1;
    fd_write_ = -1;
#endif
}

} // namespace ipc
} // namespace sluice
