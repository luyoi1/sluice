#include <sluice/ipc/shm_region.hpp>

#include <atomic>
#include <cerrno>
#include <cstring>
#include <limits>

#if defined(_WIN32)
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  ifndef NOMINMAX
#    define NOMINMAX
#  endif
#  include <windows.h>
#else
#  include <fcntl.h>
#  include <sys/mman.h>
#  include <sys/stat.h>
#  include <unistd.h>
#  if defined(__linux__)
#    include <sys/syscall.h>
#    ifndef MFD_CLOEXEC
#      define MFD_CLOEXEC 0x0001U
#    endif
#  endif
#endif

namespace sluice {
namespace ipc {
namespace {

constexpr std::size_t kMaxShmNameLen = 250u;

[[nodiscard]] std::size_t query_page_size() noexcept {
#if defined(_WIN32)
    SYSTEM_INFO si{};
    ::GetSystemInfo(&si);
    return (si.dwPageSize > 0u) ? static_cast<std::size_t>(si.dwPageSize) : 4096u;
#else
    const long ps = ::sysconf(_SC_PAGESIZE);
    return (ps > 0) ? static_cast<std::size_t>(ps) : 4096u;
#endif
}

[[nodiscard]] bool align_up_page(std::size_t bytes, std::size_t& out) noexcept {
    if (bytes == 0u) {
        return false;
    }
    const std::size_t ps = query_page_size();
    if (ps == 0u || (ps & (ps - 1u)) != 0u) {
        return false;
    }
    const std::size_t mask = ps - 1u;
    if (bytes > std::numeric_limits<std::size_t>::max() - mask) {
        return false;
    }
    const std::size_t aligned = (bytes + mask) & ~mask;
#if !defined(_WIN32)
    if (aligned > static_cast<std::size_t>(std::numeric_limits<off_t>::max())) {
        return false;
    }
#endif
    out = aligned;
    return true;
}

#if !defined(_WIN32)

[[nodiscard]] cxx::Error map_errno(int err) noexcept {
    switch (err) {
        case EINVAL:
        case ENAMETOOLONG:
        case EBADF:
        case ENOENT:
            return cxx::Error::invalid_arg;
        case ENOMEM:
        case ENOSPC:
        case EMFILE:
        case ENFILE:
            return cxx::Error::no_mem;
        case EEXIST:
        case EAGAIN:
            return cxx::Error::busy;
        default:
            return cxx::Error::internal;
    }
}

[[nodiscard]] bool validate_posix_shm_name(const char* name) noexcept {
    if (name == nullptr || name[0] != '/') {
        return false;
    }
    const std::size_t len = std::strlen(name);
    if (len < 2u || len > kMaxShmNameLen) {
        return false;
    }
    if (std::strcmp(name, "/.") == 0 || std::strcmp(name, "/..") == 0) {
        return false;
    }
    for (std::size_t i = 1u; i < len; ++i) {
        if (name[i] == '/') {
            return false;
        }
    }
    return true;
}

[[nodiscard]] int ftruncate_retry(int fd, off_t size) noexcept {
    int rc = 0;
    do {
        rc = ::ftruncate(fd, size);
    } while (rc == -1 && errno == EINTR);
    return rc;
}

#else // _WIN32

[[nodiscard]] bool validate_win_shm_name(const char* name) noexcept {
    if (name == nullptr || name[0] == '\0') {
        return false;
    }
    const char* trimmed = (name[0] == '/') ? (name + 1) : name;
    if (trimmed[0] == '\0') {
        return false;
    }
    const std::size_t len = std::strlen(trimmed);
    if (len == 0u || len > kMaxShmNameLen) {
        return false;
    }
    for (std::size_t i = 0u; i < len; ++i) {
        const unsigned char ch = static_cast<unsigned char>(trimmed[i]);
        if (ch >= 0x80u || ch == '\\' || ch == '/' ||
            (ch == '.' && i + 1u < len && trimmed[i + 1u] == '.')) {
            return false;
        }
    }
    return true;
}

[[nodiscard]] bool to_win_wide_name(const char* name, wchar_t* out, std::size_t out_cap) noexcept {
    if (!validate_win_shm_name(name)) {
        return false;
    }
    const char* trimmed = (name[0] == '/') ? (name + 1) : name;
    if (trimmed[0] == '\0') {
        return false;
    }
    static constexpr wchar_t kPrefix[] = L"Local\\";
    constexpr std::size_t kPrefixLen = 6u;
    const std::size_t src_len = std::strlen(trimmed);
    if (kPrefixLen + src_len + 1u > out_cap) {
        return false;
    }
    for (std::size_t i = 0u; i < kPrefixLen; ++i) {
        out[i] = kPrefix[i];
    }
    for (std::size_t i = 0u; i < src_len; ++i) {
        const unsigned char ch = static_cast<unsigned char>(trimmed[i]);
        if (ch >= 0x80u || ch == '/') {
            return false;
        }
        out[kPrefixLen + i] = static_cast<wchar_t>(ch);
    }
    out[kPrefixLen + src_len] = L'\0';
    return true;
}

#endif

} // namespace

cxx::Expected<ShmRegion, cxx::Error>
ShmRegion::create_anonymous(std::size_t bytes, const char* debug_name) noexcept {
    std::size_t mapped_size = 0u;
    if (!align_up_page(bytes, mapped_size)) {
        return cxx::Error::invalid_arg;
    }

#if defined(_WIN32)
    (void)debug_name;
    const uint64_t sz64 = static_cast<uint64_t>(mapped_size);
    const DWORD hi = static_cast<DWORD>(sz64 >> 32u);
    const DWORD lo = static_cast<DWORD>(sz64 & 0xFFFFFFFFULL);
    HANDLE h = ::CreateFileMappingW(INVALID_HANDLE_VALUE, nullptr, PAGE_READWRITE, hi, lo, nullptr);
    if (h == nullptr) {
        const DWORD err = ::GetLastError();
        return (err == ERROR_NOT_ENOUGH_MEMORY || err == ERROR_OUTOFMEMORY)
                   ? cxx::Error::no_mem
                   : cxx::Error::internal;
    }
    void* view = ::MapViewOfFile(h, FILE_MAP_ALL_ACCESS, 0u, 0u, mapped_size);
    if (view == nullptr) {
        ::CloseHandle(h);
        return cxx::Error::no_mem;
    }
    return ShmRegion(static_cast<std::byte*>(view), mapped_size, h, -1, false);
#else
    int fd = -1;
#  if defined(__linux__) && defined(SYS_memfd_create)
    const char* name = (debug_name != nullptr && debug_name[0] != '\0') ? debug_name : "sluice_ipc";
    fd = static_cast<int>(::syscall(SYS_memfd_create, name, static_cast<unsigned int>(MFD_CLOEXEC)));
#  else
    (void)debug_name;
#  endif
    if (fd < 0) {
        // Fallback for macOS/BSD or kernels without memfd_create: unique shm_open + unlink.
        static std::atomic<uint64_t> g_anon_seq{0u};
        const uint64_t seq = g_anon_seq.fetch_add(1u, std::memory_order_relaxed);
        const long pid = static_cast<long>(::getpid());
        char tmp_name[96]{};
        // Format /slc_a_<pid>_<seq> without stdio overhead
        char* p = tmp_name;
        const char prefix[] = "/slc_a_";
        std::memcpy(p, prefix, sizeof(prefix) - 1u);
        p += sizeof(prefix) - 1u;
        auto append_u64 = [&p](uint64_t v) noexcept {
            char rev[24];
            std::size_t n = 0u;
            do {
                rev[n++] = static_cast<char>('0' + (v % 10u));
                v /= 10u;
            } while (v != 0u);
            while (n > 0u) {
                *p++ = rev[--n];
            }
        };
        append_u64(static_cast<uint64_t>(pid >= 0 ? pid : 0));
        *p++ = '_';
        append_u64(seq);
        *p = '\0';

        fd = ::shm_open(tmp_name, O_RDWR | O_CREAT | O_EXCL, static_cast<mode_t>(0600));
        if (fd < 0) {
            return map_errno(errno);
        }
        (void)::shm_unlink(tmp_name);
        (void)::fcntl(fd, F_SETFD, FD_CLOEXEC);
    }

    if (ftruncate_retry(fd, static_cast<off_t>(mapped_size)) != 0) {
        const int err = errno;
        ::close(fd);
        return map_errno(err);
    }

    void* ptr = ::mmap(nullptr, mapped_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        const int err = errno;
        ::close(fd);
        return map_errno(err);
    }
    return ShmRegion(static_cast<std::byte*>(ptr), mapped_size, nullptr, fd, true);
#endif
}

cxx::Expected<ShmRegion, cxx::Error>
ShmRegion::from_fd(int fd, std::size_t bytes, bool take_ownership) noexcept {
#if defined(_WIN32)
    (void)fd;
    (void)bytes;
    (void)take_ownership;
    return cxx::Error::invalid_arg;
#else
    if (fd < 0) {
        return cxx::Error::invalid_arg;
    }
    std::size_t mapped_size = 0u;
    if (!align_up_page(bytes, mapped_size)) {
        return cxx::Error::invalid_arg;
    }
    struct stat st{};
    if (::fstat(fd, &st) != 0) {
        return map_errno(errno);
    }
    if (st.st_size < static_cast<off_t>(mapped_size)) {
        return cxx::Error::invalid_arg;
    }
    void* ptr = ::mmap(nullptr, mapped_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        return map_errno(errno);
    }
    return ShmRegion(static_cast<std::byte*>(ptr), mapped_size, nullptr, fd, take_ownership);
#endif
}

cxx::Expected<ShmRegion, cxx::Error>
ShmRegion::open_named(const char* name, std::size_t bytes, ShmMode mode) noexcept {
    std::size_t mapped_size = 0u;
    if (!align_up_page(bytes, mapped_size)) {
        return cxx::Error::invalid_arg;
    }

#if defined(_WIN32)
    wchar_t wname[300]{};
    if (!to_win_wide_name(name, wname, sizeof(wname) / sizeof(wname[0]))) {
        return cxx::Error::invalid_arg;
    }
    HANDLE h = nullptr;
    if (mode == ShmMode::open_existing) {
        h = ::OpenFileMappingW(FILE_MAP_ALL_ACCESS, FALSE, wname);
        if (h == nullptr) {
            return cxx::Error::invalid_arg;
        }
    } else {
        const uint64_t sz64 = static_cast<uint64_t>(mapped_size);
        const DWORD hi = static_cast<DWORD>(sz64 >> 32u);
        const DWORD lo = static_cast<DWORD>(sz64 & 0xFFFFFFFFULL);
        h = ::CreateFileMappingW(INVALID_HANDLE_VALUE, nullptr, PAGE_READWRITE, hi, lo, wname);
        if (h == nullptr) {
            const DWORD err = ::GetLastError();
            return (err == ERROR_NOT_ENOUGH_MEMORY || err == ERROR_OUTOFMEMORY)
                       ? cxx::Error::no_mem
                       : cxx::Error::internal;
        }
        if (mode == ShmMode::create_exclusive && ::GetLastError() == ERROR_ALREADY_EXISTS) {
            ::CloseHandle(h);
            return cxx::Error::busy;
        }
    }
    void* view = ::MapViewOfFile(h, FILE_MAP_ALL_ACCESS, 0u, 0u, mapped_size);
    if (view == nullptr) {
        ::CloseHandle(h);
        return cxx::Error::no_mem;
    }
    return ShmRegion(static_cast<std::byte*>(view), mapped_size, h, -1, false);
#else
    if (!validate_posix_shm_name(name)) {
        return cxx::Error::invalid_arg;
    }
    int oflag = O_RDWR;
    if (mode == ShmMode::create_exclusive) {
        oflag |= O_CREAT | O_EXCL;
    } else if (mode == ShmMode::create_or_open) {
        oflag |= O_CREAT;
    }

    const int fd = ::shm_open(name, oflag, static_cast<mode_t>(0600));
    if (fd < 0) {
        return map_errno(errno);
    }
    (void)::fcntl(fd, F_SETFD, FD_CLOEXEC);

    if (mode == ShmMode::create_exclusive) {
        if (ftruncate_retry(fd, static_cast<off_t>(mapped_size)) != 0) {
            const int err = errno;
            ::close(fd);
            (void)::shm_unlink(name);
            return map_errno(err);
        }
    } else if (mode == ShmMode::create_or_open) {
        struct stat st{};
        if (::fstat(fd, &st) != 0) {
            const int err = errno;
            ::close(fd);
            return map_errno(err);
        }
        if (st.st_size < static_cast<off_t>(mapped_size)) {
            if (ftruncate_retry(fd, static_cast<off_t>(mapped_size)) != 0) {
                const int err = errno;
                ::close(fd);
                return map_errno(err);
            }
        }
    } else {
        struct stat st{};
        if (::fstat(fd, &st) != 0) {
            const int err = errno;
            ::close(fd);
            return map_errno(err);
        }
        if (st.st_size < static_cast<off_t>(mapped_size)) {
            ::close(fd);
            return cxx::Error::invalid_arg;
        }
    }

    void* ptr = ::mmap(nullptr, mapped_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        const int err = errno;
        ::close(fd);
        if (mode == ShmMode::create_exclusive) {
            (void)::shm_unlink(name);
        }
        return map_errno(err);
    }
    return ShmRegion(static_cast<std::byte*>(ptr), mapped_size, nullptr, fd, true);
#endif
}

cxx::Status ShmRegion::unlink_named(const char* name) noexcept {
#if defined(_WIN32)
    if (!validate_win_shm_name(name)) {
        return cxx::Error::invalid_arg;
    }
    return cxx::Status::ok();
#else
    if (!validate_posix_shm_name(name)) {
        return cxx::Error::invalid_arg;
    }
    if (::shm_unlink(name) != 0 && errno != ENOENT) {
        return map_errno(errno);
    }
    return cxx::Status::ok();
#endif
}

void ShmRegion::close() noexcept {
#if defined(_WIN32)
    if (data_ != nullptr) {
        (void)::UnmapViewOfFile(data_);
        data_ = nullptr;
    }
    if (native_handle_ != nullptr) {
        (void)::CloseHandle(static_cast<HANDLE>(native_handle_));
        native_handle_ = nullptr;
    }
    size_ = 0u;
    fd_ = -1;
    owns_fd_ = false;
#else
    if (data_ != nullptr && size_ > 0u) {
        (void)::munmap(data_, size_);
    }
    data_ = nullptr;
    size_ = 0u;
    if (fd_ >= 0 && owns_fd_) {
        (void)::close(fd_);
    }
    fd_ = -1;
    owns_fd_ = false;
    native_handle_ = nullptr;
#endif
}

} // namespace ipc
} // namespace sluice
