#ifndef SLUICE_IPC_SHM_REGION_HPP
#define SLUICE_IPC_SHM_REGION_HPP

#include <sluice/ipc/config.hpp>

#include <sluice/cxx/error.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/span.hpp>

#include <cstddef>
#include <cstdint>
#include <utility>

namespace sluice {
namespace ipc {

enum class ShmMode : uint8_t {
    create_exclusive = 0u, ///< O_CREAT | O_EXCL (returns Error::busy if already exists)
    create_or_open   = 1u, ///< O_CREAT
    open_existing    = 2u, ///< Open existing region only
};

/**
 * Cross-process shared memory region RAII wrapper.
 * Supports Linux memfd_create (anonymous), POSIX fd adoption, POSIX shm_open,
 * and Win32 CreateFileMappingW/OpenFileMappingW.
 */
class ShmRegion {
public:
    ShmRegion() noexcept = default;
    ShmRegion(const ShmRegion&) = delete;
    ShmRegion& operator=(const ShmRegion&) = delete;

    ShmRegion(ShmRegion&& other) noexcept
        : data_(other.data_),
          size_(other.size_),
          native_handle_(other.native_handle_),
          fd_(other.fd_),
          owns_fd_(other.owns_fd_) {
        other.data_ = nullptr;
        other.size_ = 0u;
        other.native_handle_ = nullptr;
        other.fd_ = -1;
        other.owns_fd_ = false;
    }

    ShmRegion& operator=(ShmRegion&& other) noexcept {
        if (this != &other) {
            close();
            data_ = other.data_;
            size_ = other.size_;
            native_handle_ = other.native_handle_;
            fd_ = other.fd_;
            owns_fd_ = other.owns_fd_;
            other.data_ = nullptr;
            other.size_ = 0u;
            other.native_handle_ = nullptr;
            other.fd_ = -1;
            other.owns_fd_ = false;
        }
        return *this;
    }

    ~ShmRegion() noexcept {
        close();
    }

    /// Create an anonymous shared memory region (Linux memfd_create MFD_CLOEXEC;
    /// suitable for fork() inheritance or Unix SCM_RIGHTS fd passing).
    [[nodiscard]] SLUICE_IPC_API static cxx::Expected<ShmRegion, cxx::Error>
    create_anonymous(std::size_t bytes, const char* debug_name = "sluice_ipc") noexcept;

    /// Map an existing POSIX file descriptor (e.g., inherited across fork() or
    /// received via SCM_RIGHTS). On error, caller retains fd ownership.
    [[nodiscard]] SLUICE_IPC_API static cxx::Expected<ShmRegion, cxx::Error>
    from_fd(int fd, std::size_t bytes, bool take_ownership = false) noexcept;

    /// Create or open a named shared memory region (POSIX shm_open / Win32 CreateFileMappingW).
    /// On POSIX, name must begin with '/', contain no other '/', and be <= 250 bytes.
    [[nodiscard]] SLUICE_IPC_API static cxx::Expected<ShmRegion, cxx::Error>
    open_named(const char* name, std::size_t bytes, ShmMode mode) noexcept;

    /// Unlink a named shared memory region (POSIX shm_unlink; no-op returning ok on Win32).
    [[nodiscard]] SLUICE_IPC_API static cxx::Status unlink_named(const char* name) noexcept;

    [[nodiscard]] std::byte* data() noexcept { return data_; }
    [[nodiscard]] const std::byte* data() const noexcept { return data_; }
    [[nodiscard]] std::size_t size() const noexcept { return size_; }
    [[nodiscard]] cxx::Span<std::byte> bytes() noexcept {
        return cxx::Span<std::byte>(data_, size_);
    }
    [[nodiscard]] cxx::Span<const std::byte> bytes() const noexcept {
        return cxx::Span<const std::byte>(data_, size_);
    }
    [[nodiscard]] int native_fd() const noexcept { return fd_; }
    [[nodiscard]] bool valid() const noexcept { return data_ != nullptr && size_ > 0u; }
    [[nodiscard]] explicit operator bool() const noexcept { return valid(); }

    SLUICE_IPC_API void close() noexcept;

private:
    ShmRegion(std::byte* data, std::size_t size, void* native_handle, int fd, bool owns_fd) noexcept
        : data_(data), size_(size), native_handle_(native_handle), fd_(fd), owns_fd_(owns_fd) {}

    std::byte* data_ = nullptr;
    std::size_t size_ = 0u;
    void* native_handle_ = nullptr; // Win32 HANDLE; nullptr on POSIX
    int fd_ = -1;
    bool owns_fd_ = false;
};

} // namespace ipc
} // namespace sluice

#endif // SLUICE_IPC_SHM_REGION_HPP
