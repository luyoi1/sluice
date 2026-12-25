#ifndef SLUICE_MICRO_POOL_HPP
#define SLUICE_MICRO_POOL_HPP

#include <sluice/cxx/error.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/span.hpp>
#include <sluice/micro/config.hpp>
#include <sluice/micro/task.hpp>

#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace sluice {
namespace micro {

namespace detail {
struct MicroPoolImpl;
} // namespace detail

struct MicroPoolStats {
    uint32_t worker_count = 0u;
    uint32_t deque_capacity = 0u;
    uint32_t inbox_capacity = 0u;
    uint32_t parked_workers = 0u;
    uint32_t active_searchers = 0u;
    bool closing = false;
    uint64_t tasks_executed = 0u;
    uint64_t steals_succeeded = 0u;
    uint64_t lifo_hits = 0u;
    uint64_t parks = 0u;
    uint64_t wakeups = 0u;
    uint64_t tasks_pushed = 0u;
    uint64_t batch_posts = 0u;
    uint64_t post_overloaded = 0u;
    uint64_t external_help_executed = 0u;
};

class SLUICE_MICRO_API MicroPoolRef {
public:
    constexpr MicroPoolRef() noexcept = default;
    constexpr MicroPoolRef(std::nullptr_t) noexcept {}

    [[nodiscard]] constexpr bool valid() const noexcept { return impl_ != nullptr; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return impl_ != nullptr; }
    [[nodiscard]] constexpr bool operator==(const MicroPoolRef& other) const noexcept {
        return impl_ == other.impl_;
    }
    [[nodiscard]] constexpr bool operator!=(const MicroPoolRef& other) const noexcept {
        return impl_ != other.impl_;
    }

    [[nodiscard]] cxx::Status try_post(MicroTask task) const noexcept;
    [[nodiscard]] cxx::Expected<std::size_t, cxx::Error> try_post_batch(
        cxx::Span<const MicroTask> tasks) const noexcept;
    [[nodiscard]] cxx::Status post_node(MicroTaskNode& node) const noexcept;
    [[nodiscard]] cxx::Status post_batch_nodes(
        MicroTaskNode* first, MicroTaskNode* last, std::size_t count) const noexcept;
    [[nodiscard]] cxx::Status post_local(MicroTask task) const noexcept;
    [[nodiscard]] cxx::Status wait_helping(MicroLatch& latch) const noexcept;
    [[nodiscard]] cxx::Expected<MicroPoolStats, cxx::Error> stats() const noexcept;

    [[nodiscard]] bool is_current_worker() const noexcept;
    [[nodiscard]] uint32_t current_worker_index() const noexcept;

private:
    friend class MicroPool;
    constexpr explicit MicroPoolRef(detail::MicroPoolImpl* p) noexcept : impl_(p) {}
    detail::MicroPoolImpl* impl_ = nullptr;
};

static_assert(sizeof(MicroPoolRef) == sizeof(void*), "MicroPoolRef must be pointer-sized");
static_assert(std::is_trivially_copyable_v<MicroPoolRef>, "MicroPoolRef must be trivially copyable");

class SLUICE_MICRO_API MicroPool {
public:
    MicroPool() noexcept = default;
    MicroPool(const MicroPool&) = delete;
    MicroPool& operator=(const MicroPool&) = delete;
    MicroPool(MicroPool&& other) noexcept;
    MicroPool& operator=(MicroPool&& other) noexcept;
    ~MicroPool() noexcept;

    [[nodiscard]] static cxx::Expected<MicroPool, cxx::Error> create(
        const MicroPoolConfig& cfg = {}) noexcept;

    [[nodiscard]] bool valid() const noexcept { return impl_ != nullptr; }
    [[nodiscard]] explicit operator bool() const noexcept { return impl_ != nullptr; }
    [[nodiscard]] MicroPoolRef ref() const noexcept { return MicroPoolRef(impl_); }
    [[nodiscard]] operator MicroPoolRef() const noexcept { return ref(); }

    [[nodiscard]] cxx::Status try_post(MicroTask task) noexcept;
    [[nodiscard]] cxx::Expected<std::size_t, cxx::Error> try_post_batch(
        cxx::Span<const MicroTask> tasks) noexcept;
    [[nodiscard]] cxx::Status post_node(MicroTaskNode& node) noexcept;
    [[nodiscard]] cxx::Status post_batch_nodes(
        MicroTaskNode* first, MicroTaskNode* last, std::size_t count) noexcept;
    [[nodiscard]] cxx::Status post_local(MicroTask task) noexcept;
    [[nodiscard]] cxx::Status wait_helping(MicroLatch& latch) noexcept;

    [[nodiscard]] cxx::Status drain() noexcept;
    [[nodiscard]] cxx::Status request_close() noexcept;
    [[nodiscard]] cxx::Status close() noexcept;

    [[nodiscard]] cxx::Expected<MicroPoolStats, cxx::Error> stats() const noexcept;
    [[nodiscard]] bool is_current_worker() const noexcept;
    [[nodiscard]] uint32_t current_worker_index() const noexcept;

private:
    explicit MicroPool(detail::MicroPoolImpl* p) noexcept : impl_(p) {}
    detail::MicroPoolImpl* impl_ = nullptr;
};

static_assert(sizeof(MicroPool) == sizeof(void*), "MicroPool must be pointer-sized");

} // namespace micro
} // namespace sluice

#endif // SLUICE_MICRO_POOL_HPP
