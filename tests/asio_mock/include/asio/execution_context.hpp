#ifndef ASIO_EXECUTION_CONTEXT_HPP
#define ASIO_EXECUTION_CONTEXT_HPP

#include <asio/version.hpp>
#include <cstddef>

namespace asio {

class execution_context {
public:
    class id {
    public:
        id() noexcept = default;
        id(const id&) = delete;
        id& operator=(const id&) = delete;
    };

    class service {
    public:
        explicit service(execution_context& owner) noexcept : owner_(owner) {}
        virtual ~service() = default;
        execution_context& context() noexcept { return owner_; }
    private:
        virtual void shutdown() noexcept {}
        execution_context& owner_;
    };

    execution_context() = default;
    execution_context(const execution_context&) = delete;
    execution_context& operator=(const execution_context&) = delete;
    virtual ~execution_context() = default;

    void shutdown() noexcept {}
    void destroy() noexcept {}
};

} // namespace asio

#endif // ASIO_EXECUTION_CONTEXT_HPP
