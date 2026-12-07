#ifndef ASIO_SYSTEM_ERROR_HPP
#define ASIO_SYSTEM_ERROR_HPP

#include <asio/version.hpp>
#include <system_error>

namespace asio {

using error_code = std::error_code;
using error_category = std::error_category;
using error_condition = std::error_condition;
using system_error = std::system_error;

namespace error {
enum basic_errors {
    operation_aborted = static_cast<int>(std::errc::operation_canceled),
};

inline std::error_code make_error_code(basic_errors e) noexcept {
    return std::make_error_code(static_cast<std::errc>(e));
}
} // namespace error

} // namespace asio

#endif // ASIO_SYSTEM_ERROR_HPP
