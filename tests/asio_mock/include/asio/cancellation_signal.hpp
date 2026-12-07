#ifndef ASIO_CANCELLATION_SIGNAL_HPP
#define ASIO_CANCELLATION_SIGNAL_HPP

#include <asio/version.hpp>
#include <cstdint>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

namespace asio {

enum class cancellation_type : unsigned int {
    none = 0u,
    terminal = 1u,
    partial = 2u,
    total = 4u,
    all = 0xFFFFFFFFu,
};

using cancellation_type_t = cancellation_type;

constexpr cancellation_type operator&(cancellation_type a, cancellation_type b) noexcept {
    return static_cast<cancellation_type>(static_cast<unsigned int>(a) & static_cast<unsigned int>(b));
}
constexpr cancellation_type operator|(cancellation_type a, cancellation_type b) noexcept {
    return static_cast<cancellation_type>(static_cast<unsigned int>(a) | static_cast<unsigned int>(b));
}
constexpr bool operator!(cancellation_type a) noexcept {
    return static_cast<unsigned int>(a) == 0u;
}

namespace detail {

class cancellation_handler_base {
public:
    virtual ~cancellation_handler_base() = default;
    virtual void call(cancellation_type_t type) = 0;
    virtual void destroy_self() noexcept = 0;
};

template <typename Handler>
class cancellation_handler final : public cancellation_handler_base {
public:
    template <typename... Args>
    explicit cancellation_handler(Args&&... args) : handler_(std::forward<Args>(args)...) {}

    void call(cancellation_type_t type) override {
        handler_(type);
    }

    void destroy_self() noexcept override {
        this->~cancellation_handler();
    }

    Handler& get() noexcept { return handler_; }

private:
    Handler handler_;
};

} // namespace detail

class cancellation_slot {
public:
    constexpr cancellation_slot() noexcept = default;

    bool is_connected() const noexcept { return handler_ != nullptr; }
    bool has_handler() const noexcept { return handler_ != nullptr && *handler_ != nullptr; }

    template <typename CancellationHandler>
    CancellationHandler& assign(CancellationHandler&& handler) {
        using H = std::decay_t<CancellationHandler>;
        return emplace<H>(std::forward<CancellationHandler>(handler));
    }

    template <typename CancellationHandler, typename... Args>
    CancellationHandler& emplace(Args&&... args) {
        using Box = detail::cancellation_handler<CancellationHandler>;
        clear();
        void* raw = allocate_slot(sizeof(Box), alignof(Box));
        try {
            Box* obj = ::new (raw) Box(std::forward<Args>(args)...);
            *handler_ = obj;
            return obj->get();
        } catch (...) {
            throw;
        }
    }

    void clear() noexcept {
        if (handler_ != nullptr && *handler_ != nullptr) {
            detail::cancellation_handler_base* h = *handler_;
            *handler_ = nullptr;
            h->destroy_self();
        }
    }

    friend bool operator==(const cancellation_slot& a, const cancellation_slot& b) noexcept {
        return a.handler_ == b.handler_;
    }
    friend bool operator!=(const cancellation_slot& a, const cancellation_slot& b) noexcept {
        return a.handler_ != b.handler_;
    }

private:
    friend class cancellation_signal;

    struct SlotStorage {
        detail::cancellation_handler_base* handler = nullptr;
        void* buf = nullptr;
        std::size_t buf_cap = 0u;
        std::size_t buf_align = 0u;

        ~SlotStorage() noexcept {
            if (handler != nullptr) {
                handler->destroy_self();
                handler = nullptr;
            }
            if (buf != nullptr) {
                ::operator delete(buf, std::align_val_t{buf_align});
                buf = nullptr;
            }
        }
    };

    explicit cancellation_slot(SlotStorage* st) noexcept
        : handler_(st ? &st->handler : nullptr), storage_(st) {}

    void* allocate_slot(std::size_t sz, std::size_t al) {
        if (storage_->buf != nullptr && storage_->buf_cap >= sz && storage_->buf_align >= al) {
            return storage_->buf;
        }
        void* next = ::operator new(sz, std::align_val_t{al});
        if (storage_->buf != nullptr) {
            ::operator delete(storage_->buf, std::align_val_t{storage_->buf_align});
        }
        storage_->buf = next;
        storage_->buf_cap = sz;
        storage_->buf_align = al;
        return next;
    }

    detail::cancellation_handler_base** handler_ = nullptr;
    SlotStorage* storage_ = nullptr;
};

class cancellation_signal {
public:
    cancellation_signal() = default;
    cancellation_signal(const cancellation_signal&) = delete;
    cancellation_signal& operator=(const cancellation_signal&) = delete;

    void emit(cancellation_type_t type) {
        if (storage_.handler != nullptr) {
            storage_.handler->call(type);
        }
    }

    cancellation_slot slot() noexcept {
        return cancellation_slot(&storage_);
    }

private:
    cancellation_slot::SlotStorage storage_{};
};

} // namespace asio

#endif // ASIO_CANCELLATION_SIGNAL_HPP
