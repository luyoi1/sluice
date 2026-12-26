#ifndef SLUICE_EXECUTION_COMBINATORS_HPP
#define SLUICE_EXECUTION_COMBINATORS_HPP

// Sluice P2300 Zero-Alloc Factories & Combinators:
// then, upon_error, upon_stopped, let_value, let_error, let_stopped, when_all,
// when_any, starts_on, continues_on, as_expected, stopped_as_expected,
// just/just_error/just_stopped, bulk, bulk_chunked, with_timeout, and opt-in as_error_code.

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <tuple>
#include <type_traits>
#include <utility>

#include <sluice/execution/core.hpp>
#include <sluice/execution/senders.hpp>

#if SLUICE_EXEC_STD_INTEROP
#  include <system_error>
#endif

namespace sluice {
namespace execution {

// ============================================================================
// 6. Zero-Alloc Combinators: then, upon_error, upon_stopped, let_value,
//    when_all, starts_on, continues_on
// ============================================================================

namespace detail {

template <typename Fn, typename Tuple>
struct IsInvocableFromTuple : std::false_type {};

template <typename Fn, typename... Args>
struct IsInvocableFromTuple<Fn, std::tuple<Args...>>
    : std::bool_constant<std::is_invocable_v<Fn, Args...>> {};

template <typename Fn, typename Tuple>
struct IsNothrowInvocableFromTuple : std::false_type {};

template <typename Fn, typename... Args>
struct IsNothrowInvocableFromTuple<Fn, std::tuple<Args...>>
    : std::bool_constant<std::is_nothrow_invocable_v<Fn, Args...>> {};

template <typename Fn, typename Tuple>
struct InvokeResultFromTuple;

template <typename Fn, typename... Args>
struct InvokeResultFromTuple<Fn, std::tuple<Args...>> {
    static constexpr bool is_nothrow = std::is_nothrow_invocable_v<Fn, Args...>;
    using type = std::invoke_result_t<Fn, Args...>;
};

template <typename Sig, typename List>
struct SigListContains : std::false_type {};

template <typename Sig, typename... Sigs>
struct SigListContains<Sig, completion_signatures<Sigs...>>
    : std::bool_constant<(std::is_same_v<Sig, Sigs> || ...)> {};

template <typename List, typename Sig, bool Present = SigListContains<Sig, List>::value>
struct SigListAppendUnique;

template <typename... Sigs, typename Sig>
struct SigListAppendUnique<completion_signatures<Sigs...>, Sig, true> {
    using type = completion_signatures<Sigs...>;
};

template <typename... Sigs, typename Sig>
struct SigListAppendUnique<completion_signatures<Sigs...>, Sig, false> {
    using type = completion_signatures<Sigs..., Sig>;
};

template <typename Sig, typename List>
struct SigListPrependUnique;

template <typename Sig, typename... Sigs>
struct SigListPrependUnique<Sig, completion_signatures<Sigs...>> {
    using type = std::conditional_t<
        SigListContains<Sig, completion_signatures<Sigs...>>::value,
        completion_signatures<Sigs...>,
        completion_signatures<Sig, Sigs...>>;
};

template <typename Acc, typename List>
struct SigListMergeUnique;

template <typename Acc>
struct SigListMergeUnique<Acc, completion_signatures<>> {
    using type = Acc;
};

template <typename Acc, typename Head, typename... Tail>
struct SigListMergeUnique<Acc, completion_signatures<Head, Tail...>>
    : SigListMergeUnique<
          typename SigListAppendUnique<Acc, Head>::type,
          completion_signatures<Tail...>> {};

template <typename... Lists>
struct SigListMergeAll;

template <>
struct SigListMergeAll<> {
    using type = completion_signatures<>;
};

template <typename List>
struct SigListMergeAll<List> {
    using type = List;
};

template <typename A, typename B, typename... Rest>
struct SigListMergeAll<A, B, Rest...>
    : SigListMergeAll<typename SigListMergeUnique<A, B>::type, Rest...> {};

template <typename Sig>
struct IsValueSig : std::false_type {};

template <typename... Args>
struct IsValueSig<set_value_t(Args...)> : std::true_type {};

template <typename Sig>
struct IsErrorSig : std::false_type {};

template <typename... Args>
struct IsErrorSig<set_error_t(Args...)> : std::true_type {};

template <typename Sig>
struct IsStoppedSig : std::false_type {};

template <>
struct IsStoppedSig<set_stopped_t()> : std::true_type {};

template <template <typename> class Pred, typename List>
struct SigListHasMatch : std::false_type {};

template <template <typename> class Pred, typename... Sigs>
struct SigListHasMatch<Pred, completion_signatures<Sigs...>>
    : std::bool_constant<(Pred<Sigs>::value || ...)> {};

template <template <typename> class Pred, typename Acc, typename... Sigs>
struct SigListFilterOutImpl {
    using type = Acc;
};

template <template <typename> class Pred, typename... Kept, typename Head, typename... Tail>
struct SigListFilterOutImpl<Pred, completion_signatures<Kept...>, Head, Tail...>
    : SigListFilterOutImpl<
          Pred,
          std::conditional_t<
              Pred<Head>::value,
              completion_signatures<Kept...>,
              completion_signatures<Kept..., Head>>,
          Tail...> {};

template <template <typename> class Pred, typename List>
struct SigListFilterOut;

template <template <typename> class Pred, typename... Sigs>
struct SigListFilterOut<Pred, completion_signatures<Sigs...>>
    : SigListFilterOutImpl<Pred, completion_signatures<>, Sigs...> {};

template <template <typename> class Pred, typename Acc, typename... Sigs>
struct SigListFilterKeepImpl {
    using type = Acc;
};

template <template <typename> class Pred, typename... Kept, typename Head, typename... Tail>
struct SigListFilterKeepImpl<Pred, completion_signatures<Kept...>, Head, Tail...>
    : SigListFilterKeepImpl<
          Pred,
          std::conditional_t<
              Pred<Head>::value,
              completion_signatures<Kept..., Head>,
              completion_signatures<Kept...>>,
          Tail...> {};

template <template <typename> class Pred, typename List>
struct SigListFilterKeep;

template <template <typename> class Pred, typename... Sigs>
struct SigListFilterKeep<Pred, completion_signatures<Sigs...>>
    : SigListFilterKeepImpl<Pred, completion_signatures<>, Sigs...> {};

template <typename Tuple>
struct TupleToValueSigOnly;

template <typename... Ts>
struct TupleToValueSigOnly<std::tuple<Ts...>> {
    using type = completion_signatures<set_value_t(Ts...)>;
};

template <typename... Ts>
struct TypeList {};

template <typename T, typename List>
struct TypeListContains : std::false_type {};

template <typename T, typename... Ts>
struct TypeListContains<T, TypeList<Ts...>>
    : std::bool_constant<(std::is_same_v<T, Ts> || ...)> {};

template <typename List, typename T, bool Present = TypeListContains<T, List>::value>
struct TypeListAppendUnique;

template <typename... Ts, typename T>
struct TypeListAppendUnique<TypeList<Ts...>, T, true> {
    using type = TypeList<Ts...>;
};

template <typename... Ts, typename T>
struct TypeListAppendUnique<TypeList<Ts...>, T, false> {
    using type = TypeList<Ts..., T>;
};

template <typename Acc, typename... Sigs>
struct ExtractErrorTypesImpl {
    using type = Acc;
};

template <typename Acc, typename E, typename... Tail>
struct ExtractErrorTypesImpl<Acc, set_error_t(E), Tail...>
    : ExtractErrorTypesImpl<
          typename TypeListAppendUnique<Acc, std::remove_cvref_t<E>>::type,
          Tail...> {};

template <typename Acc, typename Head, typename... Tail>
struct ExtractErrorTypesImpl<Acc, Head, Tail...>
    : ExtractErrorTypesImpl<Acc, Tail...> {};

template <typename Sigs>
struct ErrorTypesOfSigs;

template <typename... Sigs>
struct ErrorTypesOfSigs<completion_signatures<Sigs...>>
    : ExtractErrorTypesImpl<TypeList<>, Sigs...> {};

template <typename... Ts>
struct MaxSizeOf;

template <>
struct MaxSizeOf<> {
    static constexpr std::size_t value = 1u;
};

template <typename T>
struct MaxSizeOf<T> {
    static constexpr std::size_t value = sizeof(T);
};

template <typename T, typename... Rest>
struct MaxSizeOf<T, Rest...> {
    static constexpr std::size_t rest_v = MaxSizeOf<Rest...>::value;
    static constexpr std::size_t value = (sizeof(T) > rest_v) ? sizeof(T) : rest_v;
};

template <typename... Ts>
struct MaxAlignOf;

template <>
struct MaxAlignOf<> {
    static constexpr std::size_t value = 1u;
};

template <typename T>
struct MaxAlignOf<T> {
    static constexpr std::size_t value = alignof(T);
};

template <typename T, typename... Rest>
struct MaxAlignOf<T, Rest...> {
    static constexpr std::size_t rest_v = MaxAlignOf<Rest...>::value;
    static constexpr std::size_t value = (alignof(T) > rest_v) ? alignof(T) : rest_v;
};

template <typename T, typename... Ts>
struct TypeIndexOf;

template <typename T, typename... Rest>
struct TypeIndexOf<T, T, Rest...> : std::integral_constant<std::size_t, 0u> {};

template <typename T, typename Head, typename... Rest>
struct TypeIndexOf<T, Head, Rest...>
    : std::integral_constant<std::size_t, 1u + TypeIndexOf<T, Rest...>::value> {};

// Zero-alloc, -fno-exceptions/-fno-rtti tagged storage for heterogeneous error types.
template <typename List>
class ErrorStorage;

template <>
class ErrorStorage<TypeList<>> {
public:
    ErrorStorage() noexcept = default;
    ErrorStorage(const ErrorStorage&) = delete;
    ErrorStorage& operator=(const ErrorStorage&) = delete;
    ErrorStorage(ErrorStorage&&) = delete;
    ErrorStorage& operator=(ErrorStorage&&) = delete;
    ~ErrorStorage() noexcept = default;

    void reset() noexcept {}

    template <typename Fn>
    void visit(Fn&&) noexcept {}
};

template <typename... Es>
class ErrorStorage<TypeList<Es...>> {
    static constexpr std::size_t kCount = sizeof...(Es);
    static constexpr std::size_t kMaxSize = MaxSizeOf<Es...>::value;
    static constexpr std::size_t kMaxAlign = MaxAlignOf<Es...>::value;

    template <std::size_t I, typename T, typename... Rest>
    void destroy_at(std::size_t idx) noexcept {
        if (idx == I) {
            std::launder(reinterpret_cast<T*>(raw_))->~T();
        } else if constexpr (sizeof...(Rest) > 0u) {
            destroy_at<I + 1u, Rest...>(idx);
        }
    }

    template <std::size_t I, typename Fn, typename T, typename... Rest>
    void visit_at(std::size_t idx, Fn&& fn) noexcept {
        if (idx == I) {
            fn(std::move(*std::launder(reinterpret_cast<T*>(raw_))));
        } else if constexpr (sizeof...(Rest) > 0u) {
            visit_at<I + 1u, Fn, Rest...>(idx, std::forward<Fn>(fn));
        }
    }

public:
    ErrorStorage() noexcept = default;
    ErrorStorage(const ErrorStorage&) = delete;
    ErrorStorage& operator=(const ErrorStorage&) = delete;
    ErrorStorage(ErrorStorage&&) = delete;
    ErrorStorage& operator=(ErrorStorage&&) = delete;
    ~ErrorStorage() noexcept { reset(); }

    void reset() noexcept {
        if (index_ < kCount) {
            const std::size_t cur = index_;
            index_ = kCount;
            destroy_at<0u, Es...>(cur);
        }
    }

    template <typename E>
        requires TypeListContains<std::remove_cvref_t<E>, TypeList<Es...>>::value
    std::remove_cvref_t<E>& emplace(E&& e) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<E>, E&&>) {
        using DecayedE = std::remove_cvref_t<E>;
        reset();
        DecayedE* p = ::new (static_cast<void*>(raw_)) DecayedE(std::forward<E>(e));
        index_ = TypeIndexOf<DecayedE, Es...>::value;
        return *p;
    }

    template <typename Fn>
    void visit(Fn&& fn) noexcept {
        if (index_ < kCount) {
            visit_at<0u, Fn, Es...>(index_, std::forward<Fn>(fn));
        }
    }

private:
    alignas(kMaxAlign) unsigned char raw_[kMaxSize]{};
    std::size_t index_ = kCount;
};

template <typename Ret>
struct ValueSigFor {
    using type = set_value_t(Ret);
};

template <>
struct ValueSigFor<void> {
    using type = set_value_t();
};

template <typename PrevSigs, typename Fn, typename ValTuple>
struct ThenSigs {
    using Ret = typename InvokeResultFromTuple<Fn, ValTuple>::type;
    using AddedSig = typename ValueSigFor<Ret>::type;
    using WithoutValue = typename SigListFilterOut<IsValueSig, PrevSigs>::type;
    using type = typename SigListPrependUnique<AddedSig, WithoutValue>::type;
};

template <typename PrevSigs, typename Fn, bool HasError = SigListHasMatch<IsErrorSig, PrevSigs>::value>
struct UponErrorSigs {
    using type = PrevSigs;
};

template <typename PrevSigs, typename Fn>
struct UponErrorSigs<PrevSigs, Fn, true> {
    using Ret = std::invoke_result_t<Fn, Error>;
    using AddedSig = typename ValueSigFor<Ret>::type;
    using WithoutError = typename SigListFilterOut<IsErrorSig, PrevSigs>::type;
    using type = typename SigListAppendUnique<WithoutError, AddedSig>::type;
};

template <typename PrevSigs, typename Fn, bool HasStopped = SigListHasMatch<IsStoppedSig, PrevSigs>::value>
struct UponStoppedSigs {
    using type = PrevSigs;
};

template <typename PrevSigs, typename Fn>
struct UponStoppedSigs<PrevSigs, Fn, true> {
    using Ret = std::invoke_result_t<Fn>;
    using AddedSig = typename ValueSigFor<Ret>::type;
    using WithoutStopped = typename SigListFilterOut<IsStoppedSig, PrevSigs>::type;
    using type = typename SigListAppendUnique<WithoutStopped, AddedSig>::type;
};

// --- then ---

template <typename Rcvr, typename Fn>
struct ThenReceiver {
    using receiver_concept = receiver_t;

    Rcvr rcvr;
    Fn   fn;

    [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
        return ::sluice::execution::get_env(rcvr);
    }

    template <typename... Args>
    void set_value(Args&&... args) && noexcept {
        static_assert(std::is_nothrow_invocable_v<Fn, Args&&...>,
                      "sluice::execution::then callable must be noexcept");
        using Ret = std::invoke_result_t<Fn, Args&&...>;
        if constexpr (std::is_void_v<Ret>) {
            std::move(fn)(std::forward<Args>(args)...);
            ::sluice::execution::set_value(std::move(rcvr));
        } else {
            ::sluice::execution::set_value(
                std::move(rcvr), std::move(fn)(std::forward<Args>(args)...));
        }
    }

    template <typename E>
    void set_error(E&& e) && noexcept {
        ::sluice::execution::set_error(std::move(rcvr), std::forward<E>(e));
    }

    void set_stopped() && noexcept {
        ::sluice::execution::set_stopped(std::move(rcvr));
    }
};

template <typename PrevSndr, typename Fn, typename Rcvr>
class ThenOp {
public:
    using operation_state_concept = operation_state_t;
    using InnerRcvr = ThenReceiver<Rcvr, Fn>;
    using InnerOp   = decltype(connect(std::declval<PrevSndr>(), std::declval<InnerRcvr>()));

    ThenOp(PrevSndr&& prev, Fn&& fn, Rcvr&& rcvr) noexcept
        : inner_(connect(std::move(prev), InnerRcvr{std::move(rcvr), std::move(fn)})) {}

    ThenOp(const ThenOp&) = delete;
    ThenOp& operator=(const ThenOp&) = delete;
    ThenOp(ThenOp&&) = delete;
    ThenOp& operator=(ThenOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(inner_);
    }

private:
    InnerOp inner_;
};

template <typename PrevSndr, typename Fn>
class ThenSender {
public:
    using sender_concept = sender_t;

    ThenSender(PrevSndr prev, Fn fn) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr> &&
        std::is_nothrow_move_constructible_v<Fn>)
        : prev_(std::move(prev)), fn_(std::move(fn)) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using CleanEnv = std::remove_cvref_t<Env>;
        using PrevSigs = CompletionSigsOf<PrevSndr, CleanEnv>;
        using ValTuple = ValueTupleOf<PrevSndr, CleanEnv>;
        return typename ThenSigs<PrevSigs, Fn, ValTuple>::type{};
    }

    template <receiver R>
    [[nodiscard]] ThenOp<PrevSndr, Fn, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return ThenOp<PrevSndr, Fn, std::remove_cvref_t<R>>(
            std::move(prev_), std::move(fn_), std::forward<R>(r));
    }

private:
    PrevSndr prev_;
    Fn       fn_;
};

template <typename Fn>
struct ThenAdaptor {
    Fn fn;

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, ThenAdaptor&& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_move_constructible_v<Fn>) {
        if constexpr (sender_in<std::remove_cvref_t<S>, empty_env>) {
            if constexpr (IsInvocableFromTuple<Fn, ValueTupleOf<std::remove_cvref_t<S>>>::value) {
                static_assert(
                    IsNothrowInvocableFromTuple<Fn, ValueTupleOf<std::remove_cvref_t<S>>>::value,
                    "sluice::execution::then callable must be noexcept for sender's value types");
            }
        }
        return ThenSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), std::move(ad.fn));
    }

    template <sender S>
        requires std::is_copy_constructible_v<Fn>
    [[nodiscard]] friend auto operator|(S&& sndr, const ThenAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_copy_constructible_v<Fn>) {
        if constexpr (sender_in<std::remove_cvref_t<S>, empty_env>) {
            if constexpr (IsInvocableFromTuple<Fn, ValueTupleOf<std::remove_cvref_t<S>>>::value) {
                static_assert(
                    IsNothrowInvocableFromTuple<Fn, ValueTupleOf<std::remove_cvref_t<S>>>::value,
                    "sluice::execution::then callable must be noexcept for sender's value types");
            }
        }
        return ThenSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), ad.fn);
    }
};

// --- upon_error ---

template <typename Rcvr, typename Fn>
struct UponErrorReceiver {
    using receiver_concept = receiver_t;

    Rcvr rcvr;
    Fn   fn;

    [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
        return ::sluice::execution::get_env(rcvr);
    }

    template <typename... Args>
    void set_value(Args&&... args) && noexcept {
        ::sluice::execution::set_value(std::move(rcvr), std::forward<Args>(args)...);
    }

    void set_error(Error e) && noexcept {
        static_assert(std::is_nothrow_invocable_v<Fn, Error>,
                      "sluice::execution::upon_error callable must be noexcept");
        using Ret = std::invoke_result_t<Fn, Error>;
        if constexpr (std::is_void_v<Ret>) {
            std::move(fn)(std::move(e));
            ::sluice::execution::set_value(std::move(rcvr));
        } else {
            ::sluice::execution::set_value(std::move(rcvr), std::move(fn)(std::move(e)));
        }
    }

    void set_stopped() && noexcept {
        ::sluice::execution::set_stopped(std::move(rcvr));
    }
};

template <typename PrevSndr, typename Fn, typename Rcvr>
class UponErrorOp {
public:
    using operation_state_concept = operation_state_t;
    using InnerRcvr = UponErrorReceiver<Rcvr, Fn>;
    using InnerOp   = decltype(connect(std::declval<PrevSndr>(), std::declval<InnerRcvr>()));

    UponErrorOp(PrevSndr&& prev, Fn&& fn, Rcvr&& rcvr) noexcept
        : inner_(connect(std::move(prev), InnerRcvr{std::move(rcvr), std::move(fn)})) {}

    UponErrorOp(const UponErrorOp&) = delete;
    UponErrorOp& operator=(const UponErrorOp&) = delete;
    UponErrorOp(UponErrorOp&&) = delete;
    UponErrorOp& operator=(UponErrorOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(inner_);
    }

private:
    InnerOp inner_;
};

template <typename PrevSndr, typename Fn>
class UponErrorSender {
public:
    using sender_concept = sender_t;

    UponErrorSender(PrevSndr prev, Fn fn) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr> &&
        std::is_nothrow_move_constructible_v<Fn>)
        : prev_(std::move(prev)), fn_(std::move(fn)) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using PrevSigs = CompletionSigsOf<PrevSndr, std::remove_cvref_t<Env>>;
        return typename UponErrorSigs<PrevSigs, Fn>::type{};
    }

    template <receiver R>
    [[nodiscard]] UponErrorOp<PrevSndr, Fn, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return UponErrorOp<PrevSndr, Fn, std::remove_cvref_t<R>>(
            std::move(prev_), std::move(fn_), std::forward<R>(r));
    }

private:
    PrevSndr prev_;
    Fn       fn_;
};

template <typename Fn>
struct UponErrorAdaptor {
    Fn fn;

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, UponErrorAdaptor&& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_move_constructible_v<Fn>) {
        static_assert(std::is_nothrow_invocable_v<Fn, Error>,
                      "sluice::execution::upon_error callable must be noexcept(Error)");
        return UponErrorSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), std::move(ad.fn));
    }

    template <sender S>
        requires std::is_copy_constructible_v<Fn>
    [[nodiscard]] friend auto operator|(S&& sndr, const UponErrorAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_copy_constructible_v<Fn>) {
        static_assert(std::is_nothrow_invocable_v<Fn, Error>,
                      "sluice::execution::upon_error callable must be noexcept(Error)");
        return UponErrorSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), ad.fn);
    }
};

// --- upon_stopped ---

template <typename Rcvr, typename Fn>
struct UponStoppedReceiver {
    using receiver_concept = receiver_t;

    Rcvr rcvr;
    Fn   fn;

    [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
        return ::sluice::execution::get_env(rcvr);
    }

    template <typename... Args>
    void set_value(Args&&... args) && noexcept {
        ::sluice::execution::set_value(std::move(rcvr), std::forward<Args>(args)...);
    }

    template <typename E>
    void set_error(E&& e) && noexcept {
        ::sluice::execution::set_error(std::move(rcvr), std::forward<E>(e));
    }

    void set_stopped() && noexcept {
        static_assert(std::is_nothrow_invocable_v<Fn>,
                      "sluice::execution::upon_stopped callable must be noexcept()");
        using Ret = std::invoke_result_t<Fn>;
        if constexpr (std::is_void_v<Ret>) {
            std::move(fn)();
            ::sluice::execution::set_value(std::move(rcvr));
        } else {
            ::sluice::execution::set_value(std::move(rcvr), std::move(fn)());
        }
    }
};

template <typename PrevSndr, typename Fn, typename Rcvr>
class UponStoppedOp {
public:
    using operation_state_concept = operation_state_t;
    using InnerRcvr = UponStoppedReceiver<Rcvr, Fn>;
    using InnerOp   = decltype(connect(std::declval<PrevSndr>(), std::declval<InnerRcvr>()));

    UponStoppedOp(PrevSndr&& prev, Fn&& fn, Rcvr&& rcvr) noexcept
        : inner_(connect(std::move(prev), InnerRcvr{std::move(rcvr), std::move(fn)})) {}

    UponStoppedOp(const UponStoppedOp&) = delete;
    UponStoppedOp& operator=(const UponStoppedOp&) = delete;
    UponStoppedOp(UponStoppedOp&&) = delete;
    UponStoppedOp& operator=(UponStoppedOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(inner_);
    }

private:
    InnerOp inner_;
};

template <typename PrevSndr, typename Fn>
class UponStoppedSender {
public:
    using sender_concept = sender_t;

    UponStoppedSender(PrevSndr prev, Fn fn) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr> &&
        std::is_nothrow_move_constructible_v<Fn>)
        : prev_(std::move(prev)), fn_(std::move(fn)) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using PrevSigs = CompletionSigsOf<PrevSndr, std::remove_cvref_t<Env>>;
        return typename UponStoppedSigs<PrevSigs, Fn>::type{};
    }

    template <receiver R>
    [[nodiscard]] UponStoppedOp<PrevSndr, Fn, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return UponStoppedOp<PrevSndr, Fn, std::remove_cvref_t<R>>(
            std::move(prev_), std::move(fn_), std::forward<R>(r));
    }

private:
    PrevSndr prev_;
    Fn       fn_;
};

template <typename Fn>
struct UponStoppedAdaptor {
    Fn fn;

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, UponStoppedAdaptor&& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_move_constructible_v<Fn>) {
        static_assert(std::is_nothrow_invocable_v<Fn>,
                      "sluice::execution::upon_stopped callable must be noexcept()");
        return UponStoppedSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), std::move(ad.fn));
    }

    template <sender S>
        requires std::is_copy_constructible_v<Fn>
    [[nodiscard]] friend auto operator|(S&& sndr, const UponStoppedAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_copy_constructible_v<Fn>) {
        static_assert(std::is_nothrow_invocable_v<Fn>,
                      "sluice::execution::upon_stopped callable must be noexcept()");
        return UponStoppedSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), ad.fn);
    }
};

// --- let_value (P2300 lvalue-ref lifetime rule + move-only Lease/PermitGuard fallback) ---

template <typename Fn, typename... Args>
struct LazyInvokeResult {
    using type = std::invoke_result_t<Fn, Args...>;
};

template <typename Fn, typename Tuple>
struct LetValueInvokeTraits;

template <typename Fn, typename... Args>
struct LetValueInvokeTraits<Fn, std::tuple<Args...>> {
    static constexpr bool by_ref_nothrow = std::is_nothrow_invocable_v<Fn, Args&...>;
    static constexpr bool by_val_nothrow = std::is_nothrow_invocable_v<Fn, Args&&...>;
    static constexpr bool is_valid = by_ref_nothrow || by_val_nothrow;
    static constexpr bool use_ref = by_ref_nothrow;

    using next_sender_t = std::remove_cvref_t<typename std::conditional_t<
        by_ref_nothrow,
        LazyInvokeResult<Fn, Args&...>,
        LazyInvokeResult<Fn, Args&&...>>::type>;
};

template <typename PrevSndr, typename Fn, typename Rcvr>
class LetValueOp {
    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ValTuple  = ValueTupleOf<PrevSndr, ParentEnv>;
    using Traits    = LetValueInvokeTraits<Fn, ValTuple>;
    using NextSndr  = typename Traits::next_sender_t;
    using NextOp    = decltype(connect(std::declval<NextSndr>(), std::declval<Rcvr>()));

    struct PrevReceiver {
        using receiver_concept = receiver_t;
        LetValueOp* op;

        [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
            return ::sluice::execution::get_env(op->rcvr_);
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            static_assert(Traits::is_valid,
                          "sluice::execution::let_value callable must be noexcept");
            LetValueOp* const self = op;
            self->args_.emplace(std::forward<Args>(args)...);
            self->next_op_.emplace_with([self]() noexcept {
                auto make_next = [&self]() noexcept {
                    if constexpr (Traits::use_ref) {
                        return std::apply(
                            [&self](auto&... xs) noexcept {
                                return std::move(self->fn_)(xs...);
                            },
                            self->args_.get());
                    } else {
                        return std::apply(
                            [&self](auto&&... xs) noexcept {
                                return std::move(self->fn_)(
                                    std::forward<decltype(xs)>(xs)...);
                            },
                            self->args_.take());
                    }
                };
                NextSndr next_sndr = make_next();
                return connect(std::move(next_sndr), std::move(self->rcvr_));
            });
            ::sluice::execution::start(self->next_op_.get());
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            ::sluice::execution::set_error(std::move(op->rcvr_), std::forward<E>(e));
        }

        void set_stopped() && noexcept {
            ::sluice::execution::set_stopped(std::move(op->rcvr_));
        }
    };

    using PrevOp = decltype(connect(std::declval<PrevSndr>(), std::declval<PrevReceiver>()));

public:
    using operation_state_concept = operation_state_t;

    LetValueOp(PrevSndr&& prev, Fn&& fn, Rcvr&& rcvr) noexcept
        : rcvr_(std::move(rcvr)),
          fn_(std::move(fn)),
          prev_op_(connect(std::move(prev), PrevReceiver{this})) {}

    LetValueOp(const LetValueOp&) = delete;
    LetValueOp& operator=(const LetValueOp&) = delete;
    LetValueOp(LetValueOp&&) = delete;
    LetValueOp& operator=(LetValueOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(prev_op_);
    }

private:
    Rcvr                  rcvr_;
    Fn                    fn_;
    SlotStorage<ValTuple> args_{};
    SlotStorage<NextOp>   next_op_{};
    PrevOp                prev_op_;
};

template <typename PrevSndr, typename Fn>
class LetValueSender {
public:
    using sender_concept = sender_t;

    LetValueSender(PrevSndr prev, Fn fn) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr> &&
        std::is_nothrow_move_constructible_v<Fn>)
        : prev_(std::move(prev)), fn_(std::move(fn)) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using CleanEnv = std::remove_cvref_t<Env>;
        using PrevSigs = CompletionSigsOf<PrevSndr, CleanEnv>;
        using PrevNonValueSigs = typename SigListFilterOut<IsValueSig, PrevSigs>::type;
        using PrevValTuple = ValueTupleOf<PrevSndr, CleanEnv>;
        using NextSndr = typename LetValueInvokeTraits<Fn, PrevValTuple>::next_sender_t;
        using NextSigs = CompletionSigsOf<NextSndr, CleanEnv>;
        return typename SigListMergeUnique<NextSigs, PrevNonValueSigs>::type{};
    }

    template <receiver R>
    [[nodiscard]] LetValueOp<PrevSndr, Fn, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return LetValueOp<PrevSndr, Fn, std::remove_cvref_t<R>>(
            std::move(prev_), std::move(fn_), std::forward<R>(r));
    }

private:
    PrevSndr prev_;
    Fn       fn_;
};

template <typename Fn>
struct LetValueAdaptor {
    Fn fn;

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, LetValueAdaptor&& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_move_constructible_v<Fn>) {
        using ValTuple = ValueTupleOf<std::remove_cvref_t<S>>;
        static_assert(LetValueInvokeTraits<Fn, ValTuple>::is_valid,
                      "sluice::execution::let_value callable must be noexcept and return a sender");
        return LetValueSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), std::move(ad.fn));
    }

    template <sender S>
        requires std::is_copy_constructible_v<Fn>
    [[nodiscard]] friend auto operator|(S&& sndr, const LetValueAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_copy_constructible_v<Fn>) {
        using ValTuple = ValueTupleOf<std::remove_cvref_t<S>>;
        static_assert(LetValueInvokeTraits<Fn, ValTuple>::is_valid,
                      "sluice::execution::let_value callable must be noexcept and return a sender");
        return LetValueSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), ad.fn);
    }
};

// --- when_all (variadic N >= 1, 0-alloc, sibling stop propagation) ---

template <typename Rcvr, typename IndexSeq, typename... Sndrs>
class WhenAllOp;

template <typename Rcvr, std::size_t... Is, typename... Sndrs>
class WhenAllOp<Rcvr, std::index_sequence<Is...>, Sndrs...> {
    using ParentEnv    = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ParentST     = stop_token_of_t<ParentEnv>;
    using ChildEnv     = OverrideStopTokenEnv<ParentEnv>;
    using AllChildSigs = typename SigListMergeAll<CompletionSigsOf<Sndrs, ChildEnv>...>::type;
    using ErrorList    = typename ErrorTypesOfSigs<AllChildSigs>::type;

    struct ForwardStop {
        inplace_stop_source* src;
        void operator()() const noexcept {
            (void)src->request_stop();
        }
    };

    template <std::size_t I>
    struct ChildReceiver {
        using receiver_concept = receiver_t;
        WhenAllOp* op;

        [[nodiscard]] constexpr ChildEnv get_env() const noexcept {
            return ChildEnv{
                op->stop_src_.get_token(),
                ::sluice::execution::get_env(op->rcvr_)};
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            std::get<I>(op->values_).emplace(std::forward<Args>(args)...);
            op->complete_one();
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            uint8_t expected = 0u;
            if (op->error_claimed_.compare_exchange_strong(
                    expected, 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
                op->first_error_.emplace(std::forward<E>(e));
            }
            (void)op->stop_src_.request_stop();
            op->complete_one();
        }

        void set_stopped() && noexcept {
            op->stopped_seen_.store(1u, std::memory_order_release);
            (void)op->stop_src_.request_stop();
            op->complete_one();
        }
    };

    template <std::size_t I>
    using ChildOpT = decltype(
        connect(std::declval<std::tuple_element_t<I, std::tuple<Sndrs...>>>(),
                std::declval<ChildReceiver<I>>()));

    using OpsPack = ImmovableOpPack<std::index_sequence<Is...>, ChildOpT<Is>...>;

public:
    using operation_state_concept = operation_state_t;

    WhenAllOp(std::tuple<Sndrs...>&& sndrs, Rcvr&& rcvr) noexcept
        : rcvr_(std::move(rcvr)),
          ops_([this, &sndrs]() noexcept {
              return connect(std::get<Is>(std::move(sndrs)), ChildReceiver<Is>{this});
          }...) {}

    WhenAllOp(const WhenAllOp&) = delete;
    WhenAllOp& operator=(const WhenAllOp&) = delete;
    WhenAllOp(WhenAllOp&&) = delete;
    WhenAllOp& operator=(WhenAllOp&&) = delete;

    void start() noexcept {
        const auto parent_st = get_stop_token(get_env(rcvr_));
        parent_stop_cb_.emplace(parent_st, ForwardStop{&stop_src_});
        (::sluice::execution::start(ops_.template get<Is>()), ...);
        // Release initiator guard (ensures no premature finish while starting children).
        complete_one();
    }

private:
    void complete_one() noexcept {
        if (remaining_.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
            finish();
        }
    }

    void finish() noexcept {
        // Detach (and wait for any concurrent ForwardStop) BEFORE delivering or destroying stop_src_.
        parent_stop_cb_.reset();
        if (error_claimed_.load(std::memory_order_acquire) != 0u) {
            first_error_.visit([this](auto&& err) noexcept {
                ::sluice::execution::set_error(
                    std::move(rcvr_), std::forward<decltype(err)>(err));
            });
            return;
        }
        if (stopped_seen_.load(std::memory_order_acquire) != 0u) {
            ::sluice::execution::set_stopped(std::move(rcvr_));
            return;
        }
        auto flat = std::tuple_cat(std::get<Is>(values_).take()...);
        std::apply(
            [this](auto&&... vals) noexcept {
                ::sluice::execution::set_value(
                    std::move(rcvr_), std::forward<decltype(vals)>(vals)...);
            },
            std::move(flat));
    }

    Rcvr                                                     rcvr_;
    inplace_stop_source                                      stop_src_{};
    SLUICE_EXEC_NO_UNIQUE_ADDRESS StopCallbackSlot<ParentST, ForwardStop> parent_stop_cb_{};
    std::tuple<SlotStorage<ValueTupleOf<Sndrs, ChildEnv>>...> values_{};
    std::atomic<uint32_t>                                    remaining_{
        static_cast<uint32_t>(sizeof...(Sndrs) + 1u)};
    std::atomic<uint8_t>                                     error_claimed_{0u};
    std::atomic<uint8_t>                                     stopped_seen_{0u};
    ErrorStorage<ErrorList>                                  first_error_{};
    OpsPack                                                  ops_;
};

template <typename... Sndrs>
class WhenAllSender {
public:
    using sender_concept = sender_t;

    explicit WhenAllSender(Sndrs... sndrs) noexcept(
        (std::is_nothrow_move_constructible_v<Sndrs> && ...))
        : sndrs_(std::move(sndrs)...) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using ChildEnv = OverrideStopTokenEnv<std::remove_cvref_t<Env>>;
        using FlatTuple = decltype(std::tuple_cat(std::declval<ValueTupleOf<Sndrs, ChildEnv>>()...));
        using ValueSig = typename TupleToValueSigOnly<FlatTuple>::type;
        using AllChildSigs = typename SigListMergeAll<CompletionSigsOf<Sndrs, ChildEnv>...>::type;
        using NonValueSigs = typename SigListFilterOut<IsValueSig, AllChildSigs>::type;
        using WithStopped = typename SigListAppendUnique<NonValueSigs, set_stopped_t()>::type;
        return typename SigListMergeUnique<ValueSig, WithStopped>::type{};
    }

    template <receiver R>
    [[nodiscard]] auto connect(R&& r) && noexcept
        -> WhenAllOp<std::remove_cvref_t<R>, std::index_sequence_for<Sndrs...>, Sndrs...> {
        return WhenAllOp<std::remove_cvref_t<R>, std::index_sequence_for<Sndrs...>, Sndrs...>(
            std::move(sndrs_), std::forward<R>(r));
    }

private:
    std::tuple<Sndrs...> sndrs_;
};

// --- continues_on ---

template <typename PrevSndr, typename Sch, typename Rcvr>
class ContinuesOnOp {
    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ValTuple  = ValueTupleOf<PrevSndr, ParentEnv>;
    using PrevSigs  = CompletionSigsOf<PrevSndr, ParentEnv>;
    using ErrorList = typename ErrorTypesOfSigs<PrevSigs>::type;

    enum class Kind : uint8_t { none = 0u, value = 1u, error = 2u, stopped = 3u };

    struct SchReceiver {
        using receiver_concept = receiver_t;
        ContinuesOnOp* op;

        [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
            return ::sluice::execution::get_env(op->rcvr_);
        }

        void set_value() && noexcept {
            ContinuesOnOp* const self = op;
            switch (self->kind_) {
                case Kind::value: {
                    auto v = self->val_.take();
                    std::apply(
                        [self](auto&&... xs) noexcept {
                            ::sluice::execution::set_value(
                                std::move(self->rcvr_),
                                std::forward<decltype(xs)>(xs)...);
                        },
                        std::move(v));
                    break;
                }
                case Kind::error:
                    self->err_.visit([self](auto&& e) noexcept {
                        ::sluice::execution::set_error(
                            std::move(self->rcvr_), std::forward<decltype(e)>(e));
                    });
                    break;
                case Kind::stopped:
                case Kind::none:
                    ::sluice::execution::set_stopped(std::move(self->rcvr_));
                    break;
            }
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            ::sluice::execution::set_error(std::move(op->rcvr_), std::forward<E>(e));
        }

        void set_stopped() && noexcept {
            ::sluice::execution::set_stopped(std::move(op->rcvr_));
        }
    };

    struct PrevReceiver {
        using receiver_concept = receiver_t;
        ContinuesOnOp* op;

        [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
            return ::sluice::execution::get_env(op->rcvr_);
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            op->val_.emplace(std::forward<Args>(args)...);
            op->kind_ = Kind::value;
            op->start_scheduler_hop();
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            op->err_.emplace(std::forward<E>(e));
            op->kind_ = Kind::error;
            op->start_scheduler_hop();
        }

        void set_stopped() && noexcept {
            op->kind_ = Kind::stopped;
            op->start_scheduler_hop();
        }
    };

    using SchSndr = decltype(schedule_cpo(std::declval<const Sch&>()));
    using SchOp   = decltype(connect(std::declval<SchSndr>(), std::declval<SchReceiver>()));
    using PrevOp  = decltype(connect(std::declval<PrevSndr>(), std::declval<PrevReceiver>()));

public:
    using operation_state_concept = operation_state_t;

    ContinuesOnOp(PrevSndr&& prev, Sch sch, Rcvr&& rcvr) noexcept
        : rcvr_(std::move(rcvr)),
          sch_(std::move(sch)),
          prev_op_(connect(std::move(prev), PrevReceiver{this})) {}

    ContinuesOnOp(const ContinuesOnOp&) = delete;
    ContinuesOnOp& operator=(const ContinuesOnOp&) = delete;
    ContinuesOnOp(ContinuesOnOp&&) = delete;
    ContinuesOnOp& operator=(ContinuesOnOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(prev_op_);
    }

private:
    void start_scheduler_hop() noexcept {
        sch_op_.emplace_with([this]() noexcept {
            return connect(schedule_cpo(sch_), SchReceiver{this});
        });
        ::sluice::execution::start(sch_op_.get());
    }

    Rcvr                    rcvr_;
    Sch                     sch_;
    Kind                    kind_ = Kind::none;
    ErrorStorage<ErrorList> err_{};
    SlotStorage<ValTuple>   val_{};
    SlotStorage<SchOp>      sch_op_{};
    PrevOp                  prev_op_;
};

template <typename PrevSndr, typename Sch>
class ContinuesOnSender {
public:
    using sender_concept = sender_t;

    ContinuesOnSender(PrevSndr prev, Sch sch) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr> &&
        std::is_nothrow_move_constructible_v<Sch>)
        : prev_(std::move(prev)), sch_(std::move(sch)) {}

    [[nodiscard]] constexpr auto get_env() const noexcept {
        return prop{get_completion_scheduler<set_value_t>, sch_};
    }

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using CleanEnv = std::remove_cvref_t<Env>;
        using PrevSigs = CompletionSigsOf<PrevSndr, CleanEnv>;
        using SchSndr  = decltype(schedule_cpo(std::declval<const Sch&>()));
        using SchSigs  = CompletionSigsOf<SchSndr, CleanEnv>;
        using SchNonValueSigs = typename SigListFilterOut<IsValueSig, SchSigs>::type;
        return typename SigListMergeUnique<PrevSigs, SchNonValueSigs>::type{};
    }

    template <receiver R>
    [[nodiscard]] ContinuesOnOp<PrevSndr, Sch, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return ContinuesOnOp<PrevSndr, Sch, std::remove_cvref_t<R>>(
            std::move(prev_), sch_, std::forward<R>(r));
    }

private:
    PrevSndr prev_;
    Sch      sch_;
};

template <typename Sch>
struct ContinuesOnAdaptor {
    Sch sch;

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, ContinuesOnAdaptor&& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_move_constructible_v<Sch>) {
        return ContinuesOnSender<std::remove_cvref_t<S>, Sch>(
            std::forward<S>(sndr), std::move(ad.sch));
    }

    template <sender S>
        requires std::is_copy_constructible_v<Sch>
    [[nodiscard]] friend auto operator|(S&& sndr, const ContinuesOnAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_copy_constructible_v<Sch>) {
        return ContinuesOnSender<std::remove_cvref_t<S>, Sch>(
            std::forward<S>(sndr), ad.sch);
    }
};

} // namespace detail

template <sender S, typename Fn>
[[nodiscard]] inline detail::ThenSender<std::remove_cvref_t<S>, std::decay_t<Fn>> then(
    S&& sndr, Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    static_assert(
        detail::InvokeResultFromTuple<std::decay_t<Fn>, detail::ValueTupleOf<std::remove_cvref_t<S>>>::is_nothrow,
        "sluice::execution::then callable must be noexcept for sender's value types");
    return detail::ThenSender<std::remove_cvref_t<S>, std::decay_t<Fn>>(
        std::forward<S>(sndr), std::forward<Fn>(fn));
}

template <typename Fn>
[[nodiscard]] inline detail::ThenAdaptor<std::decay_t<Fn>> then(Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::ThenAdaptor<std::decay_t<Fn>>{std::forward<Fn>(fn)};
}

template <sender S, typename Fn>
[[nodiscard]] inline detail::UponErrorSender<std::remove_cvref_t<S>, std::decay_t<Fn>> upon_error(
    S&& sndr, Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    static_assert(std::is_nothrow_invocable_v<std::decay_t<Fn>, Error>,
                  "sluice::execution::upon_error callable must be noexcept(Error)");
    return detail::UponErrorSender<std::remove_cvref_t<S>, std::decay_t<Fn>>(
        std::forward<S>(sndr), std::forward<Fn>(fn));
}

template <typename Fn>
[[nodiscard]] inline detail::UponErrorAdaptor<std::decay_t<Fn>> upon_error(Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::UponErrorAdaptor<std::decay_t<Fn>>{std::forward<Fn>(fn)};
}

template <sender S, typename Fn>
[[nodiscard]] inline detail::UponStoppedSender<std::remove_cvref_t<S>, std::decay_t<Fn>> upon_stopped(
    S&& sndr, Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    static_assert(std::is_nothrow_invocable_v<std::decay_t<Fn>>,
                  "sluice::execution::upon_stopped callable must be noexcept()");
    return detail::UponStoppedSender<std::remove_cvref_t<S>, std::decay_t<Fn>>(
        std::forward<S>(sndr), std::forward<Fn>(fn));
}

template <typename Fn>
[[nodiscard]] inline detail::UponStoppedAdaptor<std::decay_t<Fn>> upon_stopped(Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::UponStoppedAdaptor<std::decay_t<Fn>>{std::forward<Fn>(fn)};
}

template <sender S, typename Fn>
[[nodiscard]] inline detail::LetValueSender<std::remove_cvref_t<S>, std::decay_t<Fn>> let_value(
    S&& sndr, Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    using ValTuple = detail::ValueTupleOf<std::remove_cvref_t<S>>;
    static_assert(detail::LetValueInvokeTraits<std::decay_t<Fn>, ValTuple>::is_valid,
                  "sluice::execution::let_value callable must be noexcept and return a sender");
    return detail::LetValueSender<std::remove_cvref_t<S>, std::decay_t<Fn>>(
        std::forward<S>(sndr), std::forward<Fn>(fn));
}

template <typename Fn>
[[nodiscard]] inline detail::LetValueAdaptor<std::decay_t<Fn>> let_value(Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::LetValueAdaptor<std::decay_t<Fn>>{std::forward<Fn>(fn)};
}

template <sender... Sndrs>
    requires (sizeof...(Sndrs) >= 1u)
[[nodiscard]] inline detail::WhenAllSender<std::remove_cvref_t<Sndrs>...> when_all(
    Sndrs&&... sndrs) noexcept(
    (std::is_nothrow_constructible_v<std::remove_cvref_t<Sndrs>, Sndrs&&> && ...)) {
    return detail::WhenAllSender<std::remove_cvref_t<Sndrs>...>(std::forward<Sndrs>(sndrs)...);
}

template <scheduler Sch, sender S>
[[nodiscard]] inline auto starts_on(Sch&& sch, S&& sndr) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
    return let_value(
        schedule_cpo(std::forward<Sch>(sch)),
        [s = std::forward<S>(sndr)]() mutable noexcept {
            return std::move(s);
        });
}

namespace detail {

template <typename Sch>
struct StartsOnAdaptor {
    Sch sch;

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, StartsOnAdaptor&& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_move_constructible_v<Sch>) {
        return let_value(
            schedule_cpo(std::move(ad.sch)),
            [s = std::forward<S>(sndr)]() mutable noexcept {
                return std::move(s);
            });
    }

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, const StartsOnAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_copy_constructible_v<Sch>) {
        return let_value(
            schedule_cpo(ad.sch),
            [s = std::forward<S>(sndr)]() mutable noexcept {
                return std::move(s);
            });
    }
};

} // namespace detail

template <scheduler Sch>
[[nodiscard]] inline detail::StartsOnAdaptor<std::decay_t<Sch>> starts_on(Sch&& sch) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Sch>, Sch&&>) {
    return detail::StartsOnAdaptor<std::decay_t<Sch>>{std::forward<Sch>(sch)};
}

template <sender S, scheduler Sch>
[[nodiscard]] inline detail::ContinuesOnSender<std::remove_cvref_t<S>, std::decay_t<Sch>>
continues_on(S&& sndr, Sch&& sch) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
    std::is_nothrow_constructible_v<std::decay_t<Sch>, Sch&&>) {
    return detail::ContinuesOnSender<std::remove_cvref_t<S>, std::decay_t<Sch>>(
        std::forward<S>(sndr), std::forward<Sch>(sch));
}

template <scheduler Sch>
[[nodiscard]] inline detail::ContinuesOnAdaptor<std::decay_t<Sch>> continues_on(Sch&& sch) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Sch>, Sch&&>) {
    return detail::ContinuesOnAdaptor<std::decay_t<Sch>>{std::forward<Sch>(sch)};
}

// --- as_expected (zero-alloc Error -> Expected<T_or_void, Error> value folding) ---

namespace detail {

template <typename Sig>
struct IsValueOrSluiceErrorSig : std::false_type {};

template <typename... Args>
struct IsValueOrSluiceErrorSig<set_value_t(Args...)> : std::true_type {};

template <typename E>
struct IsValueOrSluiceErrorSig<set_error_t(E)>
    : std::is_same<std::remove_cvref_t<E>, Error> {};

template <typename PrevSigs>
struct AsExpectedSigs {
    using ResultT = typename SenderSigTraits<PrevSigs>::sync_wait_type;
    using Filtered = typename SigListFilterOut<IsValueOrSluiceErrorSig, PrevSigs>::type;
    using type = typename SigListPrependUnique<set_value_t(ResultT), Filtered>::type;
};

// Error-to-value folding means prev_'s set_value completion scheduler no longer
// applies uniformly to AsExpectedSender's value completions (which now also carry
// Error completions from prev_). Strip set_value_t / set_error_t completion
// scheduler queries while forwarding other forwarding_query attributes.
template <typename PrevEnv>
struct AsExpectedEnv {
    SLUICE_EXEC_NO_UNIQUE_ADDRESS PrevEnv prev_env{};

    template <typename Q, typename... Args>
        requires (!std::is_same_v<std::remove_cvref_t<Q>, get_completion_scheduler_t<set_value_t>> &&
                  !std::is_same_v<std::remove_cvref_t<Q>, get_completion_scheduler_t<set_error_t>> &&
                  forwarding_query(Q{}) &&
                  requires(const PrevEnv& e, const Q& q, Args&&... args) {
                      e.query(q, std::forward<Args>(args)...);
                  })
    [[nodiscard]] constexpr decltype(auto) query(const Q& q, Args&&... args) const noexcept {
        return prev_env.query(q, std::forward<Args>(args)...);
    }
};

template <typename Rcvr, typename ResultT>
struct AsExpectedReceiver {
    using receiver_concept = receiver_t;

    Rcvr rcvr;

    [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
        return ::sluice::execution::get_env(rcvr);
    }

    void set_value() && noexcept {
        if constexpr (std::is_same_v<ResultT, Status>) {
            ::sluice::execution::set_value(std::move(rcvr), Status::ok());
        } else {
            ::sluice::execution::set_value(std::move(rcvr), ResultT{});
        }
    }

    template <typename T>
    void set_value(T&& v) && noexcept {
        ::sluice::execution::set_value(std::move(rcvr), ResultT(in_place, std::forward<T>(v)));
    }

    template <typename T0, typename T1, typename... Rest>
    void set_value(T0&& v0, T1&& v1, Rest&&... rest) && noexcept {
        ::sluice::execution::set_value(
            std::move(rcvr),
            ResultT(
                in_place,
                std::make_tuple(
                    std::forward<T0>(v0),
                    std::forward<T1>(v1),
                    std::forward<Rest>(rest)...)));
    }

    void set_error(Error e) && noexcept {
        if constexpr (std::is_same_v<ResultT, Status>) {
            ::sluice::execution::set_value(std::move(rcvr), Status(e));
        } else {
            ::sluice::execution::set_value(std::move(rcvr), ResultT(unexpect, e));
        }
    }

    template <typename E>
        requires (!std::is_same_v<std::remove_cvref_t<E>, Error>)
    void set_error(E&& e) && noexcept {
        ::sluice::execution::set_error(std::move(rcvr), std::forward<E>(e));
    }

    void set_stopped() && noexcept {
        ::sluice::execution::set_stopped(std::move(rcvr));
    }
};

template <typename PrevSndr, typename Rcvr>
class AsExpectedOp {
    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ResultT   = SyncWaitResultOf<PrevSndr, ParentEnv>;
    using InnerRcvr = AsExpectedReceiver<Rcvr, ResultT>;
    using InnerOp   = decltype(connect(std::declval<PrevSndr>(), std::declval<InnerRcvr>()));

public:
    using operation_state_concept = operation_state_t;

    AsExpectedOp(PrevSndr&& prev, Rcvr&& rcvr) noexcept
        : inner_(connect(std::move(prev), InnerRcvr{std::move(rcvr)})) {}

    AsExpectedOp(const AsExpectedOp&) = delete;
    AsExpectedOp& operator=(const AsExpectedOp&) = delete;
    AsExpectedOp(AsExpectedOp&&) = delete;
    AsExpectedOp& operator=(AsExpectedOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(inner_);
    }

private:
    InnerOp inner_;
};

template <typename PrevSndr>
class AsExpectedSender {
public:
    using sender_concept = sender_t;

    explicit AsExpectedSender(PrevSndr prev) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr>)
        : prev_(std::move(prev)) {}

    [[nodiscard]] constexpr AsExpectedEnv<env_of_t<PrevSndr>> get_env() const noexcept {
        return AsExpectedEnv<env_of_t<PrevSndr>>{::sluice::execution::get_env(prev_)};
    }

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using PrevSigs = CompletionSigsOf<PrevSndr, std::remove_cvref_t<Env>>;
        return typename AsExpectedSigs<PrevSigs>::type{};
    }

    template <receiver R>
    [[nodiscard]] AsExpectedOp<PrevSndr, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return AsExpectedOp<PrevSndr, std::remove_cvref_t<R>>(
            std::move(prev_), std::forward<R>(r));
    }

private:
    PrevSndr prev_;
};

struct AsExpectedAdaptor {
    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, AsExpectedAdaptor) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
        return AsExpectedSender<std::remove_cvref_t<S>>(std::forward<S>(sndr));
    }
};

} // namespace detail

template <sender S>
[[nodiscard]] inline detail::AsExpectedSender<std::remove_cvref_t<S>> as_expected(
    S&& sndr) noexcept(std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
    return detail::AsExpectedSender<std::remove_cvref_t<S>>(std::forward<S>(sndr));
}

[[nodiscard]] inline constexpr detail::AsExpectedAdaptor as_expected() noexcept {
    return detail::AsExpectedAdaptor{};
}

#if SLUICE_EXEC_STD_INTEROP

// --- as_error_code (SLUICE_EXEC_STD_INTEROP=1: Error -> std::error_code channel) ---

namespace detail {

class SluiceErrorCategory final : public std::error_category {
public:
    [[nodiscard]] const char* name() const noexcept override {
        return "sluice";
    }

    [[nodiscard]] std::string message(int ev) const override {
        return std::string(slc_err_str(static_cast<slc_err_t>(ev)));
    }
};

template <typename Sig>
struct IsSluiceErrorSig : std::false_type {};

template <typename E>
struct IsSluiceErrorSig<set_error_t(E)>
    : std::is_same<std::remove_cvref_t<E>, Error> {};

template <typename PrevSigs, bool HasSluiceErr = SigListHasMatch<IsSluiceErrorSig, PrevSigs>::value>
struct AsErrorCodeSigs {
    using type = PrevSigs;
};

template <typename PrevSigs>
struct AsErrorCodeSigs<PrevSigs, true> {
    using WithoutSluiceErr = typename SigListFilterOut<IsSluiceErrorSig, PrevSigs>::type;
    using type = typename SigListAppendUnique<WithoutSluiceErr, set_error_t(std::error_code)>::type;
};

} // namespace detail

[[nodiscard]] inline const std::error_category& sluice_error_category() noexcept {
    static const detail::SluiceErrorCategory cat{};
    return cat;
}

[[nodiscard]] inline std::error_code make_error_code(Error e) noexcept {
    return std::error_code(static_cast<int>(to_raw(e)), sluice_error_category());
}

namespace detail {

template <typename Rcvr>
struct AsErrorCodeReceiver {
    using receiver_concept = receiver_t;

    Rcvr rcvr;

    [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
        return ::sluice::execution::get_env(rcvr);
    }

    template <typename... Args>
    void set_value(Args&&... args) && noexcept {
        ::sluice::execution::set_value(std::move(rcvr), std::forward<Args>(args)...);
    }

    void set_error(Error e) && noexcept {
        ::sluice::execution::set_error(std::move(rcvr), make_error_code(e));
    }

    template <typename E>
        requires (!std::is_same_v<std::remove_cvref_t<E>, Error>)
    void set_error(E&& e) && noexcept {
        ::sluice::execution::set_error(std::move(rcvr), std::forward<E>(e));
    }

    void set_stopped() && noexcept {
        ::sluice::execution::set_stopped(std::move(rcvr));
    }
};

template <typename PrevSndr, typename Rcvr>
class AsErrorCodeOp {
    using InnerRcvr = AsErrorCodeReceiver<Rcvr>;
    using InnerOp   = decltype(connect(std::declval<PrevSndr>(), std::declval<InnerRcvr>()));

public:
    using operation_state_concept = operation_state_t;

    AsErrorCodeOp(PrevSndr&& prev, Rcvr&& rcvr) noexcept
        : inner_(connect(std::move(prev), InnerRcvr{std::move(rcvr)})) {}

    AsErrorCodeOp(const AsErrorCodeOp&) = delete;
    AsErrorCodeOp& operator=(const AsErrorCodeOp&) = delete;
    AsErrorCodeOp(AsErrorCodeOp&&) = delete;
    AsErrorCodeOp& operator=(AsErrorCodeOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(inner_);
    }

private:
    InnerOp inner_;
};

template <typename PrevSndr>
class AsErrorCodeSender {
public:
    using sender_concept = sender_t;

    explicit AsErrorCodeSender(PrevSndr prev) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr>)
        : prev_(std::move(prev)) {}

    [[nodiscard]] constexpr env_of_t<PrevSndr> get_env() const noexcept {
        return ::sluice::execution::get_env(prev_);
    }

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using PrevSigs = CompletionSigsOf<PrevSndr, std::remove_cvref_t<Env>>;
        return typename AsErrorCodeSigs<PrevSigs>::type{};
    }

    template <receiver R>
    [[nodiscard]] AsErrorCodeOp<PrevSndr, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return AsErrorCodeOp<PrevSndr, std::remove_cvref_t<R>>(
            std::move(prev_), std::forward<R>(r));
    }

private:
    PrevSndr prev_;
};

struct AsErrorCodeAdaptor {
    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, AsErrorCodeAdaptor) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
        return AsErrorCodeSender<std::remove_cvref_t<S>>(std::forward<S>(sndr));
    }
};

} // namespace detail

template <sender S>
[[nodiscard]] inline detail::AsErrorCodeSender<std::remove_cvref_t<S>> as_error_code(
    S&& sndr) noexcept(std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
    return detail::AsErrorCodeSender<std::remove_cvref_t<S>>(std::forward<S>(sndr));
}

[[nodiscard]] inline constexpr detail::AsErrorCodeAdaptor as_error_code() noexcept {
    return detail::AsErrorCodeAdaptor{};
}

#endif // SLUICE_EXEC_STD_INTEROP

// ============================================================================
// 6B. v1.3.0 Zero-Alloc Factories & Combinators:
//     just / just_error / just_stopped, let_error / let_stopped,
//     stopped_as_expected, bulk / bulk_chunked (-> slc_engine_post_batch),
//     with_timeout, when_any
// ============================================================================

namespace detail {

// --- just / just_error / just_stopped ---

template <typename Rcvr, typename... Ts>
class JustOp {
public:
    using operation_state_concept = operation_state_t;

    JustOp(std::tuple<Ts...>&& vals, Rcvr&& rcvr) noexcept
        : vals_(std::move(vals)), rcvr_(std::move(rcvr)) {}

    JustOp(const JustOp&) = delete;
    JustOp& operator=(const JustOp&) = delete;
    JustOp(JustOp&&) = delete;
    JustOp& operator=(JustOp&&) = delete;

    void start() noexcept {
        std::apply(
            [this](auto&&... xs) noexcept {
                ::sluice::execution::set_value(
                    std::move(rcvr_), std::forward<decltype(xs)>(xs)...);
            },
            std::move(vals_));
    }

private:
    std::tuple<Ts...> vals_;
    Rcvr              rcvr_;
};

template <typename... Ts>
class JustSender {
public:
    using sender_concept = sender_t;

    explicit JustSender(Ts... vals) noexcept((std::is_nothrow_move_constructible_v<Ts> && ...))
        : vals_(std::move(vals)...) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> completion_signatures<set_value_t(Ts...)> {
        return {};
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
        -> completion_signatures<set_value_t(Ts...)> {
        return {};
    }

    template <receiver R>
    [[nodiscard]] JustOp<std::remove_cvref_t<R>, Ts...> connect(R&& r) && noexcept {
        return JustOp<std::remove_cvref_t<R>, Ts...>(std::move(vals_), std::forward<R>(r));
    }

    template <receiver R>
        requires (std::is_copy_constructible_v<Ts> && ...)
    [[nodiscard]] JustOp<std::remove_cvref_t<R>, Ts...> connect(R&& r) const& noexcept(
        (std::is_nothrow_copy_constructible_v<Ts> && ...)) {
        return JustOp<std::remove_cvref_t<R>, Ts...>(std::tuple<Ts...>(vals_), std::forward<R>(r));
    }

private:
    std::tuple<Ts...> vals_;
};

template <typename Rcvr, typename E>
class JustErrorOp {
public:
    using operation_state_concept = operation_state_t;

    JustErrorOp(E&& err, Rcvr&& rcvr) noexcept
        : err_(std::move(err)), rcvr_(std::move(rcvr)) {}

    JustErrorOp(const JustErrorOp&) = delete;
    JustErrorOp& operator=(const JustErrorOp&) = delete;
    JustErrorOp(JustErrorOp&&) = delete;
    JustErrorOp& operator=(JustErrorOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::set_error(std::move(rcvr_), std::move(err_));
    }

private:
    E    err_;
    Rcvr rcvr_;
};

template <typename E>
class JustErrorSender {
public:
    using sender_concept = sender_t;

    explicit JustErrorSender(E err) noexcept(std::is_nothrow_move_constructible_v<E>)
        : err_(std::move(err)) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> completion_signatures<set_error_t(E)> {
        return {};
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
        -> completion_signatures<set_error_t(E)> {
        return {};
    }

    template <receiver R>
    [[nodiscard]] JustErrorOp<std::remove_cvref_t<R>, E> connect(R&& r) && noexcept {
        return JustErrorOp<std::remove_cvref_t<R>, E>(std::move(err_), std::forward<R>(r));
    }

    template <receiver R>
        requires std::is_copy_constructible_v<E>
    [[nodiscard]] JustErrorOp<std::remove_cvref_t<R>, E> connect(R&& r) const& noexcept(
        std::is_nothrow_copy_constructible_v<E>) {
        return JustErrorOp<std::remove_cvref_t<R>, E>(E(err_), std::forward<R>(r));
    }

private:
    E err_;
};

template <typename Rcvr>
class JustStoppedOp {
public:
    using operation_state_concept = operation_state_t;

    explicit JustStoppedOp(Rcvr&& rcvr) noexcept : rcvr_(std::move(rcvr)) {}

    JustStoppedOp(const JustStoppedOp&) = delete;
    JustStoppedOp& operator=(const JustStoppedOp&) = delete;
    JustStoppedOp(JustStoppedOp&&) = delete;
    JustStoppedOp& operator=(JustStoppedOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::set_stopped(std::move(rcvr_));
    }

private:
    Rcvr rcvr_;
};

class JustStoppedSender {
public:
    using sender_concept = sender_t;

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> completion_signatures<set_stopped_t()> {
        return {};
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
        -> completion_signatures<set_stopped_t()> {
        return {};
    }

    template <receiver R>
    [[nodiscard]] JustStoppedOp<std::remove_cvref_t<R>> connect(R&& r) const noexcept {
        return JustStoppedOp<std::remove_cvref_t<R>>(std::forward<R>(r));
    }
};

// --- let_error ---

template <typename Fn, typename ErrList>
struct LetErrorNextSigsImpl;

template <typename Fn>
struct LetErrorNextSigsImpl<Fn, TypeList<>> {
    template <typename Env>
    using sigs_t = completion_signatures<>;
};

template <typename Fn, typename... Es>
struct LetErrorNextSigsImpl<Fn, TypeList<Es...>> {
    template <typename Env>
    using sigs_t = typename SigListMergeAll<
        CompletionSigsOf<std::remove_cvref_t<std::invoke_result_t<Fn, Es&>>, Env>...>::type;
};

template <typename List>
class ImmovableVariantStorage;

template <>
class ImmovableVariantStorage<TypeList<>> {
public:
    void reset() noexcept {}
};

template <typename... Ops>
class ImmovableVariantStorage<TypeList<Ops...>> {
    static constexpr std::size_t kCount = sizeof...(Ops);
    static constexpr std::size_t kMaxSize = MaxSizeOf<Ops...>::value;
    static constexpr std::size_t kMaxAlign = MaxAlignOf<Ops...>::value;

    template <std::size_t I, typename T, typename... Rest>
    void destroy_at(std::size_t idx) noexcept {
        if (idx == I) {
            std::launder(reinterpret_cast<T*>(raw_))->~T();
        } else if constexpr (sizeof...(Rest) > 0u) {
            destroy_at<I + 1u, Rest...>(idx);
        }
    }

public:
    ImmovableVariantStorage() noexcept = default;
    ImmovableVariantStorage(const ImmovableVariantStorage&) = delete;
    ImmovableVariantStorage& operator=(const ImmovableVariantStorage&) = delete;
    ~ImmovableVariantStorage() noexcept { reset(); }

    void reset() noexcept {
        if (index_ < kCount) {
            const std::size_t cur = index_;
            index_ = kCount;
            destroy_at<0u, Ops...>(cur);
        }
    }

    template <typename OpT, typename Factory>
    OpT& emplace_with(Factory&& f) noexcept {
        reset();
        OpT* p = ::new (static_cast<void*>(raw_)) OpT(std::forward<Factory>(f)());
        index_ = TypeIndexOf<OpT, Ops...>::value;
        return *p;
    }

private:
    alignas(kMaxAlign) unsigned char raw_[kMaxSize]{};
    std::size_t index_ = kCount;
};

template <typename PrevSndr, typename Fn, typename Rcvr>
class LetErrorOp {
    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using PrevSigs  = CompletionSigsOf<PrevSndr, ParentEnv>;
    using ErrorList = typename ErrorTypesOfSigs<PrevSigs>::type;

    template <typename EList>
    struct NextOpList;

    template <typename... Es>
    struct NextOpList<TypeList<Es...>> {
        using type = TypeList<decltype(connect(
            std::declval<std::remove_cvref_t<std::invoke_result_t<Fn, Es&>>>(),
            std::declval<Rcvr>()))...>;
    };

    struct PrevReceiver {
        using receiver_concept = receiver_t;
        LetErrorOp* op;

        [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
            return ::sluice::execution::get_env(op->rcvr_);
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            ::sluice::execution::set_value(std::move(op->rcvr_), std::forward<Args>(args)...);
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            using DecayedE = std::remove_cvref_t<E>;
            static_assert(std::is_nothrow_invocable_v<Fn, DecayedE&>,
                          "sluice::execution::let_error callable must be noexcept(E&)");
            LetErrorOp* const self = op;
            DecayedE& stored_err = self->err_.emplace(std::forward<E>(e));
            using NextSndr = std::remove_cvref_t<std::invoke_result_t<Fn, DecayedE&>>;
            using NextOpT  = decltype(connect(std::declval<NextSndr>(), std::declval<Rcvr>()));
            auto& next_op = self->next_op_.template emplace_with<NextOpT>([self, &stored_err]() noexcept {
                NextSndr ns = std::move(self->fn_)(stored_err);
                return connect(std::move(ns), std::move(self->rcvr_));
            });
            ::sluice::execution::start(next_op);
        }

        void set_stopped() && noexcept {
            ::sluice::execution::set_stopped(std::move(op->rcvr_));
        }
    };

    using PrevOp = decltype(connect(std::declval<PrevSndr>(), std::declval<PrevReceiver>()));

public:
    using operation_state_concept = operation_state_t;

    LetErrorOp(PrevSndr&& prev, Fn&& fn, Rcvr&& rcvr) noexcept
        : rcvr_(std::move(rcvr)),
          fn_(std::move(fn)),
          prev_op_(connect(std::move(prev), PrevReceiver{this})) {}

    LetErrorOp(const LetErrorOp&) = delete;
    LetErrorOp& operator=(const LetErrorOp&) = delete;
    LetErrorOp(LetErrorOp&&) = delete;
    LetErrorOp& operator=(LetErrorOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(prev_op_);
    }

private:
    Rcvr                                                     rcvr_;
    Fn                                                       fn_;
    ErrorStorage<ErrorList>                                  err_{};
    ImmovableVariantStorage<typename NextOpList<ErrorList>::type> next_op_{};
    PrevOp                                                   prev_op_;
};

template <typename PrevSndr, typename Fn>
class LetErrorSender {
public:
    using sender_concept = sender_t;

    LetErrorSender(PrevSndr prev, Fn fn) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr> &&
        std::is_nothrow_move_constructible_v<Fn>)
        : prev_(std::move(prev)), fn_(std::move(fn)) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using CleanEnv = std::remove_cvref_t<Env>;
        using PrevSigs = CompletionSigsOf<PrevSndr, CleanEnv>;
        using NonErrSigs = typename SigListFilterOut<IsErrorSig, PrevSigs>::type;
        using ErrList = typename ErrorTypesOfSigs<PrevSigs>::type;
        using NextSigs = typename LetErrorNextSigsImpl<Fn, ErrList>::template sigs_t<CleanEnv>;
        return typename SigListMergeUnique<NonErrSigs, NextSigs>::type{};
    }

    template <receiver R>
    [[nodiscard]] LetErrorOp<PrevSndr, Fn, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return LetErrorOp<PrevSndr, Fn, std::remove_cvref_t<R>>(
            std::move(prev_), std::move(fn_), std::forward<R>(r));
    }

private:
    PrevSndr prev_;
    Fn       fn_;
};

template <typename Fn>
struct LetErrorAdaptor {
    Fn fn;

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, LetErrorAdaptor&& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_move_constructible_v<Fn>) {
        return LetErrorSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), std::move(ad.fn));
    }

    template <sender S>
        requires std::is_copy_constructible_v<Fn>
    [[nodiscard]] friend auto operator|(S&& sndr, const LetErrorAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_copy_constructible_v<Fn>) {
        return LetErrorSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), ad.fn);
    }
};

// --- let_stopped ---

template <typename PrevSndr, typename Fn, typename Rcvr>
class LetStoppedOp {
    using NextSndr = std::remove_cvref_t<std::invoke_result_t<Fn>>;
    using NextOp   = decltype(connect(std::declval<NextSndr>(), std::declval<Rcvr>()));

    struct PrevReceiver {
        using receiver_concept = receiver_t;
        LetStoppedOp* op;

        [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
            return ::sluice::execution::get_env(op->rcvr_);
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            ::sluice::execution::set_value(std::move(op->rcvr_), std::forward<Args>(args)...);
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            ::sluice::execution::set_error(std::move(op->rcvr_), std::forward<E>(e));
        }

        void set_stopped() && noexcept {
            static_assert(std::is_nothrow_invocable_v<Fn>,
                          "sluice::execution::let_stopped callable must be noexcept()");
            LetStoppedOp* const self = op;
            self->next_op_.emplace_with([self]() noexcept {
                NextSndr ns = std::move(self->fn_)();
                return connect(std::move(ns), std::move(self->rcvr_));
            });
            ::sluice::execution::start(self->next_op_.get());
        }
    };

    using PrevOp = decltype(connect(std::declval<PrevSndr>(), std::declval<PrevReceiver>()));

public:
    using operation_state_concept = operation_state_t;

    LetStoppedOp(PrevSndr&& prev, Fn&& fn, Rcvr&& rcvr) noexcept
        : rcvr_(std::move(rcvr)),
          fn_(std::move(fn)),
          prev_op_(connect(std::move(prev), PrevReceiver{this})) {}

    LetStoppedOp(const LetStoppedOp&) = delete;
    LetStoppedOp& operator=(const LetStoppedOp&) = delete;
    LetStoppedOp(LetStoppedOp&&) = delete;
    LetStoppedOp& operator=(LetStoppedOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(prev_op_);
    }

private:
    Rcvr                rcvr_;
    Fn                  fn_;
    SlotStorage<NextOp> next_op_{};
    PrevOp              prev_op_;
};

template <typename PrevSndr, typename Fn>
class LetStoppedSender {
public:
    using sender_concept = sender_t;

    LetStoppedSender(PrevSndr prev, Fn fn) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr> &&
        std::is_nothrow_move_constructible_v<Fn>)
        : prev_(std::move(prev)), fn_(std::move(fn)) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using CleanEnv = std::remove_cvref_t<Env>;
        using PrevSigs = CompletionSigsOf<PrevSndr, CleanEnv>;
        using NonStopped = typename SigListFilterOut<IsStoppedSig, PrevSigs>::type;
        using NextSndr = std::remove_cvref_t<std::invoke_result_t<Fn>>;
        using NextSigs = CompletionSigsOf<NextSndr, CleanEnv>;
        return typename SigListMergeUnique<NonStopped, NextSigs>::type{};
    }

    template <receiver R>
    [[nodiscard]] LetStoppedOp<PrevSndr, Fn, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return LetStoppedOp<PrevSndr, Fn, std::remove_cvref_t<R>>(
            std::move(prev_), std::move(fn_), std::forward<R>(r));
    }

private:
    PrevSndr prev_;
    Fn       fn_;
};

template <typename Fn>
struct LetStoppedAdaptor {
    Fn fn;

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, LetStoppedAdaptor&& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_move_constructible_v<Fn>) {
        static_assert(std::is_nothrow_invocable_v<Fn>,
                      "sluice::execution::let_stopped callable must be noexcept()");
        return LetStoppedSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), std::move(ad.fn));
    }

    template <sender S>
        requires std::is_copy_constructible_v<Fn>
    [[nodiscard]] friend auto operator|(S&& sndr, const LetStoppedAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_copy_constructible_v<Fn>) {
        static_assert(std::is_nothrow_invocable_v<Fn>,
                      "sluice::execution::let_stopped callable must be noexcept()");
        return LetStoppedSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), ad.fn);
    }
};

// --- stopped_as_expected (zero-alloc set_stopped -> Expected<T_or_void, Error>(cancelled)) ---

template <typename Sig>
struct IsValueOrStoppedSig : std::false_type {};

template <typename... Args>
struct IsValueOrStoppedSig<set_value_t(Args...)> : std::true_type {};

template <>
struct IsValueOrStoppedSig<set_stopped_t()> : std::true_type {};

template <typename PrevSigs>
struct StoppedAsExpectedSigs {
    using ResultT = typename SenderSigTraits<PrevSigs>::sync_wait_type;
    using Filtered = typename SigListFilterOut<IsValueOrStoppedSig, PrevSigs>::type;
    using type = typename SigListPrependUnique<set_value_t(ResultT), Filtered>::type;
};

template <typename Rcvr, typename ResultT>
struct StoppedAsExpectedReceiver {
    using receiver_concept = receiver_t;
    Rcvr rcvr;

    [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
        return ::sluice::execution::get_env(rcvr);
    }

    void set_value() && noexcept {
        if constexpr (std::is_same_v<ResultT, Status>) {
            ::sluice::execution::set_value(std::move(rcvr), Status::ok());
        } else {
            ::sluice::execution::set_value(std::move(rcvr), ResultT{});
        }
    }

    template <typename T>
    void set_value(T&& v) && noexcept {
        ::sluice::execution::set_value(std::move(rcvr), ResultT(in_place, std::forward<T>(v)));
    }

    template <typename T0, typename T1, typename... Rest>
    void set_value(T0&& v0, T1&& v1, Rest&&... rest) && noexcept {
        ::sluice::execution::set_value(
            std::move(rcvr),
            ResultT(in_place,
                    std::make_tuple(std::forward<T0>(v0),
                                    std::forward<T1>(v1),
                                    std::forward<Rest>(rest)...)));
    }

    template <typename E>
    void set_error(E&& e) && noexcept {
        ::sluice::execution::set_error(std::move(rcvr), std::forward<E>(e));
    }

    void set_stopped() && noexcept {
        if constexpr (std::is_same_v<ResultT, Status>) {
            ::sluice::execution::set_value(std::move(rcvr), Status(Error::cancelled));
        } else {
            ::sluice::execution::set_value(std::move(rcvr), ResultT(unexpect, Error::cancelled));
        }
    }
};

template <typename PrevSndr, typename Rcvr>
class StoppedAsExpectedOp {
    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ResultT   = SyncWaitResultOf<PrevSndr, ParentEnv>;
    using InnerRcvr = StoppedAsExpectedReceiver<Rcvr, ResultT>;
    using InnerOp   = decltype(connect(std::declval<PrevSndr>(), std::declval<InnerRcvr>()));

public:
    using operation_state_concept = operation_state_t;

    StoppedAsExpectedOp(PrevSndr&& prev, Rcvr&& rcvr) noexcept
        : inner_(connect(std::move(prev), InnerRcvr{std::move(rcvr)})) {}

    StoppedAsExpectedOp(const StoppedAsExpectedOp&) = delete;
    StoppedAsExpectedOp& operator=(const StoppedAsExpectedOp&) = delete;
    StoppedAsExpectedOp(StoppedAsExpectedOp&&) = delete;
    StoppedAsExpectedOp& operator=(StoppedAsExpectedOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(inner_);
    }

private:
    InnerOp inner_;
};

template <typename PrevSndr>
class StoppedAsExpectedSender {
public:
    using sender_concept = sender_t;

    explicit StoppedAsExpectedSender(PrevSndr prev) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr>)
        : prev_(std::move(prev)) {}

    [[nodiscard]] constexpr AsExpectedEnv<env_of_t<PrevSndr>> get_env() const noexcept {
        return AsExpectedEnv<env_of_t<PrevSndr>>{::sluice::execution::get_env(prev_)};
    }

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using PrevSigs = CompletionSigsOf<PrevSndr, std::remove_cvref_t<Env>>;
        return typename StoppedAsExpectedSigs<PrevSigs>::type{};
    }

    template <receiver R>
    [[nodiscard]] StoppedAsExpectedOp<PrevSndr, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return StoppedAsExpectedOp<PrevSndr, std::remove_cvref_t<R>>(
            std::move(prev_), std::forward<R>(r));
    }

private:
    PrevSndr prev_;
};

struct StoppedAsExpectedAdaptor {
    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, StoppedAsExpectedAdaptor) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
        return StoppedAsExpectedSender<std::remove_cvref_t<S>>(std::forward<S>(sndr));
    }
};

// --- bulk / bulk_chunked (zero-heap stack-embedded slc_engine_post_batch fan-out) ---

template <typename PrevSndr, typename Fn, typename Rcvr, bool IsChunked>
class BulkOp {
    static constexpr std::size_t kMaxInlineChunks = 32u;

    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ValTuple  = ValueTupleOf<PrevSndr, ParentEnv>;

    struct ChunkCtx {
        BulkOp*     op = nullptr;
        std::size_t begin = 0u;
        std::size_t end = 0u;
    };

    struct PrevReceiver {
        using receiver_concept = receiver_t;
        BulkOp* op;

        [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
            return ::sluice::execution::get_env(op->rcvr_);
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            op->vals_.emplace(std::forward<Args>(args)...);
            op->dispatch_chunks();
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            ::sluice::execution::set_error(std::move(op->rcvr_), std::forward<E>(e));
        }

        void set_stopped() && noexcept {
            ::sluice::execution::set_stopped(std::move(op->rcvr_));
        }
    };

    using PrevOp = decltype(connect(std::declval<PrevSndr>(), std::declval<PrevReceiver>()));

public:
    using operation_state_concept = operation_state_t;

    BulkOp(PrevSndr&& prev,
           slc_engine_t eng,
           std::size_t shape,
           std::size_t requested_chunks,
           Fn&& fn,
           Rcvr&& rcvr) noexcept
        : eng_(eng),
          shape_(shape),
          requested_chunks_(requested_chunks),
          fn_(std::move(fn)),
          rcvr_(std::move(rcvr)),
          prev_op_(connect(std::move(prev), PrevReceiver{this})) {}

    BulkOp(const BulkOp&) = delete;
    BulkOp& operator=(const BulkOp&) = delete;
    BulkOp(BulkOp&&) = delete;
    BulkOp& operator=(BulkOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(prev_op_);
    }

private:
    void run_range(std::size_t begin, std::size_t end) noexcept {
        auto& tup = vals_.get();
        if constexpr (IsChunked) {
            std::apply(
                [this, begin, end](auto&... xs) noexcept {
                    fn_(begin, end, xs...);
                },
                tup);
        } else {
            for (std::size_t i = begin; i < end; ++i) {
                std::apply(
                    [this, i](auto&... xs) noexcept {
                        fn_(i, xs...);
                    },
                    tup);
            }
        }
    }

    void finish_values() noexcept {
        auto v = vals_.take();
        std::apply(
            [this](auto&&... xs) noexcept {
                ::sluice::execution::set_value(
                    std::move(rcvr_), std::forward<decltype(xs)>(xs)...);
            },
            std::move(v));
    }

    void complete_chunk() noexcept {
        if (remaining_.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
            finish_values();
        }
    }

    static void chunk_work(uint32_t /*slot*/, void* /*ws*/, void* raw) noexcept {
        auto* ctx = static_cast<ChunkCtx*>(raw);
        BulkOp* const self = ctx->op;
        self->run_range(ctx->begin, ctx->end);
        self->complete_chunk();
    }

    void dispatch_chunks() noexcept {
        if (shape_ == 0u) {
            finish_values();
            return;
        }
        std::size_t n_chunks = requested_chunks_;
        if (n_chunks == 0u && eng_ != nullptr) {
            const uint32_t wc = slc_engine_worker_count(eng_);
            n_chunks = (wc > 0u) ? static_cast<std::size_t>(wc) : 1u;
        }
        if (n_chunks == 0u) {
            n_chunks = 1u;
        }
        if (n_chunks > shape_) {
            n_chunks = shape_;
        }
        if (n_chunks > kMaxInlineChunks) {
            n_chunks = kMaxInlineChunks;
        }
        if (eng_ == nullptr || n_chunks <= 1u) {
            run_range(0u, shape_);
            finish_values();
            return;
        }

        const std::size_t base = shape_ / n_chunks;
        const std::size_t rem  = shape_ % n_chunks;
        std::size_t cur = 0u;
        for (std::size_t c = 0u; c < n_chunks; ++c) {
            const std::size_t len = base + (c < rem ? 1u : 0u);
            ctxs_[c] = ChunkCtx{this, cur, cur + len};
            cur += len;
            (void)slc_task_node_init(nodes_[c].raw(), sizeof(slc_task_node_t));
        }

#if defined(SLC_ABI_VERSION_1_9)
        slc_engine_batch_item_t items[kMaxInlineChunks]{};
        for (std::size_t c = 0u; c < n_chunks; ++c) {
            items[c].node_or_null = nodes_[c].raw();
            items[c].fn           = &BulkOp::chunk_work;
            items[c].task_ctx     = &ctxs_[c];
            items[c].destroy_ctx  = nullptr;
            items[c].prio         = SLC_PRIO_P1_COMPUTE;
            items[c].lane_cls     = SLC_LANE_FAST;
        }
        remaining_.store(static_cast<uint32_t>(n_chunks + 1u), std::memory_order_release);
        std::size_t submitted = 0u;
        (void)slc_engine_post_batch(eng_, items, n_chunks, &submitted);
        for (std::size_t c = submitted; c < n_chunks; ++c) {
            run_range(ctxs_[c].begin, ctxs_[c].end);
            complete_chunk();
        }
        complete_chunk();
#else
        remaining_.store(static_cast<uint32_t>(n_chunks + 1u), std::memory_order_release);
        for (std::size_t c = 0u; c < n_chunks; ++c) {
            const slc_err_t rc = slc_engine_post_node(
                eng_, nodes_[c].raw(), SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                &BulkOp::chunk_work, &ctxs_[c], nullptr);
            if (rc != SLC_OK) {
                run_range(ctxs_[c].begin, ctxs_[c].end);
                complete_chunk();
            }
        }
        complete_chunk();
#endif
    }

    slc_engine_t          eng_ = nullptr;
    std::size_t           shape_ = 0u;
    std::size_t           requested_chunks_ = 0u;
    Fn                    fn_;
    Rcvr                  rcvr_;
    SlotStorage<ValTuple> vals_{};
    TaskNode              nodes_[kMaxInlineChunks]{};
    ChunkCtx              ctxs_[kMaxInlineChunks]{};
    std::atomic<uint32_t> remaining_{0u};
    PrevOp                prev_op_;
};

template <typename PrevSndr, typename Fn, bool IsChunked>
class BulkSender {
public:
    using sender_concept = sender_t;

    BulkSender(PrevSndr prev,
               slc_engine_t eng,
               std::size_t shape,
               std::size_t requested_chunks,
               Fn fn) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr> &&
        std::is_nothrow_move_constructible_v<Fn>)
        : prev_(std::move(prev)),
          eng_(eng),
          shape_(shape),
          requested_chunks_(requested_chunks),
          fn_(std::move(fn)) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        return CompletionSigsOf<PrevSndr, std::remove_cvref_t<Env>>{};
    }

    template <receiver R>
    [[nodiscard]] BulkOp<PrevSndr, Fn, std::remove_cvref_t<R>, IsChunked> connect(R&& r) && noexcept {
        return BulkOp<PrevSndr, Fn, std::remove_cvref_t<R>, IsChunked>(
            std::move(prev_), eng_, shape_, requested_chunks_, std::move(fn_), std::forward<R>(r));
    }

private:
    PrevSndr     prev_;
    slc_engine_t eng_ = nullptr;
    std::size_t  shape_ = 0u;
    std::size_t  requested_chunks_ = 0u;
    Fn           fn_;
};

template <typename Fn, bool IsChunked>
struct BulkAdaptor {
    slc_engine_t eng = nullptr;
    std::size_t  shape = 0u;
    std::size_t  requested_chunks = 0u;
    Fn           fn;

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, BulkAdaptor&& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_move_constructible_v<Fn>) {
        return BulkSender<std::remove_cvref_t<S>, Fn, IsChunked>(
            std::forward<S>(sndr), ad.eng, ad.shape, ad.requested_chunks, std::move(ad.fn));
    }

    template <sender S>
        requires std::is_copy_constructible_v<Fn>
    [[nodiscard]] friend auto operator|(S&& sndr, const BulkAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_copy_constructible_v<Fn>) {
        return BulkSender<std::remove_cvref_t<S>, Fn, IsChunked>(
            std::forward<S>(sndr), ad.eng, ad.shape, ad.requested_chunks, ad.fn);
    }
};

// --- with_timeout (zero-alloc single-atomic winner CAS + 2-branch quiesce barrier) ---

#if defined(SLC_ABI_VERSION_1_7)

template <typename PrevSndr, typename Rcvr>
class WithTimeoutOp {
    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ParentST  = stop_token_of_t<ParentEnv>;
    using ChildEnv  = OverrideStopTokenEnv<ParentEnv>;
    using ValTuple  = ValueTupleOf<PrevSndr, ChildEnv>;
    using PrevSigs  = CompletionSigsOf<PrevSndr, ChildEnv>;
    using ErrorList = typename ErrorTypesOfSigs<PrevSigs>::type;

    enum class Outcome : uint8_t {
        none    = 0u,
        value   = 1u,
        error   = 2u,
        stopped = 3u,
        timeout = 4u,
    };

    struct ForwardStop {
        WithTimeoutOp* op;
        void operator()() const noexcept {
            if (op->try_pin()) {
                (void)op->stop_src_.request_stop();
                op->complete_one();
            }
        }
    };

    struct ChildReceiver {
        using receiver_concept = receiver_t;
        WithTimeoutOp* op;

        [[nodiscard]] constexpr ChildEnv get_env() const noexcept {
            return ChildEnv{op->stop_src_.get_token(), ::sluice::execution::get_env(op->rcvr_)};
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            uint8_t expected = 0u;
            if (op->winner_.compare_exchange_strong(
                    expected, static_cast<uint8_t>(Outcome::value),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                op->val_.emplace(std::forward<Args>(args)...);
            }
            (void)op->stop_src_.request_stop();
            op->complete_one();
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            uint8_t expected = 0u;
            if (op->winner_.compare_exchange_strong(
                    expected, static_cast<uint8_t>(Outcome::error),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                op->err_.emplace(std::forward<E>(e));
            }
            (void)op->stop_src_.request_stop();
            op->complete_one();
        }

        void set_stopped() && noexcept {
            uint8_t expected = 0u;
            (void)op->winner_.compare_exchange_strong(
                expected, static_cast<uint8_t>(Outcome::stopped),
                std::memory_order_acq_rel, std::memory_order_acquire);
            (void)op->stop_src_.request_stop();
            op->complete_one();
        }
    };

    struct TimerReceiver {
        using receiver_concept = receiver_t;
        WithTimeoutOp* op;

        [[nodiscard]] constexpr ChildEnv get_env() const noexcept {
            return ChildEnv{op->stop_src_.get_token(), ::sluice::execution::get_env(op->rcvr_)};
        }

        void set_value() && noexcept {
            uint8_t expected = 0u;
            if (op->winner_.compare_exchange_strong(
                    expected, static_cast<uint8_t>(Outcome::timeout),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                (void)op->stop_src_.request_stop();
            }
            op->complete_one();
        }

        template <typename E>
        void set_error(E&&) && noexcept {
            op->complete_one();
        }

        void set_stopped() && noexcept {
            op->complete_one();
        }
    };

    using ChildOp = decltype(connect(std::declval<PrevSndr>(), std::declval<ChildReceiver>()));
    using TimerOp = decltype(connect(std::declval<ScheduleAfterSender>(), std::declval<TimerReceiver>()));

public:
    using operation_state_concept = operation_state_t;

    WithTimeoutOp(PrevSndr&& prev,
                  slc_engine_t eng,
                  uint64_t timeout_ms,
                  TimerScheduleOpts opts,
                  Rcvr&& rcvr) noexcept
        : rcvr_(std::move(rcvr)),
          child_op_(connect(std::move(prev), ChildReceiver{this})),
          timer_op_(connect(
              ScheduleAfterSender(eng, timeout_ms, SLC_TIMER_ARM_RELATIVE_MS, opts),
              TimerReceiver{this})) {}

    WithTimeoutOp(const WithTimeoutOp&) = delete;
    WithTimeoutOp& operator=(const WithTimeoutOp&) = delete;
    WithTimeoutOp(WithTimeoutOp&&) = delete;
    WithTimeoutOp& operator=(WithTimeoutOp&&) = delete;

    void start() noexcept {
        const auto parent_st = get_stop_token(get_env(rcvr_));
        parent_stop_cb_.emplace(parent_st, ForwardStop{this});
        ::sluice::execution::start(timer_op_);
        ::sluice::execution::start(child_op_);
        complete_one();
    }

private:
    bool try_pin() noexcept {
        uint32_t cur = remaining_.load(std::memory_order_acquire);
        while (cur > 0u) {
            if (remaining_.compare_exchange_weak(
                    cur, cur + 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
        return false;
    }

    void complete_one() noexcept {
        if (remaining_.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
            finish();
        }
    }

    void finish() noexcept {
        parent_stop_cb_.reset();
        const auto w = static_cast<Outcome>(winner_.load(std::memory_order_acquire));
        switch (w) {
            case Outcome::value: {
                auto v = val_.take();
                std::apply(
                    [this](auto&&... xs) noexcept {
                        ::sluice::execution::set_value(
                            std::move(rcvr_), std::forward<decltype(xs)>(xs)...);
                    },
                    std::move(v));
                break;
            }
            case Outcome::error:
                err_.visit([this](auto&& e) noexcept {
                    ::sluice::execution::set_error(
                        std::move(rcvr_), std::forward<decltype(e)>(e));
                });
                break;
            case Outcome::timeout:
                ::sluice::execution::set_error(std::move(rcvr_), Error::timeout);
                break;
            case Outcome::stopped:
            case Outcome::none:
                ::sluice::execution::set_stopped(std::move(rcvr_));
                break;
        }
    }

    Rcvr                    rcvr_;
    inplace_stop_source     stop_src_{};
    SLUICE_EXEC_NO_UNIQUE_ADDRESS StopCallbackSlot<ParentST, ForwardStop> parent_stop_cb_{};
    SlotStorage<ValTuple>   val_{};
    ErrorStorage<ErrorList> err_{};
    std::atomic<uint32_t>   remaining_{3u};
    std::atomic<uint8_t>    winner_{0u};
    ChildOp                 child_op_;
    TimerOp                 timer_op_;
};

template <typename PrevSndr>
class WithTimeoutSender {
public:
    using sender_concept = sender_t;

    WithTimeoutSender(PrevSndr prev,
                      slc_engine_t eng,
                      uint64_t timeout_ms,
                      TimerScheduleOpts opts) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr>)
        : prev_(std::move(prev)), eng_(eng), timeout_ms_(timeout_ms), opts_(opts) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using ChildEnv = OverrideStopTokenEnv<std::remove_cvref_t<Env>>;
        using PrevSigs = CompletionSigsOf<PrevSndr, ChildEnv>;
        using WithErr  = typename SigListAppendUnique<PrevSigs, set_error_t(Error)>::type;
        return typename SigListAppendUnique<WithErr, set_stopped_t()>::type{};
    }

    template <receiver R>
    [[nodiscard]] WithTimeoutOp<PrevSndr, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return WithTimeoutOp<PrevSndr, std::remove_cvref_t<R>>(
            std::move(prev_), eng_, timeout_ms_, opts_, std::forward<R>(r));
    }

private:
    PrevSndr          prev_;
    slc_engine_t      eng_ = nullptr;
    uint64_t          timeout_ms_ = 0u;
    TimerScheduleOpts opts_{};
};

struct WithTimeoutAdaptor {
    slc_engine_t      eng = nullptr;
    uint64_t          timeout_ms = 0u;
    TimerScheduleOpts opts{};

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, const WithTimeoutAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
        return WithTimeoutSender<std::remove_cvref_t<S>>(
            std::forward<S>(sndr), ad.eng, ad.timeout_ms, ad.opts);
    }
};

#endif // defined(SLC_ABI_VERSION_1_7)

// --- when_any (variadic N >= 2, zero-alloc, first-winner wins + cancels siblings) ---

template <typename Acc, typename... Ts>
struct UniqueTypeListImpl {
    using type = Acc;
};

template <typename Acc, typename Head, typename... Tail>
struct UniqueTypeListImpl<Acc, Head, Tail...>
    : UniqueTypeListImpl<typename TypeListAppendUnique<Acc, Head>::type, Tail...> {};

template <typename Rcvr, typename IndexSeq, typename... Sndrs>
class WhenAnyOp;

template <typename Rcvr, std::size_t... Is, typename... Sndrs>
class WhenAnyOp<Rcvr, std::index_sequence<Is...>, Sndrs...> {
    using ParentEnv     = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ParentST      = stop_token_of_t<ParentEnv>;
    using ChildEnv      = OverrideStopTokenEnv<ParentEnv>;
    using AllChildSigs  = typename SigListMergeAll<CompletionSigsOf<Sndrs, ChildEnv>...>::type;
    using ValueList     = typename UniqueTypeListImpl<TypeList<>, ValueTupleOf<Sndrs, ChildEnv>...>::type;
    using ErrorList     = typename ErrorTypesOfSigs<AllChildSigs>::type;

    enum class WinnerKind : uint8_t { none = 0u, value = 1u, error = 2u };

    struct ForwardStop {
        WhenAnyOp* op;
        void operator()() const noexcept {
            if (op->try_pin()) {
                (void)op->stop_src_.request_stop();
                op->complete_one();
            }
        }
    };

    template <std::size_t I>
    struct ChildReceiver {
        using receiver_concept = receiver_t;
        WhenAnyOp* op;

        [[nodiscard]] constexpr ChildEnv get_env() const noexcept {
            return ChildEnv{op->stop_src_.get_token(), ::sluice::execution::get_env(op->rcvr_)};
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            using MyTuple = ValueTupleOf<std::tuple_element_t<I, std::tuple<Sndrs...>>, ChildEnv>;
            uint8_t expected = 0u;
            if (op->winner_kind_.compare_exchange_strong(
                    expected, static_cast<uint8_t>(WinnerKind::value),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                op->win_val_.emplace(MyTuple(std::forward<Args>(args)...));
                (void)op->stop_src_.request_stop();
            }
            op->complete_one();
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            uint8_t expected = 0u;
            if (op->winner_kind_.compare_exchange_strong(
                    expected, static_cast<uint8_t>(WinnerKind::error),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                op->win_err_.emplace(std::forward<E>(e));
                (void)op->stop_src_.request_stop();
            }
            op->complete_one();
        }

        void set_stopped() && noexcept {
            op->complete_one();
        }
    };

    template <std::size_t I>
    using ChildOpT = decltype(
        connect(std::declval<std::tuple_element_t<I, std::tuple<Sndrs...>>>(),
                std::declval<ChildReceiver<I>>()));

    using OpsPack = ImmovableOpPack<std::index_sequence<Is...>, ChildOpT<Is>...>;

public:
    using operation_state_concept = operation_state_t;

    WhenAnyOp(std::tuple<Sndrs...>&& sndrs, Rcvr&& rcvr) noexcept
        : rcvr_(std::move(rcvr)),
          ops_([this, &sndrs]() noexcept {
              return connect(std::get<Is>(std::move(sndrs)), ChildReceiver<Is>{this});
          }...) {}

    WhenAnyOp(const WhenAnyOp&) = delete;
    WhenAnyOp& operator=(const WhenAnyOp&) = delete;
    WhenAnyOp(WhenAnyOp&&) = delete;
    WhenAnyOp& operator=(WhenAnyOp&&) = delete;

    void start() noexcept {
        const auto parent_st = get_stop_token(get_env(rcvr_));
        parent_stop_cb_.emplace(parent_st, ForwardStop{this});
        (::sluice::execution::start(ops_.template get<Is>()), ...);
        complete_one();
    }

private:
    bool try_pin() noexcept {
        uint32_t cur = remaining_.load(std::memory_order_acquire);
        while (cur > 0u) {
            if (remaining_.compare_exchange_weak(
                    cur, cur + 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
        return false;
    }

    void complete_one() noexcept {
        if (remaining_.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
            finish();
        }
    }

    void finish() noexcept {
        parent_stop_cb_.reset();
        const auto wk = static_cast<WinnerKind>(winner_kind_.load(std::memory_order_acquire));
        if (wk == WinnerKind::value) {
            win_val_.visit([this](auto&& tup) noexcept {
                std::apply(
                    [this](auto&&... xs) noexcept {
                        ::sluice::execution::set_value(
                            std::move(rcvr_), std::forward<decltype(xs)>(xs)...);
                    },
                    std::forward<decltype(tup)>(tup));
            });
            return;
        }
        if (wk == WinnerKind::error) {
            win_err_.visit([this](auto&& err) noexcept {
                ::sluice::execution::set_error(
                    std::move(rcvr_), std::forward<decltype(err)>(err));
            });
            return;
        }
        ::sluice::execution::set_stopped(std::move(rcvr_));
    }

    Rcvr                    rcvr_;
    inplace_stop_source     stop_src_{};
    SLUICE_EXEC_NO_UNIQUE_ADDRESS StopCallbackSlot<ParentST, ForwardStop> parent_stop_cb_{};
    ErrorStorage<ValueList> win_val_{};
    ErrorStorage<ErrorList> win_err_{};
    std::atomic<uint32_t>   remaining_{static_cast<uint32_t>(sizeof...(Sndrs) + 1u)};
    std::atomic<uint8_t>    winner_kind_{0u};
    OpsPack                 ops_;
};

template <typename... Sndrs>
class WhenAnySender {
public:
    using sender_concept = sender_t;

    explicit WhenAnySender(Sndrs... sndrs) noexcept(
        (std::is_nothrow_move_constructible_v<Sndrs> && ...))
        : sndrs_(std::move(sndrs)...) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using ChildEnv = OverrideStopTokenEnv<std::remove_cvref_t<Env>>;
        using AllChildSigs = typename SigListMergeAll<CompletionSigsOf<Sndrs, ChildEnv>...>::type;
        return typename SigListAppendUnique<AllChildSigs, set_stopped_t()>::type{};
    }

    template <receiver R>
    [[nodiscard]] auto connect(R&& r) && noexcept
        -> WhenAnyOp<std::remove_cvref_t<R>, std::index_sequence_for<Sndrs...>, Sndrs...> {
        return WhenAnyOp<std::remove_cvref_t<R>, std::index_sequence_for<Sndrs...>, Sndrs...>(
            std::move(sndrs_), std::forward<R>(r));
    }

private:
    std::tuple<Sndrs...> sndrs_;
};

} // namespace detail

template <typename... Ts>
[[nodiscard]] inline detail::JustSender<std::decay_t<Ts>...> just(Ts&&... vals) noexcept(
    (std::is_nothrow_constructible_v<std::decay_t<Ts>, Ts&&> && ...)) {
    return detail::JustSender<std::decay_t<Ts>...>(std::forward<Ts>(vals)...);
}

template <typename E>
[[nodiscard]] inline detail::JustErrorSender<std::decay_t<E>> just_error(E&& err) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<E>, E&&>) {
    return detail::JustErrorSender<std::decay_t<E>>(std::forward<E>(err));
}

[[nodiscard]] inline constexpr detail::JustStoppedSender just_stopped() noexcept {
    return detail::JustStoppedSender{};
}

template <sender S, typename Fn>
[[nodiscard]] inline detail::LetErrorSender<std::remove_cvref_t<S>, std::decay_t<Fn>> let_error(
    S&& sndr, Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::LetErrorSender<std::remove_cvref_t<S>, std::decay_t<Fn>>(
        std::forward<S>(sndr), std::forward<Fn>(fn));
}

template <typename Fn>
[[nodiscard]] inline detail::LetErrorAdaptor<std::decay_t<Fn>> let_error(Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::LetErrorAdaptor<std::decay_t<Fn>>{std::forward<Fn>(fn)};
}

template <sender S, typename Fn>
[[nodiscard]] inline detail::LetStoppedSender<std::remove_cvref_t<S>, std::decay_t<Fn>> let_stopped(
    S&& sndr, Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    static_assert(std::is_nothrow_invocable_v<std::decay_t<Fn>>,
                  "sluice::execution::let_stopped callable must be noexcept()");
    return detail::LetStoppedSender<std::remove_cvref_t<S>, std::decay_t<Fn>>(
        std::forward<S>(sndr), std::forward<Fn>(fn));
}

template <typename Fn>
[[nodiscard]] inline detail::LetStoppedAdaptor<std::decay_t<Fn>> let_stopped(Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::LetStoppedAdaptor<std::decay_t<Fn>>{std::forward<Fn>(fn)};
}

template <sender S>
[[nodiscard]] inline detail::StoppedAsExpectedSender<std::remove_cvref_t<S>> stopped_as_expected(
    S&& sndr) noexcept(std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
    return detail::StoppedAsExpectedSender<std::remove_cvref_t<S>>(std::forward<S>(sndr));
}

[[nodiscard]] inline constexpr detail::StoppedAsExpectedAdaptor stopped_as_expected() noexcept {
    return detail::StoppedAsExpectedAdaptor{};
}

template <sender S, typename Fn>
[[nodiscard]] inline detail::BulkSender<std::remove_cvref_t<S>, std::decay_t<Fn>, false> bulk(
    S&& sndr, Engine& eng, std::size_t shape, Fn&& fn, std::size_t chunks = 0u) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::BulkSender<std::remove_cvref_t<S>, std::decay_t<Fn>, false>(
        std::forward<S>(sndr), eng.native_handle(), shape, chunks, std::forward<Fn>(fn));
}

template <typename Fn>
[[nodiscard]] inline detail::BulkAdaptor<std::decay_t<Fn>, false> bulk(
    Engine& eng, std::size_t shape, Fn&& fn, std::size_t chunks = 0u) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::BulkAdaptor<std::decay_t<Fn>, false>{
        eng.native_handle(), shape, chunks, std::forward<Fn>(fn)};
}

template <sender S, typename Fn>
[[nodiscard]] inline detail::BulkSender<std::remove_cvref_t<S>, std::decay_t<Fn>, true> bulk_chunked(
    S&& sndr, Engine& eng, std::size_t shape, Fn&& fn, std::size_t chunks = 0u) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::BulkSender<std::remove_cvref_t<S>, std::decay_t<Fn>, true>(
        std::forward<S>(sndr), eng.native_handle(), shape, chunks, std::forward<Fn>(fn));
}

template <typename Fn>
[[nodiscard]] inline detail::BulkAdaptor<std::decay_t<Fn>, true> bulk_chunked(
    Engine& eng, std::size_t shape, Fn&& fn, std::size_t chunks = 0u) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::BulkAdaptor<std::decay_t<Fn>, true>{
        eng.native_handle(), shape, chunks, std::forward<Fn>(fn)};
}

#if defined(SLC_ABI_VERSION_1_7)
template <sender S>
[[nodiscard]] inline detail::WithTimeoutSender<std::remove_cvref_t<S>> with_timeout(
    S&& sndr, Engine& eng, uint64_t timeout_ms, TimerScheduleOpts opts = {}) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
    return detail::WithTimeoutSender<std::remove_cvref_t<S>>(
        std::forward<S>(sndr), eng.native_handle(), timeout_ms, opts);
}

[[nodiscard]] inline detail::WithTimeoutAdaptor with_timeout(
    Engine& eng, uint64_t timeout_ms, TimerScheduleOpts opts = {}) noexcept {
    return detail::WithTimeoutAdaptor{eng.native_handle(), timeout_ms, opts};
}
#endif // defined(SLC_ABI_VERSION_1_7)

template <sender S0, sender S1, sender... Rest>
[[nodiscard]] inline detail::WhenAnySender<
    std::remove_cvref_t<S0>, std::remove_cvref_t<S1>, std::remove_cvref_t<Rest>...>
when_any(S0&& s0, S1&& s1, Rest&&... rest) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S0>, S0&&> &&
    std::is_nothrow_constructible_v<std::remove_cvref_t<S1>, S1&&> &&
    (std::is_nothrow_constructible_v<std::remove_cvref_t<Rest>, Rest&&> && ...)) {
    return detail::WhenAnySender<
        std::remove_cvref_t<S0>, std::remove_cvref_t<S1>, std::remove_cvref_t<Rest>...>(
        std::forward<S0>(s0), std::forward<S1>(s1), std::forward<Rest>(rest)...);
}


} // namespace execution
} // namespace sluice

#endif // SLUICE_EXECUTION_COMBINATORS_HPP
