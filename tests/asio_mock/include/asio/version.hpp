#ifndef ASIO_VERSION_HPP
#define ASIO_VERSION_HPP

// Clean-room offline test shim reporting Standalone Asio 1.38.2 (103802).
// FOR TESTS ONLY - never installed, never exported.
#define ASIO_VERSION 103802
#define SLUICE_INTERNAL_ASIO_MOCK 1
#if !defined(SLUICE_ASIO_DISABLE_LEGACY_DEFERRED_ADAPTER)
#  define SLUICE_ASIO_DISABLE_LEGACY_DEFERRED_ADAPTER 1
#endif

#if !defined(ASIO_HAS_CO_AWAIT)
#  if (defined(__cpp_impl_coroutine) && __cpp_impl_coroutine >= 201902L) || \
      (defined(__cplusplus) && __cplusplus >= 202002L)
#    if defined(__has_include)
#      if __has_include(<coroutine>)
#        define ASIO_HAS_CO_AWAIT 1
#      endif
#    endif
#  endif
#endif

#if !defined(ASIO_NO_TYPEID)
#  if !defined(__cpp_rtti) && !defined(__GXX_RTTI) && !defined(_CPPRTTI)
#    define ASIO_NO_TYPEID 1
#  endif
#endif

#endif // ASIO_VERSION_HPP
