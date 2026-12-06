cmake_minimum_required(VERSION 3.20)
project(sluice_consumer_test LANGUAGES C CXX)

option(ENABLE_ASIO "Build C++20 Standalone Asio consumer test" OFF)

find_package(Sluice CONFIG REQUIRED)
if(NOT ENABLE_ASIO AND TARGET Sluice::asio)
    message(FATAL_ERROR "Sluice::asio must not be defined unless COMPONENTS Asio is requested")
endif()

find_package(Sluice CONFIG REQUIRED COMPONENTS C CXX)
if(NOT Sluice_c_FOUND OR NOT Sluice_cxx_FOUND)
    message(FATAL_ERROR "Sluice components C and CXX must be reported found")
endif()

if(NOT ENABLE_ASIO)
    find_package(Sluice CONFIG REQUIRED OPTIONAL_COMPONENTS Asio)
    if(NOT Sluice_FOUND)
        message(FATAL_ERROR "find_package(Sluice OPTIONAL_COMPONENTS Asio) must succeed")
    endif()
    if(NOT TARGET asio::asio AND (Sluice_Asio_FOUND OR TARGET Sluice::asio))
        message(FATAL_ERROR "Sluice::asio must not be created when asio::asio is absent")
    endif()
endif()

if(MSVC)
    set(CONS_COMMON_WARN /W4 /WX /wd4324 /D_CRT_SECURE_NO_WARNINGS)
    set(CONS_NOEXCEPT_FLAGS /W4 /WX /wd4324 /EHs-c- /GR- /D_HAS_EXCEPTIONS=0 /D_CRT_SECURE_NO_WARNINGS)
else()
    set(CONS_COMMON_WARN -Wall -Wextra -Wpedantic -Werror)
    set(CONS_NOEXCEPT_FLAGS -Wall -Wextra -Wpedantic -Werror -fno-exceptions -fno-rtti)
endif()

add_executable(consumer_c99 consumer_c99.c)
target_link_libraries(consumer_c99 PRIVATE Sluice::sluice)
set_target_properties(consumer_c99 PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
target_compile_options(consumer_c99 PRIVATE ${CONS_COMMON_WARN})

add_executable(consumer_cxx17 consumer_cxx17.cc)
target_link_libraries(consumer_cxx17 PRIVATE Sluice::sluice)
set_target_properties(consumer_cxx17 PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(consumer_cxx17 PRIVATE ${CONS_COMMON_WARN})

add_executable(consumer_target_c consumer_c99.c)
target_link_libraries(consumer_target_c PRIVATE Sluice::c)
target_compile_options(consumer_target_c PRIVATE ${CONS_COMMON_WARN})

add_executable(consumer_target_cxx17 consumer_cxx_v2.cc)
target_link_libraries(consumer_target_cxx17 PRIVATE Sluice::cxx)
set_target_properties(consumer_target_cxx17 PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(consumer_target_cxx17 PRIVATE ${CONS_NOEXCEPT_FLAGS})
target_compile_definitions(consumer_target_cxx17 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)

add_executable(consumer_target_cxx20 consumer_cxx_v2.cc)
target_link_libraries(consumer_target_cxx20 PRIVATE Sluice::cxx)
set_target_properties(consumer_target_cxx20 PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(consumer_target_cxx20 PRIVATE ${CONS_NOEXCEPT_FLAGS})
target_compile_definitions(consumer_target_cxx20 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)

add_executable(consumer_target_cxx_exceptions consumer_cxx_exceptions.cc)
target_link_libraries(consumer_target_cxx_exceptions PRIVATE Sluice::cxx)
set_target_properties(consumer_target_cxx_exceptions PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(consumer_target_cxx_exceptions PRIVATE
    ${CONS_COMMON_WARN}
    $<$<BOOL:${MSVC}>:/EHsc>
)

if(ENABLE_ASIO)
    find_package(asio CONFIG REQUIRED)
    add_executable(consumer_asio consumer_asio.cc)
    target_link_libraries(consumer_asio PRIVATE Sluice::sluice asio::asio)
    set_target_properties(consumer_asio PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(consumer_asio PRIVATE ${CONS_COMMON_WARN})

    find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
    if(NOT Sluice_Asio_FOUND OR NOT TARGET Sluice::asio)
        message(FATAL_ERROR "Sluice::asio component target must be created when Asio is requested")
    endif()
    add_executable(consumer_target_asio consumer_asio.cc)
    target_link_libraries(consumer_target_asio PRIVATE Sluice::asio)
    set_target_properties(consumer_target_asio PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(consumer_target_asio PRIVATE ${CONS_COMMON_WARN})
endif()
