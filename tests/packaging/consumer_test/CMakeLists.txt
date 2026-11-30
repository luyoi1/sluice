cmake_minimum_required(VERSION 3.20)
project(sluice_consumer_test LANGUAGES C CXX)

option(ENABLE_ASIO "Build C++20 Standalone Asio consumer test" OFF)

find_package(Sluice CONFIG REQUIRED)

add_executable(consumer_c99 consumer_c99.c)
target_link_libraries(consumer_c99 PRIVATE Sluice::sluice)
set_target_properties(consumer_c99 PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
target_compile_options(consumer_c99 PRIVATE -Wall -Wextra -Wpedantic -Werror)

add_executable(consumer_cxx17 consumer_cxx17.cc)
target_link_libraries(consumer_cxx17 PRIVATE Sluice::sluice)
set_target_properties(consumer_cxx17 PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(consumer_cxx17 PRIVATE -Wall -Wextra -Wpedantic -Werror)

if(ENABLE_ASIO)
    find_package(asio CONFIG REQUIRED)
    add_executable(consumer_asio consumer_asio.cc)
    target_link_libraries(consumer_asio PRIVATE Sluice::sluice asio::asio)
    set_target_properties(consumer_asio PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(consumer_asio PRIVATE -Wall -Wextra -Wpedantic -Werror)
endif()
