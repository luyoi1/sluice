cmake_minimum_required(VERSION 3.20)
project(sluice_consumer_asio_include_only LANGUAGES CXX)

# Intentionally NEVER calls find_package(asio ...) — relies strictly on
# find_package(Sluice CONFIG REQUIRED COMPONENTS Asio) + SLUICE_ASIO_INCLUDE_DIR.
find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
if(NOT Sluice_Asio_FOUND OR NOT TARGET Sluice::asio)
    message(FATAL_ERROR "Sluice::asio component target must be available via SLUICE_ASIO_INCLUDE_DIR")
endif()

if(MSVC)
    set(CONS_WARN /W4 /WX /wd4324 /EHsc /D_CRT_SECURE_NO_WARNINGS)
else()
    set(CONS_WARN -Wall -Wextra -Wpedantic -Werror)
endif()

add_executable(consumer_asio_inc_cxx17 consumer_asio_inc.cc)
target_link_libraries(consumer_asio_inc_cxx17 PRIVATE Sluice::asio)
set_target_properties(consumer_asio_inc_cxx17 PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(consumer_asio_inc_cxx17 PRIVATE ${CONS_WARN})

add_executable(consumer_asio_inc_cxx20 consumer_asio_inc.cc)
target_link_libraries(consumer_asio_inc_cxx20 PRIVATE Sluice::asio)
set_target_properties(consumer_asio_inc_cxx20 PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(consumer_asio_inc_cxx20 PRIVATE ${CONS_WARN})
target_compile_definitions(consumer_asio_inc_cxx20 PRIVATE SLUICE_REQUIRE_CO_AWAIT=1)
