cmake_minimum_required(VERSION 3.20)
project(sluice_conan_test_package LANGUAGES C CXX)

find_package(Sluice CONFIG REQUIRED COMPONENTS c cxx)

add_executable(test_package test_package.cc)
target_link_libraries(test_package PRIVATE Sluice::c Sluice::cxx)
set_target_properties(test_package PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
if(MSVC)
    target_compile_options(test_package PRIVATE /W4 /WX /EHs-c- /GR- /D_HAS_EXCEPTIONS=0)
else()
    target_compile_options(test_package PRIVATE -Wall -Wextra -Wpedantic -Werror -fno-exceptions -fno-rtti)
endif()
target_compile_definitions(test_package PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
