cmake_minimum_required(VERSION 3.20)
project(sluice_c_only_consumer LANGUAGES C)

find_package(Sluice CONFIG REQUIRED COMPONENTS C)

if(MSVC)
    set(C_ONLY_WARN /W4 /WX /D_CRT_SECURE_NO_WARNINGS)
else()
    set(C_ONLY_WARN -Wall -Wextra -Wpedantic -Werror)
endif()

add_executable(consumer_c_only ../consumer_test/consumer_c99.c)
target_link_libraries(consumer_c_only PRIVATE Sluice::c)
set_target_properties(consumer_c_only PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
target_compile_options(consumer_c_only PRIVATE ${C_ONLY_WARN})
