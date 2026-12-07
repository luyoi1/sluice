cmake_minimum_required(VERSION 3.20)
project(sluice_consumer_no_asio_probe LANGUAGES C CXX)

# Pure C / CXX consumer: MUST NEVER probe asio-config.cmake even when a poisoned
# asio_DIR is present in CMAKE_PREFIX_PATH / -Dasio_DIR.
find_package(Sluice CONFIG REQUIRED)
if(TARGET Sluice::asio)
    message(FATAL_ERROR "Sluice::asio must not be created for default find_package(Sluice)")
endif()
if(TARGET asio::asio)
    message(FATAL_ERROR "asio::asio must not be created for default find_package(Sluice)")
endif()

find_package(Sluice CONFIG REQUIRED COMPONENTS C CXX)
if(NOT Sluice_c_FOUND OR NOT Sluice_cxx_FOUND)
    message(FATAL_ERROR "Sluice C and CXX components must be found")
endif()
if(TARGET Sluice::asio)
    message(FATAL_ERROR "Sluice::asio must not be created for COMPONENTS C CXX")
endif()
if(TARGET asio::asio)
    message(FATAL_ERROR "asio::asio must not be created for COMPONENTS C CXX")
endif()

add_executable(consumer_no_asio_c main_c.c)
target_link_libraries(consumer_no_asio_c PRIVATE Sluice::c)

add_executable(consumer_no_asio_cxx main_cxx.cc)
target_link_libraries(consumer_no_asio_cxx PRIVATE Sluice::cxx)
set_target_properties(consumer_no_asio_cxx PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
