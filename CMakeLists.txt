cmake_minimum_required(VERSION 3.20)
project(bittorrent_client LANGUAGES CXX)

find_package(OpenSSL REQUIRED COMPONENTS SSL Crypto)
set(THREADS_PREFER_PTHREAD_FLAG TRUE)
find_package(Threads REQUIRED)

# The repository includes standalone Asio and header-only spdlog with fmt.
add_library(vendored_headers INTERFACE)
target_include_directories(vendored_headers INTERFACE
    "${PROJECT_SOURCE_DIR}/include"
)
target_compile_definitions(vendored_headers INTERFACE ASIO_STANDALONE)

add_executable(main
    src/main.cpp
    include/async.cpp
    include/bencode.cpp
    include/protocol.cpp
    include/sender.cpp
    include/torrent.cpp
)
set_target_properties(main PROPERTIES CXX_EXTENSIONS OFF)
target_compile_features(main PRIVATE cxx_std_20)
target_link_libraries(main PRIVATE
    vendored_headers
    OpenSSL::SSL
    OpenSSL::Crypto
    Threads::Threads
)
if(WIN32)
    target_link_libraries(main PRIVATE ws2_32 mswsock)
endif()

include(CTest)
if(BUILD_TESTING AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
    find_package(Python3 REQUIRED COMPONENTS Interpreter)
    add_test(NAME bittorrent.integration
        COMMAND "${CMAKE_COMMAND}" -E env "SHITTER_BIN=$<TARGET_FILE:main>"
            "${Python3_EXECUTABLE}" -u "${PROJECT_SOURCE_DIR}/shitter-fixes/tests/itest.py"
    )
    set_tests_properties(bittorrent.integration PROPERTIES RUN_SERIAL TRUE TIMEOUT 150)
endif()
