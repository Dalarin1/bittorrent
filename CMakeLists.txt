cmake_minimum_required(VERSION 3.20)
project(bittorrent_client LANGUAGES CXX)

find_package(OpenSSL REQUIRED COMPONENTS SSL Crypto)
set(THREADS_PREFER_PTHREAD_FLAG TRUE)
find_package(Threads REQUIRED)
set(CMAKE_CXX_EXTENSIONS OFF)

option(BITTORRENT_SANITIZERS "Enable AddressSanitizer and UndefinedBehaviorSanitizer" OFF)

add_library(bundled_utp STATIC
    third_party/libutp/utp_api.cpp
    third_party/libutp/utp_callbacks.cpp
    third_party/libutp/utp_hash.cpp
    third_party/libutp/utp_internal.cpp
    third_party/libutp/utp_packedsockaddr.cpp
    third_party/libutp/utp_utils.cpp
)
target_include_directories(bundled_utp PUBLIC "${PROJECT_SOURCE_DIR}/third_party/libutp")
if(WIN32)
    target_sources(bundled_utp PRIVATE third_party/libutp/libutp_inet_ntop.cpp)
    target_compile_definitions(bundled_utp PRIVATE WIN32 NOMINMAX _CRT_SECURE_NO_WARNINGS)
    target_link_libraries(bundled_utp PRIVATE ws2_32)
else()
    target_compile_definitions(bundled_utp PRIVATE POSIX)
endif()

add_library(client_core STATIC
    include/async.cpp
    include/bencode.cpp
    include/magnet.cpp
    include/dht_client.cpp
    include/protocol.cpp
    include/peer_encryption.cpp
    include/peer_listener.cpp
    include/peer_wire.cpp
    include/tracker.cpp
    include/torrent.cpp
    include/torrent_storage.cpp
    include/udp_tracker.cpp
    include/utp_transport.cpp
)
target_include_directories(client_core PUBLIC "${PROJECT_SOURCE_DIR}/include")
target_compile_definitions(client_core PUBLIC ASIO_STANDALONE)
target_compile_features(client_core PUBLIC cxx_std_20)
target_link_libraries(client_core PUBLIC OpenSSL::SSL OpenSSL::Crypto Threads::Threads PRIVATE bundled_utp)
if(MSVC)
    target_compile_options(client_core PUBLIC /utf-8 /bigobj)
endif()
if(WIN32)
    target_compile_definitions(client_core PUBLIC NOMINMAX WIN32_LEAN_AND_MEAN _WIN32_WINNT=0x0A00 SPDLOG_WCHAR_FILENAMES)
    target_compile_definitions(client_core PRIVATE WIN32)
    target_link_libraries(client_core PUBLIC ws2_32 mswsock)
endif()

if(BITTORRENT_SANITIZERS)
    if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux" OR NOT CMAKE_CXX_COMPILER_ID MATCHES "^(GNU|Clang)$")
        message(FATAL_ERROR "BITTORRENT_SANITIZERS requires GCC or Clang on Linux")
    endif()
    target_compile_options(client_core PUBLIC
        -fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer)
    target_link_options(client_core PUBLIC -fsanitize=address,undefined)
endif()

add_executable(main src/main.cpp)
target_link_libraries(main PRIVATE client_core)

include(CTest)
if(BUILD_TESTING AND (WIN32 OR CMAKE_SYSTEM_NAME STREQUAL "Linux"))
    find_package(Python3 REQUIRED COMPONENTS Interpreter)
    foreach(target IN ITEMS storage_test test_state_files)
        add_executable(${target} "tests/${target}.cpp")
        target_link_libraries(${target} PRIVATE client_core)
    endforeach()

    foreach(test IN ITEMS storage_test test_state_files)
        add_test(NAME bittorrent.${test}
            COMMAND "${Python3_EXECUTABLE}" "${PROJECT_SOURCE_DIR}/tests/run_fixture.py"
                storage "$<TARGET_FILE:${test}>")
        set_tests_properties(bittorrent.${test} PROPERTIES TIMEOUT 15)
    endforeach()

endif()

if(BUILD_TESTING AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
    foreach(target IN ITEMS test_http race_test)
        add_executable(${target} "tests/${target}.cpp")
        target_link_libraries(${target} PRIVATE client_core)
    endforeach()

    foreach(scenario IN ITEMS dht trackers selection no_loopback peer_limits transfer_limits log_rotation unchoke_policy utp_transport)
        add_test(NAME bittorrent.p2.${scenario}
            COMMAND "${CMAKE_COMMAND}" -E env "SHITTER_BIN=$<TARGET_FILE:main>"
                "${Python3_EXECUTABLE}" -B "${PROJECT_SOURCE_DIR}/tests/test_p2.py" "${scenario}")
        set_tests_properties(bittorrent.p2.${scenario} PROPERTIES TIMEOUT 35)
    endforeach()

    add_test(NAME bittorrent.magnet
        COMMAND "${CMAKE_COMMAND}" -E env "SHITTER_BIN=$<TARGET_FILE:main>"
            "${Python3_EXECUTABLE}" -B "${PROJECT_SOURCE_DIR}/tests/test_magnet.py")
    set_tests_properties(bittorrent.magnet PROPERTIES TIMEOUT 35)

    add_test(NAME bittorrent.integration
        COMMAND "${CMAKE_COMMAND}" -E env "SHITTER_BIN=$<TARGET_FILE:main>"
            "${Python3_EXECUTABLE}" -u "${PROJECT_SOURCE_DIR}/tests/itest.py")
    set_tests_properties(bittorrent.integration PROPERTIES TIMEOUT 150)

    add_test(NAME bittorrent.announce_cli
        COMMAND "${CMAKE_COMMAND}" -E env "SHITTER_BIN=$<TARGET_FILE:main>"
            "${Python3_EXECUTABLE}" -B "${PROJECT_SOURCE_DIR}/tests/test_announce_cli.py")
    set_tests_properties(bittorrent.announce_cli PROPERTIES TIMEOUT 40)

    add_test(NAME bittorrent.shutdown
        COMMAND "${CMAKE_COMMAND}" -E env "SHITTER_BIN=$<TARGET_FILE:main>"
            "${Python3_EXECUTABLE}" -B "${PROJECT_SOURCE_DIR}/tests/test_shutdown.py")
    set_tests_properties(bittorrent.shutdown PROPERTIES TIMEOUT 35)

    foreach(scenario IN ITEMS window choke disconnect bad_hash timeout)
        add_test(NAME bittorrent.blocks.${scenario}
            COMMAND "${CMAKE_COMMAND}" -E env "SHITTER_BIN=$<TARGET_FILE:main>"
                "${Python3_EXECUTABLE}" -B "${PROJECT_SOURCE_DIR}/tests/test_block_requests.py"
                "${scenario}")
        set_tests_properties(bittorrent.blocks.${scenario} PROPERTIES TIMEOUT 65)
    endforeach()

    add_test(NAME bittorrent.metainfo
        COMMAND "${Python3_EXECUTABLE}" -B "${PROJECT_SOURCE_DIR}/tests/test_metainfo.py"
            "$<TARGET_FILE:main>")
    set_tests_properties(bittorrent.metainfo PROPERTIES TIMEOUT 20)

    add_test(NAME bittorrent.layout
        COMMAND "${Python3_EXECUTABLE}" -B "${PROJECT_SOURCE_DIR}/tests/test_layout.py"
            "$<TARGET_FILE:main>")
    set_tests_properties(bittorrent.layout PROPERTIES TIMEOUT 20)

    add_test(NAME bittorrent.race COMMAND race_test)
    set_tests_properties(bittorrent.race PROPERTIES TIMEOUT 5)

    find_program(OPENSSL_TEST_EXECUTABLE openssl REQUIRED)
    foreach(mode IN ITEMS split length chunked short_length short_chunk conflicting long_header long_body
                          tls_trusted tls_untrusted tls_wrong_name)
        add_test(NAME bittorrent.http.${mode}
            COMMAND "${Python3_EXECUTABLE}" "${PROJECT_SOURCE_DIR}/tests/run_fixture.py"
                "${mode}" "$<TARGET_FILE:test_http>" "${OPENSSL_TEST_EXECUTABLE}")
        set_tests_properties(bittorrent.http.${mode} PROPERTIES TIMEOUT 15)
    endforeach()
endif()
