cmake_minimum_required(VERSION 3.24)

if(POLICY CMP0167)
  cmake_policy(SET CMP0167 NEW)
endif()

project(
  FluxGate
  VERSION 0.1.0
  LANGUAGES CXX
)

option(FLUXGATE_WARNINGS_AS_ERRORS "Treat compiler warnings as errors" ON)
option(FLUXGATE_ENABLE_SANITIZERS "Enable AddressSanitizer and UndefinedBehaviorSanitizer" OFF)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)
find_package(Boost 1.80 REQUIRED)
find_package(nlohmann_json 3.11 REQUIRED)

add_library(fluxgate_options INTERFACE)
target_compile_features(fluxgate_options INTERFACE cxx_std_20)
target_compile_definitions(fluxgate_options INTERFACE BOOST_ASIO_NO_DEPRECATED)

if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
  target_compile_options(
    fluxgate_options
    INTERFACE
      -Wall
      -Wextra
      -Wpedantic
      -Wconversion
  )
  if(FLUXGATE_WARNINGS_AS_ERRORS)
    target_compile_options(fluxgate_options INTERFACE -Werror)
  endif()
endif()

if(FLUXGATE_ENABLE_SANITIZERS)
  if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(
      fluxgate_options
      INTERFACE
        -fsanitize=address,undefined
        -fno-omit-frame-pointer
    )
    target_link_options(
      fluxgate_options
      INTERFACE
        -fsanitize=address,undefined
    )
  else()
    message(FATAL_ERROR "FLUXGATE_ENABLE_SANITIZERS is only supported on Clang and GCC.")
  endif()
endif()

add_library(
  fluxgate_core STATIC
  src/ac_redactor.cpp
  src/admission.cpp
  src/config.cpp
  src/header_budget.cpp
  src/lifecycle.cpp
  src/server.cpp
  src/session.cpp
  src/sse_framer.cpp
  src/sse_redactor.cpp
  src/stats.cpp
  src/version.cpp
)
target_include_directories(
  fluxgate_core
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
)
target_link_libraries(
  fluxgate_core
  PUBLIC
    Boost::headers
    nlohmann_json::nlohmann_json
    Threads::Threads
  PRIVATE
    fluxgate_options
)

add_executable(fluxgate src/main.cpp)
target_link_libraries(
  fluxgate
  PRIVATE
    fluxgate_core
    fluxgate_options
)

include(CTest)

if(BUILD_TESTING)
  find_package(GTest REQUIRED)
  include(GoogleTest)
  find_package(Python3 3.9 REQUIRED COMPONENTS Interpreter)

  add_executable(
    fluxgate_tests
    tests/ac_redactor_test.cpp
    tests/admission_test.cpp
    tests/config_test.cpp
    tests/header_budget_test.cpp
    tests/lifecycle_test.cpp
    tests/smoke_test.cpp
    tests/sse_framer_test.cpp
  )
  target_link_libraries(
    fluxgate_tests
    PRIVATE
      fluxgate_core
      fluxgate_options
      GTest::gtest_main
  )

  gtest_discover_tests(
    fluxgate_tests
    DISCOVERY_MODE PRE_TEST
    PROPERTIES TIMEOUT 30
  )

  add_test(
    NAME mock_upstream_self_test
    COMMAND
      Python3::Interpreter -B -m unittest discover -v
      -s "${CMAKE_CURRENT_SOURCE_DIR}/tools/mock_upstream"
      -p "test_*.py"
  )
  set_tests_properties(mock_upstream_self_test PROPERTIES TIMEOUT 60)

  add_test(
    NAME e2e_wire_helpers
    COMMAND
      Python3::Interpreter -B "${CMAKE_CURRENT_SOURCE_DIR}/tests/e2e/test_streaming_proxy.py"
      --self-test-helpers
  )
  set_tests_properties(e2e_wire_helpers PROPERTIES TIMEOUT 60)

  add_test(
    NAME e2e_streaming_proxy
    COMMAND
      Python3::Interpreter -B "${CMAKE_CURRENT_SOURCE_DIR}/tests/e2e/test_streaming_proxy.py"
      --fluxgate-bin "$<TARGET_FILE:fluxgate>"
  )
  set_tests_properties(e2e_streaming_proxy PROPERTIES TIMEOUT 120)

  add_test(
    NAME e2e_lifecycle_helpers
    COMMAND
      Python3::Interpreter -B "${CMAKE_CURRENT_SOURCE_DIR}/tests/e2e/test_lifecycle_backpressure.py"
      --self-test-helpers
  )
  set_tests_properties(e2e_lifecycle_helpers PROPERTIES TIMEOUT 60)

  add_test(
    NAME e2e_lifecycle_backpressure
    COMMAND
      Python3::Interpreter -B "${CMAKE_CURRENT_SOURCE_DIR}/tests/e2e/test_lifecycle_backpressure.py"
      --fluxgate-bin "$<TARGET_FILE:fluxgate>"
  )
  set_tests_properties(e2e_lifecycle_backpressure PROPERTIES TIMEOUT 180)

  add_test(
    NAME e2e_redaction_helpers
    COMMAND
      Python3::Interpreter -B "${CMAKE_CURRENT_SOURCE_DIR}/tests/e2e/test_redaction_diff.py"
      --self-test-helpers
  )
  set_tests_properties(e2e_redaction_helpers PROPERTIES TIMEOUT 60)

  add_test(
    NAME e2e_redaction_diff
    COMMAND
      Python3::Interpreter -B "${CMAKE_CURRENT_SOURCE_DIR}/tests/e2e/test_redaction_diff.py"
      --fluxgate-bin "$<TARGET_FILE:fluxgate>"
  )
  set_tests_properties(e2e_redaction_diff PROPERTIES TIMEOUT 180)

  add_test(
    NAME bench_unit
    COMMAND
      Python3::Interpreter -B -m unittest discover -s "${CMAKE_CURRENT_SOURCE_DIR}/tools/bench"
      -p "test_*.py"
  )
  set_tests_properties(bench_unit PROPERTIES TIMEOUT 60)

  add_test(
    NAME bench_smoke
    COMMAND
      Python3::Interpreter -B "${CMAKE_CURRENT_SOURCE_DIR}/tools/bench/run_bench.py"
      --quick
      --fluxgate-bin "$<TARGET_FILE:fluxgate>"
  )
  set_tests_properties(bench_smoke PROPERTIES TIMEOUT 120)
endif()
