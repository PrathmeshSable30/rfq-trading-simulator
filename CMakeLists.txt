cmake_minimum_required(VERSION 3.20)
project(trading_simulator LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(TS_BUILD_TESTS "Build unit tests" ON)

# -DTS_SANITIZE=address  : AddressSanitizer + UndefinedBehaviorSanitizer
# -DTS_SANITIZE=thread   : ThreadSanitizer
# Applies to everything built here (our code and googletest), not to the vcpkg libraries.
set(TS_SANITIZE "" CACHE STRING "Build with a sanitizer: address or thread")
if(TS_SANITIZE)
  if(MSVC)
    message(FATAL_ERROR "TS_SANITIZE is only supported with GCC or Clang")
  endif()
  if(TS_SANITIZE STREQUAL "address")
    # vptr is off because QuickFIX's MessageCracker downcasts a plain FIX::Message to the
    # concrete message type before calling our handlers, which that check reports everywhere.
    set(ts_sanitize_flags -fsanitize=address,undefined -fno-sanitize=vptr -fno-sanitize-recover=undefined)
  elseif(TS_SANITIZE STREQUAL "thread")
    set(ts_sanitize_flags -fsanitize=thread)
  else()
    message(FATAL_ERROR "TS_SANITIZE must be address or thread, got '${TS_SANITIZE}'")
  endif()
  add_compile_options(${ts_sanitize_flags} -fno-omit-frame-pointer -g)
  add_link_options(${ts_sanitize_flags})
endif()
option(TS_BUILD_ADAPTERS "Build Kafka/Redis adapters (needs vcpkg dependencies)" ON)

# BlazingMQ (Bloomberg's message queue) as an optional event bus next to Kafka. Off by default:
# it needs a separately built and installed BlazingMQ client library. See docs/blazingmq.md.
option(TS_WITH_BLAZINGMQ "Build the BlazingMQ event publisher (needs an installed libbmq)" OFF)
if(TS_WITH_BLAZINGMQ AND NOT TS_BUILD_ADAPTERS)
  message(FATAL_ERROR "TS_WITH_BLAZINGMQ needs TS_BUILD_ADAPTERS=ON")
endif()

function(ts_warnings target)
  if(MSVC)
    target_compile_options(${target} PRIVATE /W4 /permissive-)
  else()
    target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic)
  endif()
endfunction()

add_library(rfq_core src/engine/rfq_engine.cpp)
target_include_directories(rfq_core PUBLIC src)
target_compile_features(rfq_core PUBLIC cxx_std_20)
ts_warnings(rfq_core)

if(TS_BUILD_ADAPTERS)
  find_package(Threads REQUIRED)
  find_package(nlohmann_json CONFIG REQUIRED)
  find_package(RdKafka CONFIG REQUIRED)
  find_package(hiredis CONFIG REQUIRED)

  add_library(rfq_messaging
    src/messaging/event_codec.cpp
    src/messaging/event_dispatcher.cpp
    src/messaging/kafka_publisher.cpp
    src/store/redis_state_store.cpp)
  target_link_libraries(rfq_messaging
    PUBLIC rfq_core Threads::Threads
    PRIVATE nlohmann_json::nlohmann_json RdKafka::rdkafka++ hiredis::hiredis)
  ts_warnings(rfq_messaging)

  add_executable(engine_bench bench/engine_bench.cpp)
  target_link_libraries(engine_bench PRIVATE rfq_messaging)

  add_executable(rfq_demo src/apps/rfq_demo.cpp)
  target_link_libraries(rfq_demo PRIVATE rfq_messaging)

  find_package(quickfix CONFIG REQUIRED)
  find_file(FIX44_DICTIONARY FIX44.xml PATH_SUFFIXES share/quickfix REQUIRED)

  add_library(rfq_fix src/fix/fix_gateway.cpp)
  target_link_libraries(rfq_fix PUBLIC rfq_core quickfix)
  target_compile_definitions(rfq_fix PUBLIC NOMINMAX WIN32_LEAN_AND_MEAN)

  find_package(prometheus-cpp CONFIG REQUIRED)
  add_library(rfq_metrics src/metrics/prometheus_metrics.cpp)
  target_link_libraries(rfq_metrics PUBLIC rfq_core prometheus-cpp::core)
  target_include_directories(rfq_metrics PUBLIC src)
  ts_warnings(rfq_metrics)

  if(TS_WITH_BLAZINGMQ)
    # Installed by: cmake --install <blazingmq-build> --prefix <dir> --component bmq (and bmq-headers).
    # Point CMAKE_PREFIX_PATH at that prefix (BlazingMQ's build script installs BDE and NTF there too).
    #
    # On Debian and Ubuntu, CMake skips lib64 folders when looking for packages, but BlazingMQ's
    # build installs BDE and NTF into lib64, so turn that search back on.
    set_property(GLOBAL PROPERTY FIND_LIBRARY_USE_LIB64_PATHS TRUE)
    # libbmq's package needs packages named "zlib" and "ntc" that are not usable as installed;
    # cmake/blazingmq/ provides both (see the comments in those files).
    set(zlib_DIR ${CMAKE_CURRENT_SOURCE_DIR}/cmake/blazingmq)
    set(ntc_DIR ${CMAKE_CURRENT_SOURCE_DIR}/cmake/blazingmq)
    # NTF is found through pkg-config, like BlazingMQ's own build does.
    foreach(prefix IN LISTS CMAKE_PREFIX_PATH)
      set(ENV{PKG_CONFIG_PATH} "${prefix}/lib64/pkgconfig:${prefix}/lib/pkgconfig:$ENV{PKG_CONFIG_PATH}")
    endforeach()
    # libbmq's exported targets also link "bmq-flags", an empty placeholder BlazingMQ's build uses
    # for its own warning flags and does not install. An empty stand-in is all users need.
    if(NOT TARGET bmq-flags)
      add_library(bmq-flags INTERFACE IMPORTED)
    endif()
    find_package(bmq CONFIG REQUIRED)

    # The BlazingMQ code lives in its own library, and only its .cpp files include BlazingMQ
    # headers, so the rest of the project never sees BDE types.
    add_library(rfq_blazingmq
      src/messaging/blazingmq_publisher.cpp
      src/messaging/blazingmq_reader.cpp)
    target_link_libraries(rfq_blazingmq PUBLIC rfq_messaging PRIVATE bmq)
    # BDE checks at link time that code including its headers uses the C++ standard BDE was built
    # with (an undefined bsls_libraryfeatures_CPP<NN>_ABI symbol means a mismatch). BlazingMQ's
    # build script builds BDE as C++23. Only this library includes BDE headers, so only it needs it.
    set(TS_BLAZINGMQ_CXX_STANDARD 23 CACHE STRING "C++ standard BDE/BlazingMQ were built with")
    target_compile_features(rfq_blazingmq PRIVATE cxx_std_${TS_BLAZINGMQ_CXX_STANDARD})
    ts_warnings(rfq_blazingmq)

    add_executable(rfq_bmq_consumer src/apps/rfq_bmq_consumer.cpp)
    target_link_libraries(rfq_bmq_consumer PRIVATE rfq_blazingmq)

    # Kafka vs BlazingMQ on the same events (README, "Kafka vs BlazingMQ").
    add_executable(rfq_bus_bench src/apps/rfq_bus_bench.cpp)
    target_link_libraries(rfq_bus_bench PRIVATE rfq_blazingmq rfq_messaging RdKafka::rdkafka++)
    ts_warnings(rfq_bus_bench)
  endif()

  add_executable(rfq_gateway src/apps/rfq_gateway.cpp)
  target_link_libraries(rfq_gateway PRIVATE rfq_fix rfq_messaging rfq_metrics prometheus-cpp::pull)
  if(TS_WITH_BLAZINGMQ)
    target_link_libraries(rfq_gateway PRIVATE rfq_blazingmq)
    target_compile_definitions(rfq_gateway PRIVATE RFQ_WITH_BLAZINGMQ)
  endif()

  configure_file(config/gateway.cfg.in ${CMAKE_BINARY_DIR}/gateway.cfg @ONLY)
endif()

if(TS_BUILD_TESTS)
  enable_testing()
  add_subdirectory(tests)
endif()
