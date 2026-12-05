cmake_minimum_required(VERSION 3.22)
project(distributed_scheduler LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

set(DS_SANITIZER "" CACHE STRING "Sanitizer to build with: thread, address or empty")
if(DS_SANITIZER)
  add_compile_options(-fsanitize=${DS_SANITIZER} -g -fno-omit-frame-pointer)
  add_link_options(-fsanitize=${DS_SANITIZER})
endif()

find_package(Threads REQUIRED)

# Core logic has no gRPC dependency, so it can be tested on its own.
add_library(ds_core
  src/job_queue.cc
  src/placement.cc
  src/scheduler_core.cc
  src/thread_pool.cc)
target_include_directories(ds_core PUBLIC include)
target_link_libraries(ds_core PUBLIC Threads::Threads)
target_compile_options(ds_core PRIVATE -Wall -Wextra)

# Generated protobuf messages and gRPC stubs, from proto/scheduler.proto.
# Code includes them as "scheduler.pb.h" and "scheduler.grpc.pb.h".
# Homebrew ships CMake config files for protobuf; Ubuntu's packages don't, so
# fall back to CMake's own FindProtobuf module there (used by the Dockerfile).
find_package(Protobuf CONFIG QUIET)
if(NOT Protobuf_FOUND)
  find_package(Protobuf MODULE REQUIRED)
endif()
find_package(gRPC CONFIG REQUIRED)

set(DS_PROTO_OUT ${CMAKE_CURRENT_BINARY_DIR}/generated)
file(MAKE_DIRECTORY ${DS_PROTO_OUT})
add_library(ds_proto proto/scheduler.proto)
target_link_libraries(ds_proto PUBLIC protobuf::libprotobuf gRPC::grpc++)
# CMake's FindProtobuf writes into a proto/ subfolder; protobuf's own config doesn't.
target_include_directories(ds_proto PUBLIC ${DS_PROTO_OUT} ${DS_PROTO_OUT}/proto)
protobuf_generate(TARGET ds_proto
  IMPORT_DIRS ${CMAKE_CURRENT_SOURCE_DIR}/proto
  PROTOC_OUT_DIR ${DS_PROTO_OUT})
protobuf_generate(TARGET ds_proto
  LANGUAGE grpc
  GENERATE_EXTENSIONS .grpc.pb.h .grpc.pb.cc
  PLUGIN "protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>"
  IMPORT_DIRS ${CMAKE_CURRENT_SOURCE_DIR}/proto
  PROTOC_OUT_DIR ${DS_PROTO_OUT})

# Networking: the scheduler server, worker and client, built on the core.
add_library(ds_net
  src/client.cc
  src/convert.cc
  src/jobs.cc
  src/scheduler_server.cc
  src/worker.cc)
target_link_libraries(ds_net PUBLIC ds_core ds_proto)
target_compile_options(ds_net PRIVATE -Wall -Wextra)

foreach(app scheduler worker client)
  add_executable(ds_${app} apps/${app}_main.cc)
  target_link_libraries(ds_${app} PRIVATE ds_net)
endforeach()

# Benchmarks, built only when Google Benchmark is installed.
find_package(benchmark CONFIG QUIET)
if(benchmark_FOUND)
  add_subdirectory(benchmarks)
endif()

include(CTest)
if(BUILD_TESTING)
  add_subdirectory(tests)
endif()
