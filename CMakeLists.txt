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

foreach(app scheduler worker client)
  add_executable(ds_${app} apps/${app}_main.cc)
  target_link_libraries(ds_${app} PRIVATE ds_core)
endforeach()

include(CTest)
if(BUILD_TESTING)
  add_subdirectory(tests)
endif()
