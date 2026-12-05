# Google Benchmark suite. Build in Release, e.g.:
#   cmake -S . -B build-bench -DCMAKE_BUILD_TYPE=Release && cmake --build build-bench -j
if(NOT CMAKE_BUILD_TYPE STREQUAL "Release")
  message(STATUS "Benchmarks are built, but timings only mean something in a Release build")
endif()

add_executable(pool_benchmark pool_benchmark.cc)
target_link_libraries(pool_benchmark PRIVATE ds_net benchmark::benchmark)
