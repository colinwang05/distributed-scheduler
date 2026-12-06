# Google Benchmark suite. Build in Release, e.g.:
#   cmake -S . -B build-bench -DCMAKE_BUILD_TYPE=Release && cmake --build build-bench -j
if(NOT CMAKE_BUILD_TYPE STREQUAL "Release")
  message(STATUS "Benchmarks are built, but timings only mean something in a Release build")
endif()

foreach(name pool core cluster)
  add_executable(${name}_benchmark ${name}_benchmark.cc)
  target_link_libraries(${name}_benchmark PRIVATE ds_net benchmark::benchmark)
endforeach()
