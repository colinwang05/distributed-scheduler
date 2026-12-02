find_package(GTest REQUIRED)
include(GoogleTest)

# One binary per layer. Each test case runs in its own process under ctest,
# so a crash or hang in one does not hide the results of the others.
function(ds_add_test name label timeout)
  add_executable(${name} ${name}.cc)
  target_link_libraries(${name} PRIVATE ds_core GTest::gtest_main)
  gtest_discover_tests(${name} PROPERTIES LABELS ${label} TIMEOUT ${timeout})
endfunction()

ds_add_test(job_queue_test unit 10)
ds_add_test(placement_test unit 10)
ds_add_test(scheduler_core_test unit 10)
ds_add_test(simulation_test simulation 60)
ds_add_test(thread_pool_test concurrency 30)
ds_add_test(scheduler_concurrency_test concurrency 60)
