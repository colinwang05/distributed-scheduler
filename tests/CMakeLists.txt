find_package(GTest REQUIRED)
include(GoogleTest)

# One binary per layer. Each test case runs in its own process under ctest,
# so a crash or hang in one does not hide the results of the others.
# Extra arguments name the library to link; the default is ds_core.
function(ds_add_test name label timeout)
  set(lib ds_core)
  if(ARGN)
    set(lib ${ARGN})
  endif()
  add_executable(${name} ${name}.cc)
  target_link_libraries(${name} PRIVATE ${lib} GTest::gtest_main)
  gtest_discover_tests(${name} PROPERTIES LABELS ${label} TIMEOUT ${timeout})
endfunction()

ds_add_test(job_queue_test unit 10)
ds_add_test(placement_test unit 10)
ds_add_test(scheduler_core_test unit 10)
ds_add_test(simulation_test simulation 60)
ds_add_test(thread_pool_test concurrency 30)
ds_add_test(pool_kinds_test concurrency 60)
ds_add_test(scheduler_concurrency_test concurrency 60)
ds_add_test(proto_test unit 10 ds_net)
ds_add_test(convert_test unit 10 ds_net)
ds_add_test(jobs_test unit 10 ds_net)
ds_add_test(worker_test e2e 30 ds_net)
ds_add_test(e2e_test e2e 60 ds_net)
