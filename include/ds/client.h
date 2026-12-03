#pragma once

#include <memory>
#include <optional>
#include <string>

#include "ds/clock.h"
#include "ds/job.h"
#include "ds/scheduler_core.h"
#include "scheduler.grpc.pb.h"

namespace ds {

// Client-side calls to the scheduler. Each method throws std::runtime_error if
// the scheduler can't be reached within the timeout.
class SchedulerClient {
 public:
  explicit SchedulerClient(const std::string& address, Duration timeout = Duration(5000));

  SubmitResult submit(const JobSpec& spec);
  std::optional<JobStatus> status(JobId id);  // nullopt: no such job

 private:
  std::unique_ptr<v1::Scheduler::Stub> stub_;
  Duration timeout_;
};

}  // namespace ds
