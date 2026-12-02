#include "ds/scheduler_core.h"

#include "ds/not_implemented.h"

namespace ds {

SchedulerCore::SchedulerCore(SchedulerConfig config, const Clock& clock)
    : config_(config), clock_(clock), queue_(config.queue_order) {}

SubmitResult SchedulerCore::submit(const JobSpec&) {
  throw NotImplemented("SchedulerCore::submit");
}

void SchedulerCore::register_worker(const WorkerId&, const Resources&) {
  throw NotImplemented("SchedulerCore::register_worker");
}

bool SchedulerCore::heartbeat(const WorkerId&) {
  throw NotImplemented("SchedulerCore::heartbeat");
}

std::vector<Assignment> SchedulerCore::schedule() {
  throw NotImplemented("SchedulerCore::schedule");
}

void SchedulerCore::assignment_failed(JobId, AttemptId) {
  throw NotImplemented("SchedulerCore::assignment_failed");
}

bool SchedulerCore::mark_running(JobId, AttemptId) {
  throw NotImplemented("SchedulerCore::mark_running");
}

CompletionResult SchedulerCore::complete(JobId, AttemptId, bool,
                                         const std::string&) {
  throw NotImplemented("SchedulerCore::complete");
}

void SchedulerCore::expire_leases() {
  throw NotImplemented("SchedulerCore::expire_leases");
}

void SchedulerCore::enforce_time_limits() {
  throw NotImplemented("SchedulerCore::enforce_time_limits");
}

std::optional<JobStatus> SchedulerCore::status(JobId) const {
  throw NotImplemented("SchedulerCore::status");
}

std::vector<WorkerInfo> SchedulerCore::workers() const {
  throw NotImplemented("SchedulerCore::workers");
}

}  // namespace ds
