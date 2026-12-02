#pragma once

#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "ds/clock.h"
#include "ds/job.h"
#include "ds/job_queue.h"
#include "ds/placement.h"

namespace ds {

struct SchedulerConfig {
  QueueOrder queue_order = QueueOrder::kFifo;
  PlacementPolicy placement = PlacementPolicy::kLeastLoaded;
  Duration lease_duration{5000};
  Duration starvation_threshold{30000};
};

struct SubmitResult {
  bool accepted = false;
  JobId job_id = 0;
  std::string error;
};

enum class CompletionResult { kAccepted, kDuplicate, kStale, kUnknownJob };

// All scheduling decisions, with no networking and no threads of its own.
// Every public method must be safe to call concurrently.
class SchedulerCore {
 public:
  SchedulerCore(SchedulerConfig config, const Clock& clock);

  // Rejects jobs asking for 0 cores, and jobs too big for every live worker.
  // With no live workers the job is queued. A repeated non-empty request_id
  // returns the original job id.
  SubmitResult submit(const JobSpec& spec);

  // Registering an existing id means the worker restarted: its unfinished jobs
  // are requeued and its capacity is reset.
  void register_worker(const WorkerId& id, const Resources& capacity);

  // Renews the worker's leases. False if unknown or marked dead by
  // expire_leases().
  bool heartbeat(const WorkerId& id);

  // Places as many pending jobs as possible and reserves their resources. Jobs
  // that don't fit are skipped, unless one has waited at least
  // starvation_threshold and some live worker is large enough for it. Then
  // nothing behind it is placed.
  std::vector<Assignment> schedule();

  // The assignment never reached the worker: release and requeue. Does not use
  // up a retry. Ignored if the attempt is no longer current.
  void assignment_failed(JobId job, AttemptId attempt);

  // False if the attempt is no longer current or the job is finished.
  bool mark_running(JobId job, AttemptId attempt);

  // A failure requeues the job while retries remain. Repeating the report that
  // finished a job returns kDuplicate; reports from replaced attempts return
  // kStale. Neither changes any state.
  CompletionResult complete(JobId job, AttemptId attempt, bool success,
                            const std::string& result);

  // Marks workers silent for at least lease_duration as dead and requeues their
  // unfinished jobs. Losing a worker does not use up a retry.
  void expire_leases();

  std::optional<JobStatus> status(JobId job) const;
  std::vector<WorkerInfo> workers() const;  // sorted by id, includes dead ones

 private:
  struct JobRecord {
    JobSpec spec;
    JobStatus status;
    TimePoint submitted_at{};
  };
  struct WorkerRecord {
    WorkerInfo info;
    TimePoint last_heartbeat{};
  };

  const SchedulerConfig config_;
  const Clock& clock_;

  mutable std::mutex mutex_;  // guards everything below
  JobQueue queue_;
  std::map<JobId, JobRecord> jobs_;
  std::map<WorkerId, WorkerRecord> workers_;
  std::map<std::string, JobId> request_ids_;
  JobId next_job_id_ = 1;
  AttemptId next_attempt_id_ = 1;
};

}  // namespace ds
