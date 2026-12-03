#pragma once

#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <set>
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
  std::uint32_t max_worker_losses = 3;
  // The scheduler app picks a random value at each startup. It forms the high
  // 32 bits of every job and attempt id, so a report left over from before a
  // restart cannot match anything issued after it.
  std::uint32_t instance_id = 0;
};

struct SubmitResult {
  bool accepted = false;
  JobId job_id = 0;
  std::string error;
};

// Result stored on a job that the scheduler itself marks as failed.
inline constexpr const char* kWorkerLostError = "worker lost too many times";
inline constexpr const char* kTimeLimitError = "time limit exceeded";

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

  // Registering an existing id means the worker restarted: it loses its
  // unfinished jobs (see expire_leases) and its capacity is reset.
  void register_worker(const WorkerId& id, const Resources& capacity);

  // Renews the worker's leases. False if unknown or marked dead by
  // expire_leases().
  bool heartbeat(const WorkerId& id);

  // Places as many pending jobs as possible and reserves their resources. Jobs
  // that don't fit are skipped, unless one has waited at least
  // starvation_threshold and some live worker is large enough for it. Then
  // nothing behind it is placed.
  std::vector<Assignment> schedule();

  // The assignment never reached the worker: release and requeue. Uses up
  // neither a retry nor a worker loss. Ignored if the attempt is no longer
  // current, or if the job is already kRunning, which proves it did arrive.
  void assignment_failed(JobId job, AttemptId attempt);

  // False if the attempt has been replaced or voided, or the job is finished.
  // The worker must then cancel it. Repeating it for a running attempt is true.
  bool mark_running(JobId job, AttemptId attempt);

  // A failure requeues the job while retries remain. Repeating the report that
  // finished a job returns kDuplicate. Reports from replaced or voided attempts
  // return kStale, including when the scheduler itself marked the job failed.
  // Neither changes any state.
  CompletionResult complete(JobId job, AttemptId attempt, bool success,
                            const std::string& result);

  // Marks workers silent for at least lease_duration as dead. Each of their
  // unfinished jobs gains a worker loss, not a used retry. It is requeued, or
  // marked kFailed with kWorkerLostError once worker_losses reaches
  // max_worker_losses.
  void expire_leases();

  // Voids attempts assigned at least spec.time_limit ago and frees their
  // resources. This counts as a failure: the job is requeued while retries
  // remain, otherwise marked kFailed with kTimeLimitError. The worker enforces
  // the same limit itself; this is the scheduler's backstop.
  void enforce_time_limits();

  std::optional<JobStatus> status(JobId job) const;
  std::vector<WorkerInfo> workers() const;  // sorted by id, includes dead ones

 private:
  struct JobRecord {
    JobSpec spec;
    JobStatus status;
    TimePoint submitted_at{};
    TimePoint assigned_at{};
    AttemptId finished_by = 0;  // attempt whose report finished the job
  };
  struct WorkerRecord {
    WorkerInfo info;
    TimePoint last_heartbeat{};
  };

  // Helpers. Each requires mutex_ to be held.
  bool fits_some_live_worker(const Resources& request) const;
  // Ends the job's current attempt, optionally returning its reservation.
  void close_attempt(JobRecord& job, bool release_resources);
  void requeue(JobRecord& job);
  void finish(JobRecord& job, JobState state, std::string result);
  void retry_or_fail(JobRecord& job, std::string error);
  // Voids every attempt on the worker and records a worker loss for each job.
  // Does not touch the worker's own record.
  void lose_jobs_on(const WorkerId& id);

  const SchedulerConfig config_;
  const Clock& clock_;

  mutable std::mutex mutex_;  // guards everything below
  JobQueue queue_;
  std::map<JobId, JobRecord> jobs_;
  std::set<JobId> active_;  // jobs in kAssigned or kRunning
  std::map<WorkerId, WorkerRecord> workers_;
  std::map<std::string, JobId> request_ids_;
  // Counters for the low 32 bits of ids.
  std::uint32_t next_job_ = 1;
  std::uint32_t next_attempt_ = 1;
};

}  // namespace ds
