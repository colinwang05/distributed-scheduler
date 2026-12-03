#include "ds/scheduler_core.h"

#include <utility>

namespace ds {
namespace {

// The instance id in the high 32 bits makes ids unique across restarts.
std::uint64_t make_id(std::uint32_t instance, std::uint32_t counter) {
  return (static_cast<std::uint64_t>(instance) << 32) | counter;
}

bool is_final(JobState s) { return s == JobState::kSucceeded || s == JobState::kFailed; }

}  // namespace

SchedulerCore::SchedulerCore(SchedulerConfig config, const Clock& clock)
    : config_(config), clock_(clock), queue_(config.queue_order) {}

// --- Requests from clients -------------------------------------------------

SubmitResult SchedulerCore::submit(const JobSpec& spec) {
  std::lock_guard lock(mutex_);

  if (!spec.request_id.empty()) {
    if (const auto it = request_ids_.find(spec.request_id); it != request_ids_.end()) {
      return {true, it->second, ""};
    }
  }
  if (spec.resources.cpu_cores == 0) {
    return {false, 0, "job must request at least one CPU core"};
  }
  bool any_live = false;
  for (const auto& [id, w] : workers_) any_live = any_live || w.info.alive;
  if (any_live && !fits_some_live_worker(spec.resources)) {
    return {false, 0, "job is larger than every live worker"};
  }

  const JobId id = make_id(config_.instance_id, next_job_++);
  JobRecord& job = jobs_[id];
  job.spec = spec;
  job.status.id = id;
  job.submitted_at = clock_.now();
  requeue(job);
  if (!spec.request_id.empty()) request_ids_[spec.request_id] = id;
  return {true, id, ""};
}

std::optional<JobStatus> SchedulerCore::status(JobId id) const {
  std::lock_guard lock(mutex_);
  const auto it = jobs_.find(id);
  if (it == jobs_.end()) return std::nullopt;
  return it->second.status;
}

// --- Requests from workers -------------------------------------------------

void SchedulerCore::register_worker(const WorkerId& id, const Resources& capacity) {
  std::lock_guard lock(mutex_);
  if (workers_.contains(id)) lose_jobs_on(id);  // it restarted
  workers_[id] = WorkerRecord{WorkerInfo{id, capacity, capacity, true}, clock_.now()};
}

bool SchedulerCore::heartbeat(const WorkerId& id) {
  std::lock_guard lock(mutex_);
  const auto it = workers_.find(id);
  if (it == workers_.end() || !it->second.info.alive) return false;
  it->second.last_heartbeat = clock_.now();
  return true;
}

bool SchedulerCore::mark_running(JobId id, AttemptId attempt) {
  std::lock_guard lock(mutex_);
  const auto it = jobs_.find(id);
  if (it == jobs_.end()) return false;
  JobRecord& job = it->second;
  if (job.status.attempt_id != attempt || !active_.contains(id)) return false;
  job.status.state = JobState::kRunning;
  return true;
}

CompletionResult SchedulerCore::complete(JobId id, AttemptId attempt, bool success,
                                         const std::string& result) {
  std::lock_guard lock(mutex_);
  const auto it = jobs_.find(id);
  if (it == jobs_.end()) return CompletionResult::kUnknownJob;
  JobRecord& job = it->second;

  // Attempt 0 is never issued, so it must not match a job nobody finished.
  if (attempt != 0 && attempt == job.finished_by) return CompletionResult::kDuplicate;
  if (attempt != job.status.attempt_id || !active_.contains(id)) {
    return CompletionResult::kStale;
  }

  close_attempt(job, /*release_resources=*/true);
  if (success) {
    finish(job, JobState::kSucceeded, result);
  } else {
    retry_or_fail(job, result);
  }
  if (is_final(job.status.state)) job.finished_by = attempt;
  return CompletionResult::kAccepted;
}

// --- Called by the scheduler's own loop ------------------------------------

std::vector<Assignment> SchedulerCore::schedule() {
  std::lock_guard lock(mutex_);
  const TimePoint now = clock_.now();

  // A snapshot for choose_worker, kept in step with workers_ as we reserve.
  std::vector<WorkerInfo> view;
  for (const auto& [id, w] : workers_) view.push_back(w.info);

  std::vector<Assignment> placed;
  for (const QueuedJob& queued : queue_.ordered()) {
    JobRecord& job = jobs_.at(queued.id);
    const Resources& need = job.spec.resources;

    const auto chosen = choose_worker(view, need, config_.placement);
    if (!chosen) {
      const bool starving = now - job.submitted_at >= config_.starvation_threshold;
      if (starving && fits_some_live_worker(need)) break;  // hold space for it
      continue;                                             // let smaller jobs pass
    }

    // Reserve.
    Resources& free = workers_.at(*chosen).info.free;
    free.cpu_cores -= need.cpu_cores;
    free.memory_mb -= need.memory_mb;
    for (WorkerInfo& w : view) {
      if (w.id == *chosen) w.free = free;
    }

    queue_.remove(queued.id);
    active_.insert(queued.id);
    job.status.state = JobState::kAssigned;
    job.status.worker = *chosen;
    job.status.attempt_id = make_id(config_.instance_id, next_attempt_++);
    job.assigned_at = now;
    placed.push_back({queued.id, job.status.attempt_id, *chosen, job.spec});
  }
  return placed;
}

void SchedulerCore::assignment_failed(JobId id, AttemptId attempt) {
  std::lock_guard lock(mutex_);
  const auto it = jobs_.find(id);
  if (it == jobs_.end()) return;
  JobRecord& job = it->second;
  // kRunning proves the assignment arrived, so a late failure is ignored.
  if (job.status.attempt_id != attempt || job.status.state != JobState::kAssigned) return;
  close_attempt(job, /*release_resources=*/true);
  requeue(job);
}

void SchedulerCore::expire_leases() {
  std::lock_guard lock(mutex_);
  const TimePoint now = clock_.now();
  for (auto& [id, worker] : workers_) {
    if (!worker.info.alive || now - worker.last_heartbeat < config_.lease_duration) continue;
    worker.info.alive = false;
    lose_jobs_on(id);
    worker.info.free = worker.info.total;
  }
}

void SchedulerCore::enforce_time_limits() {
  std::lock_guard lock(mutex_);
  const TimePoint now = clock_.now();

  std::vector<JobId> expired;  // collected first: closing edits active_
  for (JobId id : active_) {
    const JobRecord& job = jobs_.at(id);
    const Duration limit = job.spec.time_limit;
    if (limit.count() > 0 && now - job.assigned_at >= limit) expired.push_back(id);
  }
  for (JobId id : expired) {
    JobRecord& job = jobs_.at(id);
    close_attempt(job, /*release_resources=*/true);
    retry_or_fail(job, kTimeLimitError);
  }
}

std::vector<WorkerInfo> SchedulerCore::workers() const {
  std::lock_guard lock(mutex_);
  std::vector<WorkerInfo> out;
  for (const auto& [id, w] : workers_) out.push_back(w.info);
  return out;
}

// --- Helpers (mutex_ held) -------------------------------------------------

bool SchedulerCore::fits_some_live_worker(const Resources& request) const {
  for (const auto& [id, w] : workers_) {
    if (w.info.alive && request.fits_in(w.info.total)) return true;
  }
  return false;
}

void SchedulerCore::close_attempt(JobRecord& job, bool release_resources) {
  if (release_resources) {
    Resources& free = workers_.at(*job.status.worker).info.free;
    free.cpu_cores += job.spec.resources.cpu_cores;
    free.memory_mb += job.spec.resources.memory_mb;
  }
  active_.erase(job.status.id);
}

void SchedulerCore::requeue(JobRecord& job) {
  job.status.state = JobState::kPending;
  job.status.worker.reset();
  queue_.push({job.status.id, job.spec.priority, job.submitted_at});
}

void SchedulerCore::finish(JobRecord& job, JobState state, std::string result) {
  job.status.state = state;
  job.status.result = std::move(result);
}

void SchedulerCore::retry_or_fail(JobRecord& job, std::string error) {
  if (job.status.retries_used < job.spec.max_retries) {
    ++job.status.retries_used;
    requeue(job);
  } else {
    finish(job, JobState::kFailed, std::move(error));
  }
}

void SchedulerCore::lose_jobs_on(const WorkerId& worker) {
  std::vector<JobId> lost;  // collected first: closing edits active_
  for (JobId id : active_) {
    if (jobs_.at(id).status.worker == worker) lost.push_back(id);
  }
  for (JobId id : lost) {
    JobRecord& job = jobs_.at(id);
    close_attempt(job, /*release_resources=*/false);  // caller resets the worker
    if (++job.status.worker_losses >= config_.max_worker_losses) {
      finish(job, JobState::kFailed, kWorkerLostError);
    } else {
      requeue(job);
    }
  }
}

}  // namespace ds
