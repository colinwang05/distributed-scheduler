#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>

#include <grpcpp/server.h>

#include "ds/clock.h"
#include "ds/job.h"
#include "ds/jobs.h"
#include "ds/thread_pool.h"
#include "scheduler.grpc.pb.h"

namespace ds {

struct WorkerConfig {
  WorkerId id;
  Resources capacity;
  std::string scheduler_address = "127.0.0.1:5000";
  std::string listen_address = "0.0.0.0:0";  // port 0 picks a free port
  std::string advertise_host = "127.0.0.1";  // how the scheduler reaches us
  Duration heartbeat_interval{1000};
  Duration rpc_timeout{1000};
  Duration report_retry_delay{200};  // wait after a report gets no answer
  // With no successful heartbeat for this long, cancel every local job. It is
  // shorter than the scheduler's lease (5s), so jobs usually stop before the
  // scheduler hands them to another worker.
  Duration contact_timeout{4000};
  // Builds the job to run. Empty means ds::make_job. Tests replace it.
  std::function<JobRun(const JobSpec&)> make_job;
};

// The worker process. Threads:
//   gRPC threads  accept AssignJob and hand the job to the pool at once.
//   heartbeat     registers, then sends Heartbeat; re-registers if forgotten,
//                 and cancels local jobs when the scheduler forgot us or has
//                 been unreachable for contact_timeout.
//   timer         cancels jobs that pass their time_limit.
//   pool          one thread per core, running job chunks via run_chunks.
//   reporter      sends ReportRunning and ReportCompletion in order, resending
//                 each until the scheduler answers. Cancels a job whose
//                 ReportRunning is refused.
//
// Cancelling sets the job's flag. Chunks not yet started are skipped, and
// running chunks stop when they next check the flag. What happens next
// depends on why:
//
//   Reason                        Report sent when the chunks have returned
//   ReportRunning refused         none: the attempt is no longer valid
//   Scheduler forgot us / silent  none: the scheduler treats the job as lost
//   time_limit passed             failure, kTimeLimitError
//   A chunk threw                 failure, the exception's message
//   stop()                        none
class Worker {
 public:
  explicit Worker(WorkerConfig config);  // throws if capacity has 0 cores
  ~Worker();                             // calls stop()

  Worker(const Worker&) = delete;
  Worker& operator=(const Worker&) = delete;

  // Starts serving and the background threads. Returns the port.
  // Throws std::runtime_error.
  int start();
  void wait();  // blocks until stop()

  // Stops heartbeats and reports immediately, so to the scheduler this looks
  // like the worker going silent. Cancels every job, then waits for their
  // chunks to return.
  void stop();

  bool registered() const { return registered_; }
  std::size_t running_jobs() const;  // accepted and not yet finished

 private:
  class Service;  // the gRPC handler, in worker.cc

  enum class CancelReason { kNone, kRefused, kLostContact, kTimeLimit, kFailed, kStopping };

  // One accepted attempt, shared by the pool threads running its chunks.
  struct RunningJob {
    JobId job = 0;
    AttemptId attempt = 0;
    std::optional<std::chrono::steady_clock::time_point> deadline;
    std::atomic<bool> cancelled{false};  // what job code checks
    std::atomic<CancelReason> reason{CancelReason::kNone};
    std::mutex error_mutex;
    std::string error;  // the first exception's message; guarded by error_mutex

    bool cancel(CancelReason why);  // false if already cancelled
    void fail(const std::string& message);
  };

  struct Report {
    JobId job = 0;
    AttemptId attempt = 0;
    bool completion = false;  // false: ReportRunning
    bool success = false;
    std::string result;
  };

  // Returns false if the worker is stopping and won't run it.
  bool start_job(JobId job, AttemptId attempt, const JobSpec& spec);
  // Runs once per job, on the pool thread that finished it (or the caller if
  // it never started). Queues the completion report, if any, and forgets it.
  void finish_job(RunningJob& job, JobRun* run);
  void cancel(AttemptId attempt, CancelReason why);
  std::size_t cancel_all(CancelReason why);  // returns how many it cancelled

  void enqueue(Report report);
  bool send(const Report& report);  // false if the scheduler didn't answer
  bool register_once();
  void heartbeat_loop();
  void report_loop();
  void timer_loop();
  void log(const std::string& message) const;

  const WorkerConfig config_;
  std::unique_ptr<v1::Scheduler::Stub> scheduler_;
  ThreadPool pool_;
  std::unique_ptr<Service> service_;
  std::unique_ptr<grpc::Server> server_;
  std::string advertise_address_;
  std::atomic<bool> registered_{false};

  // Guards stopped_, reports_ and running_. One condition variable is shared
  // by the reporter and timer threads and the heartbeat wait, so notify_all.
  mutable std::mutex mutex_;
  std::condition_variable cv_;
  bool stopped_ = false;
  std::deque<Report> reports_;
  std::unordered_map<AttemptId, std::shared_ptr<RunningJob>> running_;

  std::thread heartbeat_thread_;
  std::thread report_thread_;
  std::thread timer_thread_;
};

}  // namespace ds
