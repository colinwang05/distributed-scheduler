#pragma once

#include <atomic>
#include <condition_variable>
#include <deque>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include <grpcpp/server.h>

#include "ds/clock.h"
#include "ds/job.h"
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
};

// The worker process. Threads:
//   gRPC threads  accept AssignJob and hand the job to the pool at once.
//   heartbeat     registers, then sends Heartbeat; re-registers if forgotten.
//   pool          one thread per core, running job chunks via run_chunks.
//   reporter      sends ReportRunning and ReportCompletion in order, resending
//                 each until the scheduler answers.
//
// Not yet: cancelling jobs, which step 3 of the roadmap adds. Until then a
// refused report is only logged.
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
  // like the worker going silent. Then waits for running chunks to finish.
  void stop();

  bool registered() const { return registered_; }

 private:
  class Service;  // the gRPC handler, in worker.cc

  struct Report {
    JobId job = 0;
    AttemptId attempt = 0;
    bool completion = false;  // false: ReportRunning
    bool success = false;
    std::string result;
  };

  void start_job(JobId job, AttemptId attempt, const JobSpec& spec);
  void enqueue(Report report);
  bool send(const Report& report);  // false if the scheduler didn't answer
  bool register_once();
  void heartbeat_loop();
  void report_loop();

  const WorkerConfig config_;
  std::unique_ptr<v1::Scheduler::Stub> scheduler_;
  ThreadPool pool_;
  std::unique_ptr<Service> service_;
  std::unique_ptr<grpc::Server> server_;
  std::string advertise_address_;
  std::atomic<bool> registered_{false};

  std::mutex mutex_;  // guards stopped_ and reports_
  std::condition_variable cv_;
  bool stopped_ = false;
  std::deque<Report> reports_;

  std::thread heartbeat_thread_;
  std::thread report_thread_;
};

}  // namespace ds
