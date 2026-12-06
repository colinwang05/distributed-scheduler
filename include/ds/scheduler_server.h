#pragma once

#include <condition_variable>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include <grpcpp/server.h>

#include "ds/clock.h"
#include "ds/scheduler_core.h"
#include "scheduler.grpc.pb.h"

namespace ds {

struct SchedulerServerConfig {
  std::string listen_address = "0.0.0.0:5000";  // port 0 picks a free port
  SchedulerConfig core;
  Duration loop_interval{50};  // longest wait between scheduling passes
  Duration rpc_timeout{1000};  // deadline for each AssignJob call
};

// The scheduler process: a gRPC server in front of SchedulerCore, plus one
// loop thread that expires leases, enforces time limits, places jobs and sends
// AssignJob to workers.
//
// The loop doesn't send AssignJob itself. It hands each assignment to the
// worker's own sender thread and moves on, so a worker that is slow to answer
// delays only its own jobs, never another worker's. A worker's assignments are
// sent in order, one at a time.
//
// Why not gRPC's async callback API: its hand-offs happen inside the gRPC
// library, which ThreadSanitizer can't see into, so every call is reported as
// a race. Blocking calls on our own threads keep the TSan runs meaningful. The
// cost is one mostly idle thread per worker ever registered.
class SchedulerServer {
 public:
  explicit SchedulerServer(SchedulerServerConfig config);
  ~SchedulerServer();  // calls stop()

  SchedulerServer(const SchedulerServer&) = delete;
  SchedulerServer& operator=(const SchedulerServer&) = delete;

  // Starts serving and the loop. Returns the port. Throws std::runtime_error.
  int start();
  void wait();  // blocks until stop()
  // Safe to call twice. Waits for AssignJob calls in flight, at most
  // rpc_timeout. Assignments not yet sent are dropped.
  void stop();

  SchedulerCore& core() { return core_; }

 private:
  class Service;  // the gRPC handlers, in scheduler_server.cc

  void loop();
  void wake_loop();  // run the next pass now, e.g. after a submit
  // Queues the assignment for its worker's sender thread; doesn't wait.
  void send_assignment(const Assignment& assignment);
  void sender_loop(const WorkerId& worker);
  void deliver(const Assignment& assignment);  // blocks for at most rpc_timeout
  void set_worker_address(const WorkerId& id, const std::string& address);
  std::shared_ptr<v1::Worker::Stub> stub_for(const WorkerId& id);

  const SchedulerServerConfig config_;
  SystemClock clock_;
  SchedulerCore core_;
  std::unique_ptr<Service> service_;
  std::unique_ptr<grpc::Server> server_;

  std::mutex stubs_mutex_;  // guards stubs_
  std::map<WorkerId, std::shared_ptr<v1::Worker::Stub>> stubs_;

  std::mutex loop_mutex_;  // guards stopped_ and wake_
  std::condition_variable loop_cv_;
  bool stopped_ = false;
  bool wake_ = false;
  std::thread loop_thread_;

  // Each sender thread waits on its outbox's condition variable.
  struct Outbox {
    std::deque<Assignment> queue;
    std::condition_variable ready;
    std::thread thread;
  };
  std::mutex senders_mutex_;  // guards outboxes_ and senders_stopping_
  std::map<WorkerId, std::unique_ptr<Outbox>> outboxes_;
  bool senders_stopping_ = false;
};

}  // namespace ds
