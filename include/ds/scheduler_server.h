#pragma once

#include <condition_variable>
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
class SchedulerServer {
 public:
  explicit SchedulerServer(SchedulerServerConfig config);
  ~SchedulerServer();  // calls stop()

  SchedulerServer(const SchedulerServer&) = delete;
  SchedulerServer& operator=(const SchedulerServer&) = delete;

  // Starts serving and the loop. Returns the port. Throws std::runtime_error.
  int start();
  void wait();  // blocks until stop()
  void stop();  // safe to call twice

  SchedulerCore& core() { return core_; }

 private:
  class Service;  // the gRPC handlers, in scheduler_server.cc

  void loop();
  void wake_loop();  // run the next pass now, e.g. after a submit
  void send_assignment(const Assignment& assignment);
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
};

}  // namespace ds
