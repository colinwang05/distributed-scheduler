#include "ds/scheduler_server.h"

#include <grpcpp/grpcpp.h>

#include "ds/convert.h"
#include "ds/rpc.h"

namespace ds {

// Each handler converts the request, makes one call into the core, and
// converts the answer. gRPC runs handlers on its own threads, concurrently.
class SchedulerServer::Service final : public v1::Scheduler::Service {
 public:
  explicit Service(SchedulerServer& owner) : owner_(owner) {}

  grpc::Status SubmitJob(grpc::ServerContext*, const v1::SubmitJobRequest* request,
                         v1::SubmitJobResponse* response) override {
    const auto spec = from_proto(request->spec());
    if (!spec) {
      response->set_accepted(false);
      response->set_error("unknown job type");
      return grpc::Status::OK;
    }
    const SubmitResult result = owner_.core_.submit(*spec);
    response->set_accepted(result.accepted);
    response->set_job_id(result.job_id);
    response->set_error(result.error);
    if (result.accepted) owner_.wake_loop();
    return grpc::Status::OK;
  }

  grpc::Status GetJobStatus(grpc::ServerContext*, const v1::GetJobStatusRequest* request,
                            v1::GetJobStatusResponse* response) override {
    if (const auto status = owner_.core_.status(request->job_id())) {
      to_proto(*status, response);
    } else {
      response->set_found(false);
    }
    return grpc::Status::OK;
  }

  grpc::Status RegisterWorker(grpc::ServerContext*, const v1::RegisterWorkerRequest* request,
                              v1::RegisterWorkerResponse*) override {
    const auto& capacity = request->capacity();
    if (request->worker_id().empty() || request->address().empty() ||
        capacity.cpu_cores() == 0) {
      return {grpc::StatusCode::INVALID_ARGUMENT,
              "worker_id, address and at least one CPU core are required"};
    }
    // Address first, so the loop can reach the worker once it can be chosen.
    owner_.set_worker_address(request->worker_id(), request->address());
    owner_.core_.register_worker(request->worker_id(),
                                 {capacity.cpu_cores(), capacity.memory_mb()});
    log_line("[scheduler] worker " + request->worker_id() + " registered at " +
             request->address() + " with " + std::to_string(capacity.cpu_cores()) +
             " cores, " + std::to_string(capacity.memory_mb()) + " MB");
    owner_.wake_loop();
    return grpc::Status::OK;
  }

  grpc::Status Heartbeat(grpc::ServerContext*, const v1::HeartbeatRequest* request,
                         v1::HeartbeatResponse* response) override {
    response->set_known(owner_.core_.heartbeat(request->worker_id()));
    return grpc::Status::OK;
  }

  grpc::Status ReportRunning(grpc::ServerContext*, const v1::ReportRunningRequest* request,
                             v1::ReportRunningResponse* response) override {
    response->set_accepted(owner_.core_.mark_running(request->job_id(), request->attempt_id()));
    return grpc::Status::OK;
  }

  grpc::Status ReportCompletion(grpc::ServerContext*, const v1::ReportCompletionRequest* request,
                                v1::ReportCompletionResponse* response) override {
    const CompletionResult result = owner_.core_.complete(
        request->job_id(), request->attempt_id(), request->success(), request->result());
    response->set_status(to_proto(result));
    if (result == CompletionResult::kAccepted) owner_.wake_loop();  // cores were freed
    return grpc::Status::OK;
  }

 private:
  SchedulerServer& owner_;
};

SchedulerServer::SchedulerServer(SchedulerServerConfig config)
    : config_(std::move(config)),
      core_(config_.core, clock_),
      service_(std::make_unique<Service>(*this)) {}

SchedulerServer::~SchedulerServer() { stop(); }

int SchedulerServer::start() {
  grpc::ServerBuilder builder;
  int port = 0;
  builder.AddListeningPort(config_.listen_address, grpc::InsecureServerCredentials(), &port);
  builder.RegisterService(service_.get());
  server_ = builder.BuildAndStart();
  if (!server_ || port == 0) {
    throw std::runtime_error("scheduler could not listen on " + config_.listen_address);
  }
  loop_thread_ = std::thread([this] { loop(); });
  return port;
}

void SchedulerServer::wait() {
  if (server_) server_->Wait();
}

void SchedulerServer::stop() {
  {
    std::lock_guard lock(loop_mutex_);
    if (stopped_) return;
    stopped_ = true;
  }
  loop_cv_.notify_all();
  if (loop_thread_.joinable()) loop_thread_.join();  // so no new sends start
  {
    std::lock_guard lock(senders_mutex_);
    senders_stopping_ = true;
    for (auto& [id, box] : outboxes_) box->ready.notify_all();
  }
  // Without the lock: a sender takes it again after its call. Nothing adds to
  // outboxes_ any more, so iterating is safe. Each call has a deadline.
  for (auto& [id, box] : outboxes_) box->thread.join();
  if (server_) server_->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(1));
}

void SchedulerServer::wake_loop() {
  {
    std::lock_guard lock(loop_mutex_);
    wake_ = true;
  }
  loop_cv_.notify_all();
}

void SchedulerServer::loop() {
  std::unique_lock lock(loop_mutex_);
  while (!stopped_) {
    lock.unlock();  // the core has its own lock; never hold ours across calls
    core_.expire_leases();
    core_.enforce_time_limits();
    for (const Assignment& assignment : core_.schedule()) send_assignment(assignment);
    lock.lock();

    loop_cv_.wait_for(lock, config_.loop_interval, [this] { return stopped_ || wake_; });
    wake_ = false;
  }
}

void SchedulerServer::send_assignment(const Assignment& assignment) {
  std::lock_guard lock(senders_mutex_);
  if (senders_stopping_) return;
  std::unique_ptr<Outbox>& box = outboxes_[assignment.worker_id];
  if (!box) {
    box = std::make_unique<Outbox>();
    box->thread = std::thread([this, id = assignment.worker_id] { sender_loop(id); });
  }
  box->queue.push_back(assignment);
  box->ready.notify_one();
}

void SchedulerServer::sender_loop(const WorkerId& worker) {
  std::unique_lock lock(senders_mutex_);
  Outbox& box = *outboxes_.at(worker);  // never erased, so this stays valid
  for (;;) {
    box.ready.wait(lock, [&] { return senders_stopping_ || !box.queue.empty(); });
    if (senders_stopping_) return;
    const Assignment assignment = std::move(box.queue.front());
    box.queue.pop_front();
    lock.unlock();  // never hold a lock across a network call
    deliver(assignment);
    lock.lock();
  }
}

void SchedulerServer::deliver(const Assignment& assignment) {
  bool delivered = false;
  if (const auto stub = stub_for(assignment.worker_id)) {
    v1::AssignJobRequest request;
    request.set_job_id(assignment.job_id);
    request.set_attempt_id(assignment.attempt_id);
    to_proto(assignment.spec, request.mutable_spec());

    grpc::ClientContext context;
    set_timeout(context, config_.rpc_timeout);
    v1::AssignJobResponse response;
    delivered = stub->AssignJob(&context, request, &response).ok() && response.accepted();
  }
  if (!delivered) {
    log_line("[scheduler] could not deliver job " + std::to_string(assignment.job_id) +
             " to " + assignment.worker_id + "; requeued");
    core_.assignment_failed(assignment.job_id, assignment.attempt_id);
  }
}

void SchedulerServer::set_worker_address(const WorkerId& id, const std::string& address) {
  auto channel = grpc::CreateChannel(address, grpc::InsecureChannelCredentials());
  std::shared_ptr<v1::Worker::Stub> stub = v1::Worker::NewStub(channel);
  std::lock_guard lock(stubs_mutex_);
  stubs_[id] = std::move(stub);
}

std::shared_ptr<v1::Worker::Stub> SchedulerServer::stub_for(const WorkerId& id) {
  std::lock_guard lock(stubs_mutex_);
  const auto it = stubs_.find(id);
  return it == stubs_.end() ? nullptr : it->second;
}

}  // namespace ds
