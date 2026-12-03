#include "ds/client.h"

#include <stdexcept>

#include <grpcpp/grpcpp.h>

#include "ds/convert.h"
#include "ds/rpc.h"

namespace ds {
namespace {

void check(const grpc::Status& status, const char* call) {
  if (!status.ok()) {
    throw std::runtime_error(std::string(call) + " failed: " + status.error_message());
  }
}

}  // namespace

SchedulerClient::SchedulerClient(const std::string& address, Duration timeout)
    : stub_(v1::Scheduler::NewStub(
          grpc::CreateChannel(address, grpc::InsecureChannelCredentials()))),
      timeout_(timeout) {}

SubmitResult SchedulerClient::submit(const JobSpec& spec) {
  v1::SubmitJobRequest request;
  to_proto(spec, request.mutable_spec());
  v1::SubmitJobResponse response;
  grpc::ClientContext context;
  set_timeout(context, timeout_);
  check(stub_->SubmitJob(&context, request, &response), "SubmitJob");
  return {response.accepted(), response.job_id(), response.error()};
}

std::optional<JobStatus> SchedulerClient::status(JobId id) {
  v1::GetJobStatusRequest request;
  request.set_job_id(id);
  v1::GetJobStatusResponse response;
  grpc::ClientContext context;
  set_timeout(context, timeout_);
  check(stub_->GetJobStatus(&context, request, &response), "GetJobStatus");
  return from_proto(response, id);
}

}  // namespace ds
