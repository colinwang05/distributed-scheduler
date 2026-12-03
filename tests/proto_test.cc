// Checks that the generated protobuf and gRPC code builds, links and works.
#include <gtest/gtest.h>

#include <memory>

#include <grpcpp/grpcpp.h>

#include "scheduler.grpc.pb.h"
#include "scheduler.pb.h"

namespace ds {
namespace {

TEST(Proto, JobSpecSurvivesARoundTrip) {
  v1::SubmitJobRequest request;
  v1::JobSpec* spec = request.mutable_spec();
  spec->set_request_id("abc");
  spec->set_type(v1::JOB_TYPE_MONTE_CARLO);
  spec->mutable_resources()->set_cpu_cores(4);
  spec->mutable_resources()->set_memory_mb(2048);
  spec->set_priority(7);
  spec->set_time_limit_ms(1500);

  v1::SubmitJobRequest parsed;
  ASSERT_TRUE(parsed.ParseFromString(request.SerializeAsString()));
  EXPECT_EQ(parsed.spec().request_id(), "abc");
  EXPECT_EQ(parsed.spec().type(), v1::JOB_TYPE_MONTE_CARLO);
  EXPECT_EQ(parsed.spec().resources().cpu_cores(), 4u);
  EXPECT_EQ(parsed.spec().time_limit_ms(), 1500u);
}

TEST(Proto, UnsetEnumsAreUnspecified) {
  EXPECT_EQ(v1::ReportCompletionResponse().status(), v1::COMPLETION_STATUS_UNSPECIFIED);
  EXPECT_EQ(v1::GetJobStatusResponse().state(), v1::JOB_STATE_UNSPECIFIED);
}

// Calls a server that has no handlers, over a real in-process channel. This
// proves the gRPC library links and runs, before any service is written.
TEST(Proto, GrpcStubReachesAServer) {
  v1::Scheduler::Service unimplemented;  // every method returns UNIMPLEMENTED
  grpc::ServerBuilder builder;
  builder.RegisterService(&unimplemented);
  std::unique_ptr<grpc::Server> server = builder.BuildAndStart();
  ASSERT_NE(server, nullptr);

  auto stub = v1::Scheduler::NewStub(server->InProcessChannel(grpc::ChannelArguments()));
  grpc::ClientContext context;
  v1::HeartbeatResponse response;
  const grpc::Status status = stub->Heartbeat(&context, v1::HeartbeatRequest(), &response);
  EXPECT_EQ(status.error_code(), grpc::StatusCode::UNIMPLEMENTED);
  server->Shutdown();
}

}  // namespace
}  // namespace ds
