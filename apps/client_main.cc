#include <chrono>
#include <iostream>
#include <optional>
#include <string>
#include <thread>

#include "ds/client.h"
#include "ds/flags.h"
#include "ds/jobs.h"

namespace {

constexpr const char* kUsage = R"(usage:
  ds_client submit --type=sleep --params=500 [--cores=1] [--memory=100]
                   [--priority=0] [--retries=0] [--time-limit-ms=0]
                   [--request-id=ID] [--wait]
  ds_client status --job=ID [--wait]

options for both:
  --scheduler=HOST:PORT   default 127.0.0.1:5000
  --wait                  poll until the job succeeds or fails

job types and their --params:
  sleep             milliseconds, e.g. 500
  matrix-multiply   n=512,seed=7           (n up to 2048)
  sort              n=1000000,seed=7       (n up to 10000000)
  monte-carlo       samples=1000000,seed=7 (samples up to 1000000000)
seed is optional and defaults to 0.
)";

bool is_final(ds::JobState state) {
  return state == ds::JobState::kSucceeded || state == ds::JobState::kFailed;
}

void print(const ds::JobStatus& s) {
  std::cout << "job " << s.id << ": " << ds::to_string(s.state);
  if (s.worker) std::cout << " on " << *s.worker;
  std::cout << " (attempt " << s.attempt_id << ", retries used " << s.retries_used
            << ", worker losses " << s.worker_losses << ")\n";
  if (!s.result.empty()) std::cout << "result: " << s.result << '\n';
}

// Returns the exit code: 0 if the job succeeded or isn't being waited for.
int show_status(ds::SchedulerClient& client, ds::JobId id, bool wait) {
  std::optional<ds::JobStatus> last;
  for (;;) {
    const auto status = client.status(id);
    if (!status) {
      std::cerr << "no such job " << id << '\n';
      return 1;
    }
    if (!wait) {
      print(*status);
      return 0;
    }
    // Print each change once. A new attempt counts, even in the same state.
    if (!last || status->state != last->state || status->attempt_id != last->attempt_id) {
      print(*status);
      last = status;
    }
    if (is_final(status->state)) return status->state == ds::JobState::kSucceeded ? 0 : 1;
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
}

int run(int argc, char** argv) {
  const ds::Flags flags(argc, argv);
  if (flags.positional().size() != 1 || flags.has("help")) {
    std::cerr << kUsage;
    return 2;
  }
  const std::string command = flags.positional()[0];
  ds::SchedulerClient client(flags.get("scheduler", "127.0.0.1:5000"));
  const bool wait = flags.has("wait");

  if (command == "status") {
    flags.allow_only({"scheduler", "job", "wait"});
    const auto id = flags.get_uint("job", 0);
    if (id == 0) throw std::invalid_argument("missing --job");
    return show_status(client, id, wait);
  }

  if (command == "submit") {
    flags.allow_only({"scheduler", "type", "params", "cores", "memory", "priority", "retries",
                      "time-limit-ms", "request-id", "wait"});
    ds::JobSpec spec;
    const std::string type = flags.require("type");
    const auto parsed = ds::parse_job_type(type);
    if (!parsed) throw std::invalid_argument("unknown job type '" + type + "'");
    spec.type = *parsed;
    spec.params = flags.get("params", "");
    spec.resources.cpu_cores = static_cast<std::uint32_t>(flags.get_uint("cores", 1));
    spec.resources.memory_mb = flags.get_uint("memory", 100);
    spec.priority = static_cast<int>(flags.get_uint("priority", 0));
    spec.max_retries = static_cast<std::uint32_t>(flags.get_uint("retries", 0));
    spec.time_limit = std::chrono::milliseconds(flags.get_uint("time-limit-ms", 0));
    spec.request_id = flags.get("request-id", "");

    const ds::SubmitResult result = client.submit(spec);
    if (!result.accepted) {
      std::cerr << "rejected: " << result.error << '\n';
      return 1;
    }
    std::cout << "submitted job " << result.job_id << '\n';
    return wait ? show_status(client, result.job_id, true) : 0;
  }

  std::cerr << kUsage;
  return 2;
}

}  // namespace

int main(int argc, char** argv) {
  try {
    return run(argc, argv);
  } catch (const std::exception& e) {
    std::cerr << "ds_client: " << e.what() << '\n';
    return 1;
  }
}
