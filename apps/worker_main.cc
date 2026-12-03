#include <iostream>
#include <string>
#include <thread>

#include "ds/flags.h"
#include "ds/rpc.h"
#include "ds/worker.h"

namespace {

int run(int argc, char** argv) {
  const ds::Flags flags(argc, argv);
  flags.allow_only({"id", "cores", "memory", "host", "port", "advertise-host", "scheduler",
                    "heartbeat-ms"});

  ds::WorkerConfig config;
  config.id = flags.require("id");
  const unsigned hardware = std::max(1u, std::thread::hardware_concurrency());
  config.capacity.cpu_cores = static_cast<std::uint32_t>(flags.get_uint("cores", hardware));
  config.capacity.memory_mb = flags.get_uint("memory", 8000);
  config.listen_address = flags.get("host", "0.0.0.0") + ":" + flags.get("port", "0");
  config.advertise_host = flags.get("advertise-host", "127.0.0.1");
  config.scheduler_address = flags.get("scheduler", "127.0.0.1:5000");
  config.heartbeat_interval = ds::Duration(flags.get_uint("heartbeat-ms", 1000));

  ds::Worker worker(config);
  const int port = worker.start();
  ds::log_line("[worker " + config.id + "] listening on port " + std::to_string(port) +
               " with " + std::to_string(config.capacity.cpu_cores) + " cores, " +
               std::to_string(config.capacity.memory_mb) + " MB");
  worker.wait();
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  try {
    return run(argc, argv);
  } catch (const std::exception& e) {
    std::cerr << "ds_worker: " << e.what() << '\n';
    return 1;
  }
}
