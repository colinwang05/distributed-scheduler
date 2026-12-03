#include <iostream>
#include <random>
#include <string>

#include "ds/flags.h"
#include "ds/rpc.h"
#include "ds/scheduler_server.h"

namespace {

int run(int argc, char** argv) {
  const ds::Flags flags(argc, argv);
  flags.allow_only({"host", "port", "queue", "placement", "lease-ms", "starvation-ms",
                    "max-worker-losses", "loop-ms"});

  ds::SchedulerServerConfig config;
  config.listen_address = flags.get("host", "0.0.0.0") + ":" + flags.get("port", "5000");

  const std::string queue = flags.get("queue", "fifo");
  if (queue == "fifo") {
    config.core.queue_order = ds::QueueOrder::kFifo;
  } else if (queue == "priority") {
    config.core.queue_order = ds::QueueOrder::kPriority;
  } else {
    throw std::invalid_argument("--queue must be fifo or priority");
  }

  const std::string placement = flags.get("placement", "least-loaded");
  if (placement == "least-loaded") {
    config.core.placement = ds::PlacementPolicy::kLeastLoaded;
  } else if (placement == "bin-packing") {
    config.core.placement = ds::PlacementPolicy::kBinPacking;
  } else {
    throw std::invalid_argument("--placement must be least-loaded or bin-packing");
  }

  config.core.lease_duration = ds::Duration(flags.get_uint("lease-ms", 5000));
  config.core.starvation_threshold = ds::Duration(flags.get_uint("starvation-ms", 30000));
  config.core.max_worker_losses =
      static_cast<std::uint32_t>(flags.get_uint("max-worker-losses", 3));
  config.loop_interval = ds::Duration(flags.get_uint("loop-ms", 50));
  config.core.instance_id = static_cast<std::uint32_t>(std::random_device{}());

  ds::SchedulerServer server(config);
  const int port = server.start();
  ds::log_line("[scheduler] listening on port " + std::to_string(port) + " (" + queue +
               ", " + placement + ", instance " + std::to_string(config.core.instance_id) +
               ")");
  server.wait();
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  try {
    return run(argc, argv);
  } catch (const std::exception& e) {
    std::cerr << "ds_scheduler: " << e.what() << '\n';
    return 1;
  }
}
