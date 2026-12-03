#include "ds/placement.h"

#include <algorithm>

namespace ds {
namespace {

double used_fraction(std::uint64_t total, std::uint64_t free, std::uint64_t extra) {
  if (total == 0) return 1.0;
  return static_cast<double>(total - free + extra) / static_cast<double>(total);
}

// How full the worker would be after taking the request, from 0 to 1.
double load_after(const WorkerInfo& w, const Resources& request) {
  return std::max(
      used_fraction(w.total.cpu_cores, w.free.cpu_cores, request.cpu_cores),
      used_fraction(w.total.memory_mb, w.free.memory_mb, request.memory_mb));
}

}  // namespace

std::optional<WorkerId> choose_worker(const std::vector<WorkerInfo>& workers,
                                      const Resources& request,
                                      PlacementPolicy policy) {
  const WorkerInfo* best = nullptr;
  double best_load = 0;

  for (const WorkerInfo& w : workers) {
    if (!w.alive || !request.fits_in(w.free)) continue;

    const double load = load_after(w, request);
    bool take = best == nullptr;
    if (!take) {
      const bool better = policy == PlacementPolicy::kLeastLoaded ? load < best_load
                                                                  : load > best_load;
      take = better || (load == best_load && w.id < best->id);
    }
    if (take) {
      best = &w;
      best_load = load;
    }
  }

  if (best == nullptr) return std::nullopt;
  return best->id;
}

}  // namespace ds
