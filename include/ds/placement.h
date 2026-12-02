#pragma once

#include <optional>
#include <vector>

#include "ds/job.h"

namespace ds {

enum class PlacementPolicy { kLeastLoaded, kBinPacking };

// Only live workers with enough free CPU and memory are candidates.
// A candidate's load is max(cpu used fraction, memory used fraction) after
// placing the job. kLeastLoaded picks the lowest load, kBinPacking the highest.
// Ties go to the smallest worker id, so the result never depends on input order.
std::optional<WorkerId> choose_worker(const std::vector<WorkerInfo>& workers,
                                      const Resources& request,
                                      PlacementPolicy policy);

}  // namespace ds
