#include "ds/placement.h"

#include "ds/not_implemented.h"

namespace ds {

std::optional<WorkerId> choose_worker(const std::vector<WorkerInfo>&,
                                      const Resources&, PlacementPolicy) {
  throw NotImplemented("choose_worker");
}

}  // namespace ds
