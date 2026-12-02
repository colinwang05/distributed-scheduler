#pragma once

#include <stdexcept>
#include <string>

namespace ds {

// Thrown by skeleton stubs. Delete this header once nothing uses it.
struct NotImplemented : std::logic_error {
  explicit NotImplemented(const std::string& what)
      : std::logic_error("not implemented: " + what) {}
};

}  // namespace ds
